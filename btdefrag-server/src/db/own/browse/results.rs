use super::{Cursor, FileFilter, PAGE, path_range, title_key};
use anyhow::Result;
use btdefrag_web_types::{BrowseFile, BrowseQuery, BrowseTorrent, BrowseView, BrowseWindow};
use sqlx::{QueryBuilder, Row, Sqlite, SqliteConnection, sqlite::SqliteRow};

use crate::bep::bep_0052::metainfo::TorrentVersion;

const TORRENT: &str =
    "SELECT t.info_hash,t.name,t.state,t.meta_version,t.total_size,t.uploaded,t.peer_count,
    (SELECT count(*) FROM torrent_files f WHERE f.info_hash=t.info_hash AND f.is_padding=0) as files
    FROM torrents t WHERE 1";

fn torrent(row: &SqliteRow) -> Result<BrowseTorrent> {
    Ok(BrowseTorrent {
        info_hash: hex::encode(row.try_get::<Vec<u8>, _>("info_hash")?),
        name: row.try_get("name")?,
        state: row.try_get("state")?,
        meta_version: TorrentVersion::from_db_int(row.try_get("meta_version")?)
            .as_str()
            .into(),
        size: row.try_get("total_size")?,
        files: row.try_get("files")?,
        uploaded: row.try_get("uploaded")?,
        peer_count: row.try_get("peer_count")?,
    })
}

pub(super) async fn source(db: &mut SqliteConnection, hash: &str) -> Result<Option<BrowseTorrent>> {
    // Older magnet links may use the truncated v2 hash of a hybrid. Always
    // prefer the primary key, including when a wire hash has two matches.
    let hash = hex::decode(hash)?;
    for key in ["t.info_hash", "substr(t.info_hash_v2, 1, 20)"] {
        if let Some(row) = sqlx::query(&format!("{TORRENT} AND {key}=? LIMIT 1"))
            .bind(&hash)
            .fetch_optional(&mut *db)
            .await?
        {
            return Ok(Some(torrent(&row)?));
        }
    }
    Ok(None)
}

pub(super) const FACTS: &str = "m.id,m.content_sha256,m.size AS file_size,m.paused,
    (SELECT locations FROM browse_links WHERE file_id=m.id) AS locations,
    CASE WHEN m.size=0 THEN 0 ELSE (SELECT sources FROM browse_links WHERE file_id=m.id) END AS sources";

// Many distinct empty paths share a managed file. Only the path bound
// to this particular slot can locate it in a folder or a search result.
pub(super) const LOCATION_MEMBERSHIP: &str = "x.file_id=l.file_id AND (
    l.file_id NOT IN (SELECT id FROM managed_files WHERE size=0)
    OR EXISTS(SELECT 1 FROM torrent_files f WHERE f.info_hash=x.info_hash
              AND f.file_index=x.file_index AND f.disk_path=l.path))";

pub(super) fn file(row: &SqliteRow) -> Result<BrowseFile> {
    Ok(BrowseFile {
        id: row.try_get("id")?,
        sha256: hex::encode(row.try_get::<Vec<u8>, _>("content_sha256")?),
        size: row.try_get("file_size")?,
        paused: row.try_get("paused")?,
        locations: row.try_get("locations")?,
        sources: row.try_get("sources")?,
        path: row.try_get("location")?,
    })
}

type Sql = QueryBuilder<'static, Sqlite>;

// FTS5 with detail=none keeps row ids only. Intersect quoted literal
// trigrams, then verify the full substring on the original row. This also
// handles '%' and '_' literally. Short queries use the same exact check.
fn trigrams(term: &str) -> Option<String> {
    let chars = term.chars().take(96).collect::<Vec<_>>();
    let grams = chars
        .windows(3)
        .map(|tri| {
            format!(
                "\"{}\"",
                tri.iter().collect::<String>().replace('"', "\"\"")
            )
        })
        .collect::<std::collections::BTreeSet<_>>();
    (!grams.is_empty()).then(|| grams.into_iter().collect::<Vec<_>>().join(" AND "))
}

fn search_index(sql: &mut Sql, column: &str, table: &str, grams: &str) {
    sql.push(" AND ")
        .push(column)
        .push(" IN (SELECT rowid FROM ")
        .push(table)
        .push(" WHERE ")
        .push(table)
        .push(" MATCH ")
        .push_bind(grams.to_owned())
        .push(")");
}

// Select one bounded starting set before intersecting filters. Walking by path
// and checking each file's torrent name can otherwise visit millions of files
// even when no torrent has that name.
enum Seek {
    Ordered,
    Title(Option<String>),
    File,
    Folder,
    Text(Option<String>),
}

const MAX_HITS: i64 = 32_768;

pub(super) struct Scope<'a> {
    q: &'a BrowseQuery,
    seek: Seek,
    digest: Option<(Vec<u8>, Vec<u8>)>,
}

async fn selective(db: &mut SqliteConnection, tables: &[&str], grams: &str) -> Result<bool> {
    for table in tables {
        let hit = sqlx::query(&format!(
            "SELECT rowid FROM {table} WHERE {table} MATCH ? LIMIT 1 OFFSET ?"
        ))
        .bind(grams)
        .bind(MAX_HITS)
        .fetch_optional(&mut *db)
        .await?;
        if hit.is_some() {
            return Ok(false);
        }
    }
    Ok(true)
}

impl<'a> Scope<'a> {
    pub(super) async fn read(
        db: &mut SqliteConnection,
        q: &'a BrowseQuery,
        hits: i64,
    ) -> Result<Self> {
        let digest = q
            .hash_prefix()
            .map(|prefix| -> Result<_> {
                Ok((
                    hex::decode(format!("{prefix:0<64}"))?,
                    hex::decode(format!("{prefix:f<64}"))?,
                ))
            })
            .transpose()?;
        let mut scope = Self {
            q,
            seek: Seek::Ordered,
            digest,
        };
        scope.seek = scope.start(db, hits).await?;
        Ok(scope)
    }

    async fn start(&self, db: &mut SqliteConnection, hits: i64) -> Result<Seek> {
        if self.digest.is_some() || (self.q.has != FileFilter::Any && hits == 0) {
            return Ok(Seek::File);
        }
        if let Some(grams) = self.term().and_then(trigrams) {
            // A broad match such as ".flac" can span millions of entries.
            // Don't materialize every matching row id just to fetch a page.
            let tables = match self.q.view {
                BrowseView::Files => &["browse_location_text"][..],
                BrowseView::Torrents => &[
                    "browse_location_text",
                    "browse_entry_text",
                    "browse_name_text",
                ][..],
            };
            if selective(db, tables, &grams).await? {
                return Ok(Seek::Text(Some(grams)));
            }
        }
        if !self.q.name.is_empty() || !self.q.state.is_empty() {
            let mut probe = Sql::new("SELECT 1 FROM torrents t");
            // For file results, bound the number of original entries as well.
            // One matching torrent may itself have a very large manifest.
            let files = self.q.view == BrowseView::Files;
            if files {
                probe.push(" CROSS JOIN torrent_memberships tm ON tm.info_hash=t.info_hash");
            }
            probe.push(" WHERE 1");
            let mut name = trigrams(&self.q.name);
            if let Some(grams) = &name {
                if selective(db, &["browse_name_text"], grams).await? {
                    search_index(&mut probe, "t.rowid", "browse_name_text", grams);
                } else {
                    name = None;
                }
            }
            self.titles(&mut probe);
            probe
                .push(" LIMIT 1 OFFSET ")
                .push_bind(if files { MAX_HITS } else { 256 });
            if probe.build().fetch_optional(&mut *db).await?.is_none() {
                return Ok(Seek::Title(name));
            }
        }
        if self.q.has != FileFilter::Any && hits <= MAX_HITS {
            return Ok(Seek::File);
        }
        if self.by_location() && self.q.view == BrowseView::Torrents {
            let mut sql = Sql::new("SELECT 1 FROM file_locations l WHERE 1");
            self.location(&mut sql, "l.path");
            sql.push(" LIMIT 1 OFFSET 327680");
            if sql.build().fetch_optional(&mut *db).await?.is_none() {
                return Ok(Seek::Folder);
            }
        }
        // Explicit short literal searches have no trigrams. A single scan of
        // each text column is cheaper than joining every manifest entry.
        if self.term().is_some_and(|s| s.chars().count() < 3) && !self.by_location() {
            return Ok(Seek::Text(None));
        }
        Ok(Seek::Ordered)
    }

    fn by_location(&self) -> bool {
        !self.q.folder.is_empty() || self.q.q.starts_with('/')
    }

    fn location(&self, sql: &mut Sql, column: &'static str) {
        let folder = self.q.folder.as_str();
        let prefix = self.q.q.as_str();
        if prefix.starts_with('/') && !folder.starts_with(prefix) && !prefix.starts_with(folder) {
            sql.push(" AND 0");
            return;
        }
        let path = if prefix.starts_with('/') && prefix.len() > folder.len() {
            prefix
        } else {
            folder
        };
        if !path.is_empty() {
            sql.push(" AND ");
            path_range(sql, column, path);
        }
    }

    fn term(&self) -> Option<&str> {
        let q = &self.q.q;
        (!q.is_empty() && !q.starts_with('/') && self.digest.is_none()).then_some(q)
    }

    fn matching_path(&self, sql: &mut Sql, column: &'static str) {
        self.location(sql, column);
        if let Some(term) = self.term() {
            sql.push(" AND instr(lower(")
                .push(column)
                .push("),lower(")
                .push_bind(term.to_owned())
                .push("))>0");
        }
    }

    fn digest_range(&self, sql: &mut Sql) {
        if let Some((lo, hi)) = &self.digest {
            sql.push(" AND m.content_sha256 BETWEEN ")
                .push_bind(lo.clone())
                .push(" AND ")
                .push_bind(hi.clone());
        }
    }

    fn titles(&self, sql: &mut Sql) {
        if let Seek::Title(Some(grams)) = &self.seek {
            search_index(sql, "t.rowid", "browse_name_text", grams);
        }
        if !self.q.name.is_empty() {
            sql.push(" AND instr(lower(t.name),lower(")
                .push_bind(self.q.name.clone())
                .push("))>0");
        }
        if !self.q.state.is_empty() {
            sql.push(" AND t.state=").push_bind(self.q.state.clone());
        }
    }

    // Title filters normally apply to the entire content group. An empty
    // path must itself be bound to the requested source, even when choosing
    // the first matching alias for a result page.
    fn empty_path_title(&self, sql: &mut Sql, path: &'static str) {
        if self.q.name.is_empty() && self.q.state.is_empty() {
            return;
        }
        sql.push(" AND (m.size>0 OR EXISTS(SELECT 1 FROM torrent_files f
                  JOIN torrents t ON t.info_hash=f.info_hash
                  JOIN torrent_memberships x ON x.info_hash=f.info_hash AND x.file_index=f.file_index
                  WHERE x.file_id=m.id AND f.disk_path=").push(path);
        self.titles(sql);
        sql.push("))");
    }

    fn condition(&self, sql: &mut Sql) {
        let test = match self.q.has {
            FileFilter::Any => return,
            FileFilter::Paused => {
                sql.push(" AND m.paused=1");
                return;
            }
            FileFilter::Shared => {
                sql.push(" AND m.size>0");
                "sources>1"
            }
            FileFilter::Copies => "locations>1",
            FileFilter::Unmatched => "sources=0",
        };
        if matches!(self.seek, Seek::File) && self.digest.is_none() {
            sql.push(" AND m.id IN (SELECT file_id FROM browse_links WHERE ")
                .push(test)
                .push(")");
        } else {
            sql.push(" AND EXISTS(SELECT 1 FROM browse_links WHERE file_id=m.id AND ")
                .push(test)
                .push(")");
        }
    }

    // This predicate is shared by both the title list and the Matched tab.
    // A location from one file must never satisfy a filter on a different file.
    pub(super) fn member(&self, sql: &mut Sql) {
        self.condition(sql);
        self.digest_range(sql);
        if self.by_location() {
            sql.push(" AND EXISTS(SELECT 1 FROM file_locations l WHERE l.file_id=m.id AND (f.size>0 OR l.path=f.disk_path)");
            self.location(sql, "l.path");
            sql.push(")");
        }
        if let Some(term) = self.term() {
            sql.push(" AND (instr(lower(t.name),lower(")
                .push_bind(term.to_owned())
                .push("))>0 OR instr(lower(f.path),lower(")
                .push_bind(term.to_owned())
                .push("))>0 OR EXISTS(SELECT 1 FROM file_locations l WHERE l.file_id=m.id AND (f.size>0 OR l.path=f.disk_path)");
            self.matching_path(sql, "l.path");
            sql.push("))");
        }
    }

    fn candidates(&self, sql: &mut Sql) {
        let scoped = self.by_location() || self.q.has != FileFilter::Any || self.digest.is_some();
        if matches!(self.seek, Seek::File) {
            sql.push(" AND t.info_hash IN (SELECT x.info_hash FROM managed_files m CROSS JOIN torrent_memberships x WHERE x.file_id=m.id");
            self.digest_range(sql);
            self.condition(sql);
            sql.push(")");
            if !self.by_location() && self.term().is_none() {
                return;
            }
        } else if matches!(self.seek, Seek::Folder) {
            sql.push(" AND t.info_hash IN (SELECT x.info_hash FROM file_locations l CROSS JOIN torrent_memberships x WHERE ")
                .push(LOCATION_MEMBERSHIP);
            self.location(sql, "l.path");
            sql.push(")");
            if self.q.has == FileFilter::Any && self.term().is_none() {
                return;
            }
        } else if let (Some(term), Seek::Text(grams)) = (self.term(), &self.seek) {
            sql.push(" AND t.info_hash IN (SELECT info_hash FROM torrents WHERE instr(lower(name),lower(")
                .push_bind(term.to_owned()).push("))>0");
            if let Some(grams) = grams {
                search_index(sql, "rowid", "browse_name_text", grams);
            }
            sql.push(" UNION ALL SELECT info_hash FROM torrent_files WHERE is_padding=0 AND instr(lower(path),lower(")
                .push_bind(term.to_owned()).push("))>0");
            if let Some(grams) = grams {
                search_index(sql, "rowid", "browse_entry_text", grams);
            }
            sql.push(" UNION ALL SELECT x.info_hash FROM file_locations l CROSS JOIN torrent_memberships x WHERE ")
                .push(LOCATION_MEMBERSHIP);
            if let Some(grams) = grams {
                search_index(sql, "l.id", "browse_location_text", grams);
            }
            self.matching_path(sql, "l.path");
            sql.push(")");
            if !scoped {
                return;
            }
        }
        if scoped || (self.term().is_some() && !matches!(self.seek, Seek::Text(_))) {
            sql.push(" AND (");
            if !scoped && let Some(term) = self.term() {
                sql.push("instr(lower(t.name),lower(")
                    .push_bind(term.to_owned())
                    .push("))>0 OR ");
            }
            sql.push("EXISTS(SELECT 1 FROM torrent_files f
                LEFT JOIN torrent_memberships tm ON tm.info_hash=f.info_hash AND tm.file_index=f.file_index
                LEFT JOIN managed_files m ON m.id=tm.file_id
                WHERE f.info_hash=t.info_hash AND f.is_padding=0");
            self.member(sql);
            sql.push("))");
        }
    }

    pub(super) async fn torrents(
        &self,
        db: &mut SqliteConnection,
    ) -> Result<BrowseWindow<BrowseTorrent>> {
        let cursor = Cursor(&self.q.results);
        let mut sql = Sql::new(TORRENT);
        self.titles(&mut sql);
        if let Some(key) = cursor.key() {
            let (name, hash) = title_key(key)?;
            sql.push(" AND (t.name COLLATE NOCASE,t.info_hash)")
                .push(cursor.comparison())
                .push("(")
                .push_bind(name.to_owned())
                .push(",")
                .push_bind(hash)
                .push(")");
        }
        self.candidates(&mut sql);
        sql.push(" ORDER BY t.name COLLATE NOCASE")
            .push(cursor.order())
            .push(",t.info_hash")
            .push(cursor.order())
            .push(" LIMIT ")
            .push_bind((PAGE + 1) as i64);
        let mut rows = Vec::new();
        for row in sql.build().fetch_all(db).await? {
            let t = torrent(&row)?;
            rows.push((format!("{}:{}", t.info_hash, t.name), t));
        }
        Ok(cursor.window(rows, PAGE))
    }

    pub(super) async fn files(
        &self,
        db: &mut SqliteConnection,
    ) -> Result<BrowseWindow<BrowseFile>> {
        let cursor = Cursor(&self.q.results);
        // Seek by the first matching location, not ingestion order. Filter
        // aliases before choosing a representative so an off-scope copy never
        // hides an in-scope file, including on reverse pages.
        let mut sql = Sql::new(format!("SELECT {FACTS},l.path AS location FROM "));
        let by_file = matches!(self.seek, Seek::File | Seek::Title(_));
        if by_file {
            sql.push("managed_files m CROSS JOIN file_locations l");
        } else {
            sql.push("file_locations l CROSS JOIN managed_files m");
        }
        sql.push(" WHERE m.id=l.file_id");
        if let Some(key) = cursor.key() {
            sql.push(" AND l.path")
                .push(cursor.comparison())
                .push_bind(key.to_owned());
        }
        self.matching_path(&mut sql, "l.path");
        self.empty_path_title(&mut sql, "l.path");
        self.digest_range(&mut sql);
        self.condition(&mut sql);
        if let Seek::Text(Some(grams)) = &self.seek {
            search_index(&mut sql, "l.id", "browse_location_text", grams);
        }
        // Stop at the first earlier matching copy. Recomputing min(path)
        // for each candidate visits every alias for every row.
        sql.push(" AND NOT EXISTS(SELECT 1 FROM file_locations earlier WHERE earlier.file_id=m.id AND earlier.path<l.path");
        self.matching_path(&mut sql, "earlier.path");
        self.empty_path_title(&mut sql, "earlier.path");
        sql.push(")");
        if matches!(self.seek, Seek::Title(_)) {
            sql.push(" AND m.id IN (SELECT tm.file_id FROM torrents t CROSS JOIN torrent_memberships tm WHERE tm.info_hash=t.info_hash");
            self.titles(&mut sql);
            sql.push(")");
        } else if !self.q.state.is_empty() || !self.q.name.is_empty() {
            sql.push(" AND EXISTS(SELECT 1 FROM torrent_memberships tm JOIN torrents t ON t.info_hash=tm.info_hash WHERE tm.file_id=m.id");
            self.titles(&mut sql);
            sql.push(")");
        }
        sql.push(" ORDER BY l.path")
            .push(cursor.order())
            .push(" LIMIT ")
            .push_bind((PAGE + 1) as i64);
        let mut rows = Vec::new();
        for row in sql.build().fetch_all(db).await? {
            let f = file(&row)?;
            rows.push((row.try_get("location")?, f));
        }
        Ok(cursor.window(rows, PAGE))
    }
}
