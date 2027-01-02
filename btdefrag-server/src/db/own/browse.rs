//! A snapshot of the visible library panes. No tracker lists, metainfo blobs,
//! recursive directory walks or filesystem probes in the read transaction.
mod contents;
mod results;
#[cfg(test)]
mod tests;
mod tree;

use anyhow::{Result, ensure};
use btdefrag_web_types::{
    BrowsePage, BrowseQuery, BrowseView, BrowseWindow, FileFilter, TorrentHistory,
};
use sqlx::{QueryBuilder, Row, Sqlite, SqliteConnection, sqlite::SqliteRow};

use super::OwnDb;

const PAGE: usize = 64;
const DETAIL: usize = 16;

fn history(row: &SqliteRow) -> Result<TorrentHistory> {
    Ok(TorrentHistory {
        downloaded: row.try_get("downloaded")?,
        uploaded: row.try_get("uploaded")?,
        last_seeder_seen_at: row.try_get("last_seeder_seen_at")?,
        last_download_at: row.try_get("last_download_at")?,
        last_upload_at: row.try_get("last_upload_at")?,
    })
}

impl OwnDb {
    pub(crate) fn validate_browse(query: &BrowseQuery) -> Result<()> {
        let q = query;
        ensure!(
            [&q.q, &q.folder, &q.name, &q.within]
                .iter()
                .all(|term| !term.contains('\0')),
            "Invalid library search"
        );
        ensure!(
            q.folder.is_empty() || (q.folder.starts_with('/') && q.folder.ends_with('/')),
            "Expected an absolute folder ending in /"
        );
        if let Some(prefix) = &q.prefix {
            ensure!(
                prefix.is_empty() || Self::valid_torrent_prefix(prefix),
                "Expected a relative torrent folder ending in /"
            );
        }
        ensure!(
            matches!(
                q.state.as_str(),
                "" | "discovered" | "registered" | "verifying" | "seeding" | "stopped"
            ),
            "Invalid torrent state"
        );
        for (field, len) in [(&q.torrent, 40), (&q.file, 64)] {
            ensure!(
                field.is_empty()
                    || (field.len() == len && field.bytes().all(|b| b.is_ascii_hexdigit())),
                "Invalid selection hash"
            );
        }
        if let Some(prefix) = q.q.strip_prefix("sha256:") {
            ensure!(
                !prefix.is_empty()
                    && prefix.len() <= 64
                    && prefix.bytes().all(|b| b.is_ascii_hexdigit()),
                "Invalid SHA-256 prefix"
            );
        }
        for token in [&q.dirs, &q.results, &q.members, &q.sources, &q.paths] {
            ensure!(
                token.is_empty() || (token.starts_with(['<', '>']) && token.len() > 1),
                "Invalid page cursor"
            );
        }
        let folders = Cursor(&q.dirs);
        if let Some(path) = folders.key() {
            ensure!(
                path.starts_with(&q.folder) && path.ends_with('/'),
                "Invalid folder cursor"
            );
        }
        if let Some(key) = Cursor(&q.results).key() {
            match q.view {
                BrowseView::Torrents => {
                    title_key(key)?;
                }
                BrowseView::Files => {
                    ensure!(key.starts_with('/'), "Invalid file cursor");
                }
            }
        }
        if let Some(key) = Cursor(&q.members).key() {
            if let Some(name) = key.strip_suffix('/') {
                ensure!(
                    Self::valid_torrent_prefix(key)
                        && q.prefix.as_ref().is_some_and(|prefix| name
                            .strip_prefix(prefix)
                            .is_some_and(|child| !child.contains('/'))),
                    "Invalid torrent folder cursor"
                );
            } else {
                key.parse::<i64>()?;
            }
        }
        for token in [&q.sources, &q.paths] {
            if let Some(key) = Cursor(token).key() {
                key.parse::<i64>()?;
            }
        }
        Ok(())
    }

    pub(crate) fn valid_torrent_prefix(prefix: &str) -> bool {
        !prefix.contains('\0')
            && prefix
                .strip_suffix('/')
                .is_some_and(|path| path.split('/').all(|part| !matches!(part, "" | "." | "..")))
    }

    /// Read only what the inspector needs, without fetching the bencoded manifest.
    pub(crate) async fn browse_metadata(
        &self,
        hash: &[u8],
    ) -> Result<Option<(i64, Vec<Vec<String>>, TorrentHistory)>> {
        sqlx::query(
            "SELECT piece_length,tracker_urls,downloaded,uploaded,
                    last_seeder_seen_at,last_download_at,last_upload_at
             FROM torrents WHERE info_hash=?",
        )
        .bind(hash)
        .fetch_optional(&self.pool)
        .await?
        .map(|row| {
            Ok((
                row.try_get("piece_length")?,
                super::parse_tracker_urls(row.try_get("tracker_urls")?)?,
                history(&row)?,
            ))
        })
        .transpose()
    }

    /// The active inspector polls by either wire hash. Keep both lookups
    /// indexed and avoid reading the metainfo or tracker list on each poll.
    pub(crate) async fn torrent_history(&self, hash: &[u8]) -> Result<Option<TorrentHistory>> {
        sqlx::query(
            "SELECT downloaded,uploaded,last_seeder_seen_at,last_download_at,last_upload_at
             FROM torrents WHERE info_hash=?1 OR substr(info_hash_v2,1,20)=?1
             ORDER BY info_hash=?1 DESC LIMIT 1",
        )
        .bind(hash)
        .fetch_optional(&self.pool)
        .await?
        .as_ref()
        .map(history)
        .transpose()
    }

    pub(crate) async fn browse(&self, q: &BrowseQuery) -> Result<BrowsePage> {
        let mut tx = self.pool.begin().await?;
        let (shared, copies, paused, unmatched) = sqlx::query_as::<_, (i64, i64, i64, i64)>(
            "SELECT (SELECT count(*) FROM browse_links WHERE sources>1
                     AND file_id NOT IN (SELECT id FROM managed_files WHERE size=0)),
                    (SELECT count(*) FROM browse_links WHERE locations>1),
                    (SELECT count(*) FROM managed_files WHERE paused=1),
                    (SELECT count(*) FROM browse_links WHERE sources=0)",
        )
        .fetch_one(&mut *tx)
        .await?;
        let root = common_root(&mut tx).await?;
        let folder = if q.folder.is_empty() {
            root.as_deref().unwrap_or("/")
        } else {
            &q.folder
        };
        let mut page = BrowsePage {
            shared,
            copies,
            paused,
            unmatched,
            folders: children(&mut tx, folder, &q.dirs).await?,
            root,
            states: sqlx::query_as("SELECT state,count(*) FROM torrents GROUP BY state")
                .fetch_all(&mut *tx)
                .await?,
            total_files: sqlx::query_scalar("SELECT count(*) FROM managed_files")
                .fetch_one(&mut *tx)
                .await?,
            ..Default::default()
        };
        let hits = match q.has {
            FileFilter::Any => page.total_files,
            FileFilter::Paused => paused,
            FileFilter::Copies => copies,
            FileFilter::Shared => shared,
            FileFilter::Unmatched => unmatched,
        };
        let scope = results::Scope::read(&mut tx, q, hits).await?;
        let mut selected = None;
        match q.view {
            BrowseView::Torrents => {
                page.torrents = scope.torrents(&mut tx).await?;
                page.active = if q.torrent.is_empty() {
                    page.torrents.rows.first().cloned()
                } else if let Some(t) = page
                    .torrents
                    .rows
                    .iter()
                    .find(|t| t.info_hash.eq_ignore_ascii_case(&q.torrent))
                {
                    Some(t.clone())
                } else {
                    results::source(&mut tx, &q.torrent).await?
                };
                if let Some(active) = &page.active {
                    let (members, tree, pieces) =
                        contents::members(&mut tx, q, active, &scope).await?;
                    page.members = members;
                    page.tree = tree;
                    page.pieces = Some(pieces);
                    if q.info {
                        page.availability = Some(contents::availability(&mut tx, active).await?);
                    }
                    selected = page.members.rows.iter().find_map(|m| m.content_file());
                }
            }
            BrowseView::Files => {
                page.files = scope.files(&mut tx).await?;
                selected = page.files.rows.first();
            }
        }
        let digest = if q.file.is_empty() {
            selected.map(|f| f.sha256.as_str())
        } else {
            Some(q.file.as_str())
        };
        if let Some(sha) = digest
            && !(q.info && q.view == BrowseView::Torrents)
        {
            page.inspector = contents::inspect(&mut tx, q, sha).await?;
        }
        tx.commit().await?;
        Ok(page)
    }
}

fn title_key(key: &str) -> Result<(&str, Vec<u8>)> {
    let (hash, name) = key
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("Invalid title cursor"))?;
    ensure!(hash.len() == 40, "Invalid title hash");
    Ok((name, hex::decode(hash)?))
}

#[derive(Clone, Copy)]
struct Cursor<'a>(&'a str);

impl<'a> Cursor<'a> {
    fn key(self) -> Option<&'a str> {
        self.0.get(1..)
    }
    fn reverse(self) -> bool {
        self.0.starts_with('<')
    }
    fn comparison(self) -> &'static str {
        if self.reverse() { " < " } else { " > " }
    }
    fn order(self) -> &'static str {
        if self.reverse() { " DESC" } else { " ASC" }
    }
    fn seek_id(self, sql: &mut QueryBuilder<'_, Sqlite>, field: &str) -> Result<()> {
        if let Some(k) = self.key() {
            sql.push(" AND ")
                .push(field)
                .push(self.comparison())
                .push_bind(k.parse::<i64>()?);
        }
        Ok(())
    }
    fn window<T>(self, mut rows: Vec<(String, T)>, limit: usize) -> BrowseWindow<T> {
        let extra = rows.len() > limit;
        rows.truncate(limit);
        if self.reverse() {
            rows.reverse();
        }
        let (prev, next) = if self.reverse() {
            (extra, true)
        } else {
            (self.key().is_some(), extra)
        };
        BrowseWindow {
            previous: rows.first().filter(|_| prev).map(|(k, _)| format!("<{k}")),
            next: rows.last().filter(|_| next).map(|(k, _)| format!(">{k}")),
            rows: rows.into_iter().map(|(_, item)| item).collect(),
        }
    }
}

fn path_range(sql: &mut QueryBuilder<'_, Sqlite>, column: &'static str, prefix: &str) {
    sql.push(column)
        .push(" >= ")
        .push_bind(prefix.to_owned())
        .push(" AND ")
        .push(column)
        .push(" < CAST(")
        .push_bind(prefix.to_owned())
        .push(" || X'FF' AS TEXT)");
}

// Paths with the same prefix are contiguous in the BINARY path index. Two
// endpoint seeks suffice, even for a library with millions of locations.
async fn common_root(db: &mut SqliteConnection) -> Result<Option<String>> {
    let (first, last): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT (SELECT min(path) FROM file_locations WHERE path >= '/' AND path < '0'),
                (SELECT max(path) FROM file_locations WHERE path >= '/' AND path < '0')",
    )
    .fetch_one(db)
    .await?;
    let Some((first, last)) = first.zip(last) else {
        return Ok(None);
    };
    let root: String = first
        .split_inclusive('/')
        .zip(last.split_inclusive('/'))
        .take_while(|(a, b)| a == b && a.ends_with('/'))
        .map(|(part, _)| part)
        .collect();
    Ok((root.len() > 1).then_some(root))
}

// Seek to the next immediate child. '/' + 1 is '0' in SQLite BINARY order,
// so even a branch with millions of descendants takes a single seek to skip.
async fn children(
    db: &mut SqliteConnection,
    folder: &str,
    token: &str,
) -> Result<BrowseWindow<btdefrag_web_types::BrowseFolder>> {
    // A scan can change the shared root while a bookmark is open. Restart
    // paging if the old bound no longer names an immediate child.
    let cursor = match Cursor(token).key() {
        Some(path)
            if path
                .strip_prefix(folder)
                .and_then(|s| s.strip_suffix('/'))
                .is_none_or(|name| name.contains('/')) =>
        {
            Cursor("")
        }
        _ => Cursor(token),
    };
    let mut rows = Vec::new();
    let mut bound = cursor.key().map(str::to_owned);
    while rows.len() <= PAGE {
        // Bind exactly one lower and upper bound. Multiple >= terms let
        // SQLite seek from the parent on every iteration, rescanning siblings.
        let mut low = folder.to_owned();
        let mut high = format!("{}0", folder.strip_suffix('/').expect("validated folder"));
        if let Some(path) = bound {
            if cursor.reverse() {
                high = path;
            } else if let Some(stem) = path.strip_suffix('/') {
                low = format!("{stem}0");
            }
        }
        let mut sql = QueryBuilder::new("SELECT l.path FROM file_locations l WHERE l.path >= ");
        sql.push_bind(low).push(" AND l.path < ").push_bind(high);
        sql.push(" AND instr(substr(l.path,")
            .push_bind(folder.chars().count() as i64 + 1)
            .push("),'/')>0 ORDER BY l.path")
            .push(cursor.order())
            .push(" LIMIT 1");
        let Some(path) = sql
            .build_query_scalar::<String>()
            .fetch_optional(&mut *db)
            .await?
        else {
            break;
        };
        let child = path[folder.len()..]
            .split_once('/')
            .ok_or_else(|| anyhow::anyhow!("Invalid folder path"))?
            .0;
        let directory = format!("{folder}{child}/");
        bound = Some(directory.clone());
        // Do not expand a large branch just to decorate its label. The
        // extra row bounds each probe even for a single file in many torrents.
        let mut counts=QueryBuilder::new("SELECT count(*),count(DISTINCT info_hash),count(DISTINCT file_id)
            FROM (SELECT x.info_hash,l.file_id FROM file_locations l LEFT JOIN torrent_memberships x ON ");
        counts.push(results::LOCATION_MEMBERSHIP).push(" WHERE ");
        path_range(&mut counts, "l.path", &directory);
        counts.push(" LIMIT 257)");
        let (n, torrents, files) = counts
            .build_query_as::<(i64, i64, i64)>()
            .fetch_one(&mut *db)
            .await?;
        rows.push((
            directory.clone(),
            btdefrag_web_types::BrowseFolder {
                path: directory,
                torrents: (n <= 256).then_some(torrents),
                files: (n <= 256).then_some(files),
            },
        ));
    }
    Ok(cursor.window(rows, PAGE))
}
