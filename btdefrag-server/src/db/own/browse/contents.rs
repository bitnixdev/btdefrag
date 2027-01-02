use anyhow::Result;
use btdefrag_web_types::{
    BrowseAvailability, BrowseDownload, BrowseEntryKind, BrowseInspector, BrowseMember,
    BrowsePieces, BrowseQuery, BrowseTorrent, BrowseTree, BrowseWindow, FileTorrentRef,
    LocationSnapshot, LocationState, MemberFilter, SourceLink,
};
use sqlx::{QueryBuilder, Row, Sqlite, SqliteConnection, types::Json};

use super::{Cursor, DETAIL, PAGE, results, tree};
use crate::bep::bep_0052::metainfo::TorrentVersion;

/// Look up the active set once per torrent. An entry can supply several
/// downloads, and a managed file may occur at several original indices.
pub(super) const TRANSFERS: &str = "SELECT ds.file_index FROM download_sources ds
    JOIN downloads d ON d.id=ds.download_id
    WHERE d.state IN ('pending','downloading') AND ds.info_hash=";

pub(super) async fn availability(
    db: &mut SqliteConnection,
    active: &BrowseTorrent,
) -> Result<BrowseAvailability> {
    let (linked, downloading, available) = sqlx::query_as::<_, (i64, i64, i64)>(&format!(
        "WITH transfers AS ({TRANSFERS}?1),
            linked AS (SELECT file_index FROM torrent_memberships WHERE info_hash=?1)
         SELECT count(*) FILTER (WHERE file_index IN linked),
                count(*) FILTER (WHERE file_index IN transfers),
                count(*) FILTER (WHERE (size>0 OR is_symlink=0) AND file_index NOT IN linked AND file_index NOT IN transfers)
         FROM torrent_files WHERE info_hash=?1 AND is_padding=0"
    ))
    .bind(hex::decode(&active.info_hash)?)
    .fetch_one(&mut *db)
    .await?;
    Ok(BrowseAvailability {
        linked,
        downloading,
        available,
    })
}

// Source links target a digest outside the current results. An explicit
// folder or cursor already identifies the intended member window.
async fn source_slot(
    db: &mut SqliteConnection,
    q: &BrowseQuery,
    hash: &[u8],
) -> Result<Option<(i32, String)>> {
    if q.file.is_empty()
        || q.subset != MemberFilter::All
        || !q.within.is_empty()
        || !q.members.is_empty()
        || q.prefix.as_deref().is_some_and(|p| !p.is_empty())
    {
        return Ok(None);
    }
    Ok(sqlx::query_as(
        "SELECT tm.file_index, f.path FROM managed_files m
         JOIN torrent_memberships tm ON tm.file_id=m.id
         JOIN torrent_files f ON f.info_hash=tm.info_hash AND f.file_index=tm.file_index
         WHERE m.size>0 AND m.content_sha256=? AND tm.info_hash=?
         ORDER BY tm.file_index LIMIT 1",
    )
    .bind(hex::decode(&q.file)?)
    .bind(hash)
    .fetch_optional(db)
    .await?)
}

fn details(hash: &[u8]) -> QueryBuilder<'static, Sqlite> {
    let mut sql=QueryBuilder::<Sqlite>::new(format!("SELECT f.file_index,f.path,f.size,f.disk_path,f.is_symlink,
        (SELECT json_object('id', d.id, 'state', d.state, 'target_path', d.target_path, 'target_size', d.target_size,
              'bytes_downloaded', d.bytes_downloaded, 'bytes_verified', d.bytes_verified)
         FROM download_sources ds JOIN downloads d ON d.id=ds.download_id
         WHERE ds.info_hash=f.info_hash AND ds.file_index=f.file_index
           AND d.state IN ('pending','downloading') ORDER BY d.id DESC LIMIT 1) AS download,
        {},(SELECT l.path FROM file_locations l WHERE f.size>0 AND l.file_id=m.id ORDER BY l.id LIMIT 1) as location,
        (SELECT json_group_array(json_array(lower(hex(other.info_hash)),other.name))
         FROM (SELECT DISTINCT x.info_hash,u.name FROM torrent_memberships x JOIN torrents u ON u.info_hash=x.info_hash
               WHERE f.size>0 AND x.file_id=m.id AND x.info_hash<>f.info_hash ORDER BY x.info_hash LIMIT 2) other) AS links
        FROM torrent_files f JOIN torrents t ON t.info_hash=f.info_hash
        LEFT JOIN torrent_memberships tm ON tm.info_hash=f.info_hash AND tm.file_index=f.file_index
        LEFT JOIN managed_files m ON m.id=tm.file_id
        WHERE f.is_padding=0 AND f.info_hash=",results::FACTS));
    sql.push_bind(hash.to_owned());
    sql
}

pub(super) async fn members(
    db: &mut SqliteConnection,
    q: &BrowseQuery,
    active: &BrowseTorrent,
    scope: &results::Scope<'_>,
) -> Result<(BrowseWindow<BrowseMember>, Option<BrowseTree>, BrowsePieces)> {
    let hash = hex::decode(&active.info_hash)?;
    let (length, meta, have, total) = sqlx::query_as::<_, (i64, i32, i64, i64)>(
        "SELECT t.piece_length, t.meta_version, coalesce(sum(p.have=1),0), count(p.piece_index)
         FROM torrents t LEFT JOIN torrent_pieces p ON p.info_hash=t.info_hash
         WHERE t.info_hash=? GROUP BY t.info_hash",
    )
    .bind(&hash)
    .fetch_one(&mut *db)
    .await?;
    let version = TorrentVersion::from_db_int(meta);
    let progress = BrowsePieces {
        have: have as u64,
        staged: 0,
        total: total as u64,
    };
    let source = source_slot(db, q, &hash).await?;
    let prefix = q.prefix.as_deref().map(|prefix| {
        source.as_ref().map_or(prefix, |(_, path)| {
            path.rfind('/').map_or("", |i| &path[..=i])
        })
    });
    let anchor = source
        .as_ref()
        .filter(|(i, _)| prefix.is_none() && *i >= PAGE as i32)
        .map(|(i, _)| format!(">{}", i - 1));
    let mut cursor = Cursor(anchor.as_deref().unwrap_or(&q.members));
    let mut sql = if let Some(prefix) = prefix {
        tree::level(prefix, &hash)
    } else {
        let mut sql = details(&hash);
        cursor.seek_id(&mut sql, "f.file_index")?;
        sql
    };
    if !q.within.is_empty() {
        sql.push(" AND (instr(lower(f.path),lower(")
            .push_bind(q.within.clone())
            .push("))>0 OR (m.id IS NOT NULL AND (instr(hex(m.content_sha256),upper(")
            .push_bind(q.within.clone())
            .push("))>0 OR EXISTS(SELECT 1 FROM file_locations l WHERE l.file_id=m.id AND (f.size>0 OR l.path=f.disk_path) AND instr(lower(l.path),lower(")
            .push_bind(q.within.clone())
            .push("))>0))))");
    }
    match q.subset {
        MemberFilter::Matched => scope.member(&mut sql),
        MemberFilter::All => {}
        MemberFilter::Shared => {
            sql.push(" AND f.size>0 AND EXISTS(SELECT 1 FROM torrent_memberships x WHERE x.file_id=m.id AND x.info_hash<>f.info_hash)");
        }
        MemberFilter::Unbound => {
            sql.push(" AND m.id IS NULL");
        }
        MemberFilter::Linked => {
            sql.push(" AND m.id IS NOT NULL");
        }
        MemberFilter::Available | MemberFilter::Downloading => {
            sql.push(if q.subset == MemberFilter::Available {
                " AND m.id IS NULL AND (f.size>0 OR f.is_symlink=0) AND f.file_index NOT IN ("
            } else {
                " AND f.file_index IN ("
            })
            .push(TRANSFERS)
            .push_bind(hash.clone())
            .push(")");
        }
        MemberFilter::HasPieces | MemberFilter::Gaps => {
            let verified = q.subset == MemberFilter::HasPieces;
            let matching = if verified { have } else { total - have };
            if matching == 0 || length <= 0 {
                sql.push(" AND 0");
            } else {
                overlapping_pieces(
                    &mut sql,
                    &hash,
                    length,
                    version,
                    if prefix.is_some() { Cursor("") } else { cursor },
                    verified,
                    prefix.is_none() && q.within.is_empty(),
                )?;
            }
        }
    }
    let mut tree = None;
    let mut window = None;
    if let Some(prefix) = prefix {
        let (mut level, mut entries) = tree::window(db, sql, prefix, cursor).await?;
        // Folder rows take page slots. A high original index can still be the
        // first child, and even index zero can fall beyond the first page.
        if let Some((index, _)) = source
            && entries.next.is_some()
            && !entries.rows.contains(&index)
        {
            (level, entries) = tree::window(
                db,
                tree::level(prefix, &hash),
                prefix,
                Cursor(&format!(">{}", index - 1)),
            )
            .await?;
        }
        tree = Some(level);
        window = Some((entries.previous, entries.next));
        // The tree window has already applied the cursor in either direction.
        // Hydrate its original slots in increasing layout order.
        cursor = Cursor("");
        sql = details(&hash);
        sql.push(" AND f.file_index IN (SELECT value FROM json_each(")
            .push_bind(Json(entries.rows))
            .push("))");
    }
    sql.push(" ORDER BY f.file_index")
        .push(cursor.order())
        .push(" LIMIT ")
        .push_bind((PAGE + 1) as i64);
    let mut rows = Vec::new();
    let mut pieces = Coverage::default();
    let mut data = sql.build().fetch_all(&mut *db).await?;
    // In both directions, process contiguous slots in increasing index order.
    if cursor.reverse() {
        data.reverse();
    }
    for row in data {
        let index = row.try_get("file_index")?;
        let size = row.try_get("size")?;
        let (have_pieces, total_pieces) = pieces
            .count(db, &hash, index, size, length, version)
            .await?;
        let Json(links) = row.try_get::<Json<Vec<(String, String)>>, _>("links")?;
        rows.push((
            index.to_string(),
            BrowseMember {
                index,
                path: row.try_get("path")?,
                size,
                kind: match (size, row.try_get::<Option<bool>, _>("is_symlink")?) {
                    (0, Some(true)) => BrowseEntryKind::Symlink,
                    (0, None) => BrowseEntryKind::Unknown,
                    _ => BrowseEntryKind::File,
                },
                disk_path: row.try_get("disk_path")?,
                download: row
                    .try_get::<Option<Json<BrowseDownload>>, _>("download")?
                    .map(|Json(d)| d),
                file: row
                    .try_get::<Option<i64>, _>("id")?
                    .map(|_| results::file(&row))
                    .transpose()?,
                have_pieces,
                total_pieces,
                also_in: links
                    .into_iter()
                    .map(|(info_hash, name)| SourceLink { info_hash, name })
                    .collect(),
            },
        ));
    }
    if cursor.reverse() {
        rows.reverse();
    }
    let members = if let Some((previous, next)) = window {
        BrowseWindow {
            rows: rows.into_iter().map(|(_, m)| m).collect(),
            previous,
            next,
        }
    } else {
        cursor.window(rows, PAGE)
    };
    Ok((members, tree, progress))
}

// Work only on the selected manifest. Calculate offsets before applying the
// cursor or hiding padding so a piece crossing two slots flags both of them.
fn overlapping_pieces(
    sql: &mut QueryBuilder<'_, Sqlite>,
    hash: &[u8],
    length: i64,
    version: TorrentVersion,
    cursor: Cursor<'_>,
    verified: bool,
    limit_spans: bool,
) -> Result<()> {
    sql.push(
        " AND f.file_index IN (
        WITH spans AS (
            SELECT file_index, is_padding, size, coalesce(sum(",
    );
    if version.implicit_alignment(length).is_some() {
        sql.push("(1+(size-1)/")
            .push_bind(length)
            .push(")*")
            .push_bind(length);
    } else {
        sql.push("size");
    }
    sql.push(
        ") OVER (ORDER BY file_index ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0) AS start
            FROM torrent_files WHERE size>0 AND info_hash=",
    )
    .push_bind(hash.to_owned())
    .push(") SELECT file_index FROM spans WHERE is_padding=0");
    cursor.seek_id(sql, "file_index")?;
    sql.push(" AND EXISTS(SELECT 1 FROM torrent_pieces p WHERE p.info_hash=")
        .push_bind(hash.to_owned())
        .push(" AND p.have=")
        .push_bind(verified)
        .push(" AND p.piece_index BETWEEN start/")
        .push_bind(length)
        .push(" AND (start+size-1)/")
        .push_bind(length)
        .push(")");
    // A local search can be much sparser than piece coverage. In that case
    // limit only after applying the outer path/hash predicate.
    if limit_spans {
        sql.push(" ORDER BY file_index")
            .push(cursor.order())
            .push(" LIMIT ")
            .push_bind((PAGE + 1) as i64);
    }
    sql.push(")");
    Ok(())
}

pub(super) async fn inspect(
    db: &mut SqliteConnection,
    q: &BrowseQuery,
    digest: &str,
) -> Result<Option<BrowseInspector>> {
    let Some(row)=sqlx::query(&format!("SELECT {},(SELECT l.path FROM file_locations l WHERE l.file_id=m.id ORDER BY l.id LIMIT 1) AS location
        FROM managed_files m WHERE m.content_sha256=?",results::FACTS))
        .bind(hex::decode(digest)?).fetch_optional(&mut *db).await? else {return Ok(None);};
    let file = results::file(&row)?;
    if file.size == 0 && q.view == btdefrag_web_types::BrowseView::Torrents {
        return Ok(None);
    }
    let paths = paths(db, file.id, Cursor(&q.paths)).await?;
    let sources = if file.size == 0 {
        BrowseWindow::default()
    } else {
        sources(db, file.id, Cursor(&q.sources)).await?
    };
    Ok(Some(BrowseInspector {
        file,
        paths,
        sources,
    }))
}

async fn paths(
    db: &mut SqliteConnection,
    id: i64,
    cursor: Cursor<'_>,
) -> Result<BrowseWindow<LocationSnapshot>> {
    let mut sql = QueryBuilder::<Sqlite>::new("SELECT id,path FROM file_locations WHERE file_id=");
    sql.push_bind(id);
    cursor.seek_id(&mut sql, "id")?;
    sql.push(" ORDER BY id")
        .push(cursor.order())
        .push(" LIMIT ")
        .push_bind((DETAIL + 1) as i64);
    // Actual path metadata is filled in by HTTP after closing the transaction.
    let rows = sql
        .build_query_as::<(i64, String)>()
        .fetch_all(db)
        .await?
        .into_iter()
        .map(|(id, path)| {
            (
                id.to_string(),
                LocationSnapshot {
                    path,
                    state: LocationState::Unavailable,
                },
            )
        })
        .collect();
    Ok(cursor.window(rows, DETAIL))
}

async fn sources(
    db: &mut SqliteConnection,
    id: i64,
    cursor: Cursor<'_>,
) -> Result<BrowseWindow<FileTorrentRef>> {
    let mut sql=QueryBuilder::<Sqlite>::new("SELECT tm.id,tm.info_hash,tm.file_index,
        tm.path_in_torrent,COALESCE(tf.size,0) AS size,t.name,t.state,t.meta_version,t.peer_count,t.uploaded,t.piece_length
        FROM torrent_memberships tm
        JOIN torrents t ON t.info_hash=tm.info_hash
        LEFT JOIN torrent_files tf ON tf.info_hash=tm.info_hash AND tf.file_index=tm.file_index
        WHERE tm.file_id=");
    sql.push_bind(id);
    cursor.seek_id(&mut sql, "tm.id")?;
    sql.push(" ORDER BY tm.id")
        .push(cursor.order())
        .push(" LIMIT ")
        .push_bind((DETAIL + 1) as i64);
    let mut rows = Vec::new();
    let mut pieces = Coverage::default();
    for row in sql.build().fetch_all(&mut *db).await? {
        let hash = row.try_get::<Vec<u8>, _>("info_hash")?;
        let file_index = row.try_get("file_index")?;
        let torrent_file_size = row.try_get("size")?;
        let version = TorrentVersion::from_db_int(row.try_get("meta_version")?);
        let (have_pieces, total_pieces) = pieces
            .count(
                db,
                &hash,
                file_index,
                torrent_file_size,
                row.try_get("piece_length")?,
                version,
            )
            .await?;
        rows.push((
            row.try_get::<i64, _>("id")?.to_string(),
            FileTorrentRef {
                info_hash: hex::encode(hash),
                name: row.try_get("name")?,
                state: row.try_get("state")?,
                peer_count: row.try_get("peer_count")?,
                uploaded: row.try_get("uploaded")?,
                file_index,
                path_in_torrent: row.try_get("path_in_torrent")?,
                torrent_file_size,
                meta_version: version.as_str().into(),
                have_pieces,
                total_pieces,
            },
        ));
    }
    Ok(cursor.window(rows, DETAIL))
}

/// Reuse the previous slot's end. Across skipped entries, aggregate the gap
/// inside SQLite instead of bringing a complete manifest into memory.
#[derive(Default)]
struct Coverage {
    previous: Option<(Vec<u8>, i32, i64)>,
}

impl Coverage {
    async fn count(
        &mut self,
        db: &mut SqliteConnection,
        hash: &[u8],
        index: i32,
        size: i64,
        length: i64,
        version: TorrentVersion,
    ) -> Result<(u64, u64)> {
        if length <= 0 || size <= 0 {
            return Ok((0, 0));
        }
        let (start, mut offset) = self
            .previous
            .as_ref()
            .filter(|(h, i, _)| h == hash && *i < index)
            .map_or((0, 0), |(_, i, end)| (i + 1, *end));
        let alignment = version.implicit_alignment(length);
        if start < index {
            // Pure v2 rounds every non-empty file up separately. The other
            // layouts already include explicit padding entries in this sum.
            let span = if alignment.is_some() {
                sqlx::query_scalar::<_, i64>(
                    "SELECT coalesce(sum(1+(size-1)/?4),0) FROM torrent_files
                    WHERE info_hash=?1 AND file_index>=?2 AND file_index<?3 AND size>0",
                )
                .bind(hash)
                .bind(start)
                .bind(index)
                .bind(length)
                .fetch_one(&mut *db)
                .await?
                .saturating_mul(length)
            } else {
                sqlx::query_scalar(
                    "SELECT coalesce(sum(size),0) FROM torrent_files
                    WHERE info_hash=?1 AND file_index>=?2 AND file_index<?3",
                )
                .bind(hash)
                .bind(start)
                .bind(index)
                .fetch_one(&mut *db)
                .await?
            };
            offset = offset.saturating_add(span);
        }
        let end = offset.saturating_add(size);
        self.previous = Some((
            hash.to_vec(),
            index,
            alignment.map_or(end, |a| a.aligned_end(end)),
        ));
        let (have,total)=sqlx::query_as::<_,(i64,i64)>(
            "SELECT coalesce(sum(have=1),0),count(*) FROM torrent_pieces WHERE info_hash=? AND piece_index BETWEEN ? AND ?")
            .bind(hash).bind(offset/length).bind((end-1)/length).fetch_one(db).await?;
        Ok((have as u64, total as u64))
    }
}
