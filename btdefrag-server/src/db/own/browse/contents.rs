use anyhow::Result;
use btdefrag_web_types::{
    BrowseInspector, BrowseMember, BrowseQuery, BrowseTorrent, BrowseWindow, FileTorrentRef,
    LocationSnapshot, LocationState, MemberFilter, SourceLink,
};
use sqlx::{QueryBuilder, Row, Sqlite, SqliteConnection, types::Json};

use super::{Cursor, DETAIL, PAGE, results};
use crate::bep::bep_0052::metainfo::TorrentVersion;

pub(super) async fn members(
    db: &mut SqliteConnection,
    q: &BrowseQuery,
    active: &BrowseTorrent,
    scope: &results::Scope<'_>,
) -> Result<BrowseWindow<BrowseMember>> {
    let hash = hex::decode(&active.info_hash)?;
    let anchor;
    let mut cursor = Cursor(&q.members);
    // Following an inline source link may land far inside a large manifest.
    if q.members.is_empty() && q.subset==MemberFilter::All && !q.file.is_empty()
        && let Some(index)=sqlx::query_scalar::<_,i32>(
            "SELECT tm.file_index FROM managed_files m JOIN torrent_memberships tm ON tm.file_id=m.id
             WHERE m.content_sha256=? AND tm.info_hash=? ORDER BY tm.file_index LIMIT 1")
             .bind(hex::decode(&q.file)?).bind(&hash).fetch_optional(&mut *db).await?
        && index >= PAGE as i32 {
        anchor=format!(">{}",index-1);
        cursor=Cursor(&anchor);
    }
    let mut sql=QueryBuilder::<Sqlite>::new(format!("SELECT f.file_index,f.path,f.size,f.disk_path,
        t.piece_length,t.meta_version,{},(SELECT l.path FROM file_locations l WHERE l.file_id=m.id ORDER BY l.id LIMIT 1) as location,
        (SELECT json_group_array(json_array(lower(hex(other.info_hash)),other.name))
         FROM (SELECT DISTINCT x.info_hash,u.name FROM torrent_memberships x JOIN torrents u ON u.info_hash=x.info_hash
               WHERE x.file_id=m.id AND x.info_hash<>f.info_hash ORDER BY x.info_hash LIMIT 2) other) AS links
        FROM torrent_files f JOIN torrents t ON t.info_hash=f.info_hash
        LEFT JOIN torrent_memberships tm ON tm.info_hash=f.info_hash AND tm.file_index=f.file_index
        LEFT JOIN managed_files m ON m.id=tm.file_id
        WHERE f.is_padding=0 AND f.info_hash=",results::FACTS));
    sql.push_bind(hash.clone());
    cursor.seek_id(&mut sql, "f.file_index")?;
    match q.subset {
        MemberFilter::Matched => scope.member(&mut sql),
        MemberFilter::All => {}
        MemberFilter::Shared => {
            sql.push(" AND EXISTS(SELECT 1 FROM torrent_memberships x WHERE x.file_id=m.id AND x.info_hash<>f.info_hash)");
        }
        MemberFilter::Unbound => {
            sql.push(" AND m.id IS NULL");
        }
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
            .count(
                db,
                &hash,
                index,
                size,
                row.try_get("piece_length")?,
                TorrentVersion::from_db_int(row.try_get("meta_version")?),
            )
            .await?;
        let Json(links) = row.try_get::<Json<Vec<(String, String)>>, _>("links")?;
        rows.push((
            index.to_string(),
            BrowseMember {
                index,
                path: row.try_get("path")?,
                size,
                disk_path: row.try_get("disk_path")?,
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
    Ok(cursor.window(rows, PAGE))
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
    let paths = paths(db, file.id, Cursor(&q.paths)).await?;
    let sources = sources(db, file.id, Cursor(&q.sources)).await?;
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
