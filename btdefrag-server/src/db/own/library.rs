//! Seek by indexed path or content hash. A folder is a range of locations,
//! not a directory read or a materialized list of all of its descendants.
use super::OwnDb;
use anyhow::Result;
use btdefrag_web_types::{LibraryEntry, LibraryPage, LibraryQuery};
use sqlx::{QueryBuilder, Sqlite, SqliteConnection};

const PAGE: usize = 64;

impl OwnDb {
    pub(crate) async fn library_page(&self, query: &LibraryQuery) -> Result<LibraryPage> {
        let mut tx = self.pool.begin().await?;
        let hash = query.hash_prefix();
        let reverse = !query.before.is_empty();
        let mut rows = if let Some(prefix) = hash {
            hash_page(&mut tx, query, prefix).await?
        } else {
            path_page(&mut tx, query).await?
        };
        let extra = rows.len() > PAGE;
        rows.truncate(PAGE);
        if reverse {
            rows.reverse();
        }
        let previous = if (reverse && extra) || !query.after.is_empty() {
            rows.first().map(|r| r.0.clone())
        } else {
            None
        };
        let next = if reverse || extra {
            rows.last().map(|r| r.0.clone())
        } else {
            None
        };
        let entries = entries(&mut tx, rows).await?;
        tx.commit().await?;
        Ok(LibraryPage {
            entries,
            previous,
            next,
            scan: None,
            unfinished_scans: Default::default(),
        })
    }
}

#[cfg(test)]
mod tests;
type Entry = (String, Option<(i64, String)>);

// Only hydrate identities on the visible page. Repeated paths to the same
// content share one aggregate lookup, without expanding any memberships.
async fn entries(db: &mut SqliteConnection, rows: Vec<Entry>) -> Result<Vec<LibraryEntry>> {
    let ids: Vec<_> = rows
        .iter()
        .filter_map(|(_, file)| file.as_ref().map(|(id, _)| *id))
        .collect();
    let mut facts = std::collections::HashMap::new();
    if !ids.is_empty() {
        let mut sql = QueryBuilder::<Sqlite>::new(
            "SELECT id,content_sha256,size,paused,
          (SELECT count(*) FROM file_locations WHERE file_id=m.id),
          (SELECT count(DISTINCT info_hash) FROM torrent_memberships WHERE file_id=m.id)
          FROM managed_files m WHERE id IN (",
        );
        let mut bindings = sql.separated(",");
        for id in ids {
            bindings.push_bind(id);
        }
        sql.push(")");
        for (id, hash, size, paused, locations, swarms) in sql
            .build_query_as::<(i64, Vec<u8>, i64, bool, i64, i64)>()
            .fetch_all(db)
            .await?
        {
            facts.insert(id, (hex::encode(hash), size, paused, locations, swarms));
        }
    }
    rows.into_iter()
        .map(|(key, file)| {
            let Some((id, path)) = file else {
                return Ok(LibraryEntry::Folder { path: key });
            };
            let (sha256, size, paused, locations, swarms) = facts
                .get(&id)
                .ok_or_else(|| anyhow::anyhow!("missing managed file {id}"))?
                .clone();
            Ok(LibraryEntry::File {
                path,
                sha256,
                size,
                paused,
                locations,
                swarms,
            })
        })
        .collect()
}

async fn hash_page(
    db: &mut SqliteConnection,
    query: &LibraryQuery,
    prefix: &str,
) -> Result<Vec<Entry>> {
    if prefix.len() > 64 || !prefix.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Ok(vec![]);
    }
    let mut sql = QueryBuilder::<Sqlite>::new(
        "SELECT id, content_sha256,
        (SELECT path FROM file_locations WHERE file_id=m.id ORDER BY path LIMIT 1)
        FROM managed_files m WHERE content_sha256 BETWEEN ",
    );
    sql.push_bind(hex::decode(format!("{prefix:0<64}"))?)
        .push(" AND ")
        .push_bind(hex::decode(format!("{prefix:f<64}"))?);
    for (op, cursor) in [(" > ", &query.after), (" < ", &query.before)] {
        if !cursor.is_empty() {
            let Ok(bytes) = hex::decode(cursor) else {
                return Ok(vec![]);
            };
            sql.push(" AND content_sha256").push(op).push_bind(bytes);
        }
    }
    sql.push(
        " AND EXISTS (SELECT 1 FROM file_locations WHERE file_id=m.id) ORDER BY content_sha256 ",
    )
    .push(if query.before.is_empty() {
        "ASC"
    } else {
        "DESC"
    })
    .push(" LIMIT ")
    .push_bind((PAGE + 1) as i64);
    let mut result = Vec::new();
    for (id, hash, path) in sql
        .build_query_as::<(i64, Vec<u8>, String)>()
        .fetch_all(&mut *db)
        .await?
    {
        result.push((hex::encode(hash), Some((id, path))));
    }
    Ok(result)
}

async fn path_page(db: &mut SqliteConnection, query: &LibraryQuery) -> Result<Vec<Entry>> {
    let folder = if query.folder.is_empty() {
        "/"
    } else {
        query.folder.as_str()
    };
    // A trailing star seeks within one folder, keeping matching subfolders
    // collapsed. Absolute prefixes instead return individual paths.
    let child_prefix = query.q.strip_suffix('*').filter(|s| !s.contains('/'));
    let browse = query.q.is_empty() || child_prefix.is_some();
    let prefix = if query.q.starts_with('/') {
        query.q.clone()
    } else {
        format!("{folder}{}", child_prefix.unwrap_or_default())
    };
    let mut result = Vec::new();
    let reverse = !query.before.is_empty();
    let mut cursor = if reverse {
        query.before.clone()
    } else {
        query.after.clone()
    };
    while result.len() <= PAGE {
        // SQLite BINARY ordering: the byte after '/' is '0'. Seek straight
        // past a collapsed subtree, including names containing '%' and '_'.
        let mut sql =
            QueryBuilder::<Sqlite>::new("SELECT path,file_id FROM file_locations WHERE path >= ");
        sql.push_bind(&prefix)
            .push(" AND path < CAST(")
            .push_bind(&prefix)
            .push(" || X'FF' AS TEXT)");
        if !cursor.is_empty() {
            if reverse {
                sql.push(" AND path < ").push_bind(&cursor);
            } else if browse && let Some(base) = cursor.strip_suffix('/') {
                sql.push(" AND path >= ").push_bind(format!("{base}0"));
            } else {
                sql.push(" AND path > ").push_bind(&cursor);
            }
        }
        if !browse && !query.q.starts_with('/') {
            sql.push(" AND instr(lower(path),lower(")
                .push_bind(&query.q)
                .push("))>0");
        }
        sql.push(" ORDER BY path ")
            .push(if reverse { "DESC" } else { "ASC" })
            .push(" LIMIT ")
            .push_bind((PAGE + 1 - result.len()) as i64);
        let remaining = PAGE + 1 - result.len();
        let batch = sql
            .build_query_as::<(String, i64)>()
            .fetch_all(&mut *db)
            .await?;
        if batch.is_empty() {
            break;
        }
        let exhausted = batch.len() < remaining;
        let mut skipped = false;
        for (path, id) in batch {
            if browse && let Some((child, _)) = path[folder.len()..].split_once('/') {
                skipped = true;
                cursor = format!("{folder}{child}/");
                result.push((cursor.clone(), None));
                break;
            }
            cursor = path.clone();
            result.push((cursor.clone(), Some((id, path))));
        }
        if exhausted && !skipped {
            break;
        }
    }
    Ok(result)
}
