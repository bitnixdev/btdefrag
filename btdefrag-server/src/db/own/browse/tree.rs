//! One page of immediate children. Only direct files in the window need
//! source links, transfer details or piece ranges.
use super::{Cursor, OwnDb, PAGE, contents::TRANSFERS, path_range};
use anyhow::Result;
use btdefrag_web_types::{BrowseTree, BrowseWindow, DownloadFilesRequest, TorrentFolder};
use sqlx::{QueryBuilder, Row, Sqlite, SqliteConnection};
use std::collections::{BTreeMap, BTreeSet};

impl OwnDb {
    /// Expand checked folders only at submission. The write transaction still
    /// rechecks every resolved index before admitting the batch.
    pub(crate) async fn download_prefixes(
        &self,
        hash: &[u8; 20],
        selection: &DownloadFilesRequest,
    ) -> Result<Vec<(i32, String)>> {
        let mut rules = BTreeMap::new();
        let mut roots: Vec<&str> = Vec::new();
        for prefix in selection
            .prefixes
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
        {
            // In binary order descendants are contiguous, so each subtree
            // needs one range seek even if several nested folders are checked.
            if roots.last().is_none_or(|&root| !prefix.starts_with(root)) {
                roots.push(prefix);
            }
            rules.insert(prefix, true);
        }
        for prefix in &selection.excluded_prefixes {
            rules.insert(prefix.as_str(), false);
        }
        let mut files = sqlx::query_as::<_, (i32, String)>(&format!(
            "WITH transfers AS ({TRANSFERS}?1)
             SELECT f.file_index, f.path FROM json_each(?2) root CROSS JOIN torrent_files f
             WHERE f.info_hash=?1 AND f.is_padding=0 AND (f.size>0 OR f.is_symlink=0)
               AND f.path >= root.value AND f.path < CAST(root.value || X'FF' AS TEXT)
               AND f.file_index NOT IN transfers
               AND NOT EXISTS (SELECT 1 FROM torrent_memberships tm
                               WHERE tm.info_hash=f.info_hash AND tm.file_index=f.file_index)"
        ))
        .bind(hash.as_slice())
        .bind(sqlx::types::Json(roots))
        .fetch_all(&self.pool)
        .await?;
        let excluded: BTreeSet<_> = selection.excluded_indices.iter().copied().collect();
        files.retain(|(index, path)| {
            !excluded.contains(index)
                && path
                    .rmatch_indices('/')
                    .find_map(|(i, _)| rules.get(&path[..=i]))
                    .copied()
                    .unwrap_or(false)
        });
        Ok(files)
    }
}

pub(super) fn level(prefix: &str, hash: &[u8]) -> QueryBuilder<'static, Sqlite> {
    // SQLite substr/instr use character positions, including for non-ASCII paths.
    let n = prefix.chars().count() as i64;
    let mut sql = QueryBuilder::new("WITH transfers AS (");
    sql.push(TRANSFERS)
        .push_bind(hash.to_owned())
        .push("), entries AS NOT MATERIALIZED (SELECT f.path, f.file_index, f.size,
               (f.size>0 OR f.is_symlink=0) AND tm.file_id IS NULL
                  AND f.file_index NOT IN transfers AS available,
               substr(f.path,1,")
        .push_bind(n)
        .push("+nullif(instr(substr(f.path,")
        .push_bind(n + 1)
        .push("),'/'),0)) AS folder
           FROM torrent_files f JOIN torrents t ON t.info_hash=f.info_hash
           LEFT JOIN torrent_memberships tm ON tm.info_hash=f.info_hash AND tm.file_index=f.file_index
           LEFT JOIN managed_files m ON m.id=tm.file_id
           WHERE f.is_padding=0 AND f.info_hash=")
        .push_bind(hash.to_owned());
    sql
}

enum Child {
    Folder(TorrentFolder),
    File(i32),
}

pub(super) async fn window(
    db: &mut SqliteConnection,
    mut sql: QueryBuilder<'_, Sqlite>,
    prefix: &str,
    cursor: Cursor<'_>,
) -> Result<(BrowseTree, BrowseWindow<i32>)> {
    // Seek by literal path, then aggregate only the visible directories.
    // Every descendant is contiguous in BINARY order. The immediate folder
    // after "dir/" starts at or above "dir0", including on deep pages.
    let folder = cursor.key().filter(|key| key.ends_with('/'));
    let leaf = cursor.key().filter(|key| !key.ends_with('/'));
    let reverse = cursor.reverse();
    let limit = (PAGE + 1) as i64;
    sql.push("), dirs AS (SELECT DISTINCT folder FROM entries WHERE folder IS NOT NULL");
    if leaf.is_some() && !reverse {
        sql.push(" AND 0");
    } else {
        let lower = if reverse { None } else { folder };
        let upper = if reverse { folder } else { None };
        if let Some(stem) = lower.and_then(|key| key.strip_suffix('/')) {
            sql.push(" AND path >= ").push_bind(format!("{stem}0"));
        } else if !prefix.is_empty() {
            sql.push(" AND path >= ").push_bind(prefix.to_owned());
        }
        if let Some(key) = upper {
            sql.push(" AND path < ").push_bind(key.to_owned());
        } else if let Some(stem) = prefix.strip_suffix('/') {
            sql.push(" AND path < ").push_bind(format!("{stem}0"));
        }
    }
    sql.push(" ORDER BY path")
        .push(cursor.order())
        .push(" LIMIT ")
        .push_bind(limit);
    if reverse {
        sql.push(" - (SELECT count(*) FROM leaves)");
    }

    // Files retain their original indices, including duplicate names. Share
    // one page budget with folders, consuming it in the direction of travel.
    sql.push("), leaves AS (SELECT file_index FROM entries WHERE folder IS NULL");
    if folder.is_some() && reverse {
        sql.push(" AND 0");
    } else {
        if !prefix.is_empty() {
            sql.push(" AND ");
            path_range(&mut sql, "path", prefix);
        }
        if leaf.is_some() {
            cursor.seek_id(&mut sql, "file_index")?;
        }
    }
    sql.push(" ORDER BY file_index")
        .push(cursor.order())
        .push(" LIMIT ")
        .push_bind(limit);
    if !reverse {
        sql.push(" - (SELECT count(*) FROM dirs)");
    }

    sql.push(
        ") SELECT d.folder AS folder, NULL AS leaf, count(*) AS files, sum(size) AS size,
                   count(*) FILTER (WHERE available) AS available,
                   coalesce(sum(size) FILTER (WHERE available),0) AS available_size
              FROM dirs d CROSS JOIN entries e
              WHERE e.path>=d.folder AND e.path<CAST(d.folder || X'FF' AS TEXT)
              GROUP BY d.folder
              UNION ALL SELECT NULL,file_index,0,0,0,0 FROM leaves ORDER BY folder",
    )
    .push(if reverse {
        " DESC NULLS FIRST"
    } else {
        " ASC NULLS LAST"
    })
    .push(", leaf")
    .push(cursor.order());
    let mut children = Vec::new();
    for row in sql.build().fetch_all(db).await? {
        if let Some(prefix) = row.try_get::<Option<String>, _>("folder")? {
            children.push((
                prefix.clone(),
                Child::Folder(TorrentFolder {
                    prefix,
                    files: row.try_get("files")?,
                    size: row.try_get("size")?,
                    available: row.try_get("available")?,
                    available_size: row.try_get("available_size")?,
                }),
            ));
        } else {
            let index: i32 = row.try_get("leaf")?;
            children.push((index.to_string(), Child::File(index)));
        }
    }
    let BrowseWindow {
        rows,
        previous,
        next,
    } = cursor.window(children, PAGE);
    let mut tree = BrowseTree {
        prefix: prefix.to_owned(),
        folders: Vec::new(),
    };
    let mut indices = Vec::new();
    for child in rows {
        match child {
            Child::Folder(folder) => tree.folders.push(folder),
            Child::File(index) => indices.push(index),
        }
    }
    Ok((
        tree,
        BrowseWindow {
            rows: indices,
            previous,
            next,
        },
    ))
}
