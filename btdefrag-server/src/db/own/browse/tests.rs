use super::*;
use btdefrag_web_types::MemberFilter;

#[tokio::test]
async fn tree_pages_round_trip_across_folder_and_file_boundaries() -> Result<()> {
    // Exhaust the page transitions: a directory-only page, a mixed page,
    // and a page boundary exactly between folders and files.
    for dirs in [0, 1, PAGE - 1, PAGE, PAGE + 1, PAGE * 2 + 3] {
        let db = OwnDb::connect_in_memory().await?;
        register(&db, 1, "recordings", 1).await?;
        let root = "日本語/%_#/";
        let mut expected = Vec::new();
        let mut paths = Vec::new();
        for n in 0..dirs {
            let folder = format!("{root}Disc {n:03}/");
            paths.push(format!("{folder}live/side A.flac"));
            paths.push(format!("{folder}side B.flac"));
            expected.push(folder);
        }
        paths.reverse();
        // Duplicate names are separate original slots. A similar sibling
        // must never match a literal prefix containing LIKE metacharacters.
        paths.push("日本語/10#/other.flac".into());
        for n in 0..PAGE + 3 {
            expected.push(paths.len().to_string());
            paths.push(format!("{root}track {}.flac", n / 2));
        }
        sqlx::query(
            "INSERT INTO torrent_files(info_hash,file_index,path,size)
            SELECT ?,key,value,8 FROM json_each(?)",
        )
        .bind([1u8; 20].as_slice())
        .bind(sqlx::types::Json(paths))
        .execute(&db.pool)
        .await?;
        let mut q = BrowseQuery {
            prefix: Some(root.into()),
            ..Default::default()
        };
        let mut pages = Vec::new();
        loop {
            OwnDb::validate_browse(&q)?;
            let page = db.browse(&q).await?;
            let tree = page.tree.unwrap();
            assert_eq!(tree.prefix, root);
            let mut keys = Vec::new();
            for folder in tree.folders {
                assert_eq!(
                    (
                        folder.files,
                        folder.size,
                        folder.available,
                        folder.available_size
                    ),
                    (2, 16, 2, 16)
                );
                keys.push(folder.prefix);
            }
            keys.extend(page.members.rows.iter().map(|m| m.index.to_string()));
            assert_eq!(
                keys,
                expected.chunks(PAGE).nth(pages.len()).unwrap(),
                "{dirs} folders"
            );
            pages.push(page.members.previous);
            let Some(next) = page.members.next else { break };
            q.members = next;
        }
        assert_eq!(pages.len(), expected.len().div_ceil(PAGE));
        for (i, token) in pages.into_iter().enumerate().rev() {
            if i == 0 {
                assert!(token.is_none());
                break;
            }
            q.members = token.unwrap();
            OwnDb::validate_browse(&q)?;
            let page = db.browse(&q).await?;
            let keys: Vec<_> = page
                .tree
                .unwrap()
                .folders
                .into_iter()
                .map(|f| f.prefix)
                .chain(page.members.rows.iter().map(|m| m.index.to_string()))
                .collect();
            assert_eq!(
                keys,
                expected.chunks(PAGE).nth(i - 1).unwrap(),
                "{dirs} folders, reverse"
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn source_links_seek_by_the_visible_directory_page_not_the_slot_number() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    register(&db, 1, "recordings", 1).await?;
    let hash = [1u8; 20];
    let mut paths = vec!["A/first".to_owned()];
    paths.extend((0..PAGE).map(|n| format!("A/{n}/song")));
    paths.extend(["B/first".to_owned(), "B/last".to_owned()]);
    sqlx::query(
        "INSERT INTO torrent_files(info_hash,file_index,path,size)
        SELECT ?,key,value,8 FROM json_each(?)",
    )
    .bind(hash.as_slice())
    .bind(sqlx::types::Json(&paths))
    .execute(&db.pool)
    .await?;
    for (tag, index, folder) in [(1, 0, "A/"), (2, PAGE + 2, "B/")] {
        let id = db.upsert_managed_file(&[tag; 32], 8).await?;
        db.insert_torrent_membership(id, &hash, index as i32, &paths[index])
            .await?;
        let page = db
            .browse(&BrowseQuery {
                torrent: hex::encode(hash),
                prefix: Some(String::new()),
                subset: MemberFilter::All,
                file: hex::encode([tag; 32]),
                ..Default::default()
            })
            .await?;
        assert_eq!(page.tree.unwrap().prefix, folder);
        assert!(page.members.rows.iter().any(|m| m.index == index as i32));
        assert_eq!(page.members.previous.is_some(), folder == "A/");
        assert_eq!(page.members.rows.len(), tag as usize);
    }
    Ok(())
}

#[tokio::test]
async fn checked_prefixes_use_original_slots_and_only_available_descendants() -> Result<()> {
    use btdefrag_web_types::DownloadFilesRequest;
    let db = OwnDb::connect_in_memory().await?;
    register(&db, 1, "Live", 1).await?;
    let hash = [1u8; 20];
    let paths = [
        "Music/album/a",
        "Music/album/b",
        "Music/album/extras/c",
        "Music/album/extras/live/d",
        "Music/empty",
        "Music/link",
        "Music/legacy",
        "Music/pad",
        "Music/linked",
        "Music/pending",
        "music/other",
        "Music2/other",
        "Music/%_/a",
        "Music/123/b",
    ];
    for (i, path) in paths.iter().enumerate() {
        sqlx::query(
            "INSERT INTO torrent_files(info_hash,file_index,path,size,is_symlink,is_padding)
             VALUES(?,?,?,?,?,?)",
        )
        .bind(hash.as_slice())
        .bind(i as i32)
        .bind(path)
        .bind(if (4..=6).contains(&i) { 0 } else { 8 })
        .bind((i != 6).then_some(i == 5))
        .bind(i == 7)
        .execute(&db.pool)
        .await?;
    }
    let linked = db.upsert_managed_file(&[3; 32], 8).await?;
    db.upsert_file_location(linked, "/renamed", 1, 1).await?;
    db.insert_torrent_membership(linked, &hash, 8, paths[8])
        .await?;
    sqlx::query(
        "INSERT INTO downloads(id,target_path,target_size,state) VALUES(1,'/other',8,'pending')",
    )
    .execute(&db.pool)
    .await?;
    sqlx::query("INSERT INTO download_sources(download_id,info_hash,file_index,file_offset_in_torrent) VALUES(1,?,9,0)")
        .bind(hash.as_slice()).execute(&db.pool).await?;
    let mut q = BrowseQuery {
        prefix: Some(String::new()),
        ..Default::default()
    };
    let root = db.browse(&q).await?;
    assert!(root.members.rows.is_empty());
    let folders = root.tree.unwrap().folders;
    let music = &folders[0];
    assert_eq!(music.prefix, "Music/");
    assert_eq!(
        (
            music.files,
            music.size,
            music.available,
            music.available_size
        ),
        (11, 64, 7, 48)
    );
    let mut request = DownloadFilesRequest {
        prefixes: vec![
            "Music/album/extras/live/".into(),
            music.prefix.clone(),
            music.prefix.clone(),
        ],
        excluded_prefixes: vec!["Music/album/extras/".into()],
        excluded_indices: vec![1],
        ..Default::default()
    };
    let mut files = db.download_prefixes(&hash, &request).await?;
    files.sort();
    assert_eq!(
        files.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
        [0, 3, 4, 12, 13]
    );
    request.prefixes = vec!["Music/%_/".into()];
    assert_eq!(
        db.download_prefixes(&hash, &request).await?,
        [(12, paths[12].to_owned())]
    );
    q.prefix = Some("Music/".into());
    q.subset = MemberFilter::Available;
    let available = db.browse(&q).await?;
    assert_eq!(available.members.rows.len(), 1);
    assert_eq!(available.members.rows[0].index, 4);
    assert_eq!(available.tree.unwrap().folders.len(), 3);
    q.prefix = Some(String::new());
    q.subset = MemberFilter::All;
    q.file = "03".repeat(32);
    let source = db.browse(&q).await?;
    assert_eq!(source.tree.unwrap().prefix, "Music/");
    assert!(
        source
            .members
            .rows
            .iter()
            .any(|m| m.index == 8 && m.file.is_some())
    );
    Ok(())
}

#[tokio::test]
async fn regular_empty_files_and_symlinks_stay_distinct_across_catalog_upgrades() -> Result<()> {
    use btdefrag_web_types::BrowseEntryKind::{File, Symlink, Unknown};

    let folder = tempfile::tempdir()?;
    let path = folder.path().join("catalog.db");
    let db = OwnDb::connect(&path).await?;
    let meta = crate::torrent::Metainfo::restore(
        b"d5:filesld6:lengthi0e4:pathl1:aeed6:lengthi5e4:pathl1:bee\
        d4:attr1:l4:pathl1:ce12:symlink pathl1:aeee4:name11:Link sample\
        12:piece lengthi16384e6:pieces20:abcdefghijklmnopqrste",
        vec![],
        vec![],
    )?;
    let hash = meta.info_hash;
    db.register_manifest(&meta, &[1; 20], None, None).await?;
    let mut q = BrowseQuery {
        info: true,
        ..Default::default()
    };
    let registered = db.browse(&q).await?;
    let kinds = |page: &BrowsePage| page.members.rows.iter().map(|m| m.kind).collect::<Vec<_>>();
    assert_eq!(kinds(&registered), [File, File, Symlink]);
    assert_eq!(registered.availability.unwrap().available, 2);
    // Simulate an old layout without file attributes. Nonempty rows are
    // already unambiguous, but neither zero-byte slot is safe to offer yet.
    sqlx::query("UPDATE torrent_files SET is_symlink=NULL")
        .execute(&db.pool)
        .await?;
    let pending = db.browse(&q).await?;
    assert_eq!(kinds(&pending), [Unknown, File, Unknown]);
    assert_eq!(pending.availability.unwrap().available, 1);
    assert_eq!(
        db.download_paths(&hash, &[0, 1, 2]).await?,
        [(1, "b".into())]
    );
    db.pool.close().await;
    let upgraded = OwnDb::connect(&path).await?;
    assert_eq!(upgraded.browse(&q).await?, registered);
    // A damaged legacy entry must not stop other catalogs from opening.
    sqlx::query("UPDATE torrent_files SET is_symlink=NULL WHERE size=0")
        .execute(&upgraded.pool)
        .await?;
    sqlx::query("UPDATE torrents SET tracker_urls='invalid'")
        .execute(&upgraded.pool)
        .await?;
    upgraded.pool.close().await;
    let repaired = OwnDb::connect(&path).await?;
    assert_eq!(repaired.browse(&q).await?, pending);
    repaired
        .register_manifest(&meta, &[1; 20], None, None)
        .await?;
    assert_eq!(repaired.browse(&q).await?, registered);
    q.subset = MemberFilter::Available;
    let files = repaired.browse(&q).await?.members.rows;
    assert_eq!(files.iter().map(|m| m.index).collect::<Vec<_>>(), [0, 1]);
    assert_eq!(
        repaired.download_paths(&hash, &[0, 1, 2]).await?,
        [(0, "a".into()), (1, "b".into())]
    );
    Ok(())
}

#[tokio::test]
async fn empty_aliases_do_not_cross_link_existing_memberships() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let empty = db.upsert_managed_file(&[7; 32], 0).await?;
    for (n, name, path) in [(1, "A", "/a/log.txt"), (2, "B", "/b/unrelated.txt")] {
        register(&db, n, name, 1).await?;
        db.upsert_file_location(empty, path, n.into(), 1).await?;
        slot(&db, n, 0, 0, Some(empty)).await?;
        db.update_torrent_file_disk_path(&[n; 20], 0, path).await?;
    }
    let mut q = BrowseQuery::default();
    let page = db.browse(&q).await?;
    assert_eq!(page.shared, 0);
    assert!(page.inspector.is_none());
    let entry = &page.members.rows[0];
    assert!(entry.file.is_some());
    assert!(entry.also_in.is_empty());
    assert_eq!(
        page.folders
            .rows
            .iter()
            .map(|f| f.torrents)
            .collect::<Vec<_>>(),
        [Some(1), Some(1)]
    );
    q.subset = MemberFilter::Shared;
    assert!(db.browse(&q).await?.members.rows.is_empty());
    q.subset = MemberFilter::Linked;
    q.within = "unrelated".into();
    assert!(db.browse(&q).await?.members.rows.is_empty());
    q.within.clear();
    q.has = FileFilter::Shared;
    assert!(db.browse(&q).await?.torrents.rows.is_empty());
    q.has = FileFilter::Any;
    q.folder = "/b/".into();
    let filtered = db.browse(&q).await?;
    assert_eq!(filtered.torrents.rows.len(), 1);
    assert_eq!(filtered.torrents.rows[0].name, "B");
    assert_eq!(filtered.members.rows.len(), 1);
    q.folder.clear();
    q.q = "unrelated".into();
    assert_eq!(db.browse(&q).await?.torrents.rows, filtered.torrents.rows);
    q.q.clear();
    q.view = BrowseView::Files;
    q.name = "B".into();
    let files = db.browse(&q).await?;
    assert_eq!(
        files.files.rows[0].path.as_deref(),
        Some("/b/unrelated.txt")
    );
    let inspector = files.inspector.unwrap();
    assert_eq!(inspector.paths.rows.len(), 2);
    assert_eq!(inspector.file.sources, 0);
    assert!(inspector.sources.rows.is_empty());
    Ok(())
}

#[tokio::test]
async fn unbound_and_empty_sources_are_browsable_before_the_first_disk_scan() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    register(&db, 0, "Empty release", 1).await?;
    register(&db, 1, "Future release", 1).await?;
    slot(&db, 1, 0, 123, None).await?;
    for (text, name, expected) in [
        ("", "", vec!["Empty release", "Future release"]),
        ("entry#0", "", vec!["Future release"]),
        ("", "empty", vec!["Empty release"]),
        ("re", "future", vec!["Future release"]),
    ] {
        let query = BrowseQuery {
            q: text.into(),
            name: name.into(),
            ..Default::default()
        };
        let page = db.browse(&query).await?;
        assert_eq!(
            page.torrents
                .rows
                .iter()
                .map(|t| t.name.as_str())
                .collect::<Vec<_>>(),
            expected,
            "{query:?}"
        );
        assert!(page.inspector.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn combining_a_title_with_path_or_state_still_selects_one_matching_copy() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    register(&db, 0, "Disc 01 • Au%dio", 1).await?;
    register(&db, 1, "Disc 02 • Audio", 1).await?;
    let a = db.upsert_managed_file(&[1; 32], 128).await?;
    let b = db.upsert_managed_file(&[2; 32], 128).await?;
    for (id, path) in [
        (a, "/else/alt.flac"),
        (a, "/archive/renamed.flac"),
        (b, "/archive/short.flac"),
    ] {
        db.upsert_file_location(id, path, id, 1).await?;
    }
    slot(&db, 0, 0, 128, Some(a)).await?;
    slot(&db, 0, 1, 128, Some(a)).await?;
    slot(&db, 1, 0, 128, Some(a)).await?;
    slot(&db, 1, 1, 128, Some(b)).await?;
    let cases = [
        ("au%d", "", "", vec![a]),
        ("audio", "", "", vec![a, b]),
        ("au%d", "stopped", "", vec![]),
        ("DI", "registered", "", vec![a]),
        ("", "stopped", "named", vec![a]),
        ("audio", "stopped", "short", vec![b]),
        ("audio", "", "alt", vec![]),
        ("au%d", "", "short", vec![]),
        ("unknown", "", "", vec![]),
    ];
    for (name, state, text, expected) in cases {
        let query = BrowseQuery {
            name: name.into(),
            state: state.into(),
            q: text.into(),
            folder: "/archive/".into(),
            view: BrowseView::Files,
            ..Default::default()
        };
        let page = db.browse(&query).await?;
        assert_eq!(
            page.files.rows.iter().map(|f| f.id).collect::<Vec<_>>(),
            expected,
            "{query:?}"
        );
        for f in page.files.rows {
            assert!(f.path.unwrap().starts_with("/archive/"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn facet_index_agrees_with_distinct_joins_after_every_binding_change() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    for n in 1..=4 {
        db.upsert_managed_file(&[n; 32], 1).await?;
        register(&db, n, "source", 1).await?;
    }
    let actual = "SELECT file_id,locations,sources FROM browse_links ORDER BY file_id";
    let expected = "SELECT m.id,count(DISTINCT l.path),count(DISTINCT tm.info_hash)
        FROM managed_files m LEFT JOIN file_locations l ON l.file_id=m.id
        LEFT JOIN torrent_memberships tm ON tm.file_id=m.id GROUP BY m.id ORDER BY m.id";
    for (step,mutation) in [
        "INSERT INTO file_locations(file_id,path,inode,device) VALUES(1,'/a',1,1),(1,'/b',1,1),(2,'/c',2,1)",
        "INSERT INTO torrent_memberships(file_id,info_hash,file_index,path_in_torrent) SELECT 1,info_hash,0,'a' FROM torrents",
        "INSERT INTO torrent_memberships(file_id,info_hash,file_index,path_in_torrent) SELECT 1,info_hash,1,'b' FROM torrents",
        "UPDATE file_locations SET file_id=2 WHERE path='/b'",
        "UPDATE torrent_memberships SET file_id=3 WHERE file_index=1",
        "DELETE FROM torrent_memberships WHERE file_id=1 AND id>1",
        "UPDATE torrent_memberships SET file_id=1 WHERE file_index=1",
        "DELETE FROM torrent_memberships WHERE file_index=1",
        "UPDATE torrent_memberships SET info_hash=zeroblob(20)",
        "DELETE FROM file_locations WHERE path='/b'",
        "DELETE FROM managed_files WHERE id=1",
        "DELETE FROM managed_files",
    ].into_iter().enumerate() {
        sqlx::query(mutation).execute(&db.pool).await?;
        let rows=sqlx::query_as::<_,(i64,i64,i64)>(expected).fetch_all(&db.pool).await?;
        assert_eq!(sqlx::query_as::<_,(i64,i64,i64)>(actual).fetch_all(&db.pool).await?,rows,"step {step}");
        let page=db.browse(&Default::default()).await?;
        assert_eq!(page.shared,rows.iter().filter(|x|x.2>1).count() as i64);
        assert_eq!(page.unmatched,rows.iter().filter(|x|x.2==0).count() as i64);
        assert_eq!(page.copies,rows.iter().filter(|x|x.1>1).count() as i64);
    }
    Ok(())
}

#[tokio::test]
async fn literal_search_tracks_renames_deletes_and_rolled_back_edits() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let id = db.upsert_managed_file(&[1; 32], 4).await?;
    db.upsert_file_location(id, "/audio/音色_and_50% \"quoted\".flac", 1, 1)
        .await?;
    register(&db, 1, "Tape A", 1).await?;
    slot(&db, 1, 0, 4, Some(id)).await?;
    let hits = async |term: &str| -> Result<usize> {
        let q = BrowseQuery {
            q: term.into(),
            ..Default::default()
        };
        Ok(db.browse(&q).await?.torrents.rows.len())
    };
    for term in [
        "音",
        "音色",
        "音色_",
        "50%",
        "_and_",
        "\"quoted\"",
        "d_50%",
        "tape A",
        "ORIGINAL",
        "entry#0",
        "FlAc",
    ] {
        assert_eq!(hits(term).await?, 1, "{term}");
    }
    for term in [
        "50_",
        "\" OR *",
        "audio AND tape",
        "_an%_",
        "ab\"cd",
        "flac.flac",
    ] {
        assert_eq!(hits(term).await?, 0, "{term}");
    }
    let files = BrowseQuery {
        view: BrowseView::Files,
        q: "quoted".into(),
        ..Default::default()
    };
    assert_eq!(db.browse(&files).await?.files.rows.len(), 1);
    let mut tx = db.pool.begin().await?;
    sqlx::query("UPDATE file_locations SET path='/temp/rollback'")
        .execute(&mut *tx)
        .await?;
    tx.rollback().await?;
    assert_eq!(hits("rollback").await?, 0);
    assert_eq!(hits("quoted").await?, 1);
    sqlx::query(
        "UPDATE file_locations SET path='/new/disk';
        UPDATE torrents SET name='collection';
        UPDATE torrent_files SET path='manifest.ext'",
    )
    .execute(&db.pool)
    .await?;
    for term in ["quoted", "entry#0", "tape A"] {
        assert_eq!(hits(term).await?, 0);
    }
    for term in ["disk", "MANIFEST", "collection"] {
        assert_eq!(hits(term).await?, 1);
    }
    assert!(db.browse(&files).await?.files.rows.is_empty());
    sqlx::query("DELETE FROM file_locations; DELETE FROM torrents;")
        .execute(&db.pool)
        .await?;
    for table in [
        "browse_entry_text",
        "browse_location_text",
        "browse_name_text",
    ] {
        sqlx::query(&format!(
            "INSERT INTO {table}({table},rank) VALUES('integrity-check',1)"
        ))
        .execute(&db.pool)
        .await?;
    }
    Ok(())
}

#[tokio::test]
async fn each_page_counts_pieces_in_original_layout_including_hidden_padding() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let file = db.upsert_managed_file(&[7; 32], 9).await?;
    for version in [1, 2, 3] {
        register(&db, version, "layout", version.into()).await?;
        let mut expected = Vec::new();
        let mut offset = 0;
        for index in 0..210 {
            let padding = version == 3 && index % 2 == 1;
            let size = if padding {
                (16 - offset % 16) % 16
            } else if index % 7 == 0 {
                0
            } else {
                9
            };
            slot(
                &db,
                version,
                index,
                size,
                (size == 9 && !padding).then_some(file),
            )
            .await?;
            if version == 2 && size > 0 {
                offset = (offset + 15) / 16 * 16;
            }
            if padding {
                sqlx::query(
                    "UPDATE torrent_files SET is_padding=1 WHERE info_hash=? AND file_index=?",
                )
                .bind([version; 20].as_slice())
                .bind(index)
                .execute(&db.pool)
                .await?;
            } else {
                let touching: Vec<_> = (0..180)
                    .filter(|p| size > 0 && p * 16 < offset + size && (p + 1) * 16 > offset)
                    .collect();
                expected.push((
                    index,
                    touching.iter().filter(|p| *p % 3 != 0).count() as u64,
                    touching.len() as u64,
                ));
            }
            offset += size;
        }
        db.insert_torrent_pieces(&[version; 20], &vec![[1; 20]; 180])
            .await?;
        db.mark_pieces_have(
            &[version; 20],
            &(0..180).filter(|n| n % 3 != 0).collect::<Vec<_>>(),
        )
        .await?;
        // Use the original byte ranges above as the oracle for both filters.
        // A boundary piece can contribute to two entries, but only once to the total.
        for subset in [
            MemberFilter::Matched,
            MemberFilter::HasPieces,
            MemberFilter::Gaps,
        ] {
            let entries = expected
                .iter()
                .copied()
                .filter(|&(_, have, total)| match subset {
                    MemberFilter::HasPieces => have > 0,
                    MemberFilter::Gaps => have < total,
                    _ => true,
                })
                .collect::<Vec<_>>();
            let mut query = BrowseQuery {
                torrent: hex::encode([version; 20]),
                subset,
                ..Default::default()
            };
            let pages: Vec<_> = entries.chunks(PAGE).collect();
            for reverse in [false, true] {
                for step in 0..pages.len() {
                    let index = if reverse {
                        pages.len() - step - 1
                    } else {
                        step
                    };
                    let page = db.browse(&query).await?;
                    assert_eq!(
                        page.pieces,
                        Some(btdefrag_web_types::BrowsePieces {
                            have: 120,
                            staged: 0,
                            total: 180,
                        })
                    );
                    let window = page.members;
                    assert_eq!(
                        window
                            .rows
                            .iter()
                            .map(|m| (m.index, m.have_pieces, m.total_pieces))
                            .collect::<Vec<_>>(),
                        pages[index],
                        "{subset:?} in layout {version}, page {index}, reverse={reverse}"
                    );
                    assert_eq!(window.next.is_some(), index + 1 < pages.len());
                    assert_eq!(window.previous.is_some(), index > 0);
                    // Retain the last forward cursor to begin the return trip.
                    if let Some(key) = if reverse {
                        window.previous
                    } else {
                        window.next
                    } {
                        query.members = key;
                    }
                }
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn one_verified_piece_finds_both_unbound_entries_beyond_the_first_page() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let hash = [1; 20];
    register(&db, 1, "sparse", 1).await?;
    let tail = PAGE as i32;
    for i in 0..tail {
        slot(&db, 1, i, 16, None).await?;
    }
    slot(&db, 1, tail, 0, None).await?;
    slot(&db, 1, tail + 1, 24, None).await?;
    slot(&db, 1, tail + 2, 8, None).await?;
    let query = BrowseQuery {
        torrent: hex::encode(hash),
        q: "entry#0".into(),
        subset: MemberFilter::HasPieces,
        ..Default::default()
    };
    assert!(db.browse(&query).await?.members.rows.is_empty());
    db.insert_torrent_pieces(&hash, &vec![[1; 20]; PAGE + 2])
        .await?;
    assert!(db.browse(&query).await?.members.rows.is_empty());
    db.mark_pieces_have(&hash, &[tail + 1]).await?;
    let page = db.browse(&query).await?;
    assert_eq!(page.pieces.unwrap().have, 1);
    assert!(page.members.previous.is_none() && page.members.next.is_none());
    assert_eq!(
        page.members
            .rows
            .iter()
            .map(|m| (m.index, m.have_pieces, m.total_pieces))
            .collect::<Vec<_>>(),
        [(tail + 1, 1, 2), (tail + 2, 1, 1)]
    );
    assert!(page.members.rows.iter().all(|m| m.file.is_none()));
    Ok(())
}

#[tokio::test]
async fn local_search_intersects_piece_filters_before_paging_and_keeps_library_results()
-> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    for n in [1, 2] {
        register(&db, n, "collection", 1).await?;
    }
    let id = db.upsert_managed_file(&[0xab; 32], 16).await?;
    db.upsert_file_location(id, "/copies/first", 1, 1).await?;
    db.upsert_file_location(id, "/copies/ReNamed%_file", 2, 1)
        .await?;
    let tail = (2 * PAGE + 7) as i32;
    for i in 0..=tail {
        slot(&db, 1, i, 16, (i == tail).then_some(id)).await?;
    }
    db.insert_torrent_pieces(&[1; 20], &vec![[1; 20]; (tail + 1) as usize])
        .await?;
    let mut q = BrowseQuery {
        torrent: hex::encode([1; 20]),
        name: "collect".into(),
        ..Default::default()
    };
    let library = db.browse(&q).await?.torrents;
    assert_eq!(library.rows.len(), 2);
    for subset in [
        MemberFilter::Gaps,
        MemberFilter::HasPieces,
        MemberFilter::All,
    ] {
        if subset == MemberFilter::HasPieces {
            db.mark_pieces_have(&[1; 20], &(0..=tail).collect::<Vec<_>>())
                .await?;
        }
        q.subset = subset;
        for term in [
            format!("ENTRY#{tail}."),
            "renamed%_".into(),
            "ABabABab".into(),
        ] {
            q.within = term;
            let page = db.browse(&q).await?;
            assert_eq!(page.torrents, library);
            assert_eq!(
                page.members
                    .rows
                    .iter()
                    .map(|m| m.index)
                    .collect::<Vec<_>>(),
                [tail]
            );
            assert!(page.members.previous.is_none() && page.members.next.is_none());
        }
        q.within = "entry#".into();
        let first = db.browse(&q).await?.members;
        q.members = first.next.clone().unwrap();
        let next = db.browse(&q).await?.members;
        assert_eq!(next.rows.first().unwrap().index, PAGE as i32);
        q.members = next.previous.unwrap();
        assert_eq!(db.browse(&q).await?.members, first);
        q.members.clear();
    }
    q.within = "R%_file".into();
    assert!(db.browse(&q).await?.members.rows.is_empty());
    Ok(())
}

#[tokio::test]
async fn deep_source_link_retains_content_and_every_original_entry_and_copy() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let id = db.upsert_managed_file(&[9; 32], 42).await?;
    for n in 0..35 {
        register(&db, n, "identical", 1).await?;
        db.upsert_file_location(id, &format!("/cache/{n}"), n.into(), 1)
            .await?;
        if n == 34 {
            for index in 0..132 {
                slot(&db, n, index, 10, None).await?;
            }
        }
        for i in 0..2 {
            slot(&db, n, if n == 34 { 132 + i } else { i }, 42, Some(id)).await?;
        }
    }
    let mut q = BrowseQuery {
        file: hex::encode([9; 32]),
        torrent: hex::encode([34; 20]),
        subset: MemberFilter::All,
        ..Default::default()
    };
    let page = db.browse(&q).await?;
    assert_eq!(page.members.rows[0].index, 132);
    assert_eq!(page.members.rows[0].also_in.len(), 2);
    let first = page.inspector.unwrap();
    assert_eq!(first.file.sources, 35);
    assert_eq!(first.file.locations, 35);
    let mut paths = vec![];
    loop {
        let p = db.browse(&q).await?.inspector.unwrap();
        assert_eq!(p.sources, first.sources);
        assert!(p.paths.rows.len() <= DETAIL);
        paths.extend(p.paths.rows.into_iter().map(|p| p.path));
        let Some(next) = p.paths.next else {
            break;
        };
        q.paths = next;
    }
    assert_eq!(
        paths,
        (0..35).map(|i| format!("/cache/{i}")).collect::<Vec<_>>()
    );
    let mut sources = vec![];
    loop {
        let p = db.browse(&q).await?.inspector.unwrap();
        assert_eq!(p.paths.rows.last().unwrap().path, "/cache/34");
        assert!(p.sources.rows.len() <= DETAIL);
        sources.extend(p.sources.rows.into_iter().map(|s| s.path_in_torrent));
        let Some(next) = p.sources.next else {
            break;
        };
        q.sources = next;
    }
    assert_eq!(
        sources,
        (0..35)
            .flat_map(|n| (0..2).map(move |i| format!(
                "Original {n}/entry#{}.bin",
                if n == 34 { 132 + i } else { i }
            )))
            .collect::<Vec<_>>()
    );
    Ok(())
}

async fn register(db: &OwnDb, n: u8, name: &str, version: i32) -> Result<()> {
    sqlx::query(
        "INSERT INTO torrents(info_hash,name,piece_length,total_size,state,meta_version)
        VALUES(?,?,16,0,?,?)",
    )
    .bind([n; 20].as_slice())
    .bind(name)
    .bind(if n % 2 == 0 { "registered" } else { "stopped" })
    .bind(version)
    .execute(&db.pool)
    .await?;
    Ok(())
}

async fn slot(db: &OwnDb, torrent: u8, index: i32, size: i64, file: Option<i64>) -> Result<()> {
    let path = format!("Original {torrent}/entry#{index}.bin");
    sqlx::query("INSERT INTO torrent_files(info_hash,file_index,path,size) VALUES(?,?,?,?)")
        .bind([torrent; 20].as_slice())
        .bind(index)
        .bind(&path)
        .bind(size)
        .execute(&db.pool)
        .await?;
    if let Some(id) = file {
        db.insert_torrent_membership(id, &[torrent; 20], index, &path)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn availability_counts_original_indices_and_filters_before_paging() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    register(&db, 1, "bundle", 1).await?;
    let file = db.upsert_managed_file(&[3; 32], 10).await?;
    db.upsert_file_location(file, "/data/copy", 1, 1).await?;
    for index in 0..150 {
        slot(&db, 1, index, 10, (index % 3 == 1).then_some(file)).await?;
    }
    sqlx::query("UPDATE torrent_files SET is_padding=1 WHERE file_index=3")
        .execute(&db.pool)
        .await?;
    // Two targets may refer to the same source entry. Only one slot is busy.
    for (id, index, state) in [
        (1, 2, "pending"),
        (2, 2, "downloading"),
        (3, 9, "failed"),
        (4, 6, "cancelled"),
        (5, 146, "downloading"),
    ] {
        sqlx::query("INSERT INTO downloads(id,target_path,target_size,state) VALUES(?,?,10,?)")
            .bind(id)
            .bind(format!("/data/out-{id}"))
            .bind(state)
            .execute(&db.pool)
            .await?;
        sqlx::query("INSERT INTO download_sources(download_id,info_hash,file_index,file_offset_in_torrent) VALUES(?,?,?,0)")
            .bind(id).bind([1u8;20].as_slice()).bind(index).execute(&db.pool).await?;
    }
    let mut q = BrowseQuery {
        info: true,
        subset: MemberFilter::Available,
        ..Default::default()
    };
    let mut seen = vec![];
    loop {
        let page = db.browse(&q).await?;
        assert_eq!(
            page.availability,
            Some(btdefrag_web_types::BrowseAvailability {
                linked: 50,
                downloading: 2,
                available: 97
            })
        );
        for m in page.members.rows {
            assert!(m.download.is_none() && m.file.is_none());
            seen.push(m.index);
        }
        let Some(next) = page.members.next else { break };
        q.members = next;
    }
    assert_eq!(
        seen,
        (0..150)
            .filter(|&i| i % 3 != 1 && ![2, 3, 146].contains(&i))
            .collect::<Vec<_>>()
    );
    q.members.clear();
    q.subset = MemberFilter::Downloading;
    let page = db.browse(&q).await?;
    assert_eq!(
        page.members
            .rows
            .iter()
            .map(|m| m.index)
            .collect::<Vec<_>>(),
        [2, 146]
    );
    // The directory summary counts the same scoped slots as the flat
    // query. Opening it must yield the same files, details and next cursor.
    for (subset, files, available) in [
        (MemberFilter::All, 149, 97),
        (MemberFilter::Available, 97, 97),
        (MemberFilter::Downloading, 2, 0),
        (MemberFilter::Linked, 50, 0),
        (MemberFilter::Unbound, 99, 97),
        (MemberFilter::Matched, 50, 0),
    ] {
        q.subset = subset;
        q.folder = "/data/".into();
        q.prefix = None;
        let flat = db.browse(&q).await?.members;
        q.prefix = Some(String::new());
        let root = db.browse(&q).await?;
        let folders = root.tree.unwrap().folders;
        assert!(root.members.rows.is_empty());
        assert_eq!(folders.len(), 1);
        assert_eq!(
            (folders[0].files, folders[0].available),
            (files, available),
            "{subset:?}"
        );
        q.prefix = Some(folders[0].prefix.clone());
        assert_eq!(db.browse(&q).await?.members, flat, "{subset:?}");
    }
    Ok(())
}

#[tokio::test]
async fn shared_ancestors_open_the_tree_without_hiding_unbound_sources() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    register(&db, 1, "Unbound", 1).await?;
    register(&db, 2, "Shared", 1).await?;
    let q = BrowseQuery::default();
    assert!(db.browse(&q).await?.root.is_none());
    let id = db.upsert_managed_file(&[1; 32], 1).await?;
    slot(&db, 2, 0, 1, Some(id)).await?;
    let root = "/media/音%_/Archive/";
    let mut expected = Vec::new();
    for n in 0..=PAGE {
        let child = format!("{root}Mix{n:03}/");
        db.upsert_file_location(id, &format!("{child}one.bin"), n as i64 + 1, 1)
            .await?;
        if n == 0 {
            let first = db.browse(&q).await?;
            assert_eq!(first.root.as_ref(), Some(&child));
            assert!(first.folders.rows.is_empty());
        }
        expected.push(child);
    }
    let first = db.browse(&q).await?;
    assert_eq!(first.root.as_deref(), Some(root));
    assert_eq!(first.torrents.rows.len(), 2);
    let next = BrowseQuery {
        dirs: first.folders.next.clone().unwrap(),
        ..Default::default()
    };
    let second = db.browse(&next).await?;
    assert_eq!(
        first
            .folders
            .rows
            .iter()
            .chain(&second.folders.rows)
            .map(|row| &row.path)
            .collect::<Vec<_>>(),
        expected.iter().collect::<Vec<_>>()
    );
    let prev = BrowseQuery {
        dirs: second.folders.previous.unwrap(),
        ..Default::default()
    };
    assert_eq!(db.browse(&prev).await?.folders, first.folders);
    let scoped = db
        .browse(&BrowseQuery {
            folder: root.into(),
            ..Default::default()
        })
        .await?;
    assert_eq!(scoped.torrents.rows.len(), 1);
    assert_eq!(scoped.torrents.rows[0].name, "Shared");

    // An incremental scan changes the automatic root. Neither direction
    // of a bookmarked directory cursor may clip the new siblings.
    db.upsert_file_location(id, "/another/copy.bin", 999, 1)
        .await?;
    for query in [q, next, prev] {
        let page = db.browse(&query).await?;
        assert_eq!(page.root, None);
        assert_eq!(
            page.folders
                .rows
                .iter()
                .map(|row| row.path.as_str())
                .collect::<Vec<_>>(),
            ["/another/", "/media/"]
        );
        assert!(page.folders.previous.is_none() && page.folders.next.is_none());
    }
    Ok(())
}

#[tokio::test]
async fn folders_titles_and_files_round_trip_across_duplicates_and_aliases() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let root = "/音%_/".to_owned();
    let mut expected = vec![];
    let mut folders = vec![];
    let mut ids = vec![];
    for n in 0..145u8 {
        let title = if n % 3 == 0 { "Mix: Tape" } else { "mix: tape" };
        register(&db, n, title, 1).await?;
        let id = db.upsert_managed_file(&[n; 32], 1).await?;
        ids.push(id);
        let child = format!("{root}{n:03}/");
        folders.push(child.clone());
        for path in [format!("{child}inner/renamed"), format!("{child}copy")] {
            db.upsert_file_location(id, &path, n.into(), 1).await?;
        }
        for index in 0..2 {
            slot(&db, n, index, 1, Some(id)).await?;
        }
        expected.push(hex::encode([n; 20]));
    }
    // Lexically adjacent paths and SQL wildcard characters are literal.
    let extra = db.upsert_managed_file(&[253; 32], 2).await?;
    db.upsert_file_location(extra, "/音XY/other", 200, 1)
        .await?;
    register(&db, 253, "mix: tape", 1).await?;
    slot(&db, 253, 0, 2, Some(extra)).await?;
    let mut q = BrowseQuery {
        folder: root,
        ..Default::default()
    };
    let mut forward = vec![];
    let mut dirs = vec![];
    loop {
        let page = db.browse(&q).await?;
        assert!(page.torrents.rows.len() <= PAGE);
        assert_eq!(page.members.rows.len(), 2);
        assert_eq!(page.inspector.as_ref().unwrap().file.sources, 1);
        forward.extend(page.torrents.rows.iter().map(|t| t.info_hash.clone()));
        for folder in &page.folders.rows {
            assert_eq!((folder.files, folder.torrents), (Some(1), Some(1)));
            dirs.push(folder.path.clone());
        }
        if let (Some(next), Some(more)) = (page.torrents.next, page.folders.next) {
            q.results = next;
            q.dirs = more;
        } else {
            break;
        }
    }
    assert_eq!(forward, expected);
    assert_eq!(dirs, folders);
    for start in [128, 64, 0] {
        let page = db.browse(&q).await?;
        let end = (start + PAGE).min(expected.len());
        assert_eq!(
            page.torrents
                .rows
                .iter()
                .map(|t| t.info_hash.clone())
                .collect::<Vec<_>>(),
            expected[start..end]
        );
        assert_eq!(
            page.folders
                .rows
                .iter()
                .map(|f| f.path.clone())
                .collect::<Vec<_>>(),
            folders[start..end]
        );
        q.results = page.torrents.previous.unwrap_or_default();
        q.dirs = page.folders.previous.unwrap_or_default();
    }
    q.view = BrowseView::Files;
    let mut actual = vec![];
    loop {
        let files = db.browse(&q).await?.files;
        actual.extend(files.rows.iter().map(|f| f.id));
        let Some(next) = files.next else {
            break;
        };
        q.results = next;
    }
    assert_eq!(actual, ids);
    // A later alias becomes the representative when the first path is
    // filtered out. Walking backwards must keep that choice on every page.
    q.q = "RENAMED".into();
    q.results.clear();
    for _ in 0..2 {
        q.results = db.browse(&q).await?.files.next.unwrap();
    }
    for start in [128, 64, 0] {
        let files = db.browse(&q).await?.files;
        let end = (start + PAGE).min(ids.len());
        assert_eq!(
            files.rows.iter().map(|row| row.id).collect::<Vec<_>>(),
            ids[start..end]
        );
        for (file, dir) in files.rows.iter().zip(&folders[start..end]) {
            assert_eq!(file.path, Some(format!("{dir}inner/renamed")));
        }
        q.results = files.previous.unwrap_or_default();
    }
    q.q.clear();
    q.results.clear();
    q.has = FileFilter::Shared;
    assert!(
        db.browse(&q).await?.files.rows.is_empty(),
        "two entries of a single torrent are not shared"
    );
    q.view = BrowseView::Torrents;
    assert!(db.browse(&q).await?.torrents.rows.is_empty());
    q.has = FileFilter::Copies;
    q.state = "stopped".into();
    q.name = "TAPE".into();
    q.q = "sHa".into();
    assert!(db.browse(&q).await?.torrents.rows.is_empty());
    q.q = "sha256:0".into();
    let matches = db.browse(&q).await?.torrents.rows;
    assert_eq!(
        matches.iter().map(|t| &t.info_hash).collect::<Vec<_>>(),
        expected[..16].iter().skip(1).step_by(2).collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
async fn predicates_intersect_on_one_file_and_one_location() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let a = db.upsert_managed_file(&[0xaa; 32], 1).await?;
    let b = db.upsert_managed_file(&[0xbb; 32], 1).await?;
    let c = db.upsert_managed_file(&[0xcc; 32], 1).await?;
    for (id, path) in [
        (a, "/one/a"),
        (a, "/two/renamed"),
        (b, "/two/b"),
        (c, "/one/unmatched"),
    ] {
        db.upsert_file_location(id, path, id, 1).await?;
    }
    sqlx::query("UPDATE managed_files SET paused=1 WHERE id=?")
        .bind(b)
        .execute(&db.pool)
        .await?;
    for n in 0..3 {
        register(&db, n, &format!("source {n}"), 1).await?;
    }
    slot(&db, 0, 0, 1, Some(a)).await?;
    slot(&db, 0, 1, 1, Some(b)).await?;
    slot(&db, 0, 2, 0, None).await?;
    slot(&db, 1, 0, 1, Some(b)).await?;
    for folder in ["/one/", "/two/", ""] {
        for condition in [
            FileFilter::Any,
            FileFilter::Paused,
            FileFilter::Shared,
            FileFilter::Copies,
        ] {
            for term in ["", "renamed", "entry#1", "source 0", "sha256:aa", "/one/"] {
                let q = BrowseQuery {
                    folder: folder.into(),
                    has: condition,
                    q: term.into(),
                    ..Default::default()
                };
                let page = db.browse(&q).await?;
                let mut oracle = vec![];
                for (n, index, file, paths) in [
                    (0, 0, a, &["/one/a", "/two/renamed"][..]),
                    (0, 1, b, &["/two/b"]),
                    (1, 0, b, &["/two/b"]),
                ] {
                    if !paths.iter().any(|p| p.starts_with(folder)) {
                        continue;
                    }
                    if !match condition {
                        FileFilter::Paused | FileFilter::Shared => file == b,
                        FileFilter::Copies => file == a,
                        _ => true,
                    } {
                        continue;
                    }
                    if match term {
                        "sha256:aa" => file == a,
                        "entry#1" => index == 1,
                        "source 0" => n == 0,
                        _ => paths
                            .iter()
                            .any(|p| p.starts_with(folder) && p.contains(term)),
                    } && !oracle.contains(&n)
                    {
                        oracle.push(n);
                    }
                }
                if folder.is_empty() && condition == FileFilter::Any && term.is_empty() {
                    oracle.push(2);
                }
                assert_eq!(
                    page.torrents
                        .rows
                        .iter()
                        .map(|t| t.info_hash.clone())
                        .collect::<Vec<_>>(),
                    oracle
                        .iter()
                        .map(|&n| hex::encode([n; 20]))
                        .collect::<Vec<_>>(),
                    "{q:?}"
                );
            }
        }
    }
    let q = BrowseQuery {
        folder: "/one/".into(),
        view: BrowseView::Files,
        has: FileFilter::Unmatched,
        ..Default::default()
    };
    let page = db.browse(&q).await?;
    assert_eq!(
        page.files.rows.iter().map(|f| f.id).collect::<Vec<_>>(),
        [c]
    );
    assert!(page.inspector.unwrap().sources.rows.is_empty());
    let mut q = BrowseQuery {
        torrent: hex::encode([0; 20]),
        subset: MemberFilter::Unbound,
        ..Default::default()
    };
    let unbound = db.browse(&q).await?;
    assert_eq!(unbound.members.rows.len(), 1);
    assert_eq!(unbound.members.rows[0].size, 0);
    assert!(unbound.inspector.is_none());
    q.subset = MemberFilter::Shared;
    let page = db.browse(&q).await?;
    assert_eq!(
        page.members.rows[0].also_in[0].info_hash,
        hex::encode([1; 20])
    );
    assert_eq!(page.inspector.unwrap().sources.rows.len(), 2);
    Ok(())
}
