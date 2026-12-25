use super::*;
use std::collections::BTreeSet;

fn names(page: &LibraryPage) -> Vec<String> {
    page.entries
        .iter()
        .map(|entry| match entry {
            LibraryEntry::Folder { path } | LibraryEntry::File { path, .. } => path.clone(),
        })
        .collect()
}

#[tokio::test]
async fn seek_pages_match_sorted_children_in_both_directions() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let mut expected = BTreeSet::new();
    for i in 0..180 {
        let id = db.upsert_managed_file(&[i as u8; 32], i).await?;
        let path = match i % 4 {
            0 => format!("/a%_/{i:03}/音/track"),
            1 => format!("/a%_/{i:03}0"),
            2 => format!("/a%_/{i:03}.bin"),
            _ => format!("/a%_/nested/{i}"),
        };
        db.upsert_file_location(id, &path, i, 1).await?;
        let key = path[5..]
            .split_once('/')
            .map(|(name, _)| format!("/a%_/{name}/"))
            .unwrap_or(path);
        expected.insert(key);
    }
    db.upsert_file_location(1, "/abc/outside", 199, 1).await?;
    let mut query = LibraryQuery {
        folder: "/a%_/".into(),
        ..Default::default()
    };
    let mut seen = Vec::new();
    let mut pages = Vec::new();
    loop {
        let page = db.library_page(&query).await?;
        assert!(page.entries.len() <= PAGE);
        seen.extend(names(&page));
        pages.push(names(&page));
        assert!(pages.len() <= 3);
        let Some(next) = page.next else {
            query.before = page.previous.unwrap();
            break;
        };
        query.after = next;
    }
    assert_eq!(seen, expected.into_iter().collect::<Vec<_>>());
    query.after.clear();
    pages.pop();
    while let Some(expected) = pages.pop() {
        let page = db.library_page(&query).await?;
        assert_eq!(names(&page), expected);
        assert_eq!(page.previous.is_none(), pages.is_empty());
        query.before = page.previous.unwrap_or_default();
    }
    let local = db
        .library_page(&LibraryQuery {
            folder: "/a%_/".into(),
            q: "00*".into(),
            ..Default::default()
        })
        .await?;
    assert_eq!(
        names(&local),
        [
            "/a%_/000/",
            "/a%_/0010",
            "/a%_/002.bin",
            "/a%_/004/",
            "/a%_/0050",
            "/a%_/006.bin",
            "/a%_/008/",
            "/a%_/0090"
        ]
    );
    for (q, count) in [
        ("/a%_/00", 8),
        ("NESTED/", 45),
        ("sha256:0", 16),
        ("sha256:0A0", 1),
        ("ABABABAB", 1),
    ] {
        let page = db
            .library_page(&LibraryQuery {
                q: q.into(),
                ..Default::default()
            })
            .await?;
        assert_eq!(page.entries.len(), count, "{q}");
    }
    Ok(())
}

#[tokio::test]
async fn large_subtree_is_one_entry_and_hash_search_collapses_copies() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    sqlx::query("WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<200000)
        INSERT INTO managed_files(id,content_sha256,size) SELECT i,CAST(printf('%032d',i) AS BLOB),i FROM n").execute(&db.pool).await?;
    sqlx::query(
        "INSERT INTO file_locations(file_id,path,inode,device)
        SELECT id,printf('/large/%06d.bin',id),id,1 FROM managed_files",
    )
    .execute(&db.pool)
    .await?;
    db.upsert_file_location(1, "/large0", 1, 1).await?;
    let root = db.library_page(&Default::default()).await?;
    assert_eq!(names(&root), ["/large/", "/large0"]);
    let page = db
        .library_page(&LibraryQuery {
            q: "/large/1999".into(),
            ..Default::default()
        })
        .await?;
    assert_eq!(page.entries.len(), PAGE);
    assert_eq!(page.next.as_deref(), Some("/large/199963.bin"));
    let hash = db
        .library_page(&LibraryQuery {
            q: "sha256:30".into(),
            ..Default::default()
        })
        .await?;
    assert_eq!(hash.entries.len(), PAGE);
    assert!(matches!(
        &hash.entries[0],
        LibraryEntry::File { locations: 2, .. }
    ));
    let next = db
        .library_page(&LibraryQuery {
            q: "sha256:30".into(),
            after: hash.next.unwrap(),
            ..Default::default()
        })
        .await?;
    assert_eq!(names(&next)[0], "/large/000065.bin");
    Ok(())
}
