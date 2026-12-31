use super::OwnDb;
use anyhow::Result;

#[derive(sqlx::FromRow, Debug, serde::Serialize)]
pub(crate) struct Candidate {
    pub size: i64,
    pub file_id: i64,
    pub location_id: i64,
    pub path: String,
    pub verified_at: String,
    pub v2_pieces_root: Option<Vec<u8>>,
}

/// A restored winner must be eligible for refresh. Filter before ranking
/// so a newly attached copy cannot hide a surviving, eligible alias.
#[derive(Clone, Copy)]
pub(crate) enum Scope {
    Current,
    Admitted {
        last: Option<i64>,
        id: i64,
        topic: [u8; 20],
    },
    Attachment {
        last: Option<i64>,
        id: i64,
        topic: [u8; 20],
    },
}

impl Scope {
    pub(super) fn all(self) -> bool {
        matches!(self, Self::Current)
    }
    pub(super) fn ceiling(self) -> Option<i64> {
        match self {
            Self::Current => None,
            Self::Admitted { last, .. } | Self::Attachment { last, .. } => last,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Range {
    after: (i64, i64, i64),
    max_size: i64,
    root: Option<[u8; 32]>,
    last_location: i64,
}

impl OwnDb {
    /// Fence new locations without keeping a WAL snapshot open across disk reads.
    pub(crate) async fn candidate_range(
        &self,
        min_size: i64,
        max_size: i64,
        scope: Scope,
    ) -> Result<Option<Range>> {
        let last: Option<i64> = match scope {
            Scope::Current => {
                sqlx::query_scalar("SELECT max(id) FROM file_locations")
                    .fetch_one(&self.pool)
                    .await?
            }
            _ => scope.ceiling(),
        };
        Ok(last.map(|last_location| Range {
            after: (min_size, i64::MIN, i64::MIN),
            max_size,
            root: None,
            last_location,
        }))
    }
}

impl Scope {
    pub(crate) async fn checkpoint(self, db: &OwnDb) -> Result<Option<String>> {
        let Self::Admitted { id, .. } = self else {
            return Ok(None);
        };
        Ok(
            sqlx::query_scalar("SELECT candidate_checkpoint FROM manifest_matches WHERE id=?")
                .bind(id)
                .fetch_one(&db.pool)
                .await?,
        )
    }

    pub(crate) async fn save(self, db: &OwnDb, data: String) -> Result<()> {
        let Self::Admitted { id, .. } = self else {
            anyhow::bail!("no manifest attempt")
        };
        let mut writer = db.scan_writer().await?;
        let mut tx = writer.begin().await?;
        let changed = sqlx::query("UPDATE manifest_matches SET candidate_checkpoint=? WHERE id=?")
            .bind(data)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        anyhow::ensure!(changed.rows_affected() == 1, "manifest match superseded");
        tx.commit().await?;
        Ok(())
    }
}

impl Range {
    pub(crate) const PAGE: usize = 64;
    // Root equality replaces the size constraint. A Merkle root alone
    // never authenticates the target extent; the proof still checks it.
    pub(crate) fn by_root(self, root: [u8; 32]) -> Self {
        Self {
            root: Some(root),
            ..self
        }
    }

    /// Resume inside a hardlink group separately so both halves seek into the
    /// size and location indexes rather than revisiting all earlier aliases.
    pub(crate) async fn page(&self, db: &OwnDb) -> Result<Vec<Candidate>> {
        let (size, file, location) = self.after;
        if let Some(root) = self.root {
            return Ok(sqlx::query_as("SELECT mf.size, mf.id AS file_id, fl.id AS location_id, fl.path, fl.verified_at, mf.v2_pieces_root
                FROM managed_files mf JOIN file_locations fl ON fl.file_id=mf.id
                WHERE mf.id=?2 AND mf.v2_pieces_root=?1 AND fl.id>?3 AND fl.id<=?4 AND mf.paused=0
                UNION ALL
                SELECT mf.size, mf.id, fl.id, fl.path, fl.verified_at, mf.v2_pieces_root
                FROM managed_files mf CROSS JOIN file_locations fl ON fl.file_id=mf.id
                WHERE mf.v2_pieces_root=?1 AND mf.id>?2 AND fl.id<=?4 AND mf.paused=0
                ORDER BY 2,3 LIMIT ?5")
                .bind(root.as_slice()).bind(file).bind(location).bind(self.last_location).bind(Self::PAGE as i64)
                .fetch_all(&db.pool).await?);
        }
        Ok(sqlx::query_as("SELECT mf.size, mf.id AS file_id, fl.id AS location_id, fl.path, fl.verified_at, mf.v2_pieces_root
            FROM managed_files mf JOIN file_locations fl ON fl.file_id=mf.id
            WHERE mf.id=?2 AND mf.size=?1 AND fl.id>?3 AND fl.id<=?4 AND mf.paused=0
            UNION ALL
            SELECT mf.size, mf.id, fl.id, fl.path, fl.verified_at, mf.v2_pieces_root
            FROM managed_files mf JOIN file_locations fl ON fl.file_id=mf.id
            WHERE (mf.size,mf.id)>(?1,?2) AND mf.size<=?5 AND fl.id<=?4 AND mf.paused=0
            ORDER BY 1,2,3 LIMIT ?6")
        .bind(size).bind(file).bind(location).bind(self.last_location).bind(self.max_size).bind(Self::PAGE as i64)
        .fetch_all(&db.pool).await?)
    }

    pub(crate) fn after(self, last: &Candidate) -> Self {
        Self {
            after: (last.size, last.file_id, last.location_id),
            ..self
        }
    }
}

#[tokio::test]
async fn root_pages_seek_across_aliases_and_respect_the_location_fence() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    let root = [42u8; 32];
    for n in 1..=5 {
        let file = db
            .upsert_managed_file_with_v2_root(
                &[n; 32],
                100 + n as i64,
                Some(&[if n == 3 { 5 } else { 42 }; 32]),
            )
            .await?;
        for i in 0..if n == 2 { 145 } else { 1 } {
            db.upsert_file_location(file, &format!("/{n}/{i}"), file, 1)
                .await?;
        }
    }
    sqlx::query("UPDATE managed_files SET paused=1 WHERE id=4")
        .execute(&db.pool)
        .await?;
    let mut range = db
        .candidate_range(100, 100, Scope::Current)
        .await?
        .unwrap()
        .by_root(root);
    db.upsert_file_location(2, "/late", 2, 1).await?;
    let mut seen = Vec::new();
    loop {
        let page = range.page(&db).await?;
        let Some(last) = page.last() else { break };
        assert!(page.len() <= Range::PAGE);
        range = range.after(last);
        seen.extend(page.into_iter().map(|c| c.path));
        assert!(seen.len() <= 147);
    }
    let expected = std::iter::once("/1/0".to_string())
        .chain((0..145).map(|i| format!("/2/{i}")))
        .chain(std::iter::once("/5/0".to_string()))
        .collect::<Vec<_>>();
    assert_eq!(seen, expected);
    Ok(())
}

#[tokio::test]
async fn candidate_pages_cover_exactly_the_original_unpaused_range() -> Result<()> {
    let db = OwnDb::connect_in_memory().await?;
    for i in 0..185i64 {
        let id = db.upsert_managed_file(&[i as u8; 32], 100 + i % 5).await?;
        let copies = if i == 2 { 145 } else { 1 };
        for n in 0..copies {
            db.upsert_file_location(id, &format!("/{i}/{n}"), i + 1, 1)
                .await?;
        }
    }
    sqlx::query("UPDATE managed_files SET paused=1 WHERE id%7=0")
        .execute(&db.pool)
        .await?;
    let mut expected = db
        .find_managed_files_in_size_range(101, 103)
        .await?
        .into_iter()
        .map(|c| (c.file_id, c.disk_path))
        .collect::<Vec<_>>();
    let mut range = db.candidate_range(101, 103, Scope::Current).await?.unwrap();
    let mut actual = Vec::new();
    loop {
        let page = range.page(&db).await?;
        let Some(last) = page.last() else { break };
        assert!(page.len() <= 64);
        range = range.after(last);
        // New locations inside and beyond the current group must not extend this pass.
        db.upsert_file_location(last.file_id, &format!("/new/{}", actual.len()), 9999, 1)
            .await?;
        actual.extend(page.into_iter().map(|c| (c.file_id, c.path)));
        assert!(actual.len() <= expected.len());
    }
    expected.sort();
    actual.sort();
    assert_eq!(actual, expected);
    Ok(())
}
