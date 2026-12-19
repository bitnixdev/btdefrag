//! The local catalog persists both BEP 38 hint locations. Previously seen
//! outer hints survive tracker changes and metadata restoration from info.
use super::{DownloadInput, OwnDb, detach::RegisteredFile};
use crate::bep::bep_0038::{FileHints, Hint};
use crate::bep::bep_0052::metainfo::TorrentVersion;
use crate::storage::layout::{TorrentFile, TorrentLayout};
use anyhow::{Result, ensure};
use sqlx::SqliteConnection;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

type Topic = [u8; 20];

impl DownloadInput {
    pub(crate) fn including_envelope(self, raw: &[u8]) -> Self {
        Self {
            local_hints: self.local_hints.including(raw),
            ..self
        }
    }
}

impl OwnDb {
    pub(crate) async fn record_hints(&self, topic: &Topic, hints: &FileHints) -> Result<()> {
        if hints.into_iter().len() == 0 {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        Self::insert_hints(&mut tx, topic, hints).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(super) async fn insert_hints(
        conn: &mut SqliteConnection,
        topic: &Topic,
        hints: &FileHints,
    ) -> Result<()> {
        let mut values = hints.into_iter();
        while values.len() > 0 {
            let mut query = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
                "INSERT INTO torrent_hints(info_hash,kind,value) ",
            );
            query.push_values(values.by_ref().take(300), |mut row, hint| {
                let (kind, key) = match hint {
                    Hint::Similar(raw) => (0, raw),
                    Hint::Collection(raw) => (1, raw),
                };
                row.push_bind(topic.as_slice())
                    .push_bind(kind)
                    .push_bind(key);
            });
            query
                .push(" ON CONFLICT DO NOTHING")
                .build()
                .execute(&mut *conn)
                .await?;
        }
        Ok(())
    }

    /// Direct and inverse references both accept the wire identity and a
    /// BEP 52 full digest. Collections are byte-exact and never transitive.
    pub(crate) async fn hinted_torrents(&self, topic: &Topic) -> Result<Vec<Topic>> {
        let rows=sqlx::query_scalar::<_,Vec<u8>>(
            "WITH related(hash) AS (
                SELECT t.info_hash FROM torrent_hints h JOIN torrents t
                 ON h.value=t.info_hash OR h.value=t.info_hash_v2 OR h.value=substr(t.info_hash_v2,1,20)
                WHERE h.info_hash=?1 AND h.kind=0
                UNION
                SELECT h.info_hash FROM torrents t JOIN torrent_hints h
                 ON h.value=t.info_hash OR h.value=t.info_hash_v2 OR h.value=substr(t.info_hash_v2,1,20)
                WHERE t.info_hash=?1 AND h.kind=0
                UNION
                SELECT b.info_hash FROM torrent_hints a JOIN torrent_hints b USING(kind,value)
                WHERE a.info_hash=?1 AND a.kind=1
            )
            SELECT hash FROM related WHERE hash<>?1 AND EXISTS
            (SELECT 1 FROM torrent_memberships tm WHERE tm.info_hash=hash)")
            .bind(topic.as_slice()).fetch_all(&self.pool).await?;
        Ok(rows
            .into_iter()
            .filter_map(|raw| raw.try_into().ok())
            .collect())
    }

    pub(crate) async fn hint_target(&self, topic: &Topic, index: i32) -> Result<HintTarget> {
        let (path, root, layer) = sqlx::query_as::<_, (String, Option<Vec<u8>>, Option<Vec<u8>>)>(
            "SELECT tf.path,tf.pieces_root,l.layer_hashes FROM torrent_files tf
             LEFT JOIN torrent_piece_layers l USING(info_hash,file_index)
             WHERE tf.info_hash=?1 AND tf.file_index=?2",
        )
        .bind(topic.as_slice())
        .bind(index)
        .fetch_one(&self.pool)
        .await?;
        Ok(HintTarget {
            path: path.into(),
            root,
            layer,
        })
    }

    async fn catalog_entries(&self, topic: &Topic) -> Result<Vec<StoredCopy>> {
        Ok(sqlx::query_as::<_, StoredCopy>(
            "SELECT tf.file_index,tf.path,tf.size,tf.is_padding,tf.pieces_root,
                    mf.id AS file_id,mf.content_sha256 AS digest,fl.path AS disk_path,
                    fl.inode,fl.device
             FROM torrent_files tf
             LEFT JOIN torrent_memberships tm USING(info_hash,file_index)
             LEFT JOIN managed_files mf ON mf.id=tm.file_id AND mf.size=tf.size
             LEFT JOIN file_locations fl ON fl.file_id=mf.id
             WHERE tf.info_hash=?1
             ORDER BY tf.file_index,(fl.path=tf.disk_path) DESC,fl.verified_at DESC,fl.id ASC",
        )
        .bind(topic.as_slice())
        .fetch_all(&self.pool)
        .await?)
    }

    /// Registration only needs a candidate order. Avoid loading every
    /// neighboring torrent's piece table before a seed's own verification.
    pub(crate) async fn seed_candidates(&self, topic: &Topic) -> Result<SeedCandidates> {
        let mut names = HashMap::<_, Vec<PathBuf>>::new();
        for other in self.hinted_torrents(topic).await? {
            for entry in self.catalog_entries(&other).await? {
                if !entry.is_padding
                    && let Some(file) = entry.registered().await
                {
                    names
                        .entry((file.file_id, file.path))
                        .or_default()
                        .push(file.name);
                }
            }
        }
        Ok(SeedCandidates(names))
    }

    /// Paths come exclusively from the local store. A missing neighbor
    /// keeps its declared extent so a partial boundary can never pass for a
    /// complete piece. Re-check device and inode before opening candidates.
    pub(crate) async fn hinted_source(&self, topic: Topic) -> Result<Option<LocalTorrent>> {
        let Some(row) = self.get_torrent_info(&topic).await? else {
            return Ok(None);
        };
        ensure!(row.piece_length > 0, "invalid piece size");
        let mut entries = self.catalog_entries(&topic).await?.into_iter().peekable();
        let mut files = Vec::new();
        let mut copies = Vec::new();
        while let Some(first) = entries.peek() {
            let mut file = TorrentFile {
                file_index: first.file_index,
                path: first.path.clone(),
                size: first.size,
                disk_path: String::new(),
                is_padding: first.is_padding,
            };
            let start = copies.len();
            while let Some(entry) = entries.next_if(|item| item.file_index == file.file_index) {
                if !file.is_padding
                    && let Some(copy) = entry.registered().await
                {
                    copies.push(copy);
                }
            }
            if let Some((preferred, others)) = copies[start..].split_first() {
                file.disk_path = preferred.boundary_path(others).await?;
            }
            files.push(file);
        }
        if copies.is_empty() {
            return Ok(None);
        }
        let layout = TorrentLayout::from_resolved(topic, row.piece_length, row.meta_version, files);
        let mut v1 = HashMap::new();
        if row.meta_version == TorrentVersion::Merkle {
            // Selected files persist BEP 30 paths. Only authenticated
            // leaves can suggest a matching boundary to another torrent.
            let Ok(tree) = self
                .merkle_tree(&layout, row.info_dict.as_deref(), row.piece_length)
                .await
            else {
                return Ok(None);
            };
            for index in 0..tree.piece_count() {
                if let Some(hash) = tree.authenticated_leaf(index) {
                    v1.entry(hash).or_insert_with(Vec::new).push(index);
                }
            }
        } else if row.meta_version != TorrentVersion::V2Only {
            for (index, hash) in self.get_piece_hashes(&topic).await? {
                if hash != [0; 20]
                    && let Ok(index) = u32::try_from(index)
                {
                    v1.entry(hash).or_insert_with(Vec::new).push(index);
                }
            }
        }
        let mut v2 = HashMap::new();
        if row.meta_version.has_v2() {
            let layers: HashMap<_, _> = self
                .get_all_piece_layers(&topic)
                .await?
                .into_iter()
                .collect();
            for file in &copies {
                let Some(root) = &file.root else { continue };
                let Some(entry) = layout.files.get(file.index as usize) else {
                    continue;
                };
                if entry.disk_path != Path::new(&file.path) {
                    continue;
                }
                let first = entry.offset_in_torrent / row.piece_length;
                let keys = layers.get(root).unwrap_or(root);
                for (offset, hash) in keys.chunks_exact(32).enumerate() {
                    let index = u32::try_from(first + offset as i64)?;
                    v2.entry(<[u8; 32]>::try_from(hash)?)
                        .or_insert_with(Vec::new)
                        .push(index);
                }
            }
        }
        Ok(Some(LocalTorrent {
            copies,
            layout,
            v1,
            v2,
        }))
    }
}

#[derive(sqlx::FromRow)]
struct StoredCopy {
    file_index: i32,
    path: String,
    size: i64,
    is_padding: bool,
    pieces_root: Option<Vec<u8>>,
    file_id: Option<i64>,
    digest: Option<Vec<u8>>,
    disk_path: Option<String>,
    inode: Option<i64>,
    device: Option<i64>,
}

impl StoredCopy {
    async fn registered(self) -> Option<CopyOnDisk> {
        let copy = CopyOnDisk {
            file_id: self.file_id?,
            index: self.file_index,
            name: self.path.into(),
            size: self.size,
            path: self.disk_path?,
            inode: self.inode?,
            device: self.device?,
            digest: self.digest?.try_into().ok()?,
            root: self.pieces_root,
        };
        copy.registration().present().await.then_some(copy)
    }
}

pub(crate) struct CopyOnDisk {
    file_id: i64,
    index: i32,
    name: PathBuf,
    size: i64,
    path: String,
    inode: i64,
    device: i64,
    digest: [u8; 32],
    root: Option<Vec<u8>>,
}

impl CopyOnDisk {
    fn registration(&self) -> RegisteredFile<'_> {
        RegisteredFile {
            path: &self.path,
            size: self.size,
            inode: self.inode,
            device: self.device,
        }
    }

    /// A boundary may need bytes from an unselected neighbor. A same-size
    /// edit keeps the inode. Prefer an intact copy when one exists, retaining
    /// all locations for individual piece verification and partial reuse.
    async fn boundary_path(&self, others: &[Self]) -> Result<String> {
        if others
            .iter()
            .any(|copy| (copy.device, copy.inode) != (self.device, self.inode))
        {
            for copy in std::iter::once(self).chain(others) {
                if copy.registration().matches(&copy.digest).await? {
                    return Ok(copy.path.clone());
                }
            }
        }
        Ok(self.path.clone())
    }

    fn named(&self, path: &Path) -> bool {
        self.name.file_name() == path.file_name()
    }

    pub(crate) async fn linked(
        &self,
        target: &Path,
        size: i64,
    ) -> Option<crate::storage::output::OutputFile> {
        if size != self.size {
            return None;
        }
        crate::storage::output::OutputFile::linked(
            target,
            Path::new(&self.path),
            self.size as u64,
            self.digest,
        )
        .await
        .ok()
    }

    /// Compare from both ends. A prefix edit leaves suffixes aligned to
    /// the new end, and an insertion can preserve data on either side.
    pub(crate) async fn trial(
        &self,
        offset: u64,
        length: u32,
        from_end: bool,
        total: u64,
    ) -> Option<Vec<u8>> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let size = self.size as u64;
        let start = if from_end {
            if size == total {
                return None;
            }
            size.checked_sub(total.checked_sub(offset)?)?
        } else {
            offset
        };
        if start.checked_add(length as u64)? > size {
            return None;
        }
        let mut file = tokio::fs::File::open(&self.path).await.ok()?;
        file.seek(std::io::SeekFrom::Start(start)).await.ok()?;
        let mut data = Vec::new();
        data.try_reserve_exact(length as usize).ok()?;
        data.resize(length as usize, 0);
        file.read_exact(&mut data).await.ok()?;
        Some(data)
    }
}

pub(crate) struct HintTarget {
    path: PathBuf,
    root: Option<Vec<u8>>,
    layer: Option<Vec<u8>>,
}
impl HintTarget {
    pub(crate) fn suggests(&self, file: &CopyOnDisk) -> bool {
        file.named(&self.path) || (self.root.is_some() && self.root == file.root)
    }
    pub(crate) fn merkle_hash(&self, index: u32) -> Option<[u8; 32]> {
        let start = (index as usize).checked_mul(32)?;
        self.layer
            .as_ref()
            .or(self.root.as_ref())?
            .get(start..start.checked_add(32)?)?
            .try_into()
            .ok()
    }
}

pub(crate) struct LocalTorrent {
    copies: Vec<CopyOnDisk>,
    layout: TorrentLayout,
    v1: HashMap<[u8; 20], Vec<u32>>,
    v2: HashMap<[u8; 32], Vec<u32>>,
}
impl LocalTorrent {
    pub(crate) fn locations(&self) -> impl Iterator<Item = &CopyOnDisk> {
        self.copies.iter()
    }
    pub(crate) fn matching(
        &self,
        v1: Option<[u8; 20]>,
        v2: Option<[u8; 32]>,
    ) -> impl Iterator<Item = u32> + '_ {
        v1.and_then(|key| self.v1.get(&key))
            .into_iter()
            .chain(v2.and_then(|key| self.v2.get(&key)))
            .flatten()
            .copied()
    }
    pub(crate) async fn read(&self, index: u32, length: u32) -> Option<Vec<u8>> {
        self.layout.read_block(index, 0, length).await.ok()
    }
}

pub(crate) struct SeedCandidates(HashMap<(i64, String), Vec<PathBuf>>);

impl SeedCandidates {
    /// Preserve the store's prior order for ties. All candidates are still
    /// subject to the seeding coordinator's piece verification.
    pub(crate) fn preferred<'a>(
        &self,
        path: &str,
        candidates: &'a [(i64, String)],
    ) -> Option<&'a (i64, String)> {
        if self.0.is_empty() {
            return candidates.first();
        }
        let name = Path::new(path).file_name();
        candidates
            .iter()
            .min_by_key(|candidate| match self.0.get(*candidate) {
                Some(names) if names.iter().any(|n| n.file_name() == name) => 0,
                Some(_) => 1,
                None => 2,
            })
    }
}
