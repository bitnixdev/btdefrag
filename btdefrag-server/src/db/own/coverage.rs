//! Piece availability for scan targets. Layout construction already knows
//! absolute file offsets (including padding and implicit v2 alignment).
//! Keep those offsets authoritative; only batch the SQLite range counts.
use super::{MatchableTorrentFile, OwnDb};
use anyhow::{Context, Result};
use sqlx::types::Json;

const PAGE: usize = 256;

impl OwnDb {
    pub(super) async fn count_slot_pieces(
        &self,
        topic: &[u8],
        layout_size: i64,
        slots: &mut [MatchableTorrentFile],
    ) -> Result<()> {
        for page in slots.chunks_mut(PAGE) {
            let ranges: Vec<_> = page
                .iter()
                .enumerate()
                .filter_map(|(index, slot)| {
                    slot.current_disk_path.as_ref()?;
                    slot.bound_file_id?;
                    if slot.size <= 0 || slot.piece_length <= 0 {
                        return None;
                    }
                    let first = (slot.file_offset / slot.piece_length) as u32;
                    let end = slot.file_offset + slot.size;
                    let last = ((end - 1) / slot.piece_length) as u32;
                    // The torrent's last short piece can be wholly contained.
                    // A verified left/right edge never counts as an interior.
                    let inside = first + u32::from(slot.file_offset % slot.piece_length != 0);
                    let until =
                        last + u32::from(end == layout_size || end % slot.piece_length == 0);
                    Some((index, first, last, inside, until))
                })
                .collect();
            if ranges.is_empty() {
                continue;
            }
            // One indexed seek per interval, no GROUP BY spool of
            // pieces. A shared edge counts for each touching file.
            let rows = sqlx::query_as::<_, (i64, Json<(u32, u32, u32)>)>(
                "SELECT json_extract(span.value,'$[0]'),
                           (SELECT json_array(COALESCE(SUM(have=1),0),COUNT(*),
                              COUNT(*) FILTER (WHERE have=0
                                  AND piece_index>=json_extract(span.value,'$[3]')
                                  AND piece_index<json_extract(span.value,'$[4]')))
                            FROM torrent_pieces WHERE info_hash=?1
                            AND piece_index BETWEEN json_extract(span.value,'$[1]')
                                                AND json_extract(span.value,'$[2]'))
                         FROM json_each(?2) AS span",
            )
            .bind(topic)
            .bind(Json(&ranges))
            .fetch_all(&self.pool)
            .await
            .context("count scan slot pieces")?;
            for (i, Json((have, total, missing))) in rows {
                let slot = &mut page[i as usize];
                slot.have_pieces = have;
                slot.total_pieces = total;
                slot.missing_interior = missing > 0;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bep::bep_0052::metainfo::TorrentVersion;
    use crate::torrent::Metainfo;
    const P: usize = 16384;

    async fn layout(db: &OwnDb, sizes: &[usize]) -> Result<[u8; 20]> {
        let mut raw = b"d4:infod5:filesl".to_vec();
        for (i, size) in sizes.iter().enumerate() {
            let len = i.to_string().len();
            raw.extend(format!("d6:lengthi{size}e4:pathl{len}:{i}ee").as_bytes());
        }
        let count = sizes.iter().sum::<usize>().div_ceil(P);
        raw.extend(format!("e4:name1:x12:piece lengthi{P}e6:pieces{}:", count * 20).as_bytes());
        raw.extend(vec![7; count * 20]);
        raw.extend(b"ee");
        let meta = Metainfo::parse(&raw)?;
        db.register_manifest(&meta, &[1; 20], None, None).await?;
        sqlx::raw_sql(
            "INSERT INTO managed_files(content_sha256,size)
             SELECT randomblob(32),size FROM torrent_files ORDER BY file_index;
             INSERT INTO torrent_memberships(file_id,info_hash,file_index,path_in_torrent)
             SELECT file_index+1,info_hash,file_index,path FROM torrent_files;
             UPDATE torrent_files SET disk_path='/'||path;
             UPDATE torrent_pieces SET have=(piece_index%3<>1);",
        )
        .execute(&db.pool)
        .await?;
        Ok(meta.info_hash)
    }

    #[tokio::test]
    async fn shared_edges_alignment_holes_and_unbound_slots_match_individual_counts() -> Result<()>
    {
        let sizes: Vec<_> = [P - 1, 1, 0, 3 * P + 7, 16, P, 2 * P - 1]
            .into_iter()
            .cycle()
            .take(2 * PAGE + 37)
            .collect();
        let db = OwnDb::connect_in_memory().await?;
        let topic = layout(&db, &sizes).await?;
        sqlx::raw_sql(
            "UPDATE torrent_files SET is_padding=1 WHERE file_index%31=5;
             UPDATE torrent_files SET disk_path=NULL WHERE file_index%13=7;
             UPDATE torrent_files SET disk_path='' WHERE file_index%19=9;
             DELETE FROM torrent_memberships WHERE file_index%17=11;
             UPDATE managed_files SET paused=1 WHERE id%23=0;
             DELETE FROM torrent_pieces WHERE piece_index%41=17;",
        )
        .execute(&db.pool)
        .await?;
        for version in [
            TorrentVersion::V1Only,
            TorrentVersion::Hybrid,
            TorrentVersion::V2Only,
        ] {
            sqlx::query("UPDATE torrents SET meta_version=?")
                .bind(version.to_db_int())
                .execute(&db.pool)
                .await?;
            let slots = db.list_matchable_torrent_files().await?;
            assert_eq!(db.matchable_topic(&slots[0]).await?, slots);
            let mut offset = 0;
            let mut iter = slots.iter();
            for (i, &size) in sizes.iter().enumerate() {
                if version == TorrentVersion::V2Only && size > 0 {
                    offset = usize::next_multiple_of(offset, P);
                }
                let start = offset;
                offset += size;
                if i % 31 == 5 {
                    continue;
                }
                let slot = iter.next().unwrap();
                assert_eq!(
                    (slot.file_index, slot.file_offset),
                    (i as i32, start as i64)
                );
                let expected = if size == 0 || i % 13 == 7 || i % 19 == 9 || i % 17 == 11 {
                    (0, 0)
                } else {
                    db.count_have_pieces_range(
                        &topic,
                        (start / P) as u32,
                        ((offset - 1) / P) as u32,
                    )
                    .await?
                };
                assert_eq!(
                    (slot.have_pieces, slot.total_pieces),
                    expected,
                    "{version:?} slot {i}"
                );
                if version == TorrentVersion::V1Only {
                    let total = sizes.iter().sum::<usize>();
                    let missing = expected.1 > 0
                        && (start / P..offset.div_ceil(P)).any(|j| {
                            j * P >= start
                                && ((j + 1) * P).min(total) <= offset
                                && j % 3 == 1
                                && j % 41 != 17
                        });
                    assert_eq!(slot.missing_interior, missing, "slot {i}");
                }
            }
            assert!(iter.next().is_none());
        }
        Ok(())
    }

    #[tokio::test]
    #[ignore = "manual SQLite WAL range dispatch comparison"]
    async fn slot_count_latency() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let db = OwnDb::connect(&tmp.path().join("counts.sqlite")).await?;
        let topic = layout(&db, &vec![P + 1; 2049]).await?;
        let mut slots = db.list_matchable_torrent_files().await?;
        for n in [1, 32, 256, 2049] {
            let mut expected = Vec::new();
            for batch in [false, true, true, false, false, true, true, false] {
                let start = tokio::time::Instant::now();
                if batch {
                    db.count_slot_pieces(&topic, (2049 * (P + 1)) as i64, &mut slots[..n])
                        .await?;
                } else {
                    for slot in &mut slots[..n] {
                        let first = (slot.file_offset / slot.piece_length) as u32;
                        let last = ((slot.file_offset + slot.size - 1) / slot.piece_length) as u32;
                        (slot.have_pieces, slot.total_pieces) =
                            db.count_have_pieces_range(&topic, first, last).await?;
                    }
                }
                let us = start.elapsed().as_micros();
                let counts: Vec<_> = slots[..n]
                    .iter()
                    .map(|s| (s.have_pieces, s.total_pieces))
                    .collect();
                if expected.is_empty() {
                    expected = counts;
                } else {
                    assert_eq!(counts, expected);
                }
                eprintln!("slots={n} batch={batch} us={us}");
            }
        }
        Ok(())
    }
}
