//! Replay keyset pages using metadata only, except for the winning locations.
//! A cursor alone cannot detect an in-place edit or a newly eligible alias.
use super::{Arc, Candidate, HashMap, Result, Search, Winner};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    os::unix::fs::MetadataExt,
};

type Key = (i64, i64, i64);
type Evidence = BTreeMap<i32, (i64, Option<(u8, u32)>)>;

#[derive(Serialize, Deserialize)]
struct Saved {
    cursor: Key,
    prefix: [u8; 32],
    winners: Evidence,
}

pub(super) struct Prefix {
    digest: Sha256,
    replay: Option<Saved>,
    reread: BTreeSet<i64>,
}

fn evidence(winners: &HashMap<i32, Winner>) -> Evidence {
    winners
        .iter()
        .map(|(&index, w)| (index, (w.source.location_id, w.outcome.rank())))
        .collect()
}

pub(super) fn key(c: &Candidate) -> Key {
    (c.size, c.file_id, c.location_id)
}

impl Prefix {
    pub(super) fn new(search: &Search, saved: Option<String>) -> Self {
        // Attempt lifetime binds immutable authenticated metadata. Exact hits
        // can change which targets still need range matching on a later boot.
        let mut digest = Sha256::new();
        digest.update(b"non-exact-v1");
        for t in &search.targets {
            digest.update(t.file_index.to_le_bytes());
            digest.update(t.file_offset.to_le_bytes());
            digest.update(t.file_size.to_le_bytes());
            digest.update(
                t.proof
                    .authenticated_coverage_fingerprint(t.file_index, t.file_offset, t.file_size)
                    .to_le_bytes(),
            );
        }
        let replay: Option<Saved> = saved.and_then(|s| match serde_json::from_str(&s) {
            Ok(data) => Some(data),
            Err(e) => {
                log::warn!("discarding unreadable candidate checkpoint: {e}");
                None
            }
        });
        let reread = replay
            .iter()
            .flat_map(|s| s.winners.values().map(|w| w.0))
            .collect();
        Self {
            digest,
            replay,
            reread,
        }
    }

    pub(super) fn probe(&self, c: &Candidate) -> bool {
        self.replay.is_none() || self.reread.contains(&c.location_id)
    }

    pub(super) fn replaying(&self) -> bool {
        self.replay.is_some()
    }

    // False means some skipped loser could now be a winner. Start over.
    pub(super) fn accept(
        &mut self,
        cursor: Key,
        page: [u8; 32],
        winners: &HashMap<i32, Winner>,
    ) -> bool {
        self.digest.update(page);
        let Some(saved) = &self.replay else {
            return true;
        };
        if cursor < saved.cursor {
            return true;
        }
        if cursor != saved.cursor
            || saved.prefix != <[u8; 32]>::from(self.digest.clone().finalize())
            || saved.winners != evidence(winners)
        {
            return false;
        }
        self.replay = None;
        self.reread.clear();
        true
    }

    pub(super) fn saved(&self, cursor: Key, winners: &HashMap<i32, Winner>) -> Result<String> {
        Ok(serde_json::to_string(&Saved {
            cursor,
            prefix: self.digest.clone().finalize().into(),
            winners: evidence(winners),
        })?)
    }
}

#[test]
fn replay_only_probes_winners_until_the_validated_cursor() -> Result<()> {
    use super::{CandidateProof, MatchOutcome};
    let proof = Arc::new(CandidateProof::v1(16384, 32768, vec![[1; 20], [2; 20]]));
    let build = |index| {
        Search::build(proof.clone(), vec![(index, 0, 32768)])
            .unwrap()
            .0
    };
    let search = build(0);
    let candidate = |id| Candidate {
        size: 16384,
        file_id: 1,
        location_id: id,
        path: format!("alias-{id}"),
        verified_at: "2026".into(),
        v2_pieces_root: None,
    };
    for best in [1, 63, 64, 65, 128] {
        let winners = HashMap::from([(
            0,
            Winner {
                source: Arc::new(candidate(best)),
                outcome: MatchOutcome::Partial {
                    verified: 1,
                    total: 2,
                },
            },
        )]);
        let mut original = Prefix::new(&search, None);
        let mid = key(&candidate(64));
        let end = key(&candidate(128));
        assert!(original.accept(mid, [1; 32], &winners));
        assert!(original.accept(end, [2; 32], &winners));
        let saved = original.saved(end, &winners)?;
        for change in ["none", "target", "earlier", "winner", "cursor"] {
            let mut replay =
                Prefix::new(&build(i32::from(change == "target")), Some(saved.clone()));
            let probes: Vec<_> = (1..=128)
                .filter(|&id| replay.probe(&candidate(id)))
                .collect();
            assert_eq!(probes, [best]);
            assert!(replay.accept(
                mid,
                if change == "earlier" {
                    [3; 32]
                } else {
                    [1; 32]
                },
                &winners
            ));
            let empty = HashMap::new();
            let valid = replay.accept(
                if change == "cursor" {
                    key(&candidate(129))
                } else {
                    end
                },
                [2; 32],
                if change == "winner" { &empty } else { &winners },
            );
            assert_eq!(valid, change == "none");
            if valid {
                assert!(replay.probe(&candidate(129)))
            }
        }
    }
    Ok(())
}

// Include every ordering and eligibility field, plus physical identity before
// and after content checks. Never hold a database connection across stat calls.
pub(super) async fn stamp(page: &[Arc<Candidate>]) -> Result<Option<[u8; 32]>> {
    let rows = page.to_vec();
    tokio::task::spawn_blocking(move || {
        let mut digest = Sha256::new();
        for c in rows {
            let Ok(m) = std::fs::symlink_metadata(&c.path) else {
                return Ok(None);
            };
            if !m.is_file() || m.len() as i64 != c.size {
                return Ok(None);
            }
            digest.update(serde_json::to_vec(&(
                &*c,
                m.dev(),
                m.ino(),
                m.mtime(),
                m.mtime_nsec(),
                m.ctime(),
                m.ctime_nsec(),
            ))?);
        }
        Ok(Some(digest.finalize().into()))
    })
    .await?
}
