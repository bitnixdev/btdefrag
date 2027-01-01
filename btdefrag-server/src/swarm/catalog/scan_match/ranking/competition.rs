//! Keep one sample per unbound entry, regardless of how many files have
//! that size. A second hit releases the pair for full verification. Once
//! contested, an entry can never fall back to a single sample in this pass.
use super::{MatchOutcome, TargetSelection};

#[derive(Clone, Copy, Default)]
pub(super) enum Competition {
    #[default]
    Empty,
    Held {
        candidate: usize,
        piece: u32,
    },
    Contested,
}

impl Competition {
    /// The caller releases the ranking lock before reading either source.
    pub(super) fn hit(&mut self, candidate: usize, piece: u32) -> [Option<usize>; 2] {
        match *self {
            Self::Empty => {
                *self = Self::Held { candidate, piece };
                [None, None]
            }
            Self::Held {
                candidate: first, ..
            } => {
                *self = Self::Contested;
                [Some(first), Some(candidate)]
            }
            Self::Contested => [None, Some(candidate)],
        }
    }

    pub(super) fn single(self) -> Option<TargetSelection> {
        let Self::Held { candidate, piece } = self else {
            return None;
        };
        Some(TargetSelection::Direct {
            cand_idx: candidate,
            outcome: MatchOutcome::Sampled { piece },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn probes(mask: usize) -> Vec<Value> {
        let mut state = Competition::default();
        let mut hits = Vec::new();
        let mut verified = Vec::new();
        let mut trace = vec![json!({"state":{
            "held":false,"contested":false,"compare_first":false,"compare_current":false
        }})];
        // Deliberately different from order in the candidate list.
        for i in [3, 0, 5, 4, 2, 1] {
            let hit = mask & (1 << i) != 0;
            let due = if hit {
                hits.push(i);
                state.hit(i, 13)
            } else {
                [None, None]
            };
            verified.extend(due.into_iter().flatten());
            let held = state.single().map(|s| match s {
                TargetSelection::Direct {
                    cand_idx,
                    outcome: outcome @ MatchOutcome::Sampled { piece: 13 },
                } => {
                    assert_eq!(outcome.rank(), None);
                    cand_idx
                }
                _ => panic!("unexpected sample decision"),
            });
            if hits.len() == 1 {
                assert_eq!(held, Some(hits[0]));
                assert!(verified.is_empty());
            } else {
                assert!(held.is_none());
                assert_eq!(verified, hits);
            }
            trace.push(json!({"action":"probe","args":[hit],"state":{
                "held":held.is_some(),"contested":matches!(state,Competition::Contested),
                "compare_first":due[0].is_some(),"compare_current":due[1].is_some()
            }}));
        }
        trace
    }

    #[test]
    fn every_hit_is_compared_once_unless_it_is_alone() {
        for mask in 0..64 {
            probes(mask);
        }
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0003_competition() {
        crate::bep::conformance::trace_model("bep_0003_competition", 3, probes(0b110011));
    }
}
