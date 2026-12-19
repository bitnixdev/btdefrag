//! BEP 12: Multitracker Metadata Extension
//!
//! Tiered announce list with per-BEP-12 semantics:
//! - Tiers processed sequentially (all URLs in tier N before tier N+1)
//! - URLs within a tier shuffled on construction
//! - Successful tracker moved to front of its tier
//! - If announce_list present, announce field is ignored

mod tiers;
pub use tiers::TrackerTiers;

use rand::seq::SliceRandom;
use std::fmt;

/// A single tracker URL within a tier, with its last-known outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TrackerEntry {
    url: String,
}

/// A tier of trackers. All URLs in a tier are interchangeable and should be
/// tried before moving to the next tier.
#[derive(Debug, Clone)]
struct Tier {
    trackers: Vec<TrackerEntry>,
}

/// Events produced by announce operations, consumed by the AnnounceList
/// to update internal ordering.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnnounceOutcome {
    /// Tracker responded successfully — move to front of its tier.
    Success { url: String },
    /// Tracker failed — no reordering, try next in tier.
    Failure { url: String },
}

/// Tiered announce list implementing BEP 12 semantics.
///
/// Query side: `iter_urls()` yields URLs in tier-order (all of tier 0, then
/// all of tier 1, etc.). Within each tier, the order reflects shuffling +
/// success-to-front reordering.
///
/// Command side: `apply(AnnounceOutcome)` updates internal ordering based
/// on announce results.
#[derive(Debug, Clone)]
pub struct AnnounceList {
    tiers: Vec<Tier>,
}

impl AnnounceList {
    /// Build from the raw `announce` and `announce_list` fields of a torrent.
    ///
    /// Per BEP 12: if `announce_list` is present, `announce` is ignored.
    /// If `announce_list` is absent or empty, falls back to `announce`.
    /// URLs within each tier are shuffled on construction.
    pub fn from_torrent(announce: Option<&str>, announce_list: Option<&[Vec<String>]>) -> Self {
        let tiers = match announce_list {
            Some(list) if !list.is_empty() => {
                let mut rng = rand::rng();
                list.iter()
                    .filter(|tier| !tier.is_empty())
                    .map(|tier| {
                        let mut trackers: Vec<TrackerEntry> = tier
                            .iter()
                            .map(|url| TrackerEntry { url: url.clone() })
                            .collect();
                        trackers.shuffle(&mut rng);
                        Tier { trackers }
                    })
                    .collect()
            }
            _ => {
                // No announce_list — fall back to single announce URL as sole tier
                match announce {
                    Some(url) if !url.is_empty() => {
                        vec![Tier {
                            trackers: vec![TrackerEntry {
                                url: url.to_string(),
                            }],
                        }]
                    }
                    _ => vec![],
                }
            }
        };
        Self { tiers }
    }

    /// Build from pre-structured tiers (e.g., loaded from database).
    /// URLs within each tier are shuffled per BEP 12 spec.
    pub fn from_tiers(tiers: Vec<Vec<String>>) -> Self {
        let mut rng = rand::rng();
        let tiers = tiers
            .into_iter()
            .filter(|t| !t.is_empty())
            .map(|tier| {
                let mut trackers: Vec<TrackerEntry> =
                    tier.into_iter().map(|url| TrackerEntry { url }).collect();
                trackers.shuffle(&mut rng);
                Tier { trackers }
            })
            .collect();
        Self { tiers }
    }

    /// Serialize back to tier structure (for database storage).
    /// Returns the current URL ordering (includes any success-to-front reordering).
    pub fn to_tiers(&self) -> Vec<Vec<String>> {
        self.tiers
            .iter()
            .map(|tier| tier.trackers.iter().map(|e| e.url.clone()).collect())
            .collect()
    }

    /// Build from raw tiers without shuffling (for deterministic tests).
    #[cfg(test)]
    pub fn from_tiers_unshuffled(tiers: Vec<Vec<String>>) -> Self {
        let tiers = tiers
            .into_iter()
            .filter(|t| !t.is_empty())
            .map(|tier| Tier {
                trackers: tier.into_iter().map(|url| TrackerEntry { url }).collect(),
            })
            .collect();
        Self { tiers }
    }

    /// Query: iterate all tracker URLs in BEP 12 order.
    /// Yields (tier_index, url) pairs. All URLs from tier 0 first,
    /// then tier 1, etc.
    pub fn iter_urls(&self) -> impl Iterator<Item = (usize, &str)> {
        self.tiers.iter().enumerate().flat_map(|(tier_idx, tier)| {
            tier.trackers
                .iter()
                .map(move |entry| (tier_idx, entry.url.as_str()))
        })
    }

    /// Snapshot one round so successful announces only reorder the next round.
    pub fn round(&self) -> Vec<(usize, String)> {
        self.iter_urls()
            .map(|(tier, url)| (tier, url.to_owned()))
            .collect()
    }

    /// Query: flat list of all URLs (for backward compatibility with code
    /// that doesn't need tier info).
    pub fn all_urls(&self) -> Vec<String> {
        self.tiers
            .iter()
            .flat_map(|tier| tier.trackers.iter().map(|e| e.url.clone()))
            .collect()
    }

    /// Query: number of tiers.
    pub fn tier_count(&self) -> usize {
        self.tiers.len()
    }

    /// Query: total number of tracker URLs across all tiers.
    pub fn url_count(&self) -> usize {
        self.tiers.iter().map(|t| t.trackers.len()).sum()
    }

    /// Query: URLs in a specific tier, in current order.
    pub fn tier_urls(&self, tier_index: usize) -> Option<Vec<&str>> {
        self.tiers
            .get(tier_index)
            .map(|t| t.trackers.iter().map(|e| e.url.as_str()).collect())
    }

    /// Query: is the list empty (no tiers or all tiers empty)?
    pub fn is_empty(&self) -> bool {
        self.tiers.is_empty()
    }

    /// Command: apply an announce outcome to update tier ordering.
    ///
    /// On success: the tracker URL is moved to the front of its tier,
    /// per BEP 12 spec ("if a connection with a tracker is successful,
    /// it will be moved to the front of the tier").
    ///
    /// On failure: no reordering (the next URL in the tier will be tried).
    pub fn apply(&mut self, outcome: AnnounceOutcome) {
        match outcome {
            AnnounceOutcome::Success { ref url } => {
                self.promote_to_front(url);
            }
            AnnounceOutcome::Failure { .. } => {
                // No reordering on failure — BEP 12 only specifies
                // success-to-front behavior.
            }
        }
    }

    /// Move the given URL to position 0 within its tier.
    fn promote_to_front(&mut self, url: &str) {
        for tier in &mut self.tiers {
            if let Some(pos) = tier.trackers.iter().position(|e| e.url == url) {
                if pos > 0 {
                    let entry = tier.trackers.remove(pos);
                    tier.trackers.insert(0, entry);
                }
                return;
            }
        }
    }
}

impl fmt::Display for AnnounceList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, tier) in self.tiers.iter().enumerate() {
            if i > 0 {
                write!(f, " | ")?;
            }
            let urls: Vec<&str> = tier.trackers.iter().map(|e| e.url.as_str()).collect();
            write!(f, "[{}]", urls.join(", "))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // Construction / Query tests
    // -----------------------------------------------------------------------

    #[test]
    fn from_torrent_announce_list_ignores_announce() {
        // BEP 12: "the client will ignore the 'announce' key and only use
        // the URLs in 'announce-list'"
        let list = AnnounceList::from_tiers_unshuffled(vec![vec![
            "http://tier1-a.example.com/announce".into(),
        ]]);
        // The announce URL should NOT appear
        let urls = list.all_urls();
        assert_eq!(urls.len(), 1);
        assert_eq!(urls[0], "http://tier1-a.example.com/announce");
    }

    #[test]
    fn from_torrent_with_announce_list_present_ignores_announce_field() {
        let announce_list = vec![vec!["http://tracker1.example.com/announce".to_string()]];
        let list = AnnounceList::from_torrent(
            Some("http://old-announce.example.com/announce"),
            Some(&announce_list),
        );
        let urls = list.all_urls();
        // Should only contain the announce_list URL, not the announce URL
        assert_eq!(urls.len(), 1);
        assert_eq!(urls[0], "http://tracker1.example.com/announce");
    }

    #[test]
    fn from_torrent_no_announce_list_falls_back_to_announce() {
        let list = AnnounceList::from_torrent(Some("http://fallback.example.com/announce"), None);
        assert_eq!(list.tier_count(), 1);
        assert_eq!(list.url_count(), 1);
        assert_eq!(
            list.all_urls(),
            vec!["http://fallback.example.com/announce"]
        );
    }

    #[test]
    fn from_torrent_empty_announce_list_falls_back_to_announce() {
        let empty: Vec<Vec<String>> = vec![];
        let list =
            AnnounceList::from_torrent(Some("http://fallback.example.com/announce"), Some(&empty));
        assert_eq!(list.tier_count(), 1);
        assert_eq!(
            list.all_urls(),
            vec!["http://fallback.example.com/announce"]
        );
    }

    #[test]
    fn from_torrent_neither_announce_nor_list() {
        let list = AnnounceList::from_torrent(None, None);
        assert!(list.is_empty());
        assert_eq!(list.tier_count(), 0);
        assert_eq!(list.url_count(), 0);
    }

    #[test]
    fn from_torrent_empty_announce_no_list() {
        let list = AnnounceList::from_torrent(Some(""), None);
        assert!(list.is_empty());
    }

    #[test]
    fn empty_tiers_filtered_out() {
        let list = AnnounceList::from_tiers_unshuffled(vec![
            vec![],
            vec!["http://a.example.com/announce".into()],
            vec![],
        ]);
        assert_eq!(list.tier_count(), 1);
        assert_eq!(list.url_count(), 1);
    }

    // -----------------------------------------------------------------------
    // BEP 12 Example 1: sequential tiers (standard trackers)
    // d['announce-list'] = [ [tracker1], [backup1], [backup2] ]
    // -----------------------------------------------------------------------

    #[test]
    fn bep12_example1_sequential_tiers() {
        let list = AnnounceList::from_tiers_unshuffled(vec![
            vec!["http://tracker1.example.com/announce".into()],
            vec!["http://backup1.example.com/announce".into()],
            vec!["http://backup2.example.com/announce".into()],
        ]);
        assert_eq!(list.tier_count(), 3);

        let ordered: Vec<(usize, &str)> = list.iter_urls().collect();
        assert_eq!(ordered[0], (0, "http://tracker1.example.com/announce"));
        assert_eq!(ordered[1], (1, "http://backup1.example.com/announce"));
        assert_eq!(ordered[2], (2, "http://backup2.example.com/announce"));
    }

    // -----------------------------------------------------------------------
    // BEP 12 Example 2: single tier with multiple trackers (load balancing)
    // d['announce-list'] = [[ tracker1, tracker2, tracker3 ]]
    // -----------------------------------------------------------------------

    #[test]
    fn bep12_example2_single_tier_all_tried() {
        let list = AnnounceList::from_tiers_unshuffled(vec![vec![
            "http://tracker1.example.com/announce".into(),
            "http://tracker2.example.com/announce".into(),
            "http://tracker3.example.com/announce".into(),
        ]]);
        assert_eq!(list.tier_count(), 1);
        assert_eq!(list.url_count(), 3);

        // All 3 are in tier 0
        let tier_0 = list.tier_urls(0).unwrap();
        assert_eq!(tier_0.len(), 3);
    }

    #[test]
    fn bep12_example2_success_moves_to_front() {
        // "if tracker1 cannot be reached, try tracker2. If tracker2 can be
        // reached, the list is now: tracker2, tracker1, tracker3"
        let mut list = AnnounceList::from_tiers_unshuffled(vec![vec![
            "http://tracker1.example.com/announce".into(),
            "http://tracker2.example.com/announce".into(),
            "http://tracker3.example.com/announce".into(),
        ]]);

        // tracker1 fails
        list.apply(AnnounceOutcome::Failure {
            url: "http://tracker1.example.com/announce".into(),
        });
        // tracker2 succeeds
        list.apply(AnnounceOutcome::Success {
            url: "http://tracker2.example.com/announce".into(),
        });

        let tier_0 = list.tier_urls(0).unwrap();
        assert_eq!(tier_0[0], "http://tracker2.example.com/announce");
        assert_eq!(tier_0[1], "http://tracker1.example.com/announce");
        assert_eq!(tier_0[2], "http://tracker3.example.com/announce");
    }

    #[test]
    fn bep12_example2_later_success_reorders_again() {
        // "If later neither tracker2 nor tracker1 can be reached, but
        // tracker3 responds, then the list will be changed to:
        // tracker3, tracker2, tracker1"
        let mut list = AnnounceList::from_tiers_unshuffled(vec![vec![
            "http://tracker1.example.com/announce".into(),
            "http://tracker2.example.com/announce".into(),
            "http://tracker3.example.com/announce".into(),
        ]]);

        // First round: tracker2 succeeds → [t2, t1, t3]
        list.apply(AnnounceOutcome::Success {
            url: "http://tracker2.example.com/announce".into(),
        });

        // Second round: tracker3 succeeds → [t3, t2, t1]
        list.apply(AnnounceOutcome::Failure {
            url: "http://tracker2.example.com/announce".into(),
        });
        list.apply(AnnounceOutcome::Failure {
            url: "http://tracker1.example.com/announce".into(),
        });
        list.apply(AnnounceOutcome::Success {
            url: "http://tracker3.example.com/announce".into(),
        });

        let tier_0 = list.tier_urls(0).unwrap();
        assert_eq!(tier_0[0], "http://tracker3.example.com/announce");
        assert_eq!(tier_0[1], "http://tracker2.example.com/announce");
        assert_eq!(tier_0[2], "http://tracker1.example.com/announce");
    }

    // -----------------------------------------------------------------------
    // BEP 12 Example 3: mixed tiers
    // d['announce-list'] = [ [ tracker1, tracker2 ], [backup1] ]
    // -----------------------------------------------------------------------

    #[test]
    fn bep12_example3_mixed_tiers_ordering() {
        let list = AnnounceList::from_tiers_unshuffled(vec![
            vec![
                "http://tracker1.example.com/announce".into(),
                "http://tracker2.example.com/announce".into(),
            ],
            vec!["http://backup1.example.com/announce".into()],
        ]);

        assert_eq!(list.tier_count(), 2);
        assert_eq!(list.url_count(), 3);

        let ordered: Vec<(usize, &str)> = list.iter_urls().collect();
        // Tier 0 first, then tier 1
        assert_eq!(ordered[0].0, 0);
        assert_eq!(ordered[1].0, 0);
        assert_eq!(ordered[2].0, 1);
        assert_eq!(ordered[2].1, "http://backup1.example.com/announce");
    }

    #[test]
    fn bep12_example3_success_in_tier_doesnt_affect_other_tiers() {
        let mut list = AnnounceList::from_tiers_unshuffled(vec![
            vec![
                "http://tracker1.example.com/announce".into(),
                "http://tracker2.example.com/announce".into(),
            ],
            vec![
                "http://backup1.example.com/announce".into(),
                "http://backup2.example.com/announce".into(),
            ],
        ]);

        // Success in tier 0 reorders only tier 0
        list.apply(AnnounceOutcome::Success {
            url: "http://tracker2.example.com/announce".into(),
        });

        let tier_0 = list.tier_urls(0).unwrap();
        assert_eq!(tier_0[0], "http://tracker2.example.com/announce");
        assert_eq!(tier_0[1], "http://tracker1.example.com/announce");

        // Tier 1 unchanged
        let tier_1 = list.tier_urls(1).unwrap();
        assert_eq!(tier_1[0], "http://backup1.example.com/announce");
        assert_eq!(tier_1[1], "http://backup2.example.com/announce");
    }

    // -----------------------------------------------------------------------
    // Shuffling test (statistical — verifies randomization happens)
    // -----------------------------------------------------------------------

    #[test]
    fn from_torrent_shuffles_within_tiers() {
        // With 6 URLs, the probability of the same order 10 times is (1/6!)^9 ≈ 0
        let urls: Vec<String> = (0..6)
            .map(|i| format!("http://tracker{i}.example.com/announce"))
            .collect();
        let announce_list = vec![urls.clone()];

        let mut saw_different_order = false;
        let first = AnnounceList::from_torrent(None, Some(&announce_list));
        let first_order = first.all_urls();

        for _ in 0..20 {
            let list = AnnounceList::from_torrent(None, Some(&announce_list));
            if list.all_urls() != first_order {
                saw_different_order = true;
                break;
            }
        }

        assert!(
            saw_different_order,
            "20 constructions all produced the same order — shuffling is likely broken"
        );
    }

    // -----------------------------------------------------------------------
    // Command idempotency / edge cases
    // -----------------------------------------------------------------------

    #[test]
    fn promote_already_front_is_noop() {
        let mut list = AnnounceList::from_tiers_unshuffled(vec![vec![
            "http://a.example.com/announce".into(),
            "http://b.example.com/announce".into(),
        ]]);

        list.apply(AnnounceOutcome::Success {
            url: "http://a.example.com/announce".into(),
        });

        let tier_0 = list.tier_urls(0).unwrap();
        assert_eq!(tier_0[0], "http://a.example.com/announce");
        assert_eq!(tier_0[1], "http://b.example.com/announce");
    }

    #[test]
    fn promote_unknown_url_is_noop() {
        let mut list =
            AnnounceList::from_tiers_unshuffled(vec![vec!["http://a.example.com/announce".into()]]);

        // Should not panic or modify anything
        list.apply(AnnounceOutcome::Success {
            url: "http://unknown.example.com/announce".into(),
        });

        assert_eq!(
            list.tier_urls(0).unwrap(),
            vec!["http://a.example.com/announce"]
        );
    }

    #[test]
    fn failure_does_not_reorder() {
        let mut list = AnnounceList::from_tiers_unshuffled(vec![vec![
            "http://a.example.com/announce".into(),
            "http://b.example.com/announce".into(),
            "http://c.example.com/announce".into(),
        ]]);

        list.apply(AnnounceOutcome::Failure {
            url: "http://a.example.com/announce".into(),
        });
        list.apply(AnnounceOutcome::Failure {
            url: "http://b.example.com/announce".into(),
        });

        let tier_0 = list.tier_urls(0).unwrap();
        assert_eq!(
            tier_0,
            vec![
                "http://a.example.com/announce",
                "http://b.example.com/announce",
                "http://c.example.com/announce",
            ]
        );
    }

    // -----------------------------------------------------------------------
    // Display
    // -----------------------------------------------------------------------

    #[test]
    fn display_format() {
        let list = AnnounceList::from_tiers_unshuffled(vec![
            vec!["http://a.example.com".into(), "http://b.example.com".into()],
            vec!["http://backup.example.com".into()],
        ]);
        let s = format!("{list}");
        assert_eq!(
            s,
            "[http://a.example.com, http://b.example.com] | [http://backup.example.com]"
        );
    }

    #[test]
    fn display_empty() {
        let list = AnnounceList::from_tiers_unshuffled(vec![]);
        assert_eq!(format!("{list}"), "");
    }

    // -----------------------------------------------------------------------
    // iter_urls yields correct tier indices
    // -----------------------------------------------------------------------

    #[test]
    fn iter_urls_tier_indices_correct() {
        let list = AnnounceList::from_tiers_unshuffled(vec![
            vec![
                "http://t0a.example.com".into(),
                "http://t0b.example.com".into(),
            ],
            vec!["http://t1a.example.com".into()],
            vec![
                "http://t2a.example.com".into(),
                "http://t2b.example.com".into(),
                "http://t2c.example.com".into(),
            ],
        ]);

        let items: Vec<(usize, &str)> = list.iter_urls().collect();
        assert_eq!(items.len(), 6);
        assert_eq!(items[0].0, 0);
        assert_eq!(items[1].0, 0);
        assert_eq!(items[2].0, 1);
        assert_eq!(items[3].0, 2);
        assert_eq!(items[4].0, 2);
        assert_eq!(items[5].0, 2);
    }

    // -----------------------------------------------------------------------
    // Multiple successive promotions within same tier
    // -----------------------------------------------------------------------

    #[test]
    fn multiple_promotions_cycle_through_tier() {
        let mut list = AnnounceList::from_tiers_unshuffled(vec![vec![
            "http://a.example.com".into(),
            "http://b.example.com".into(),
            "http://c.example.com".into(),
        ]]);

        // c succeeds → [c, a, b]
        list.apply(AnnounceOutcome::Success {
            url: "http://c.example.com".into(),
        });
        assert_eq!(
            list.tier_urls(0).unwrap(),
            vec![
                "http://c.example.com",
                "http://a.example.com",
                "http://b.example.com"
            ]
        );

        // b succeeds → [b, c, a]
        list.apply(AnnounceOutcome::Success {
            url: "http://b.example.com".into(),
        });
        assert_eq!(
            list.tier_urls(0).unwrap(),
            vec![
                "http://b.example.com",
                "http://c.example.com",
                "http://a.example.com"
            ]
        );

        // a succeeds → [a, b, c]
        list.apply(AnnounceOutcome::Success {
            url: "http://a.example.com".into(),
        });
        assert_eq!(
            list.tier_urls(0).unwrap(),
            vec![
                "http://a.example.com",
                "http://b.example.com",
                "http://c.example.com"
            ]
        );
    }

    // -----------------------------------------------------------------------
    // Single-URL tier — promotion is a no-op
    // -----------------------------------------------------------------------

    #[test]
    fn single_url_tier_promotion_noop() {
        let mut list =
            AnnounceList::from_tiers_unshuffled(vec![vec!["http://only.example.com".into()]]);

        list.apply(AnnounceOutcome::Success {
            url: "http://only.example.com".into(),
        });

        assert_eq!(list.tier_urls(0).unwrap(), vec!["http://only.example.com"]);
    }

    // -----------------------------------------------------------------------
    // all_urls deduplication is NOT done (BEP 12 doesn't require it)
    // -----------------------------------------------------------------------

    #[test]
    fn duplicate_urls_across_tiers_preserved() {
        // A URL can appear in multiple tiers — AnnounceList preserves this
        // (deduplication was the old flat behavior, BEP 12 doesn't require it)
        let list = AnnounceList::from_tiers_unshuffled(vec![
            vec!["http://shared.example.com".into()],
            vec!["http://shared.example.com".into()],
        ]);
        assert_eq!(list.url_count(), 2);
        assert_eq!(list.tier_count(), 2);
    }

    // -----------------------------------------------------------------------
    // from_tiers() — production constructor with shuffling
    // -----------------------------------------------------------------------

    #[test]
    fn from_tiers_shuffles_within_tiers() {
        let urls: Vec<String> = (0..6)
            .map(|i| format!("http://tracker{i}.example.com/announce"))
            .collect();
        let tiers = vec![urls.clone()];

        let mut saw_different_order = false;
        let first = AnnounceList::from_tiers(tiers.clone());
        let first_order = first.all_urls();

        for _ in 0..20 {
            let list = AnnounceList::from_tiers(tiers.clone());
            if list.all_urls() != first_order {
                saw_different_order = true;
                break;
            }
        }

        assert!(
            saw_different_order,
            "20 from_tiers() constructions all produced the same order — shuffling is likely broken"
        );
    }

    #[test]
    fn from_tiers_preserves_tier_structure() {
        let tiers = vec![
            vec!["http://a.example.com".into(), "http://b.example.com".into()],
            vec!["http://backup.example.com".into()],
        ];
        let list = AnnounceList::from_tiers(tiers);
        assert_eq!(list.tier_count(), 2);
        assert_eq!(list.url_count(), 3);
        // Tier 0 has 2 URLs (order may vary due to shuffle)
        assert_eq!(list.tier_urls(0).unwrap().len(), 2);
        // Tier 1 has 1 URL
        assert_eq!(
            list.tier_urls(1).unwrap(),
            vec!["http://backup.example.com"]
        );
    }

    #[test]
    fn from_tiers_filters_empty_tiers() {
        let tiers = vec![vec![], vec!["http://a.example.com".into()], vec![]];
        let list = AnnounceList::from_tiers(tiers);
        assert_eq!(list.tier_count(), 1);
        assert_eq!(list.url_count(), 1);
    }

    // -----------------------------------------------------------------------
    // to_tiers() — serialization round-trip
    // -----------------------------------------------------------------------

    #[test]
    fn to_tiers_round_trip() {
        let list = AnnounceList::from_tiers_unshuffled(vec![
            vec!["http://a.example.com".into(), "http://b.example.com".into()],
            vec!["http://backup.example.com".into()],
        ]);

        let tiers = list.to_tiers();
        assert_eq!(tiers.len(), 2);
        assert_eq!(
            tiers[0],
            vec!["http://a.example.com", "http://b.example.com"]
        );
        assert_eq!(tiers[1], vec!["http://backup.example.com"]);
    }

    #[test]
    fn to_tiers_reflects_reordering() {
        let mut list = AnnounceList::from_tiers_unshuffled(vec![vec![
            "http://a.example.com".into(),
            "http://b.example.com".into(),
            "http://c.example.com".into(),
        ]]);

        list.apply(AnnounceOutcome::Success {
            url: "http://c.example.com".into(),
        });

        let tiers = list.to_tiers();
        assert_eq!(
            tiers[0],
            vec![
                "http://c.example.com",
                "http://a.example.com",
                "http://b.example.com",
            ]
        );
    }

    #[test]
    fn to_tiers_empty() {
        let list = AnnounceList::from_tiers_unshuffled(vec![]);
        let tiers = list.to_tiers();
        assert!(tiers.is_empty());
    }

    // -----------------------------------------------------------------------
    // BEP 12 full announce simulation
    // -----------------------------------------------------------------------

    #[test]
    fn full_announce_simulation_tier_sequential_with_failover() {
        // Simulate: tier 0 has [t1, t2], tier 1 has [backup]
        // First announce round: t1 fails, t2 succeeds, backup succeeds
        // Second round: t2 should be first in tier 0 (promoted after first round)
        let mut list = AnnounceList::from_tiers_unshuffled(vec![
            vec![
                "http://tracker1.example.com/announce".into(),
                "http://tracker2.example.com/announce".into(),
            ],
            vec!["http://backup.example.com/announce".into()],
        ]);

        // Round 1: simulate tier-sequential announce
        let urls_round1 = list.round();
        assert_eq!(urls_round1.len(), 3);
        assert_eq!(urls_round1[0].0, 0); // tier 0
        assert_eq!(urls_round1[1].0, 0); // tier 0
        assert_eq!(urls_round1[2].0, 1); // tier 1

        // t1 fails
        list.apply(AnnounceOutcome::Failure {
            url: "http://tracker1.example.com/announce".into(),
        });
        // t2 succeeds → promoted to front of tier 0
        list.apply(AnnounceOutcome::Success {
            url: "http://tracker2.example.com/announce".into(),
        });
        // backup succeeds
        list.apply(AnnounceOutcome::Success {
            url: "http://backup.example.com/announce".into(),
        });

        // Round 2: t2 should be first in tier 0
        let urls_round2 = list.round();
        assert_eq!(urls_round2[0].1, "http://tracker2.example.com/announce");
        assert_eq!(urls_round2[1].1, "http://tracker1.example.com/announce");
        assert_eq!(urls_round2[2].1, "http://backup.example.com/announce");
    }

    #[test]
    fn announce_all_tiers_tried_even_after_success() {
        // BEP 12 says "all URLs in each tier must be checked before the client
        // goes on to the next tier" — but it also says tiers are processed
        // sequentially. iter_urls() yields all URLs; the caller decides what
        // to do. Verify we get all URLs from all tiers.
        let list = AnnounceList::from_tiers_unshuffled(vec![
            vec!["http://t0.example.com".into()],
            vec!["http://t1.example.com".into()],
            vec!["http://t2.example.com".into()],
        ]);

        let all: Vec<&str> = list.iter_urls().map(|(_, u)| u).collect();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0], "http://t0.example.com");
        assert_eq!(all[1], "http://t1.example.com");
        assert_eq!(all[2], "http://t2.example.com");
    }

    // -----------------------------------------------------------------------
    // from_torrent integration: announce_list present with announce
    // -----------------------------------------------------------------------

    #[test]
    fn from_torrent_multi_tier_announce_list() {
        let announce_list = vec![
            vec![
                "http://tracker1.example.com/announce".to_string(),
                "http://tracker2.example.com/announce".to_string(),
            ],
            vec!["http://backup.example.com/announce".to_string()],
        ];
        let list = AnnounceList::from_torrent(
            Some("http://old.example.com/announce"),
            Some(&announce_list),
        );
        // announce field should be ignored
        assert_eq!(list.tier_count(), 2);
        assert_eq!(list.url_count(), 3);
        // All URLs from announce_list, none from announce
        let all = list.all_urls();
        assert!(!all.contains(&"http://old.example.com/announce".to_string()));
    }

    #[test]
    fn from_torrent_announce_list_with_empty_inner_tiers() {
        let announce_list = vec![
            vec![],
            vec!["http://tracker.example.com/announce".to_string()],
            vec![],
        ];
        let list = AnnounceList::from_torrent(None, Some(&announce_list));
        assert_eq!(list.tier_count(), 1);
        assert_eq!(list.url_count(), 1);
    }
}
