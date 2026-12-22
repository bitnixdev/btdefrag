//! BEP 12. Shuffle each tier once. Retry in that order until a tracker
//! responds, then move exactly that endpoint to the front of its own tier.
mod tiers;
use rand::seq::SliceRandom;
pub use tiers::TrackerTiers;

/// The live session order is distinct from the stable metainfo stored on disk.
/// Neither the order nor its Debug representation should leak tracker passkeys.
pub struct AnnounceList(Vec<Vec<String>>);

impl AnnounceList {
    pub fn from_torrent(announce: Option<&str>, list: Option<&[Vec<String>]>) -> Self {
        let tiers = TrackerTiers::from_parts(announce.map(str::to_owned), list.map(<[_]>::to_vec));
        Self::shuffled(tiers, &mut rand::rng())
    }

    pub fn from_tiers(tiers: Vec<Vec<String>>) -> Self {
        Self::shuffled(
            TrackerTiers::from_parts(None, Some(tiers)),
            &mut rand::rng(),
        )
    }

    fn shuffled(tiers: TrackerTiers, rng: &mut impl rand::Rng) -> Self {
        let mut tiers = tiers.into_tiers();
        for tier in &mut tiers {
            tier.shuffle(rng);
        }
        Self(tiers)
    }

    #[cfg(test)]
    pub(crate) fn from_tiers_unshuffled(tiers: Vec<Vec<String>>) -> Self {
        Self(TrackerTiers::from_parts(None, Some(tiers)).into_tiers())
    }

    pub fn url_count(&self) -> usize {
        self.0.iter().map(Vec::len).sum()
    }

    pub(crate) fn contains(&self, url: &str) -> bool {
        self.0.iter().flatten().any(|entry| entry == url)
    }

    pub(crate) fn in_first_tier(&self, url: &str) -> bool {
        self.0
            .first()
            .is_some_and(|tier| tier.iter().any(|entry| entry == url))
    }

    pub(crate) fn append(&mut self, additions: TrackerTiers) {
        self.0.extend(Self::shuffled(additions, &mut rand::rng()).0);
    }

    pub(crate) fn depth(&self) -> usize {
        self.0.len()
    }

    #[cfg(test)]
    /// A snapshot keeps pending attempts in order until the first success.
    pub(crate) fn round(&self) -> Vec<(usize, String)> {
        self.after(0)
    }

    pub(crate) fn after(&self, tiers: usize) -> Vec<(usize, String)> {
        self.0
            .iter()
            .enumerate()
            .skip(tiers)
            .flat_map(|(i, tier)| tier.iter().cloned().map(move |url| (i, url)))
            .collect()
    }

    /// The same URL may appear in several tiers. Retain all other relative
    /// priorities, including inside the tier where the success occurred.
    pub(crate) fn succeeded(&mut self, tier: usize, url: &str) {
        if let Some(urls) = self.0.get_mut(tier)
            && let Some(position) = urls.iter().position(|entry| entry == url)
        {
            urls[..=position].rotate_right(1);
        }
    }
}

#[cfg(test)]
mod observations;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn present_list_is_authoritative_even_when_it_has_no_endpoints() {
        let old = "https://legacy.invalid";
        for list in [vec![], vec![vec![]], vec![vec![String::new()]]] {
            assert_eq!(
                AnnounceList::from_torrent(Some(old), Some(&list)).url_count(),
                0
            );
        }
        assert_eq!(
            AnnounceList::from_torrent(Some(old), None).round(),
            [(0, old.to_owned())]
        );
        assert_eq!(AnnounceList::from_torrent(None, None).url_count(), 0);
        assert_eq!(AnnounceList::from_torrent(Some(""), None).url_count(), 0);
    }

    #[test]
    fn shuffle_is_tier_local_and_stable_across_rounds() {
        let tiers = vec![
            vec!["a".into(), "b".into(), "c".into()],
            vec!["a".into(), "d".into()],
        ];
        use rand::SeedableRng;
        let mut rng = rand::rngs::StdRng::seed_from_u64(12);
        let mut orders = std::collections::HashSet::new();
        for _ in 0..64 {
            let list = AnnounceList::shuffled(
                TrackerTiers::from_parts(Some("ignored".into()), Some(tiers.clone())),
                &mut rng,
            );
            orders.insert(list.round());
            assert_eq!(list.url_count(), 5);
            let mut expected = list.round();
            assert_eq!(expected, list.round());
            expected.sort();
            assert_eq!(
                expected,
                [(0, "a"), (0, "b"), (0, "c"), (1, "a"), (1, "d")]
                    .map(|(i, url)| (i, url.to_owned()))
            );
        }
        assert!(orders.len() > 1, "initial shuffle has no effect");
    }

    #[test]
    fn promotions_rotate_only_the_successful_prefix_in_the_selected_tier() {
        let mut list = AnnounceList::from_tiers_unshuffled(vec![
            vec!["x".into(), "b".into()],
            vec![],
            vec!["a".into(), "b".into(), "c".into()],
        ]);
        for (url, order) in [
            ("b", ["b", "a", "c"]),
            ("c", ["c", "b", "a"]),
            ("c", ["c", "b", "a"]),
            ("missing", ["c", "b", "a"]),
            ("a", ["a", "c", "b"]),
        ] {
            list.succeeded(1, url);
            assert_eq!(list.0[0], ["x", "b"]);
            assert_eq!(list.0[1], order);
        }
    }
}
