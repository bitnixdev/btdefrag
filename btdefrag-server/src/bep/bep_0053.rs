//! BEP 53 selects zero-based positions in the authenticated file list.
//! Coalesce ranges before expansion. A huge endpoint must never trigger an
//! allocation or a download before its metadata bounds have been checked.
use crate::bep::bep_0009::Magnet;
use anyhow::{Context, Result, ensure};
use std::{collections::HashSet, ops::RangeInclusive};

/// Missing `so` leaves selection unrestricted. An empty `so` is invalid.
#[derive(Default)]
pub struct FileSelection(Vec<RangeInclusive<i32>>);

impl TryFrom<&Magnet> for FileSelection {
    type Error = anyhow::Error;

    fn try_from(magnet: &Magnet) -> Result<Self> {
        let index = |text: &str| -> Result<i32> {
            ensure!(
                !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()),
                "expected a decimal BEP 53 file index"
            );
            text.parse().context("BEP 53 file index too large")
        };
        let mut ranges = Vec::new();
        for term in magnet.parameters("so").flat_map(|value| value.split(',')) {
            let (first, last) = match term.split_once('-') {
                Some((a, b)) => (index(a)?, index(b)?),
                None => {
                    let single = index(term)?;
                    (single, single)
                }
            };
            ensure!(first <= last, "reversed BEP 53 file range");
            ranges.push((first, last));
        }
        ranges.sort_unstable();
        let mut union: Vec<RangeInclusive<i32>> = Vec::new();
        for (first, last) in ranges {
            if let Some(prev) = union.last_mut()
                && first <= prev.end().saturating_add(1)
            {
                *prev = *prev.start()..=last.max(*prev.end());
            } else {
                union.push(first..=last);
            }
        }
        Ok(Self(union))
    }
}

impl FileSelection {
    /// A feed already has its original indices in file order. Empty would
    /// mean unrestricted selection, which must never widen a feed request.
    pub(crate) fn only(indices: impl IntoIterator<Item = i32>) -> Result<Self> {
        let mut ranges: Vec<RangeInclusive<i32>> = Vec::new();
        for index in indices {
            ensure!(
                index >= 0 && ranges.last().is_none_or(|prev| *prev.end() < index),
                "expected original file order"
            );
            ranges.push(index..=index);
        }
        ensure!(!ranges.is_empty(), "empty file selection");
        Ok(Self(ranges))
    }

    /// Check even the last endpoint before allowing any file to start.
    fn ranges(&self, file_count: usize) -> Result<impl Iterator<Item = RangeInclusive<i32>> + '_> {
        let count = i32::try_from(file_count).context("too many files for BEP 53 selection")?;
        ensure!(
            self.0.last().is_none_or(|last| *last.end() < count),
            "BEP 53 file index outside torrent"
        );
        let all = self.0.is_empty().then_some(0..=count - 1);
        Ok(self.0.iter().cloned().chain(all))
    }

    /// The caller schedules only additions at its normal priority. Filtering
    /// padding or other synthetic files must preserve the original numbering.
    pub fn pending<'a>(
        &'a self,
        file_count: usize,
        active: &'a HashSet<i32>,
    ) -> Result<impl Iterator<Item = i32> + 'a> {
        Ok(self
            .ranges(file_count)?
            .flatten()
            .filter(move |i| !active.contains(i)))
    }

    /// Validate an explicitly requested file against the same magnet.
    pub fn permits(&self, index: i32, file_count: usize) -> Result<bool> {
        Ok(self.ranges(file_count)?.any(|range| range.contains(&index)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selection(parameters: &str) -> Result<FileSelection> {
        let uri =
            format!("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567{parameters}");
        FileSelection::try_from(&Magnet::try_from(uri.as_str())?)
    }

    #[test]
    fn deep_link_adds_only_missing_files_at_the_original_indices() -> Result<()> {
        let files = selection("&dn=NAME&so=0,2,4,6-8")?;
        let active = HashSet::from([1, 2, 8]);
        assert!(files.pending(9, &active)?.eq([0, 4, 6, 7]));
        assert!(!files.permits(1, 9)?);
        assert!(files.permits(8, 9)?);
        assert!(selection("")?.pending(4, &active)?.eq([0, 3]));
        assert!(selection("")?.pending(0, &active)?.next().is_none());
        Ok(())
    }

    #[test]
    fn invalid_terms_never_broaden_or_partially_apply_a_link() -> Result<()> {
        for term in [
            "",
            "-1",
            "1-",
            "2-1",
            "1-2-3",
            "3,",
            "2,,3",
            " 1",
            "%2B1",
            "01.2",
            "１",
            "2147483648",
        ] {
            assert!(selection(&format!("&so=0&so={term}")).is_err(), "{term}");
        }
        for term in ["0,4", "3-4", "1-2147483647"] {
            let files = selection(&format!("&so={term}"))?;
            assert!(files.pending(4, &HashSet::new()).is_err());
            assert!(files.permits(0, 4).is_err());
        }
        // A sparse valid range at the far end must also take constant space.
        let sparse = selection("&so=2147483645-2147483646")?;
        assert!(
            sparse
                .pending(i32::MAX as usize, &HashSet::new())?
                .eq([i32::MAX - 2, i32::MAX - 1])
        );
        Ok(())
    }

    #[test]
    fn repeated_and_overlapping_ranges_match_their_union_and_readd_idempotently() -> Result<()> {
        for a in 0..6 {
            for b in a..6 {
                for c in 0..6 {
                    for d in c..6 {
                        let files = selection(&format!("&so={c}-{d}%2C{a}&so={a}-{b}"))?;
                        let includes = |i: &i32| (a..=b).contains(i) || (c..=d).contains(i);
                        for mask in 0..64 {
                            let mut active: HashSet<i32> =
                                (0..6).filter(|i| mask & (1 << i) != 0).collect();
                            let additions: Vec<_> = files.pending(6, &active)?.collect();
                            assert!(
                                additions
                                    .iter()
                                    .copied()
                                    .eq((0..6).filter(includes).filter(|i| !active.contains(i)))
                            );
                            active.extend(additions);
                            assert!(files.pending(6, &active)?.next().is_none());
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0053() {
        use serde_json::json;
        let mut active = HashSet::new();
        let mut run = vec![json!({"state":{"active":active}})];
        let mut observe = |action: &str, args: serde_json::Value, parameters: &str| {
            let result = selection(parameters).and_then(|files| {
                let selected = files.pending(4, &HashSet::new())?.collect::<Vec<_>>();
                let added = files.pending(4, &active)?.collect::<Vec<_>>();
                Ok((selected, added))
            });
            let rejected = result.is_err();
            let (selected, added) = result.unwrap_or_default();
            active.extend(added.iter().copied());
            run.push(json!({"action":action,"args":args,"state":{
                "selected":selected,"added":added,"active":active,"rejected":rejected
            }}));
        };
        for (a, b, zero) in [
            (1, 2, false),
            (2, 3, true),
            (3, 4, true),
            (3, 1, false),
            (0, 0, true),
        ] {
            let extra = if zero { "&so=0" } else { "" };
            observe("link", json!([a, b, zero]), &format!("&so={a}-{b}{extra}"));
        }
        observe("malformed", json!([]), "&so=0,2-");
        observe("unrestricted", json!([]), "&dn=NAME");
        crate::bep::conformance::trace(53, run);
    }
}
