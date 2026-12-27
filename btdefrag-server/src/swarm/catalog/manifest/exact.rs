//! Preserve first-complete selection without materializing all aliases or
//! keeping a SQLite reader open while the proof reads file contents.
use super::{Arc, CandidateProof, ManagedCandidates, MatchOutcome, Result};
use crate::db::own::{
    candidates::{Candidate, Range},
    hints::SeedCandidates,
};
use std::{cmp::Reverse, collections::HashSet};

type Hints<'a> = Option<(&'a SeedCandidates, &'a str)>;
type Hit = (i64, String, MatchOutcome);

pub(super) struct Target<'a> {
    proof: &'a Arc<CandidateProof>,
    index: i32,
    offset: i64,
    size: i64,
}

#[derive(Clone)]
struct Choice {
    file: (i64, String),
    location: i64,
    verified: String,
    hint: Option<bool>,
}

impl Choice {
    fn new(row: Candidate, hints: Hints<'_>) -> Self {
        let file = (row.file_id, row.path);
        let hint = hints.and_then(|(h, path)| h.preference(path, &file));
        Self {
            file,
            location: row.location_id,
            verified: row.verified_at,
            hint,
        }
    }

    fn priority(&self) -> impl Ord + '_ {
        (
            self.hint,
            self.verified.as_str(),
            Reverse((self.file.0, self.location)),
        )
    }
}

struct Winner(Choice, MatchOutcome);

impl Winner {
    fn priority(&self) -> impl Ord + '_ {
        (self.1.rank(), self.0.priority())
    }
    fn hit(self) -> Hit {
        (self.0.file.0, self.0.file.1, self.1)
    }
}

impl<'a> Target<'a> {
    pub(super) fn new(proof: &'a Arc<CandidateProof>, index: i32, offset: i64, size: i64) -> Self {
        Self {
            proof,
            index,
            offset,
            size,
        }
    }

    pub(super) async fn resolve(
        &self,
        store: &ManagedCandidates,
        start: Range,
        hints: Hints<'_>,
    ) -> Result<Option<Hit>> {
        // The ordering spans two tables plus local hints. Select a bounded
        // global head so a recent complete copy still costs one proof read,
        // even if it sorts last by managed id.
        let eligible = |c: &Candidate| {
            !store
                .excluded
                .as_ref()
                .is_some_and(|paths| paths.contains(&c.path))
        };
        const HEAD: usize = Range::PAGE;
        let mut head = Vec::new();
        let mut overflow = false;
        let mut range = start;
        loop {
            let rows = range.page(&store.db).await?;
            let Some(last) = rows.last() else { break };
            range = range.after(last);
            let done = rows.len() < Range::PAGE;
            head.extend(
                rows.into_iter()
                    .filter(eligible)
                    .map(|c| Choice::new(c, hints)),
            );
            head.sort_unstable_by(|a, b| b.priority().cmp(&a.priority()));
            overflow |= head.len() > HEAD;
            head.truncate(HEAD);
            if done {
                break;
            }
        }
        let mut best = self.check(store, &head).await?;
        if overflow && !best.as_ref().is_some_and(|w| w.1.is_complete()) {
            // Only misses and partials need a second metadata pass. Don't
            // probe a head location twice, even inside a large alias group.
            let tested: HashSet<_> = head.iter().map(|c| c.location).collect();
            range = start;
            loop {
                let rows = range.page(&store.db).await?;
                let Some(last) = rows.last() else { break };
                range = range.after(last);
                let done = rows.len() < Range::PAGE;
                let mut page: Vec<_> = rows
                    .into_iter()
                    .filter(eligible)
                    .filter(|c| !tested.contains(&c.location_id))
                    .map(|c| Choice::new(c, hints))
                    .filter(|c| {
                        best.as_ref()
                            .is_none_or(|w| !w.1.is_complete() || c.priority() > w.0.priority())
                    })
                    .collect();
                page.sort_unstable_by(|a, b| b.priority().cmp(&a.priority()));
                if let Some(next) = self.check(store, &page).await?
                    && best.as_ref().is_none_or(|w| next.priority() > w.priority())
                {
                    best = Some(next);
                }
                if done {
                    break;
                }
            }
        }
        Ok(best.map(Winner::hit))
    }

    async fn check(&self, store: &ManagedCandidates, page: &[Choice]) -> Result<Option<Winner>> {
        let ordered = page
            .iter()
            .map(|c| std::path::PathBuf::from(&c.file.1))
            .collect();
        let Some((index, outcome)) = self
            .proof
            .select_reporting(
                self.index,
                self.offset,
                self.size,
                ordered,
                &store.capacity,
                store.failures.clone(),
            )
            .await?
        else {
            return Ok(None);
        };
        // Hints sort first, so an unhinted unverifiable result means there
        // was no eligible fallback anywhere in the page.
        let choice = &page[index];
        if outcome == MatchOutcome::Unverifiable && choice.hint.is_none() {
            return Ok(None);
        }
        Ok(Some(Winner(choice.clone(), outcome)))
    }
}
