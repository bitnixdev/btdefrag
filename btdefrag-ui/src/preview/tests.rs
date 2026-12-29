use rune::{Key, KeyEvent, Runtime};
use std::collections::HashSet;

use super::catalog::{Filters, Results};
use super::compare::Partition;
use super::editions::Archive;
use super::file::{PathSize, SeedFile};
use super::model::{Preview, Scope, SourceCoverage, bytes};
use super::{Design, app, sample};
use crate::domain::{FileIndex, FileViewData, PieceRatio, TorrentStatus};

fn screen(name: &str, size: (f32, f32)) -> Runtime<Preview> {
    let url = format!("http://localhost/?preview={name}");
    let mut rt = app(url.clone()).headless_runtime_with_on_ready(size, rune::Env::default());
    rt.set_current_url(Some(&url));
    let _ = rt.frame(0.0);
    let _ = rt.frame(0.016);
    rt
}

#[test]
fn library_navigation_exposes_the_current_view_after_every_switch() {
    for width in [320., 390., 740., 1440.] {
        let mut rt = screen("browse", (width, 760.));
        for design in [Design::Related, Design::Compare, Design::Browse] {
            rt.click(&format!("design-{}", design.slug()));
            let _ = rt.frame(0.032);
            let tree = rt.accessibility_tree();
            for tab in Design::ALL {
                let node = tree
                    .nodes
                    .iter()
                    .map(|(_, node)| node)
                    .find(|node| node.label() == Some(tab.title()))
                    .expect("every library view should remain reachable");
                assert_eq!(
                    node.is_selected(),
                    Some(tab == design),
                    "{width} {design:?} {tab:?}"
                );
            }
        }
    }
}

fn ids<'a>(files: &[&'a FileViewData]) -> HashSet<&'a str> {
    files.iter().map(|f| f.digest()).collect()
}

#[test]
fn repeated_memberships_do_not_multiply_swarm_counts() {
    let mut file = sample::library()
        .into_iter()
        .find(|f| f.views().1 == 3)
        .unwrap();
    let mut sources = file.file.torrents.clone();
    sources[1].status = TorrentStatus::Stopped;
    // Exhaust every sequence over three distinct views up to length five.
    // Shortest first, so the first failure is already a minimal counterexample.
    for len in 0..=5 {
        for seed in 0..3_usize.pow(len) {
            let mut code = seed;
            let mut present = [false; 3];
            file.file.torrents.clear();
            for index in 0..len {
                let view = code % 3;
                code /= 3;
                present[view] = true;
                let mut membership = sources[view].clone();
                membership.file_index = FileIndex::new(index as i32);
                file.file.torrents.push(membership);
            }
            let active = usize::from(present[0]) + usize::from(present[2]);
            let total = active + usize::from(present[1]);
            assert_eq!(file.views(), (active, total), "length {len}, seed {seed}");
        }
    }
}

#[test]
fn disk_length_and_membership_coverage_are_independent_even_for_empty_files() {
    let files = sample::library();
    let empty = files.iter().find(|f| f.size == 0).unwrap();
    assert_eq!(empty.full(), 1);
    assert!(empty.coverage(&empty.file.torrents[0].info_hash).is_none());

    let mut file = files
        .iter()
        .find(|f| f.file.display_name() == "README.txt")
        .unwrap()
        .clone();
    assert_eq!(
        file.locations
            .iter()
            .filter(
                |l| l.path.starts_with("/atlas/") && PathSize::at(l, file.size) == PathSize::Full
            )
            .count(),
        2
    );
    assert_eq!(file.views(), (2, 2));
    let first = file.file.torrents[0].info_hash.clone();
    let second = file.file.torrents[2].info_hash.clone();
    // Two different entries point at this digest in the same torrent.
    file.file.torrents[1].pieces = PieceRatio::new(2, 3);
    file.file.torrents[2].pieces = PieceRatio::new(0, 0);
    for _ in 0..3 {
        file.file.torrents.rotate_left(1);
        assert_eq!(file.coverage(&first), Some(PieceRatio::new(2, 3)));
        assert_eq!(file.coverage(&second), None);
        assert_eq!(file.full(), 3);
    }
}

#[test]
fn verified_counts_require_every_slot_in_just_the_selected_torrent() {
    let mut s = Preview::new("/");
    let mut f = s
        .files
        .iter()
        .find(|f| f.file.display_name() == "README.txt")
        .unwrap()
        .clone();
    let a = f.file.torrents[0].info_hash.clone();
    let b = f.file.torrents[2].info_hash.clone();
    f.file.torrents[1].pieces = PieceRatio::new(0, 0);
    for _ in 0..3 {
        f.file.torrents.rotate_left(1);
        s.focus.base = a.clone();
        assert!(Scope::Attention.matches(&f, &s));
        assert_eq!(SourceCoverage::of(&[&f], &a).verified, 0);
        s.focus.base = b.clone();
        assert!(!Scope::Attention.matches(&f, &s));
        assert_eq!(SourceCoverage::of(&[&f], &b).verified, 1);
    }
    f.file.paused = true;
    assert!(Scope::Attention.matches(&f, &s));
    assert_eq!(
        SourceCoverage::of(&[&f], &b).label(),
        "1/1 file verified · 1 paused"
    );
    let empty = s.files.iter().find(|f| f.size == 0).unwrap();
    let coverage = SourceCoverage::of(&[empty], &empty.file.torrents[0].info_hash);
    assert_eq!(
        (coverage.verified, coverage.nonempty, coverage.empty),
        (0, 0, 1)
    );
    assert_eq!(coverage.label(), "1 empty");
}

#[test]
fn tiny_shared_files_and_last_missing_pieces_never_round_to_exact_endpoints() {
    use super::style::{overlap, piece_percent};
    for total in [2, 100, 1_000, 46_752, 1 << 30, i64::MAX] {
        for n in [0, 1, total / 2, total - 1, total] {
            let piece = piece_percent(PieceRatio::new(n as u64, total as u64));
            assert_eq!(piece == "0%", n == 0);
            assert_eq!(piece == "100%", n == total);
            assert_eq!(overlap(n, total) == "0.0%", n == 0);
            assert_eq!(overlap(n, total) == "100.0%", n == total);
        }
    }
    let s = Preview::new("/?preview=compare&folder=/atlas/linux/debian&name=v1250");
    let sets = Partition::of(&s, s.other().unwrap());
    let shared = bytes(&sets.both);
    assert_eq!(shared, 4 << 20);
    assert_eq!(
        overlap(shared, bytes(&sets.left) + shared + bytes(&sets.right)),
        "<0.1%"
    );
}

#[test]
fn pair_partitions_reconstruct_both_torrents_and_preserve_union_bytes() {
    let mut s = Preview::new("/");
    let keys: Vec<_> = s.catalog().map(|r| r.info_hash.clone()).collect();
    for base in keys {
        s.focus.base = base.clone();
        let a = s.members(&base);
        for link in s.links(&base) {
            let b = s.members(&link.torrent.info_hash);
            let parts = Partition::of(&s, link.torrent);
            let common = ids(&parts.both);
            assert_eq!(common, ids(&link.files));
            assert_eq!(common, &ids(&a) & &ids(&b));
            assert_eq!(ids(&parts.left), &ids(&a) - &ids(&b));
            assert_eq!(ids(&parts.right), &ids(&b) - &ids(&a));
            let union = &ids(&a) | &ids(&b);
            let total: i64 = s
                .files
                .iter()
                .filter(|f| union.contains(f.digest()))
                .map(|f| f.size)
                .sum();
            assert_eq!(
                total,
                bytes(&parts.left) + bytes(&parts.both) + bytes(&parts.right)
            );
        }
    }
}

#[test]
fn following_a_renamed_file_keeps_its_identity_and_focused_torrent_on_reload() {
    let mut rt = screen("browse", (1440.0, 900.0));
    let original = rt.state.focus.clone();
    let before = rt.state.selected().unwrap().clone();
    let ubuntu = before.swarms().find(|r| r.name == "Ubuntu LTS").unwrap();
    assert_ne!(
        ubuntu.path_in_torrent,
        before.file.torrents[0].path_in_torrent
    );
    rt.click(&format!("jump-{}", ubuntu.info_hash.short()));
    let _ = rt.frame(0.032);
    assert_eq!(rt.state.focus.base, ubuntu.info_hash);
    assert_eq!(rt.state.focus.other, Some(original.base.clone()));
    assert_eq!(rt.state.selected(), Some(&before));
    let target = rt.take_history_requests().pop().unwrap();
    let reopened = Preview::new(&target.url);
    assert_eq!(reopened.focus.base, ubuntu.info_hash);
    assert_eq!(reopened.selected(), Some(&before));
    rt.click("toggle-pause");
    let _ = rt.frame(0.048);
    rt.click("design-related");
    let _ = rt.frame(0.064);
    assert_eq!(rt.state.focus.design, Design::Related);
    let selected = rt.state.selected().unwrap();
    assert!(selected.file.paused);
    assert_eq!(selected.digest(), before.digest());
    assert_eq!(selected.file.torrents, before.file.torrents);
    rt.click("toggle-pause");
    let _ = rt.frame(0.08);
    rt.click("design-compare");
    let _ = rt.frame(0.096);
    assert_eq!(rt.state.focus.design, Design::Compare);
    assert_eq!(rt.state.selected(), Some(&before));
    rt.click("swap");
    let _ = rt.frame(0.112);
    assert_eq!(rt.state.focus.base, original.base);
    assert_eq!(rt.state.selected(), Some(&before));
}

#[test]
fn related_groups_keep_file_selection_when_following_a_renamed_entry_and_going_back() {
    let mut rt = screen("related", (1440.0, 900.0));
    let ubuntu = rt
        .state
        .catalog()
        .find(|r| r.name == "Ubuntu LTS")
        .unwrap()
        .info_hash
        .clone();
    let base = rt.state.focus.base.clone();
    let digest = rt.state.selected().unwrap().digest().to_owned();
    rt.click("fold-all");
    let _ = rt.frame(0.032);
    assert!(
        rt.find_by_role("button", "Inspect desktop-amd64.iso in Ubuntu LTS")
            .is_err()
    );
    rt.click(&format!("fold-{}", ubuntu.short()));
    let _ = rt.frame(0.048);
    rt.click_by_role("button", "Inspect desktop-amd64.iso in Ubuntu LTS");
    let _ = rt.frame(0.064);
    assert_eq!(rt.state.focus.other, Some(ubuntu.clone()));
    assert_eq!(rt.state.selected().unwrap().digest(), digest);
    let previous = rt.take_history_requests().pop().unwrap().url;
    rt.click(&format!("follow-{}", ubuntu.short()));
    let _ = rt.frame(0.08);
    assert_eq!(rt.state.focus.base, ubuntu);
    assert_eq!(rt.state.focus.other, Some(base.clone()));
    assert_eq!(
        rt.state.selected().unwrap().name_in(&ubuntu),
        "desktop-amd64.iso"
    );
    rt.notify_popstate(&previous);
    let _ = rt.frame(0.096);
    assert_eq!(rt.state.focus.base, base);
    assert_eq!(rt.state.focus.other, Some(ubuntu.clone()));
    assert_eq!(rt.state.selected().unwrap().digest(), digest);
    rt.click(&format!("against-{}", ubuntu.short()));
    let _ = rt.frame(0.112);
    assert_eq!(rt.state.focus.design, Design::Compare);
    assert_eq!(rt.state.focus.other, Some(ubuntu));
    assert_eq!(rt.state.selected().unwrap().digest(), digest);
}

#[test]
fn a_file_only_in_one_torrent_survives_switching_views() {
    let mut rt = screen("browse", (1440.0, 900.0));
    let sha = rt
        .state
        .members(&rt.state.focus.base)
        .into_iter()
        .find(|f| f.views().1 == 1)
        .unwrap()
        .digest()
        .to_owned();
    rt.click(&format!("file-{sha}"));
    let _ = rt.frame(0.032);
    rt.click("open-related");
    let _ = rt.frame(0.048);
    assert_eq!(rt.state.selected().unwrap().digest(), sha);
    assert!(rt.state.other().is_none());
    let saved = Preview::new(&rt.state.focus.url());
    assert!(saved.other().is_none());
    assert_eq!(saved.selected().unwrap().digest(), sha);
    rt.click("design-compare");
    let _ = rt.frame(0.064);
    assert!(rt.state.other().is_some());
    assert_eq!(rt.state.selected().unwrap().digest(), sha);
    rt.click("swap");
    let _ = rt.frame(0.08);
    rt.click("browse-file");
    let _ = rt.frame(0.096);
    assert_eq!(rt.state.focus.base, saved.focus.base);
    assert_eq!(rt.state.selected().unwrap().digest(), sha);
}

#[test]
fn inline_link_changes_torrent_and_preserves_the_same_content_on_back() {
    let mut rt = screen("browse", (1440.0, 900.0));
    let initial = rt.state.focus.clone();
    rt.click_by_role_in(
        "contents",
        "button",
        "Open Ubuntu LTS via ubuntu-24.04.3-desktop-amd64.iso",
    );
    let _ = rt.frame(0.032);
    assert_eq!(rt.state.base().name, "Ubuntu LTS");
    assert_eq!(rt.state.focus.file, initial.file);
    rt.notify_popstate("http://localhost/?preview=browse");
    let _ = rt.frame(0.048);
    assert_eq!(rt.state.focus.base, initial.base);
    assert_eq!(rt.state.focus.file, initial.file);
}

#[test]
fn sidebar_follows_the_selected_content_even_when_a_larger_file_is_shared() {
    let mut rt = screen("browse", (1440.0, 900.0));
    let debian = rt
        .state
        .members(&rt.state.focus.base)
        .into_iter()
        .find(|f| f.file.display_name() == "debian-13.2.0-amd64-netinst.iso")
        .unwrap()
        .digest()
        .to_owned();
    rt.click(&format!("file-{debian}"));
    let _ = rt.frame(0.032);
    assert_eq!(rt.state.base().name, "Linux ISO archive");
    assert_eq!(rt.state.selected().unwrap().digest(), debian);
    rt.click_by_role("button", "Open Community mirror • Q4");
    let _ = rt.frame(0.048);
    assert_eq!(rt.state.base().name, "Community mirror • Q4");
    assert_eq!(rt.state.selected().unwrap().digest(), debian);
    assert_eq!(rt.state.other().unwrap().name, "Linux ISO archive");
}

#[test]
fn resuming_a_healthy_file_removes_it_from_attention_without_leaving_a_stale_inspector() {
    let mut rt = screen("browse", (1440.0, 900.0));
    let original = rt.state.focus.file.clone();
    rt.click("toggle-pause");
    let _ = rt.frame(0.032);
    rt.click("filter-Attention");
    let _ = rt.frame(0.048);
    assert_eq!(rt.state.focus.file, original);
    rt.click("toggle-pause");
    let _ = rt.frame(0.064);
    assert_ne!(rt.state.focus.file, original);
    assert!(rt.state.selected().unwrap().path_issue().is_some());
    assert!(
        rt.find_by_role("button", "Inspect ubuntu-24.04.3-desktop-amd64.iso")
            .is_err()
    );
}

#[test]
fn changing_a_keeps_b_and_an_unrelated_pair_can_still_swap_on_a_phone() {
    let mut rt = screen("compare", (320.0, 680.0));
    let b = rt.state.focus.other.clone();
    rt.click("choose-torrent");
    let _ = rt.frame(0.032);
    rt.click_by_role("button", "Open Arch Linux • monthly");
    let _ = rt.frame(0.048);
    assert_eq!(rt.state.base().name, "Arch Linux • monthly");
    assert_eq!(rt.state.focus.other, b);
    assert!(
        Partition::of(&rt.state, rt.state.other().unwrap())
            .both
            .is_empty()
    );
    rt.click("swap");
    let _ = rt.frame(0.064);
    assert_eq!(Some(rt.state.focus.base.clone()), b);
    assert_eq!(rt.state.other().unwrap().name, "Arch Linux • monthly");
    rt.click("choose-other");
    let _ = rt.frame(0.08);
    rt.click_by_role("button", "Compare with Linux ISO archive");
    let _ = rt.frame(0.096);
    assert_eq!(rt.state.other().unwrap().name, "Linux ISO archive");
    assert_eq!(Some(rt.state.focus.base.clone()), b);
}

#[test]
fn a_landscape_deep_link_keeps_swap_visible_above_the_selected_file() {
    let sample = Preview::new("?preview=compare");
    let other = sample
        .catalog()
        .find(|r| r.name == "OpenStreetMap • Europe")
        .unwrap();
    let last = sample.members(&other.info_hash).last().unwrap().digest();
    let url = format!("compare&with={}&file={last}", other.info_hash.full());
    let mut rt = screen(&url, (670.0, 375.0));
    let _ = rt.frame(0.032);
    assert_eq!(rt.state.selected().unwrap().digest(), last);
    rt.click("swap");
    let _ = rt.frame(0.048);
    assert_eq!(rt.state.focus.base, other.info_hash);
    assert_eq!(rt.state.selected().unwrap().digest(), last);
}

#[test]
fn mobile_search_by_hash_opens_file_details_and_returns_to_the_file_list() {
    let mut rt = screen("browse", (390.0, 844.0));
    let id = rt
        .state
        .files
        .iter()
        .find(|f| f.size == 0)
        .unwrap()
        .digest()
        .to_owned();
    rt.click("search");
    rt.key(KeyEvent {
        key: Key::Text(format!("sha256:{}", &id[..10])),
        mods: Default::default(),
    });
    let _ = rt.frame(0.032);
    assert_eq!(rt.state.nav.results.file_count, 1);
    rt.click(&format!("find-{id}"));
    let _ = rt.frame(0.048);
    assert_eq!(rt.state.selected().unwrap().digest(), id);
    assert!(rt.state.query.text.is_empty());
    rt.click("toggle-pause");
    let _ = rt.frame(0.064);
    assert!(rt.state.selected().unwrap().file.paused);
    rt.click("close-file");
    let _ = rt.frame(0.08);
    assert!(rt.find_by_role("button", "Inspect empty-index.txt").is_ok());
}

#[test]
fn release_search_preserves_both_sides_and_reaches_the_correct_member() {
    let archive = Archive::new();
    // Include the first, interior and last issues of every status band.
    for version in [
        1, 2, 249, 250, 256, 659, 660, 661, 1249, 1250, 2119, 2120, 2121, 6249,
    ] {
        let text = format!("v{version:04}");
        let result = Results::search(&archive, &Filters::default(), &text);
        let hits = result.torrents(&archive, 0);
        let ids: HashSet<_> = hits.iter().map(|h| &h.item.info_hash).collect();
        assert_eq!(
            ids.len(),
            16,
            "{text} must identify both releases in each series"
        );
        assert_eq!(result.file_count, 480);
        for (idx, h) in hits.iter().enumerate() {
            let base = &h.item.info_hash;
            assert_eq!(
                result.position(&archive, base),
                Some(idx),
                "{text} · {}",
                h.item.name
            );
            let window = archive.window(base, None);
            assert!(
                window
                    .iter()
                    .any(|f| f.file.sha256.as_ref() == Some(&h.via) && f.in_torrent(base))
            );
        }
    }
}

#[test]
fn page_boundaries_preserve_unique_identities_and_reverse_lookup() {
    use super::catalog::PAGE;
    let archive = Archive::new();
    let all = Results::search(&archive, &Filters::default(), "");
    assert_eq!((all.torrent_count, all.file_count), (100_000, 2_999_568));
    let mut seen = HashSet::new();
    let last = (all.torrent_count - 1) / PAGE;
    // Deterministic spread across every series plus both page boundaries.
    let mut pages: Vec<_> = (0..=last)
        .step_by(47)
        .chain([0, 1, last - 1, last])
        .collect();
    pages.sort_unstable();
    pages.dedup();
    for page in pages {
        let rows = all.torrents(&archive, page);
        assert_eq!(rows.len(), PAGE.min(all.torrent_count - page * PAGE));
        for (i, row) in rows.iter().enumerate() {
            let base = &row.item.info_hash;
            assert!(
                seen.insert(base.clone()),
                "duplicate on page {page}, slot {i}"
            );
            assert_eq!(
                all.position(&archive, base),
                Some(page * PAGE + i),
                "page {page}, slot {i}"
            );
        }
    }
    let last = (all.file_count - 1) / PAGE;
    let mut seen = HashSet::new();
    for page in [0, 1, last - 1, last] {
        let rows = all.files(&archive, page);
        assert_eq!(rows.len(), PAGE.min(all.file_count - page * PAGE));
        for row in rows {
            assert!(seen.insert(row.digest.full().to_owned()));
        }
    }
    assert!(all.files(&archive, usize::MAX).is_empty());
    assert!(all.torrents(&archive, usize::MAX).is_empty());
}

#[test]
fn folder_counts_equal_the_union_of_source_torrents_even_with_aliases() {
    use super::catalog::{CONDITIONS, STATES, directory};
    use std::collections::BTreeSet;
    // The hand-authored library includes repeated indices, alternative disk
    // paths, an empty file, partial data and files without any membership.
    let mut archive = Archive::new();
    archive.0.truncate(1);
    let files = &archive.0[0].files;
    let folders: BTreeSet<_> = files
        .iter()
        .flat_map(|f| &f.locations)
        .flat_map(|l| ["", directory(&l.path), directory(directory(&l.path))])
        .collect();
    for state in std::iter::once(None).chain(STATES.map(Some)) {
        for condition in std::iter::once(None).chain(CONDITIONS.map(Some)) {
            let mut filters = Filters {
                state,
                condition,
                ..Default::default()
            };
            let root = Results::search(&archive, &filters, "");
            for dir in &folders {
                filters.folder = dir.to_string();
                let prefix = format!("{dir}/");
                let mut expected = HashSet::new();
                let mut contents = HashSet::new();
                for f in files {
                    use super::catalog::Condition;
                    let locations: Vec<_> = f
                        .locations
                        .iter()
                        .filter(|l| l.path.starts_with(&prefix))
                        .collect();
                    if locations.is_empty() {
                        continue;
                    }
                    let sources: HashSet<_> =
                        f.file.torrents.iter().map(|r| &r.info_hash).collect();
                    let eligible = match condition {
                        None => true,
                        Some(Condition::Shared) => sources.len() > 1,
                        Some(Condition::Pieces) => f.size > 0,
                        Some(Condition::Paused) => f.file.paused,
                        Some(Condition::Missing) => locations
                            .iter()
                            .any(|l| l.state == btdefrag_web_types::LocationState::Missing),
                        Some(Condition::Incomplete) => !f.locations.iter().any(|l| {
                            l.state == btdefrag_web_types::LocationState::Present(f.size as u64)
                        }),
                    };
                    if !eligible {
                        continue;
                    }
                    if state.is_none() && condition != Some(Condition::Pieces) {
                        contents.insert(f.digest());
                    }
                    for r in &f.file.torrents {
                        if condition == Some(Condition::Pieces) && r.pieces.is_complete() {
                            continue;
                        }
                        if state.is_none() || state == Some(r.status) {
                            expected.insert(&r.info_hash);
                            contents.insert(f.digest());
                        }
                    }
                }
                let result = Results::search(&archive, &filters, "");
                let cases = format!("{dir} / {state:?} / {condition:?}");
                assert_eq!(
                    root.directories.get(*dir).copied().unwrap_or_default(),
                    expected.len(),
                    "{cases}"
                );
                let rows = result.torrents(&archive, 0);
                assert_eq!(rows.len(), expected.len(), "{cases}");
                assert_eq!(
                    rows.iter()
                        .map(|r| &r.item.info_hash)
                        .collect::<HashSet<_>>(),
                    expected,
                    "{cases}"
                );
                assert_eq!(result.file_count, contents.len(), "{cases}");
            }
        }
    }
}

#[test]
fn path_search_requires_the_same_copy_but_original_names_follow_the_content() {
    let archive = Archive::new();
    let scope = Filters {
        folder: "/atlas/notes".to_owned(),
        ..Default::default()
    };
    let local = Results::search(&archive, &scope, "/atlas/notes/rename");
    assert_eq!((local.torrent_count, local.file_count), (2, 1));
    assert_eq!(local.files(&archive, 0)[0].name, "rename.txt");
    let original = Results::search(&archive, &scope, "docs/linux/README.txt");
    assert_eq!((original.torrent_count, original.file_count), (1, 1));
    assert_eq!(
        original.files(&archive, 0)[0].digest,
        local.files(&archive, 0)[0].digest
    );
    assert_eq!(
        Results::search(&archive, &scope, "/atlas/linux/README.txt").file_count,
        0
    );
    let sibling = Filters {
        folder: "/atlas/note".to_owned(),
        ..Default::default()
    };
    assert_eq!(Results::search(&archive, &sibling, "").torrent_count, 0);
}

#[test]
fn filtering_a_folder_and_showing_the_entire_source_preserves_the_selected_file() {
    let mut rt = screen("browse", (1440., 900.));
    rt.click("dir-/atlas/linux/debian");
    let _ = rt.frame(0.032);
    rt.click("has-incomplete");
    let _ = rt.frame(0.048);
    let selected = rt.state.focus.file.clone();
    assert_eq!(
        (
            rt.state.nav.results.torrent_count,
            rt.state.nav.results.file_count
        ),
        (1740, 5220)
    );
    assert_eq!(rt.state.nav.torrents[0].matched, 3);
    assert!(rt.state.scope == Scope::Matched);
    rt.click("show-whole-torrent");
    let _ = rt.frame(0.064);
    assert!(rt.state.scope == Scope::All);
    assert_eq!(selected, rt.state.focus.file);
    assert!(Preview::new(&rt.state.url()).scope == Scope::All);
    assert_eq!(rt.state.members(&rt.state.focus.base).len(), 32);
    rt.click("Last-torrents");
    let _ = rt.frame(0.080);
    let saved = Preview::new(&rt.state.url());
    assert_eq!(saved.nav.page, 27);
    assert_eq!(saved.nav.torrents.len(), 12);
    assert_eq!(saved.nav.filters.folder, "/atlas/linux/debian");
    assert_eq!(saved.nav.results.torrent_count, 1740);
}

#[test]
fn move_and_undo_via_another_torrent_preserve_every_source_and_other_copy() {
    let mut rt = screen("browse", (1440., 900.));
    let original = rt.state.selected().unwrap().clone();
    let hash = original.digest();
    assert_eq!(original.views(), (3, 3));
    rt.click("move-0");
    let _ = rt.frame(0.032);
    rt.click("use-/vault/favorites");
    let _ = rt.frame(0.048);
    rt.click("apply-move");
    let _ = rt.frame(0.064);
    let moved = rt.state.selected().unwrap();
    assert_eq!(hash, moved.digest());
    assert_eq!(moved.file.torrents, original.file.torrents);
    assert_eq!(moved.locations[1..], original.locations[1..]);
    assert_eq!(
        moved.locations[0].path,
        "/vault/favorites/ubuntu-24.04.3-desktop-amd64.iso"
    );
    assert_eq!(
        (
            rt.state.nav.results.torrent_count,
            rt.state.nav.results.file_count
        ),
        (3, 1)
    );
    assert!(!rt.state.nav.archive.occupied(&original.locations[0].path));
    rt.click_by_role("button", "Open Ubuntu LTS");
    let _ = rt.frame(0.08);
    assert_eq!(
        rt.state.selected().unwrap().name_in(&rt.state.focus.base),
        "desktop-amd64.iso"
    );
    assert_eq!(rt.state.selected().unwrap().digest(), hash);
    rt.click("undo-move");
    let _ = rt.frame(0.096);
    assert_eq!(rt.state.selected(), Some(&original));
    assert!(!rt.state.nav.folders.contains("/vault/favorites"));
}

#[test]
fn changing_one_generated_release_keeps_unseen_neighbours_and_all_hash_lookups() {
    let mut rt = screen(
        "browse&folder=/atlas/linux/debian&name=v3456",
        (1440., 900.),
    );
    let original = rt.state.selected().unwrap().clone();
    let hash = original.digest();
    let before = rt.state.nav.archive.0.len();
    rt.click("move-0");
    let _ = rt.frame(0.032);
    rt.click("use-/atlas/library");
    let _ = rt.frame(0.048);
    rt.click("apply-move");
    let _ = rt.frame(0.064);
    let archive = &rt.state.nav.archive;
    assert_eq!(archive.0.len(), before + 2);
    assert_eq!(rt.state.nav.results.torrent_count, 2);
    let all = Results::search(archive, &Filters::default(), "");
    assert_eq!((all.torrent_count, all.file_count), (100_000, 2_999_568));
    for n in [3455, 3456, 3457] {
        let path = format!("/atlas/linux/debian/release/debian-v{n}-index.txt");
        assert_eq!(archive.occupied(&path), n != 3456);
    }
    for q in [hash.to_owned(), format!("sha256:{}", &hash[..8])] {
        let found = Results::search(archive, &Filters::default(), &q);
        assert_eq!((found.torrent_count, found.file_count), (2, 1));
        assert_eq!(found.files(archive, 0)[0].digest.full(), hash);
    }
    assert_eq!(
        rt.state.selected().unwrap().file.torrents,
        original.file.torrents
    );
}

#[test]
fn search_for_a_renamed_copy_opens_its_folder_then_preserves_every_original_name() {
    let mut rt = screen("browse", (1280., 800.));
    rt.click("search");
    rt.key(KeyEvent {
        key: Key::Text("/atlas/notes/rename".into()),
        mods: Default::default(),
    });
    let _ = rt.frame(0.032);
    let row = &rt.state.nav.files[0];
    assert_eq!(row.folder, "/atlas/notes");
    assert_eq!(row.name, "rename.txt");
    rt.click(&format!("find-{}", row.digest.full()));
    let _ = rt.frame(0.048);
    let f = rt.state.selected().unwrap();
    assert_eq!(rt.state.nav.filters.disk_name(f), Some("rename.txt"));
    assert_eq!(f.file.torrents.len(), 3);
    assert_eq!(f.views(), (2, 2));
    assert_eq!(f.name_in(&rt.state.focus.base), "README.txt");
    rt.click("move-2");
    let _ = rt.frame(0.064);
    rt.click("use-/atlas/library");
    let _ = rt.frame(0.08);
    rt.click("apply-move");
    let _ = rt.frame(0.096);
    let moved = rt.state.selected().unwrap();
    assert_eq!(moved.locations[2].path, "/atlas/library/rename.txt");
    assert_eq!(
        moved
            .file
            .torrents
            .iter()
            .map(|m| m.path_in_torrent.as_str())
            .collect::<Vec<_>>(),
        [
            "linux/README.txt",
            "docs/linux/README.txt",
            "linux/README.txt"
        ]
    );
    assert_eq!(rt.state.nav.results.torrent_count, 2);
}

#[test]
fn incremental_names_and_hash_prefixes_select_the_same_files_as_an_individual_issue() {
    let archive = Archive::new();
    for (name, expected) in [
        ("debian amd64 · v62", 50),
        ("debian amd64 · v624", 10),
        ("debian amd64 · v6249", 1),
        ("Debian arm64 · v6250", 0),
    ] {
        let filters = Filters {
            name: rune::TextEdit::new(name),
            ..Default::default()
        };
        let hits = Results::search(&archive, &filters, "");
        assert_eq!(hits.torrent_count, expected, "{name}");
        assert_eq!(hits.file_count, expected * 32, "{name}");
        let rows = hits.torrents(&archive, 0);
        assert!(
            rows.iter()
                .all(|r| r.item.name.to_lowercase().contains(&name.to_lowercase()))
        );
    }
    let query = "debian-amd64-v6249-27.iso";
    let result = Results::search(&archive, &Filters::default(), query);
    let row = &result.torrents(&archive, 0)[0];
    assert_eq!(result.file_count, 1);
    let whole = Results::search(&archive, &Filters::default(), row.item.info_hash.full());
    assert_eq!((whole.torrent_count, whole.file_count), (1, 32));
    let digest = row.via.full();
    for len in [6, 7, 8, 16, 64] {
        let q = format!("sha256:{}", &digest[..len]);
        let page = Results::search(&archive, &Filters::default(), &q);
        let matches: Vec<_> = (0..page.file_count.div_ceil(super::catalog::PAGE))
            .flat_map(|i| page.files(&archive, i))
            .collect();
        assert!(
            matches
                .iter()
                .all(|f| f.digest.full().starts_with(&digest[..len])),
            "{q}"
        );
        assert!(matches.iter().any(|f| f.digest == row.via), "{q}");
    }
}

#[test]
fn missing_pieces_selects_the_source_with_a_gap_even_when_the_path_is_full_size() {
    let mut rt = screen("browse", (1440., 900.));
    rt.click("search");
    rt.key(KeyEvent {
        key: Key::Text("wikipedia_de_all_maxi.zim".into()),
        mods: Default::default(),
    });
    let _ = rt.frame(0.032);
    assert_eq!(rt.state.nav.results.torrent_count, 2);
    rt.click("has-pieces");
    let _ = rt.frame(0.048);
    assert_eq!(rt.state.nav.results.torrent_count, 1);
    assert_eq!(rt.state.nav.results.file_count, 1);
    assert_eq!(rt.state.nav.torrents[0].item.name, "Wikimedia offline");
    assert_eq!(
        rt.state.nav.files[0].via.as_ref(),
        Some(&rt.state.nav.torrents[0].item.info_hash)
    );
    rt.click_by_role("button", "Clear search");
    let _ = rt.frame(0.064);
    assert!(rt.state.query.text.is_empty());
    assert!(rt.state.scope == Scope::Matched);
    let selected = rt.state.selected().unwrap();
    assert!(selected.needs_pieces(&rt.state.focus.base));
    assert!(
        rt.state
            .nav
            .filters
            .contains(selected, &rt.state.focus.base)
    );
    let restored = Preview::new(&rt.state.url());
    assert_eq!(
        restored.nav.filters.condition,
        Some(super::catalog::Condition::Pieces)
    );
    assert_eq!(restored.focus.file, rt.state.focus.file);
}

#[test]
fn browse_filters_sample_files_by_pieces_in_the_selected_torrent() {
    for width in [320., 960., 1440.] {
        let mut rt = screen("browse", (width, 760.));
        let base = rt.state.focus.base.clone();
        let ids = rt
            .state
            .members(&base)
            .into_iter()
            .map(|f| f.digest().to_owned())
            .collect::<Vec<_>>();
        // A full copy in another torrent must not make this source look complete.
        let original = rt.state.focus.file.clone();
        rt.update(|s, _| {
            let selected = s
                .files
                .iter_mut()
                .find(|f| f.file.sha256 == original)
                .unwrap();
            for entry in &mut selected.file.torrents {
                if entry.info_hash == base {
                    entry.pieces = PieceRatio::new(0, 1000);
                }
            }
        });
        for (tab, matches) in [
            ("Has pieces", PieceRatio::has_any as fn(&PieceRatio) -> bool),
            ("Gaps", PieceRatio::is_partial),
            ("Files", |_| true),
        ] {
            let key = format!("filter-{tab}");
            assert!(rt.find(&key).is_some(), "{key} at {width}");
            rt.click(&key);
            rt.frame(0.016);
            let mut visible = Vec::new();
            for sha in &ids {
                let file = rt.state.files.iter().find(|f| f.digest() == sha).unwrap();
                let expected = file
                    .file
                    .torrents
                    .iter()
                    .any(|r| r.info_hash == base && matches(&r.pieces));
                assert_eq!(
                    rt.find(&format!("file-{sha}")).is_some(),
                    expected,
                    "{tab} {sha} at {width}"
                );
                if expected {
                    visible.push(sha.as_str());
                }
            }
            assert!(visible.contains(&rt.state.selected().unwrap().digest()));
        }
    }
}

#[test]
fn sample_piece_filters_select_the_matching_occurrence_of_a_repeated_digest() {
    let s = Preview::new("/");
    let mut f = s
        .files
        .iter()
        .find(|f| f.file.display_name() == "README.txt")
        .unwrap()
        .clone();
    let base = f.file.torrents[0].info_hash.clone();
    let other = f.file.torrents[2].info_hash.clone();
    f.file.torrents[0].pieces = PieceRatio::new(0, 1000);
    f.file.torrents[1].pieces = PieceRatio::new(1, 1);
    f.file.torrents[2].pieces = PieceRatio::new(0, 0);
    for _ in 0..3 {
        f.file.torrents.rotate_left(1);
        assert_eq!(
            Scope::HasPieces.piece_entry(&f, &base).unwrap().pieces,
            PieceRatio::new(1, 1)
        );
        assert_eq!(
            Scope::Gaps.piece_entry(&f, &base).unwrap().pieces,
            PieceRatio::new(0, 1000)
        );
        assert!(Scope::HasPieces.piece_entry(&f, &other).is_none());
        assert!(Scope::Gaps.piece_entry(&f, &other).is_none());
    }
}

#[test]
fn preview_links_reopen_the_piece_filter_even_when_selection_is_unchanged() {
    let mut rt = screen("browse", (1180., 720.));
    let original = rt.state.focus.file.clone();
    for (tab, scope, query) in [
        ("Has pieces", Scope::HasPieces, "has_pieces"),
        ("Gaps", Scope::Gaps, "gaps"),
    ] {
        rt.click(&format!("filter-{tab}"));
        rt.frame(0.016);
        if scope == Scope::HasPieces {
            assert_eq!(rt.state.focus.file, original);
        }
        let link = rt.take_history_requests().pop().unwrap().url;
        assert!(link.contains(&format!("&subset={query}")));
        let reopened = Preview::new(&link);
        assert!(reopened.scope == scope);
        assert_eq!(reopened.focus.file, rt.state.focus.file);
        assert!(scope.matches(reopened.selected().unwrap(), &reopened));
    }
}

#[test]
fn preview_empty_piece_filter_clears_selection_and_recovers_the_whole_torrent() {
    let mut rt = screen("browse", (320., 600.));
    let base = rt.state.focus.base.clone();
    rt.update(|s, _| {
        for file in &mut s.files {
            for entry in &mut file.file.torrents {
                if entry.info_hash == base {
                    entry.pieces = PieceRatio::new(0, 1);
                }
            }
        }
    });
    rt.frame(0.016);
    rt.click("filter-Has pieces");
    rt.frame(0.016);
    assert!(rt.state.focus.file.is_none());
    rt.click_by_role("button", "Show all files");
    rt.frame(0.016);
    assert!(rt.state.scope == Scope::All);
    assert_eq!(rt.state.focus.base, base);
    assert!(rt.state.selected().unwrap().in_torrent(&base));
}
