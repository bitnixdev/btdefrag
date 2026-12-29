use rune::{Key, KeyEvent, Runtime};
use std::collections::HashSet;

use super::compare::Partition;
use super::file::{PathSize, SeedFile};
use super::model::{Preview, bytes};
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
    assert_eq!(rt.state.find_files().len(), 1);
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
