use super::*;
use crate::bep::{
    bep_0003::messages::PeerMessage,
    conformance::{trace, trace_model},
};
use crate::torrent::{Metainfo, Verification};
use serde_json::json;
use sha1::{Digest, Sha1};

fn h(data: &[u8]) -> Hash {
    Sha1::digest(data).into()
}

fn combine(left: Hash, right: Hash) -> Hash {
    h(&[left, right].concat())
}

fn reference(mut leaves: Vec<Hash>) -> Hash {
    leaves.resize(leaves.len().next_power_of_two(), [0; 20]);
    while leaves.len() > 1 {
        leaves = leaves
            .chunks_exact(2)
            .map(|pair| combine(pair[0], pair[1]))
            .collect();
    }
    leaves[0]
}

fn raw(index: u32, begin: u32, proof: &[u8], block: &[u8]) -> Vec<u8> {
    [
        index.to_be_bytes().as_slice(),
        &begin.to_be_bytes(),
        &(proof.len() as u32).to_be_bytes(),
        proof,
        block,
    ]
    .concat()
}

fn proof_bytes(nodes: &[(u32, Hash)]) -> Vec<u8> {
    let mut proof = vec![b'l'];
    for (offset, digest) in nodes {
        proof.extend(format!("li{offset}e20:").bytes());
        proof.extend(digest);
        proof.push(b'e');
    }
    proof.push(b'e');
    proof
}

fn envelope(index: u32, input: u8) -> Vec<u8> {
    let [a, b, c] = [h(b"a"), h(b"b"), h(b"c")];
    let ab = combine(a, b);
    let cz = combine(c, [0; 20]);
    let mut nodes = match index {
        0 => vec![(3, a), (4, b), (2, cz)],
        1 => vec![(4, b), (3, a), (2, cz)],
        2 => vec![(5, c), (6, [0; 20]), (1, ab)],
        _ => unreachable!(),
    };
    nodes.push((0, combine(ab, cz)));
    match input {
        2 => nodes[0].1[3] ^= 1,
        3 => nodes[1].1[6] ^= 1,
        4 => nodes[3].1[0] ^= 1,
        5 => nodes.truncate(3),
        6 => nodes[2] = nodes[1],
        7 => nodes[1].0 = u32::MAX,
        8 => return vec![0; 11],
        9 => nodes.clear(),
        10 => nodes.reverse(),
        _ => {}
    }
    let data = if input == 1 { b'x' } else { b'a' + index as u8 };
    raw(index, 0, &proof_bytes(&nodes), &[data])
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0030() -> Result<()> {
    let root = reference(vec![h(b"a"), h(b"b"), h(b"c")]);
    for first in 0..3 {
        let tree = MerkleTorrent::from_layout(&root, 1, 3)?;
        let known = || {
            (0..3)
                .filter(|&i| tree.proof(i).is_ok())
                .collect::<Vec<_>>()
        };
        let mut events = vec![json!({"state":{"known":known()}})];
        for d in 0..3 {
            let index = (first + d) % 3;
            // Try corruptions with both an empty and a populated cache.
            for input in (2..=10).chain(0..=9) {
                let msg = tree.receive(&envelope(index, input));
                let valid = matches!(&msg,Ok(PeerMessage::Piece{index:i,begin:0,data}) if *i==index && tree.verifies(*i,data,1));
                events.push(json!({"action":"receive","args":[index,input],"state":{
                    "known":known(),"accepted":msg.is_ok(),"valid":valid,"can_relay":tree.proof(index).is_ok()
                }}));
            }
        }
        trace(30, events);
    }
    Ok(())
}

fn info(form: u8) -> Vec<u8> {
    let mut bytes = b"d6:lengthi3e".to_vec();
    if form == 6 {
        bytes.extend(b"12:meta versioni2e");
    }
    bytes.extend(b"4:name1:a12:piece lengthi");
    bytes.extend(if form == 7 { b"0e" } else { b"4e" });
    if matches!(form, 1 | 3) {
        bytes.extend(b"6:pieces20:12345678901234567890");
    }
    if form == 9 {
        bytes.extend(b"7:privatei1e7:privatei1e");
    }
    let root = b"9:root hash20:12345678901234567890";
    match form {
        1 | 2 => {}
        4 => bytes.extend(b"9:root hash19:1234567890123456789"),
        5 => bytes.extend(b"9:root hashi42e"),
        8 => {
            bytes.extend(root);
            bytes.extend(root);
        }
        _ => bytes.extend(root),
    }
    bytes.push(b'e');
    bytes
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0030_meta() {
    let mut events = vec![json!({"state":{"parsed":false}})];
    for form in 0..=10 {
        let original = info(form);
        let mut bytes = [b"d4:info".as_slice(), &original].concat();
        if form == 10 {
            bytes.extend(b"7:comment4:test");
        }
        bytes.push(b'e');
        let meta = Metainfo::parse(&bytes);
        events.push(json!({"action":"read","args":[form],"state":{
            "parsed":meta.is_ok(),
            "original":meta.as_ref().is_ok_and(|m|m.info_hash==h(&original) && m.info_dict_bytes==original),
            "regular":meta.as_ref().is_ok_and(|m|matches!(m.verification,Verification::V1(_))),
            "merkle":meta.as_ref().is_ok_and(|m|matches!(m.verification,Verification::Merkle(_))),
        }}));
    }
    trace_model("bep_0030_meta", 30, events)
}

#[test]
fn relays_each_authenticated_piece_across_tree_depths() -> Result<()> {
    for count in 1..=65 {
        let leaves: Vec<_> = (0..count).map(|i| h(&[i as u8])).collect();
        let root = reference(leaves.clone());
        let seed = MerkleTorrent::from_layout(&root, 1, count)?;
        assert!(seed.install(&leaves));
        for index in 0..count as u32 {
            let proof = seed.proof(index)?;
            if count == 13 && index == 8 {
                let offsets = message::HashList::decode(&proof)?
                    .0
                    .into_iter()
                    .map(|(i, _)| i)
                    .collect::<Vec<_>>();
                assert_eq!(offsets, [23, 24, 12, 6, 1, 0]);
            }
            let peer = MerkleTorrent::from_layout(&root, 1, count)?;
            assert_eq!(peer.verifies(index, &[index as u8], 1), count == 1);
            peer.learn(index, &proof)?;
            assert!(peer.verifies(index, &[index as u8], 1));
            assert!(!peer.verifies(index, &[255], 1));
            assert_eq!(peer.proof(index)?, proof);
            assert!(peer.proof(count as u32).is_err());
        }
    }
    Ok(())
}

#[test]
fn rejects_invalid_filler_even_with_consistent_root_and_bad_envelopes() -> Result<()> {
    let a = h(b"a");
    let root = combine(combine(a, a), combine(a, a));
    let tree = MerkleTorrent::from_layout(&root, 1, 3)?;
    let path = proof_bytes(&[(5, a), (6, a), (1, combine(a, a)), (0, root)]);
    assert!(tree.learn(2, &path).is_err());
    assert!(tree.proof(2).is_err());
    let tree = MerkleTorrent::from_layout(&h(b"abc"), 3, 3)?;
    let proof = tree.proof(0)?;
    for bytes in [
        raw(0, 0, b"le", b"a"),
        raw(0, 1, &proof, b"bc"),
        raw(0, 0, &proof, b""),
        raw(0, 0, &proof, b"abcd"),
        raw(0, 0, &[b'l'; 1025], b"a"),
        raw(0, u32::MAX, b"le", b"a"),
        raw(1, 1, b"le", b"b"),
        vec![u8::MAX; 13],
    ] {
        assert!(tree.receive(&bytes).is_err());
    }
    for blank in [b"le".as_slice(), b""] {
        tree.receive(&raw(0, 1, blank, b"bc"))?;
    }
    assert!(MerkleTorrent::from_layout(&root, 1, i64::MAX).is_err());
    assert!(MerkleTorrent::from_layout(&root, i64::MAX, i64::MAX).is_err());
    Ok(())
}

mod wire;
