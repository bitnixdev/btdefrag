use super::*;
use MetadataAction::*;
use MetadataEvent::*;
use UtMetadataMessage::*;

const FIRST: [u8; 20] = [1; 20];
const NEXT: [u8; 20] = [2; 20];

/// A canonical dictionary of exactly the given size, including arbitrary bytes
/// which look like bencode delimiters.
fn dictionary(size: usize) -> Vec<u8> {
    let count = (1..=8)
        .map(|digits| size - 6 - digits)
        .find(|n| format!("d1:x{n}:").len() + *n + 1 == size)
        .unwrap();
    let mut data = format!("d1:x{count}:").into_bytes();
    data.extend((0..count).map(|n| n as u8));
    data.push(b'e');
    data
}

fn identity(info: &[u8]) -> MetadataIdentity {
    MetadataIdentity::V1(Sha1::digest(info).into())
}

fn offer(peer_id: [u8; 20], size: usize) -> MetadataEvent {
    PeerHasMetadata {
        peer_id,
        metadata_size: size as u64,
    }
}

fn block(peer_id: [u8; 20], piece: u32, info: &[u8]) -> MetadataEvent {
    let range = MetadataSize(info.len()).range(piece).unwrap();
    PieceReceived {
        peer_id,
        piece,
        total_size: info.len() as u64,
        data: info[range].to_vec(),
    }
}

#[test]
fn request_and_reject_match_wire_examples() {
    for (msg, wire) in [
        (Request { piece: 0 }, &b"d8:msg_typei0e5:piecei0ee"[..]),
        (Request { piece: 5 }, b"d8:msg_typei0e5:piecei5ee"),
        (Reject { piece: 0 }, b"d8:msg_typei2e5:piecei0ee"),
        (
            Reject { piece: u32::MAX },
            b"d8:msg_typei2e5:piecei4294967295ee",
        ),
    ] {
        assert_eq!(msg.encode(), wire);
        assert_eq!(UtMetadataMessage::decode(wire), Ok(msg));
        for end in 0..wire.len() {
            assert!(UtMetadataMessage::decode(&wire[..end]).is_err());
        }
    }
    let data = Data {
        piece: 0,
        total_size: 4,
        data: b"\0ed\xff".to_vec(),
    };
    let wire = b"d8:msg_typei1e5:piecei0e10:total_sizei4ee\0ed\xff";
    assert_eq!(data.encode(), wire);
    assert_eq!(UtMetadataMessage::decode(wire), Ok(data));
}

#[test]
fn untrusted_headers_cannot_wrap_or_split_a_control_message() {
    for payload in [
        &b"d5:piecei0ee"[..],
        b"d8:msg_typei0ee",
        b"d8:msg_typei0e5:piecei0e5:piecei1ee",
        b"d8:msg_typei0e5:piecei-1ee",
        b"d8:msg_typei2e5:piecei4294967296ee",
        b"d8:msg_typei0e5:piecei0eeTRAILING",
        b"d8:msg_typei2e5:piecei0eeTRAILING",
        b"d8:msg_typei1e5:piecei0e10:total_sizei-1ee",
        b"d8:msg_typei1e5:piecei0ee",
        b"d8:msg_typei1e5:piecei0e10:total_sizei0ee",
        b"d8:msg_typei1e5:piecei0e10:total_sizei16385eea",
        b"d8:msg_typei1e5:piecei1e10:total_sizei16384eea",
        b"d8:msg_typei1e5:piecei1e10:total_sizei16385eeab",
        b"d18446744073709551615:",
    ] {
        assert!(UtMetadataMessage::decode(payload).is_err(), "{payload:?}");
    }
    let deep = [
        b"d1:x".as_slice(),
        &[b'l'; 101],
        &[b'e'; 101],
        b"8:msg_typei0e5:piecei0ee",
    ]
    .concat();
    assert!(UtMetadataMessage::decode(&deep).is_err());
    let nested = b"d5:piecei9e1:xld1:k1:eee8:msg_typei0ee";
    assert_eq!(UtMetadataMessage::decode(nested), Ok(Request { piece: 9 }));
    assert_eq!(
        UtMetadataMessage::decode(b"d8:msg_typei99eeextra"),
        Err(MetadataDecodeError::UnknownMsgType(99))
    );
}

#[test]
fn source_requires_verified_info_and_replies_at_every_boundary() {
    let missing = MetadataSource::default();
    assert_eq!(missing.size(), None);
    assert_eq!(missing.response(12), Reject { piece: 12 });
    for n in [0, 1, 2, 3] {
        for tail in [0, 1, 2, 500, METADATA_PIECE_SIZE - 1] {
            let size = n * METADATA_PIECE_SIZE + tail;
            if size < 10 {
                continue;
            }
            let info = Arc::new(dictionary(size));
            let source = MetadataSource::verified(identity(&info).wire_hash(), Some(info.clone()));
            assert_eq!(source.size(), Some(size as u64));
            let mut assembled = Vec::new();
            for (piece, expected) in info.chunks(METADATA_PIECE_SIZE).enumerate() {
                let wire = source.response(piece as u32).encode();
                let message = UtMetadataMessage::decode(&wire).unwrap();
                assert_eq!(
                    message,
                    Data {
                        piece: piece as u32,
                        total_size: size as u64,
                        data: expected.to_vec()
                    }
                );
                let Data { data, .. } = message else {
                    unreachable!()
                };
                assembled.extend_from_slice(&data);
            }
            assert_eq!(assembled, *info);
            for piece in [size.div_ceil(METADATA_PIECE_SIZE) as u32, u32::MAX] {
                assert_eq!(source.response(piece), Reject { piece });
            }
            let stale = MetadataSource::verified([0; 20], Some(info));
            assert_eq!(stale.size(), None);
            assert_eq!(stale.response(0), Reject { piece: 0 });
        }
    }
}

#[test]
fn v2_authenticates_the_full_digest_and_hybrid_requires_both() {
    let info = b"d12:meta versioni2e6:pieces0:e";
    let v2: [u8; 32] = Sha256::digest(info).into();
    let v1: [u8; 20] = Sha1::digest(info).into();
    let mut truncated = v2;
    truncated[31] ^= 1;
    for (expected, valid) in [
        (MetadataIdentity::V2(v2), true),
        (MetadataIdentity::V2(truncated), false),
        (MetadataIdentity::Hybrid { v1, v2 }, true),
        (MetadataIdentity::Hybrid { v1, v2: truncated }, false),
        (MetadataIdentity::Hybrid { v1: [1; 20], v2 }, false),
    ] {
        let (download, _) = MetadataDownload::new(expected).transition(offer(FIRST, info.len()));
        let (_, actions) = download.transition(block(FIRST, 0, info));
        let expected = if valid {
            MetadataComplete {
                metadata: info.to_vec(),
            }
        } else {
            VerificationFailed
        };
        assert_eq!(actions, [expected]);
    }
    let v2_only = b"d12:meta versioni2ee";
    let v2_hash = MetadataIdentity::V2(Sha256::digest(v2_only).into());
    let source = MetadataSource::verified(v2_hash.wire_hash(), Some(Arc::new(v2_only.to_vec())));
    assert!(matches!(source.response(0), Data { .. }));
    assert!(!identity(v2_only).verify(v2_only));

    for raw in [&b"le"[..], b"d1:zi1e1:ai2ee", b"deTRAILING"] {
        assert!(!identity(raw).verify(raw));
    }
}

#[test]
fn out_of_order_download_ignores_unrequested_duplicates_and_stale_replies() {
    for size in [500, 2 * METADATA_PIECE_SIZE, 3 * METADATA_PIECE_SIZE + 37] {
        let info = dictionary(size);
        let pieces = size.div_ceil(METADATA_PIECE_SIZE) as u32;
        let (mut dl, actions) =
            MetadataDownload::new(identity(&info)).transition(offer(FIRST, size));
        assert_eq!(
            actions,
            (0..pieces)
                .map(|piece| SendRequest {
                    peer_id: FIRST,
                    piece
                })
                .collect::<Vec<_>>()
        );
        let (next, actions) = dl.transition(offer(NEXT, size));
        assert!(actions.is_empty());
        dl = next;
        for event in [
            PieceRejected {
                peer_id: NEXT,
                piece: 0,
            },
            RequestTimedOut {
                peer_id: NEXT,
                piece: 0,
            },
            block(NEXT, 0, &info),
            PieceReceived {
                peer_id: FIRST,
                piece: u32::MAX,
                total_size: 0,
                data: vec![],
            },
        ] {
            let (next, actions) = dl.transition(event);
            assert!(actions.is_empty());
            dl = next;
        }
        for piece in (0..pieces).rev() {
            let (next, actions) = dl.transition(block(FIRST, piece, &info));
            if piece == 0 {
                assert_eq!(
                    actions,
                    [MetadataComplete {
                        metadata: info.clone()
                    }]
                );
            } else {
                assert!(actions.is_empty());
            }
            let (next, actions) = next.transition(PieceReceived {
                peer_id: FIRST,
                piece,
                total_size: size as u64,
                data: vec![0],
            });
            assert!(actions.is_empty());
            dl = next;
        }
        assert!(dl.transition(offer(NEXT, size)).1.is_empty());
    }
}

#[test]
fn failures_release_the_request_and_cannot_pin_a_bad_size() {
    let info = dictionary(500);
    for event in [
        PieceRejected {
            peer_id: FIRST,
            piece: 0,
        },
        RequestTimedOut {
            peer_id: FIRST,
            piece: 0,
        },
        PeerDisconnected { peer_id: FIRST },
        PieceReceived {
            peer_id: FIRST,
            piece: 0,
            total_size: 501,
            data: info.clone(),
        },
        PieceReceived {
            peer_id: FIRST,
            piece: 0,
            total_size: 500,
            data: vec![1; 499],
        },
    ] {
        let (dl, _) = MetadataDownload::new(identity(&info)).transition(offer(FIRST, 500));
        let (dl, _) = dl.transition(offer(NEXT, 500));
        let (dl, actions) = dl.transition(event);
        assert_eq!(
            actions,
            [SendRequest {
                peer_id: NEXT,
                piece: 0
            }]
        );
        let (dl, actions) = dl.transition(block(FIRST, 0, &info));
        assert!(actions.is_empty());
        assert_eq!(
            dl.transition(block(NEXT, 0, &info)).1,
            [MetadataComplete {
                metadata: info.clone()
            }]
        );
    }
    let (dl, _) = MetadataDownload::new(identity(&info)).transition(offer(FIRST, 501));
    let (dl, _) = dl.transition(offer(NEXT, 500));
    let (dl, actions) = dl.transition(block(FIRST, 0, &dictionary(501)));
    assert_eq!(
        actions,
        [
            VerificationFailed,
            SendRequest {
                peer_id: NEXT,
                piece: 0
            }
        ]
    );
    assert_eq!(
        dl.transition(block(NEXT, 0, &info)).1,
        [MetadataComplete { metadata: info }]
    );
}

#[test]
fn extreme_sizes_and_parallelism_are_bounded() {
    let mut dl = MetadataDownload::new(MetadataIdentity::V1([0; 20]));
    for metadata_size in [0, 16 * 1024 * 1024 + 1, u64::MAX] {
        let (next, actions) = dl.transition(PeerHasMetadata {
            peer_id: FIRST,
            metadata_size,
        });
        assert!(actions.is_empty());
        dl = next;
    }
    let mut pending = 0;
    for n in 1..=10 {
        let (next, actions) = dl.transition(offer([n; 20], 16 * 1024 * 1024));
        assert!(actions.len() <= 4);
        pending += actions.len();
        dl = next;
    }
    assert_eq!(pending, 16);
    assert_eq!(
        dl.transition(PieceReceived {
            peer_id: FIRST,
            piece: 0,
            total_size: 16 * 1024 * 1024,
            data: vec![1; METADATA_PIECE_SIZE]
        })
        .1
        .len(),
        1
    );
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0009() {
    use crate::bep::conformance::trace;
    use serde_json::json;

    let info = dictionary(METADATA_PIECE_SIZE + 71);
    let expected = identity(&info);
    let mut dl = MetadataDownload::new(expected);
    let mut source = MetadataSource::default();
    let mut run = vec![json!({"state":{"complete":source.size().is_some()}})];
    let pending = |actions: &[MetadataAction]| {
        actions
            .iter()
            .filter_map(|action| match action {
                SendRequest {
                    peer_id: FIRST,
                    piece,
                } => Some(*piece),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    for attempt in 0..3 {
        let (next, requests) = dl.transition(offer(FIRST, info.len()));
        dl = next;
        run.push(json!({"action":"offer","args":[], "state":{"pending":pending(&requests)}}));
        if attempt == 0 {
            let (next, actions) = dl.transition(PieceRejected {
                peer_id: FIRST,
                piece: 1,
            });
            dl = next;
            run.push(json!({"action":"reject","args":[], "state":{"pending":pending(&actions)}}));
            continue;
        }
        for (piece, owner, intact) in [
            (0, false, false),
            (1, true, attempt == 2),
            (1, true, false),
            (0, true, true),
        ] {
            let mut bytes = info.clone();
            if !intact {
                bytes[piece as usize * METADATA_PIECE_SIZE] ^= 1;
            }
            let (next, actions) =
                dl.transition(block(if owner { FIRST } else { NEXT }, piece, &bytes));
            dl = next;
            let failed = actions.contains(&VerificationFailed);
            let complete = actions
                .iter()
                .any(|action| matches!(action, MetadataComplete { .. }));
            for action in actions {
                if let MetadataComplete { metadata } = action {
                    source =
                        MetadataSource::verified(expected.wire_hash(), Some(Arc::new(metadata)));
                }
            }
            run.push(
                json!({"action":"block","args":[piece,owner,intact],"state":{
                    "complete":complete,"failed":failed
                }}),
            );
            for index in 0..3 {
                let (sent, reply) = match source.response(index) {
                    Data { piece, .. } => (true, piece),
                    Reject { piece } => (false, piece),
                    Request { .. } => panic!("unexpected metadata request"),
                };
                run.push(
                    json!({"action":"request","args":[index],"state":{"sent":sent,"reply":reply}}),
                );
            }
        }
    }
    trace(9, run);
}
