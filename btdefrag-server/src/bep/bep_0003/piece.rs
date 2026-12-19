use sha1::{Digest, Sha1};
use std::collections::BTreeMap;

pub struct PieceHash([u8; 20]);

impl From<[u8; 20]> for PieceHash {
    fn from(hash: [u8; 20]) -> Self {
        Self(hash)
    }
}

impl PieceHash {
    pub fn matches(&self, data: &[u8]) -> bool {
        Sha1::digest(data)[..] == self.0
    }

    /// Explicit BEP 47 padding has known contents. Hash it in bounded chunks
    /// without transferring or allocating the missing tail.
    pub fn matches_padded(&self, data: &[u8], size: u32) -> bool {
        let Some(mut remaining) = (size as usize).checked_sub(data.len()) else {
            return false;
        };
        let mut hash = Sha1::new();
        hash.update(data);
        const ZEROS: [u8; 16384] = [0; 16384];
        while remaining > 0 {
            let n = remaining.min(ZEROS.len());
            hash.update(&ZEROS[..n]);
            remaining -= n;
        }
        hash.finalize()[..] == self.0
    }
}

pub const BLOCK_SIZE: u32 = 16 * 1024;

/// Store only received blocks. The request grid makes overlap impossible.
pub struct PartialPiece {
    length: u32,
    blocks: BTreeMap<u32, Vec<u8>>,
}

impl PartialPiece {
    pub fn new(length: u32) -> Self {
        Self {
            length,
            blocks: BTreeMap::new(),
        }
    }

    pub fn requests(length: u32) -> impl Iterator<Item = (u32, u32)> {
        (0..length)
            .step_by(BLOCK_SIZE as usize)
            .map(move |offset| (offset, BLOCK_SIZE.min(length - offset)))
    }

    pub fn add_block(&mut self, offset: u32, data: Vec<u8>) -> bool {
        if offset >= self.length
            || !offset.is_multiple_of(BLOCK_SIZE)
            || data.len() != BLOCK_SIZE.min(self.length - offset) as usize
        {
            return false;
        }
        self.blocks.entry(offset).or_insert(data);
        self.blocks.len() == self.length.div_ceil(BLOCK_SIZE) as usize
    }

    pub fn verified_by(
        self,
        accepts: impl FnOnce(&[u8]) -> anyhow::Result<bool>,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        let mut piece = Vec::with_capacity(self.length as usize);
        for block in self.blocks.into_values() {
            piece.extend_from_slice(&block);
        }
        Ok((piece.len() == self.length as usize && accepts(&piece)?).then_some(piece))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "requires spock"]
    fn spock_bep_0003() {
        use crate::bep::conformance::trace;
        use serde_json::json;

        let mut bytes = vec![0x5a; BLOCK_SIZE as usize];
        bytes.extend(b"last bytes");
        let hash = PieceHash::from(<[u8; 20]>::from(Sha1::digest(&bytes)));
        for steps in [
            &[(1, true), (1, false), (0, true)][..],
            &[(0, false), (0, true), (1, true)],
            &[(0, true), (1, false)],
            &[(1, true)],
        ] {
            let mut piece = PartialPiece::new(bytes.len() as u32);
            let observed = |piece: &PartialPiece| {
                let received: Vec<_> = piece
                    .blocks
                    .keys()
                    .map(|start| start / BLOCK_SIZE)
                    .collect();
                let corrupt: Vec<_> = piece
                    .blocks
                    .iter()
                    .filter_map(|(&offset, block)| {
                        (!bytes[offset as usize..].starts_with(block))
                            .then_some(offset / BLOCK_SIZE)
                    })
                    .collect();
                json!({"received":received,"corrupt":corrupt})
            };
            let mut run = vec![json!({"state":observed(&piece)})];
            piece.add_block(1, vec![0x5a; BLOCK_SIZE as usize]);
            run.push(json!({"action":"discard","args":[],"state":observed(&piece)}));
            for &(index, intact) in steps {
                let (offset, length) = PartialPiece::requests(bytes.len() as u32)
                    .nth(index)
                    .unwrap();
                let mut block = bytes[offset as usize..(offset + length) as usize].to_vec();
                if !intact {
                    block[0] ^= 1;
                }
                let complete = piece.add_block(offset, block);
                let mut state = observed(&piece);
                state["complete"] = json!(complete);
                run.push(json!({"action":"receive","args":[index,intact],"state":state}));
            }
            let verified = piece
                .verified_by(|bytes| Ok(hash.matches(bytes)))
                .unwrap()
                .is_some();
            run.push(json!({"action":"verify","args":[],"state":{"verified":verified}}));
            trace(3, run);
        }
    }

    #[test]
    fn out_of_order_with_duplicates_and_invalid_ranges() {
        let mut data = vec![42; BLOCK_SIZE as usize];
        data.extend(b"end");
        let mut piece = PartialPiece::new(data.len() as u32);
        assert!(!piece.add_block(BLOCK_SIZE, b"end".to_vec()));
        assert!(!piece.add_block(BLOCK_SIZE, b"bad".to_vec()));
        assert!(!piece.add_block(1, data.clone()));
        assert!(!piece.add_block(0, data.clone()));
        assert!(!piece.add_block(u32::MAX, vec![1]));
        assert!(piece.add_block(0, data[..BLOCK_SIZE as usize].to_vec()));
        assert_eq!(
            piece
                .verified_by(|bytes| Ok(
                    PieceHash::from(<[u8; 20]>::from(Sha1::digest(&data))).matches(bytes)
                ))
                .unwrap()
                .unwrap(),
            data
        );
    }
}
