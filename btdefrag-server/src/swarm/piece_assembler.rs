use sha1::{Digest, Sha1};
use std::collections::BTreeMap;

const BLOCK_SIZE: u32 = 16 * 1024;

/// Store only received blocks. The request grid makes overlap impossible.
pub struct PieceAssembler {
    length: u32,
    blocks: BTreeMap<u32, Vec<u8>>,
}

impl PieceAssembler {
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

    pub fn finish(self, expected: &[u8; 20]) -> Option<Vec<u8>> {
        let mut piece = Vec::with_capacity(self.length as usize);
        for block in self.blocks.into_values() {
            piece.extend_from_slice(&block);
        }
        (piece.len() == self.length as usize && Sha1::digest(&piece)[..] == expected[..])
            .then_some(piece)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn out_of_order_with_duplicates_and_invalid_ranges() {
        let mut data = vec![42; BLOCK_SIZE as usize];
        data.extend(b"end");
        let mut piece = PieceAssembler::new(data.len() as u32);
        assert!(!piece.add_block(BLOCK_SIZE, b"end".to_vec()));
        assert!(!piece.add_block(BLOCK_SIZE, b"bad".to_vec()));
        assert!(!piece.add_block(1, data.clone()));
        assert!(!piece.add_block(0, data.clone()));
        assert!(!piece.add_block(u32::MAX, vec![1]));
        assert!(piece.add_block(0, data[..BLOCK_SIZE as usize].to_vec()));
        assert_eq!(piece.finish(&Sha1::digest(&data).into()).unwrap(), data);
    }
}
