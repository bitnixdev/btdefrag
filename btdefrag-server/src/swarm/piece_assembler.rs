// In-memory tracker for partially-received pieces.
//
// Standard 16 KiB blocks. Tracks which blocks have been received,
// assembles complete pieces, and verifies SHA-1.

use sha1::{Digest, Sha1};
use std::collections::HashMap;

const BLOCK_SIZE: u32 = 16 * 1024; // 16 KiB

pub struct PieceAssembler {
    pub piece_index: u32,
    piece_length: u32,
    expected_hash: [u8; 20],
    blocks: HashMap<u32, Vec<u8>>, // offset -> data
    bytes_received: u32,
}

impl PieceAssembler {
    pub fn new(piece_index: u32, piece_length: u32, expected_hash: [u8; 20]) -> Self {
        Self {
            piece_index,
            piece_length,
            expected_hash,
            blocks: HashMap::new(),
            bytes_received: 0,
        }
    }

    /// Add a block at the given offset. Returns true when all blocks have been received.
    pub fn add_block(&mut self, offset: u32, data: Vec<u8>) -> bool {
        let len = data.len() as u32;
        if self.blocks.contains_key(&offset) {
            return self.is_complete();
        }
        self.blocks.insert(offset, data);
        self.bytes_received += len;
        self.is_complete()
    }

    /// Check if all bytes of the piece have been received.
    pub fn is_complete(&self) -> bool {
        self.bytes_received >= self.piece_length
    }

    /// Concatenate all blocks in order to produce the full piece data.
    pub fn assemble(&self) -> Vec<u8> {
        let mut offsets: Vec<u32> = self.blocks.keys().copied().collect();
        offsets.sort();
        let mut result = Vec::with_capacity(self.piece_length as usize);
        for offset in offsets {
            result.extend_from_slice(&self.blocks[&offset]);
        }
        result
    }

    /// Verify the assembled piece against the expected SHA-1 hash.
    pub fn verify(&self) -> bool {
        let data = self.assemble();
        let mut hasher = Sha1::new();
        hasher.update(&data);
        let hash: [u8; 20] = hasher.finalize().into();
        hash == self.expected_hash
    }

    /// Return list of (offset, length) for blocks not yet received.
    pub fn missing_blocks(&self) -> Vec<(u32, u32)> {
        let mut missing = Vec::new();
        let mut offset = 0u32;
        while offset < self.piece_length {
            let len = BLOCK_SIZE.min(self.piece_length - offset);
            if !self.blocks.contains_key(&offset) {
                missing.push((offset, len));
            }
            offset += len;
        }
        missing
    }

    /// Return all block requests for this piece: Vec<(offset, length)>.
    pub fn all_blocks(&self) -> Vec<(u32, u32)> {
        let mut blocks = Vec::new();
        let mut offset = 0u32;
        while offset < self.piece_length {
            let len = BLOCK_SIZE.min(self.piece_length - offset);
            blocks.push((offset, len));
            offset += len;
        }
        blocks
    }
}
