//! BEP 3 piece availability, in wire order (most significant bit first).

#[derive(Clone, Debug, Default)]
pub struct Bitfield {
    bytes: Vec<u8>,
    total_pieces: u32,
}

impl Bitfield {
    /// Missing bytes advertise no pieces yet. Discard any excess and clear
    /// spare bits so a later HAVE can change exactly one real piece.
    pub fn from_wire(total_pieces: u32, mut bytes: Vec<u8>) -> Self {
        bytes.resize(total_pieces.div_ceil(8) as usize, 0);
        let used = total_pieces % 8;
        if used != 0 {
            *bytes.last_mut().unwrap() &= 0xff << (8 - used);
        }
        Self {
            bytes,
            total_pieces,
        }
    }

    pub fn empty(total_pieces: u32) -> Self {
        Self::from_wire(total_pieces, Vec::new())
    }

    pub fn complete(total_pieces: u32) -> Self {
        Self::from_wire(total_pieces, vec![0xff; total_pieces.div_ceil(8) as usize])
    }

    pub fn from_indices(total_pieces: u32, have_indices: &[i32]) -> Self {
        let mut bits = Self::empty(total_pieces);
        for &index in have_indices {
            if let Ok(index) = u32::try_from(index) {
                bits.mark(index);
            }
        }
        bits
    }

    /// Return true only when the report adds a previously absent piece.
    pub fn mark(&mut self, index: u32) -> bool {
        if index >= self.total_pieces {
            return false;
        }
        let byte = &mut self.bytes[index as usize / 8];
        let mask = 0x80 >> (index % 8);
        let changed = *byte & mask == 0;
        *byte |= mask;
        changed
    }

    /// Return true only when a previously advertised piece is withdrawn.
    pub fn clear(&mut self, index: u32) -> bool {
        if !self.contains(index) {
            return false;
        }
        self.bytes[index as usize / 8] &= !(0x80 >> (index % 8));
        true
    }

    pub fn contains(&self, index: u32) -> bool {
        index < self.total_pieces && self.bytes[index as usize / 8] & (0x80 >> (index % 8)) != 0
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn count_ones(&self) -> u32 {
        self.bytes.iter().map(|byte| byte.count_ones()).sum()
    }

    pub fn is_partial(&self) -> bool {
        (1..self.total_pieces).contains(&self.count_ones())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_length_and_spare_bits_never_change_the_piece_domain() {
        for total in 0_u32..=33 {
            for len in 0..=6 {
                let mut bits = Bitfield::from_wire(total, vec![0xff; len]);
                let reported = total.min(len as u32 * 8);
                assert_eq!(bits.count_ones(), reported);
                for index in 0..total {
                    assert_eq!(bits.mark(index), index >= reported);
                }
                assert!(!bits.mark(total));
                assert!(!bits.contains(total));
                assert_eq!(bits.count_ones(), total);
                assert_eq!(bits.as_bytes(), Bitfield::complete(total).as_bytes());
                for index in (0..total).rev() {
                    assert!(bits.clear(index));
                    assert!(!bits.clear(index));
                    assert_eq!(bits.count_ones(), index);
                }
                assert!(!bits.clear(total));
            }
        }
    }

    #[test]
    fn mark_reports_only_transitions_without_rewriting_other_bits() {
        let mut peer = Bitfield::from_wire(16, vec![0x01, 0x01]);
        for (index, changed) in [
            (0, true),
            (7, false),
            (8, true),
            (8, false),
            (16, false),
            (u32::MAX, false),
        ] {
            assert_eq!(peer.mark(index), changed);
        }
        assert_eq!(peer.as_bytes(), &[0x81, 0x81]);
        assert_eq!(peer.count_ones(), 4);
        assert!(peer.contains(15));
    }

    #[test]
    fn make_bitfield_msb_first() {
        // Piece 0 → bit 7 of byte 0; piece 7 → bit 0 of byte 0; piece 8 → bit 7 of byte 1
        let bf = Bitfield::from_indices(16, &[0, 7, 8]);
        assert_eq!(bf.as_bytes()[0], 0b1000_0001); // piece 0 (bit 7) + piece 7 (bit 0)
        assert_eq!(bf.as_bytes()[1], 0b1000_0000); // piece 8 (bit 7)
    }

    #[test]
    fn make_bitfield_empty() {
        let bf = Bitfield::from_indices(16, &[]);
        assert_eq!(bf.as_bytes(), vec![0, 0]);
    }

    #[test]
    fn bitfield_has_piece_basic() {
        let bf = Bitfield::from_indices(16, &[0, 5, 15]);
        assert!(bf.contains(0));
        assert!(bf.contains(5));
        assert!(bf.contains(15));
        assert!(!bf.contains(1));
        assert!(!bf.contains(14));
    }

    #[test]
    fn bitfield_has_piece_out_of_range() {
        let bf = Bitfield::from_indices(8, &[0]);
        assert!(!bf.contains(100));
    }

    #[test]
    fn make_complete_bitfield_exact() {
        assert_eq!(Bitfield::complete(8).as_bytes(), vec![0xFF]);
        assert_eq!(Bitfield::complete(16).as_bytes(), vec![0xFF, 0xFF]);
    }

    #[test]
    fn make_complete_bitfield_spare_bits() {
        // 10 pieces → 2 bytes, last byte has 6 spare bits → 0xFF << 6 = 0xC0
        let bf = Bitfield::complete(10);
        assert_eq!(bf.as_bytes().len(), 2);
        assert_eq!(bf.as_bytes()[0], 0xFF);
        assert_eq!(bf.as_bytes()[1], 0xC0);

        // 1 piece → 1 byte, 7 spare bits → 0xFF << 7 = 0x80
        let bf = Bitfield::complete(1);
        assert_eq!(bf.as_bytes(), vec![0x80]);
    }
}
