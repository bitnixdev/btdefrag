//! BEP 30. One SHA-1 tree over the entire v1 piece grid. Indices in
//! Tr_hashpiece are breadth-first node offsets, not piece indices.
mod message;
pub use message::HashPiece;

use crate::bep::bep_0003::piece::PieceHash;
use anyhow::{Context, Result, ensure};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

type Hash = [u8; 20];

#[derive(Clone, Copy, PartialEq, Eq)]
struct Node(Hash);
impl Node {
    fn parent(self, right: Self) -> Self {
        use sha1::{Digest, Sha1};
        Self(
            Sha1::new()
                .chain_update(self.0)
                .chain_update(right.0)
                .finalize()
                .into(),
        )
    }
}

/// Use space proportional to authenticated nodes until an entire tree
/// is available. Full seeds use a single breadth-first array.
enum Nodes {
    Sparse(BTreeMap<u32, Node>),
    Complete(Vec<Node>),
}

impl Nodes {
    fn at(&self, offset: u32) -> Option<Node> {
        match self {
            Self::Sparse(map) => map.get(&offset).copied(),
            Self::Complete(nodes) => nodes.get(offset as usize).copied(),
        }
    }
}

#[derive(Clone)]
pub struct MerkleTorrent {
    root: Node,
    count: u32,
    first: u32,
    length: u32,
    total: u64,
    nodes: Arc<RwLock<Nodes>>,
}

impl std::fmt::Debug for MerkleTorrent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MerkleTorrent")
            .field("pieces", &self.count)
            .finish_non_exhaustive()
    }
}

impl MerkleTorrent {
    fn new(root: Node, count: u32, first: u32, length: u32, total: u64) -> Self {
        Self {
            root,
            count,
            first,
            length,
            total,
            nodes: Arc::new(RwLock::new(Nodes::Sparse(BTreeMap::from([(0, root)])))),
        }
    }

    /// A tiny dictionary can otherwise reserve gigabytes of peer bitfields,
    /// catalog rows or piece buffers. Bound a dense tree to 40 MiB.
    pub fn from_layout(root: &[u8], piece_length: i64, total: i64) -> Result<Self> {
        let length = u32::try_from(piece_length)?;
        let total = u64::try_from(total)?;
        ensure!(
            (1..=64 * 1024 * 1024).contains(&length) && total > 0,
            "invalid Merkle layout"
        );
        let count = u32::try_from(total.div_ceil(u64::from(length)))?;
        ensure!(count <= 1 << 20, "Merkle tree too large");
        let root = Node(root.try_into().context("expected 20-byte root hash")?);
        let first = count.next_power_of_two() - 1;
        Ok(Self::new(root, count, first, length, total))
    }

    pub fn piece_count(&self) -> u32 {
        self.count
    }

    fn leaf(&self, index: u32) -> Result<u32> {
        ensure!(index < self.count, "piece outside Merkle tree");
        Ok(self.first + index)
    }

    fn check_range(&self, index: u32, begin: u32, size: usize) -> Result<()> {
        self.leaf(index)?;
        let length = u64::from(self.length);
        let available = length.min(self.total - length * u64::from(index));
        ensure!(
            (1..=crate::bep::bep_0003::piece::BLOCK_SIZE as usize).contains(&size)
                && u64::from(begin) + size as u64 <= available,
            "invalid hashpiece range"
        );
        Ok(())
    }

    /// Authenticate a complete set of seed hashes from disk or the catalog.
    /// No candidate node becomes visible until the trusted root matches.
    pub(crate) fn install(&self, hashes: &[Hash]) -> bool {
        if hashes.len() != self.count as usize {
            return false;
        }
        let first = self.first as usize;
        let mut nodes = vec![Node([0; 20]); first * 2 + 1];
        for (leaf, hash) in nodes[first..].iter_mut().zip(hashes) {
            *leaf = Node(*hash);
        }
        for index in (0..first).rev() {
            nodes[index] = nodes[2 * index + 1].parent(nodes[2 * index + 2]);
        }
        if nodes[0] != self.root {
            return false;
        }
        *self.nodes.write().expect("Merkle tree poisoned") = Nodes::Complete(nodes);
        true
    }

    /// Only authenticated paths contribute leaves, including a sibling
    /// learned from another piece. A hash hint by itself grants no credit.
    pub(crate) fn authenticated_leaf(&self, index: u32) -> Option<Hash> {
        let leaf = self.leaf(index).ok()?;
        self.nodes
            .read()
            .expect("Merkle tree poisoned")
            .at(leaf)
            .map(|node| node.0)
    }

    pub(crate) fn knows(&self, index: u32) -> bool {
        self.authenticated_leaf(index).is_some()
    }

    pub(crate) fn authenticates(&self, index: u32, digest: &Hash) -> bool {
        self.authenticated_leaf(index).as_ref() == Some(digest)
    }

    pub(crate) fn verifies(&self, index: u32, body: &[u8], wire_size: u32) -> bool {
        let Some(expected) = self.authenticated_leaf(index) else {
            return false;
        };
        let length = u64::from(self.length);
        u64::from(wire_size) == length.min(self.total - length * u64::from(index))
            && PieceHash::from(expected).matches_padded(body, wire_size)
    }

    /// The leaf itself, then its siblings up the tree, then the root.
    /// For one piece, leaf and root are the same node.
    fn path(&self, index: u32) -> Result<Vec<u32>> {
        let mut node = self.leaf(index)?;
        let mut path = vec![node];
        if node != 0 {
            while node != 0 {
                path.push(if node % 2 == 1 { node + 1 } else { node - 1 });
                node = (node - 1) / 2;
            }
            path.push(0);
        }
        Ok(path)
    }

    pub(crate) fn proof(&self, index: u32) -> Result<Vec<u8>> {
        let path = self.path(index)?;
        let nodes = self.nodes.read().expect("Merkle tree poisoned");
        let entries = path
            .into_iter()
            .map(|i| Ok((i, nodes.at(i).context("missing Merkle node")?)))
            .collect::<Result<Vec<_>>>()?;
        Ok(message::HashList(entries).encode())
    }

    /// Node offsets are explicit, so a permutation is unambiguous. Every
    /// offset must be present once. Authenticate all before merging any.
    pub(crate) fn learn(&self, index: u32, bytes: &[u8]) -> Result<()> {
        let path = self.path(index)?;
        let list = message::HashList::decode(bytes)?;
        ensure!(list.0.len() == path.len(), "unexpected Merkle proof length");
        let mut nodes: BTreeMap<_, _> = list.0.into_iter().collect();
        ensure!(
            nodes.len() == path.len() && path.iter().all(|i| nodes.contains_key(i)),
            "invalid Merkle offsets"
        );
        ensure!(nodes[&0] == self.root, "wrong Merkle root");
        let mut node = path[0];
        let mut current = nodes[&node];
        let mut filler = Node([0; 20]);
        let mut span = 1;
        let mut start = index;
        for &offset in path.iter().skip(1).take_while(|&&n| n != 0) {
            let sibling = nodes[&offset];
            let left = node % 2 == 1;
            if left && start + span >= self.count {
                ensure!(sibling == filler, "invalid Merkle filler");
            }
            current = if left {
                current.parent(sibling)
            } else {
                start -= span;
                sibling.parent(current)
            };
            node = (node - 1) / 2;
            nodes.insert(node, current);
            filler = filler.parent(filler);
            span *= 2;
        }
        ensure!(
            node == 0 && current == self.root,
            "Merkle path does not reach root"
        );
        let mut tree = self.nodes.write().expect("Merkle tree poisoned");
        ensure!(
            nodes
                .iter()
                .all(|(&i, h)| tree.at(i).is_none_or(|n| n == *h)),
            "conflicting authenticated node"
        );
        if let Nodes::Sparse(known) = &mut *tree {
            known.extend(nodes);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
