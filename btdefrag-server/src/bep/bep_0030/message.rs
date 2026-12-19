use super::{MerkleTorrent, Node};
use crate::bep::{
    bep_0003::{bencode::Bencoded, messages::PeerMessage},
    bep_0010::{ExtensionMessage, LocalExtensionMap, PeerExtensionMap},
};
use anyhow::{Context, Result, bail, ensure};
use serde_bencode::value::Value;

pub(super) struct HashList(pub(super) Vec<(u32, Node)>);

impl HashList {
    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        // A depth-20 proof includes at most 22 entries, each under 40 bytes.
        ensure!(bytes.len() <= 1024, "oversized Merkle proof");
        Bencoded::new(bytes).validate()?;
        let Value::List(fields) = serde_bencode::from_bytes(bytes)? else {
            bail!("missing Merkle node list")
        };
        fields
            .into_iter()
            .map(|field| {
                let Value::List(pair) = field else {
                    bail!("invalid Merkle entry")
                };
                let [Value::Int(offset), Value::Bytes(hash)] = pair.as_slice() else {
                    bail!("expected offset and hash")
                };
                Ok((u32::try_from(*offset)?, Node(hash.as_slice().try_into()?)))
            })
            .collect::<Result<_>>()
            .map(Self)
    }

    pub(super) fn encode(self) -> Vec<u8> {
        let pairs = Value::List(
            self.0
                .into_iter()
                .map(|(offset, node)| {
                    Value::List(vec![
                        Value::Int(offset.into()),
                        Value::Bytes(node.0.to_vec()),
                    ])
                })
                .collect(),
        );
        serde_bencode::to_bytes(&pairs).expect("bounded Merkle node list")
    }
}

/// Only the first block carries an authentication path. An empty
/// bencoded list on subsequent blocks is distinct from an omitted frame.
pub struct HashPiece {
    index: u32,
    begin: u32,
    proof: Vec<u8>,
    data: Vec<u8>,
}

impl ExtensionMessage for HashPiece {
    const NAME: &'static str = "Tr_hashpiece";
    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(12 + self.proof.len() + self.data.len());
        bytes.extend(self.index.to_be_bytes());
        bytes.extend(self.begin.to_be_bytes());
        bytes.extend((self.proof.len() as u32).to_be_bytes());
        bytes.extend(&self.proof);
        bytes.extend(&self.data);
        bytes
    }
}

impl MerkleTorrent {
    pub(crate) fn offer(&self, local: LocalExtensionMap) -> LocalExtensionMap {
        local
            .with::<HashPiece>(30)
            .expect("distinct local Tr_hashpiece ID")
    }

    pub(crate) fn frame(
        &self,
        peer: &PeerExtensionMap,
        index: u32,
        begin: u32,
        data: Vec<u8>,
    ) -> Result<PeerMessage> {
        self.check_range(index, begin, data.len())?;
        ensure!(self.knows(index), "unavailable Merkle path");
        let proof = if begin == 0 {
            self.proof(index)?
        } else {
            b"le".to_vec()
        };
        peer.frame(&HashPiece {
            index,
            begin,
            data,
            proof,
        })
        .context("peer disabled Tr_hashpiece")
    }

    /// Decode into the exact block form used for request correlation, FAST
    /// and piece assembly. A valid hash path alone never authenticates data.
    pub(crate) fn receive(&self, payload: &[u8]) -> Result<PeerMessage> {
        let header = payload.first_chunk::<12>().context("truncated hashpiece")?;
        let [index, begin, length] = std::array::from_fn(|i| {
            u32::from_be_bytes(header[i * 4..i * 4 + 4].try_into().unwrap())
        });
        let (proof, data) = payload[12..]
            .split_at_checked(length as usize)
            .context("truncated proof")?;
        self.check_range(index, begin, data.len())?;
        if begin == 0 {
            self.learn(index, proof)?;
        } else {
            ensure!(
                proof == b"le" || proof.is_empty(),
                "unexpected proof for later block"
            );
        }
        Ok(PeerMessage::Piece {
            index,
            begin,
            data: data.to_vec(),
        })
    }
}
