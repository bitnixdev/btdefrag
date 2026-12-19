//! Spock varies uploads, withdrawals and both orders of HAVE reports.
//! Observe the seed's emitted HAVE messages and live request permissions.
use anyhow::{Context, Result, bail};
use btdefrag_server::bep::{
    bep_0003::{bitfield::Bitfield, messages::PeerMessage},
    bep_0016::{Offers, SuperSeed},
};
use futures::FutureExt;
use serde_json::{Value, json};
use std::collections::BTreeSet;

const RECIPIENT: [u8; 20] = [1; 20];
const OTHER: [u8; 20] = [2; 20];

pub struct Distribution {
    seed: SuperSeed,
    offers: Offers,
    visible: BTreeSet<u32>,
}

impl Distribution {
    pub fn open() -> Result<Self> {
        let mut seed = SuperSeed::activate(true, 2, &Bitfield::complete(2))
            .context("failed to activate super-seeding")?;
        let offers = seed.join(RECIPIENT);
        Ok(Self {
            seed,
            offers,
            visible: BTreeSet::new(),
        })
    }

    pub fn observe(&mut self, input: &Value) -> Result<Value> {
        if input["op"] != "reset" {
            match input["action"].as_str() {
                Some("Distribution::connect") => {
                    self.seed.join(OTHER);
                    self.seed.inventory(OTHER, Bitfield::from_indices(2, &[1]));
                }
                Some("Distribution::upload") => self.seed.uploaded(RECIPIENT, 0),
                Some("Distribution::finish") => self.seed.have(RECIPIENT, 0),
                Some("Distribution::withdraw") => self.seed.withdrawn(RECIPIENT, 0),
                Some("Distribution::report") => {
                    if input["args"][0]
                        .as_bool()
                        .context("expected other peer inventory")?
                    {
                        self.seed.have(OTHER, 0);
                    } else {
                        self.seed.withdrawn(OTHER, 0);
                    }
                }
                _ => bail!("unexpected distribution action {input}"),
            }
            if let Some(piece) = self.offers.next().now_or_never() {
                let piece_index = piece?;
                if !self.visible.contains(&piece_index) {
                    assert!(
                        !self.offers.permits(piece_index),
                        "unannounced piece became requestable"
                    );
                }
                assert_eq!(
                    self.offers.reveal(piece_index),
                    Some(PeerMessage::Have { piece_index })
                );
                self.visible.insert(piece_index);
            }
        }
        let permitted: Vec<_> = (0..2).filter(|&i| self.offers.permits(i)).collect();
        Ok(json!({"visible":self.visible,"permitted":permitted}))
    }
}
