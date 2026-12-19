//! The exact BEP 44 byte string belongs to both the publishing CLI and
//! the DHT verifier. The secret key never enters a protocol message.
use anyhow::{Result, ensure};
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};

/// A mutable item's signature covers the original canonical bencoded v,
/// including its *own* length prefix for a byte string. Callers construct
/// canonical values locally or validate their original wire representation.
pub struct Signable(Vec<u8>);

impl Signable {
    fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    pub fn encode(salt: &[u8], seq: i64, value: &[u8]) -> Result<Self> {
        ensure!(salt.len() <= 64, "BEP 44 salt exceeds 64 bytes");
        ensure!(seq >= 0, "BEP 44 sequence must be non-negative");
        ensure!(
            (1..=1000).contains(&value.len()),
            "BEP 44 value length outside 1..=1000"
        );
        let mut bytes = Vec::with_capacity(48 + salt.len() + value.len());
        if !salt.is_empty() {
            bytes.extend(format!("4:salt{}:", salt.len()).bytes());
            bytes.extend_from_slice(salt);
        }
        bytes.extend(format!("3:seqi{seq}e1:v").bytes());
        bytes.extend_from_slice(value);
        Ok(Self::new(bytes))
    }

    pub fn sign(&self, seed: &[u8; 32]) -> Result<([u8; 32], [u8; 64])> {
        let signer = Ed25519KeyPair::from_seed_unchecked(seed)
            .map_err(|_| anyhow::anyhow!("invalid Ed25519 signing seed"))?;
        Ok((
            signer.public_key().as_ref().try_into()?,
            signer.sign(&self.0).as_ref().try_into()?,
        ))
    }

    pub fn verify(&self, key: &[u8; 32], signature: &[u8; 64]) -> Result<()> {
        UnparsedPublicKey::new(&ED25519, key)
            .verify(&self.0, signature)
            .map_err(|_| anyhow::anyhow!("invalid BEP 44 signature"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signing_uses_the_original_bencoded_value_and_omits_an_empty_salt() -> Result<()> {
        let value = b"12:Hello World!";
        let plain = Signable::encode(b"", 1, value)?;
        let salted = Signable::encode(b"foobar", 1, value)?;
        assert_eq!(plain.0, b"3:seqi1e1:v12:Hello World!");
        assert_eq!(salted.0, b"4:salt6:foobar3:seqi1e1:v12:Hello World!");
        let (key, signature) = plain.sign(&[7; 32])?;
        plain.verify(&key, &signature)?;
        assert!(salted.verify(&key, &signature).is_err());
        Ok(())
    }
}
