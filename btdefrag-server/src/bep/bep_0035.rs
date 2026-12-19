//! BEP 35 signatures authenticate the exact two encoded dictionaries.
//! The reference tool uses RSA PKCS#1 v1.5 and SHA-1. An issuer may
//! endorse a publisher, but BEP 39 pins one particular certificate.
mod command;
mod trust;
mod wire;

pub(crate) use command::CertificateFile;
pub use command::{Sign, Verify};

use anyhow::{Result, ensure};
use openssl::{
    hash::MessageDigest,
    pkey::{Id, PKey, Private},
    rsa::Padding,
    sign::{Signer, Verifier},
    x509::X509,
};
use trust::{Identity, Trust};
use wire::{Envelope, Signature};

/// Only successful authentication exposes signed extension fields.
pub struct Endorsement<'a>(Option<&'a [u8]>);

impl<'a> Endorsement<'a> {
    pub fn signed_bytes(&self, key: &[u8]) -> Result<Option<&'a [u8]>> {
        use super::bep_0003::bencode::Bencoded;
        let Some(info) = self.0 else { return Ok(None) };
        Bencoded::new(info)
            .dictionary_value(key)?
            .map(|v| Bencoded::new(v).byte_string())
            .transpose()
    }
}

/// A previously accepted publisher, never a certificate supplied by
/// the untrusted update. A different publisher with the same CN cannot
/// take control of this subscription.
pub struct PinnedOriginator {
    certificate: X509,
    publisher: Identity,
}

impl PinnedOriginator {
    pub fn from_der(der: &[u8]) -> Result<Self> {
        let certificate = Identity::certificate(der)?;
        let publisher = Identity::for_certificate(&certificate)?;
        Ok(Self {
            certificate,
            publisher,
        })
    }

    pub fn verify<'a>(&self, torrent: &'a [u8]) -> Result<Endorsement<'a>> {
        let envelope = Envelope::parse(torrent)?;
        let record = envelope.endorsement(&self.publisher)?;
        if let Some(embedded) = record.certificate {
            ensure!(
                embedded == self.certificate.to_der()?,
                "publisher certificate changed"
            );
        }
        self.publisher.check_time(&self.certificate)?;
        ensure!(
            record.verifies(&self.certificate)?,
            "invalid originator signature"
        );
        Ok(Endorsement(record.info))
    }
}

/// A key used solely for local signing. PEM and passphrases never cross RPC.
pub struct SigningIdentity {
    certificate: X509,
    key: PKey<Private>,
    publisher: Identity,
}

impl SigningIdentity {
    fn new(certificate: X509, key: PKey<Private>, publisher: Identity) -> Self {
        Self {
            certificate,
            key,
            publisher,
        }
    }

    fn checked(certificate: X509, key: PKey<Private>) -> Result<Self> {
        let publisher = Identity::for_certificate(&certificate)?;
        let public = certificate.public_key()?;
        ensure!(
            key.id() == Id::RSA && public.public_eq(&key),
            "expected RSA key matching signer certificate"
        );
        ensure!(key.rsa()?.check_key()?, "invalid RSA private key");
        Ok(Self::new(certificate, key, publisher))
    }

    pub fn certificate_der(&self) -> Result<Vec<u8>> {
        Ok(self.certificate.to_der()?)
    }

    pub fn sign(
        &self,
        torrent: &[u8],
        signature_info: Option<&[u8]>,
        embed: bool,
    ) -> Result<Vec<u8>> {
        use super::bep_0003::bencode::Bencoded;
        self.publisher.check_time(&self.certificate)?;
        let envelope = Envelope::parse(torrent)?;
        let mut signer = Signer::new(MessageDigest::sha1(), &self.key)?;
        signer.set_rsa_padding(Padding::PKCS1)?;
        signer.update(envelope.info)?;
        if let Some(info) = signature_info {
            ensure!(
                info.starts_with(b"d"),
                "expected a bencoded signature info dictionary"
            );
            Bencoded::new(info).validate_canonical()?;
            signer.update(info)?;
        }
        let signature = signer.sign_to_vec()?;
        let certificate = embed.then(|| self.certificate_der()).transpose()?;
        let record = Signature {
            torrent_info: envelope.info,
            certificate: certificate.as_deref(),
            info: signature_info,
            signature: &signature,
        };
        // Check the result before publishing a file with this identity.
        ensure!(
            record.verifies(&self.certificate)?,
            "could not verify generated signature"
        );
        envelope.signed_by(&self.publisher, record)
    }
}

impl Signature<'_> {
    fn verifies(&self, certificate: &X509) -> Result<bool> {
        let key = certificate.public_key()?;
        ensure!(key.id() == Id::RSA, "expected RSA signing certificate");
        ensure!(
            self.signature.len() == key.size(),
            "invalid RSA signature length"
        );
        let mut verifier = Verifier::new(MessageDigest::sha1(), &key)?;
        verifier.set_rsa_padding(Padding::PKCS1)?;
        verifier.update(self.torrent_info)?;
        if let Some(info) = self.info {
            verifier.update(info)?;
        }
        Ok(verifier.verify(self.signature)?)
    }
}

#[cfg(test)]
mod fixtures;
#[cfg(test)]
mod tests;
