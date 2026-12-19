//! Ephemeral loopback fixtures. Keys are generated in memory for each test.
use super::SigningIdentity;
use anyhow::Result;
use openssl::{
    asn1::{Asn1Integer, Asn1Time},
    bn::BigNum,
    hash::MessageDigest,
    nid::Nid,
    pkey::PKey,
    rsa::Rsa,
    x509::{
        X509, X509NameBuilder,
        extension::{BasicConstraints, KeyUsage},
    },
};

impl SigningIdentity {
    pub(crate) fn fixture(cn: &str) -> Result<Self> {
        Self::issued(cn, None, 1, true)
    }

    pub(super) fn issued(cn: &str, issuer: Option<&Self>, serial: u32, ca: bool) -> Result<Self> {
        let key = PKey::from_rsa(Rsa::generate(2048)?)?;
        let mut name = X509NameBuilder::new()?;
        name.append_entry_by_nid(Nid::COMMONNAME, cn)?;
        let name = name.build();
        let mut cert = X509::builder()?;
        cert.set_version(2)?;
        let serial = BigNum::from_u32(serial)?;
        let sn = Asn1Integer::from_bn(&serial)?;
        cert.set_serial_number(&sn)?;
        cert.set_subject_name(&name)?;
        cert.set_issuer_name(issuer.map_or(&name, |parent| parent.certificate.subject_name()))?;
        cert.set_pubkey(&key)?;
        let start = Asn1Time::days_from_now(0)?;
        let end = Asn1Time::days_from_now(1)?;
        cert.set_not_before(&start)?;
        cert.set_not_after(&end)?;
        if ca {
            cert.append_extension(BasicConstraints::new().critical().ca().build()?)?;
            cert.append_extension(
                KeyUsage::new()
                    .critical()
                    .key_cert_sign()
                    .digital_signature()
                    .build()?,
            )?;
        } else {
            cert.append_extension(BasicConstraints::new().critical().build()?)?;
            cert.append_extension(KeyUsage::new().critical().digital_signature().build()?)?;
        }
        cert.sign(
            issuer.map_or(&key, |parent| &parent.key),
            MessageDigest::sha256(),
        )?;
        Self::checked(cert.build(), key)
    }
}
