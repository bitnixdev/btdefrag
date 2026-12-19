//! Explicit trust only. BEP 35 allows one certificate issued directly
//! by a trusted entity. Neither web PKI roots nor network lookups are used.
use super::{Envelope, Signature};
use anyhow::{Context, Result, ensure};
use openssl::{
    asn1::Asn1Time,
    nid::Nid,
    stack::Stack,
    x509::{
        X509, X509StoreContext,
        store::{X509Store, X509StoreBuilder},
        verify::{X509VerifyFlags, X509VerifyParam},
    },
};
use std::cmp::Ordering;

#[derive(PartialEq, Eq, Debug)]
pub(super) struct Identity(String);

impl TryFrom<&[u8]> for Identity {
    type Error = anyhow::Error;
    fn try_from(raw: &[u8]) -> Result<Self> {
        let valid = |label: &[u8]| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with(b"-")
                && !label.ends_with(b"-")
                && label
                    .iter()
                    .all(|c| c.is_ascii_alphanumeric() || *c == b'-')
        };
        ensure!(
            raw.len() <= 253 && raw.contains(&b'.') && raw.split(|b| *b == b'.').all(valid),
            "expected reverse-DNS signer identity"
        );
        Ok(Self(std::str::from_utf8(raw)?.to_owned()))
    }
}

impl AsRef<[u8]> for Identity {
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl std::fmt::Display for Identity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl Identity {
    pub(super) fn certificate(der: &[u8]) -> Result<X509> {
        let cert = X509::from_der(der).context("invalid DER certificate")?;
        ensure!(
            cert.to_der()? == der,
            "expected exactly one DER certificate"
        );
        Ok(cert)
    }

    pub(super) fn for_certificate(cert: &X509) -> Result<Self> {
        let mut names = cert.subject_name().entries_by_nid(Nid::COMMONNAME);
        let name = names
            .next()
            .context("signer certificate lacks a common name")?;
        ensure!(names.next().is_none(), "ambiguous signer common name");
        // Match exactly the bytes used by ut-signing-tool. A NUL, control
        // character or non-ASCII label is never a valid publisher identity.
        Self::try_from(name.data().as_slice())
    }

    pub(super) fn check_time(&self, cert: &X509) -> Result<()> {
        let now = Asn1Time::days_from_now(0)?;
        ensure!(
            cert.not_before().compare(&now)? != Ordering::Greater
                && cert.not_after().compare(&now)? == Ordering::Greater,
            "signer certificate for {self} is outside its validity period"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Verdict {
    Trusted,
    Untrusted,
    MissingCertificate,
    Invalid,
}

impl std::fmt::Display for Verdict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Trusted => "trusted",
            Self::Untrusted => "untrusted certificate",
            Self::MissingCertificate => "missing certificate",
            Self::Invalid => "invalid signature or signer identity",
        })
    }
}

pub(super) struct Trust {
    local: Vec<X509>,
    store: X509Store,
}

impl Trust {
    fn new(local: Vec<X509>, store: X509Store) -> Self {
        Self { local, store }
    }

    pub(super) fn from_certificates(local: Vec<X509>) -> Result<Self> {
        let mut store = X509StoreBuilder::new()?;
        let mut policy = X509VerifyParam::new()?;
        policy.set_flags(X509VerifyFlags::PARTIAL_CHAIN)?;
        policy.set_depth(0);
        store.set_param(&policy)?;
        for cert in &local {
            store.add_cert(cert.clone())?;
        }
        Ok(Self::new(local, store.build()))
    }

    fn accepts(&self, cert: &X509) -> Result<bool> {
        let chain = Stack::new()?;
        let mut context = X509StoreContext::new()?;
        Ok(context.init(&self.store, cert, &chain, |ctx| {
            Ok(ctx.verify_cert()? && ctx.chain().is_some_and(|c| c.len() <= 2))
        })?)
    }

    fn judge(&self, name: &Identity, record: Signature<'_>) -> Result<Verdict> {
        if let Some(der) = record.certificate {
            let cert = Identity::certificate(der)?;
            if Identity::for_certificate(&cert)? != *name || !record.verifies(&cert)? {
                return Ok(Verdict::Invalid);
            }
            return Ok(if self.accepts(&cert)? {
                Verdict::Trusted
            } else {
                Verdict::Untrusted
            });
        }
        // A missing certificate can only be supplied by local configuration.
        // Allow key rotation under the same identifier.
        let mut verdict = Verdict::MissingCertificate;
        for cert in &self.local {
            if Identity::for_certificate(cert).is_ok_and(|id| id == *name) {
                if record.verifies(cert).unwrap_or(false) && self.accepts(cert)? {
                    return Ok(Verdict::Trusted);
                }
                verdict = Verdict::Invalid;
            }
        }
        Ok(verdict)
    }

    pub(super) fn inspect(&self, torrent: &[u8]) -> Result<Vec<(Option<Identity>, Verdict)>> {
        let envelope = Envelope::parse(torrent)?;
        let mut report = Vec::new();
        for (raw, entry) in envelope.endorsements() {
            let name = Identity::try_from(raw).ok();
            let verdict = match (&name, entry) {
                (Some(id), Ok(record)) => self.judge(id, record).unwrap_or(Verdict::Invalid),
                _ => Verdict::Invalid,
            };
            report.push((name, verdict));
        }
        Ok(report)
    }
}
