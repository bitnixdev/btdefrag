//! File operations are local, including passphrase input. No daemon,
// RPC, default system roots, or network certificate discovery is involved.
use super::{Identity, SigningIdentity, Trust, trust::Verdict};
use crate::torrent::TorrentOutput;
use anyhow::{Context, Result, ensure};
use openssl::{pkey::PKey, x509::X509};
use std::{
    fs,
    path::{Path, PathBuf},
};
use zeroize::Zeroizing;

pub(crate) struct CertificateFile<'a>(&'a Path);

impl<'a> From<&'a Path> for CertificateFile<'a> {
    fn from(path: &'a Path) -> Self {
        Self(path)
    }
}

impl CertificateFile<'_> {
    /// A new BEP 39 publication embeds the originator as DER. Validate
    /// the signer here, before these bytes become part of the info hash.
    pub(crate) fn originator_der(&self) -> Result<Vec<u8>> {
        let certificate = self.read()?;
        Identity::for_certificate(&certificate)?.check_time(&certificate)?;
        ensure!(
            certificate.public_key()?.id() == openssl::pkey::Id::RSA,
            "expected RSA originator certificate"
        );
        Ok(certificate.to_der()?)
    }

    fn read(&self) -> Result<X509> {
        let bytes = fs::read(self.0)
            .with_context(|| format!("reading certificate {}", self.0.display()))?;
        if bytes.starts_with(b"-----BEGIN CERTIFICATE-----") {
            let mut bundle = X509::stack_from_pem(&bytes)?;
            ensure!(bundle.len() == 1, "expected one certificate per file");
            return Ok(bundle.remove(0));
        }
        Identity::certificate(&bytes)
    }
}

#[derive(Debug, clap::Args)]
pub struct Sign {
    /// Existing unsigned or signed .torrent file.
    input: PathBuf,
    /// New .torrent file. An existing output is never replaced.
    output: PathBuf,
    /// Signer's private RSA key in PEM format.
    #[arg(long)]
    key: PathBuf,
    /// X.509 PEM or DER certificate with a reverse-DNS common name.
    #[arg(long)]
    certificate: PathBuf,
    /// Optional passphrase file for an encrypted PEM key.
    #[arg(long)]
    passphrase_file: Option<PathBuf>,
    /// Optional bencoded dictionary signed after the torrent's info.
    #[arg(long)]
    signature_info: Option<PathBuf>,
    /// Require verifiers to have this certificate already.
    #[arg(long)]
    exclude_cert: bool,
}

impl Sign {
    fn identity(&self) -> Result<SigningIdentity> {
        let key = Zeroizing::new(fs::read(&self.key).context("reading private key")?);
        let password = Zeroizing::new(
            self.passphrase_file
                .as_ref()
                .map(fs::read)
                .transpose()
                .context("reading passphrase")?
                .unwrap_or_default(),
        );
        let pass = password
            .strip_suffix(b"\r\n")
            .or_else(|| password.strip_suffix(b"\n"))
            .unwrap_or(&password);
        let private = PKey::private_key_from_pem_callback(&key, |buffer| {
            let Some(out) = buffer.get_mut(..pass.len()) else {
                return Ok(0);
            };
            out.copy_from_slice(pass);
            Ok(pass.len())
        })
        .context("reading RSA key, specify --passphrase-file for an encrypted key")?;
        SigningIdentity::checked(CertificateFile(&self.certificate).read()?, private)
    }

    pub fn execute(self) -> Result<()> {
        let bytes = fs::read(&self.input).context("reading torrent")?;
        crate::torrent::Metainfo::parse(&bytes)?;
        let info = self
            .signature_info
            .as_ref()
            .map(fs::read)
            .transpose()
            .context("reading signature info")?;
        let identity = self.identity()?;
        let signed = identity.sign(&bytes, info.as_deref(), !self.exclude_cert)?;
        TorrentOutput::new(self.output)
            .publish(&signed)
            .context("publishing signed torrent to a new file")?;
        println!("Signed torrent info as {}", identity.publisher);
        Ok(())
    }
}

#[derive(Debug, clap::Args)]
pub struct Verify {
    /// The .torrent file to verify locally.
    input: PathBuf,
    /// Trust a signer or direct issuer. Repeat for multiple PEM or DER files.
    #[arg(long, required = true)]
    trust: Vec<PathBuf>,
    /// Require this specific trusted reverse-DNS signer.
    #[arg(long)]
    by: Option<String>,
}

impl Verify {
    pub fn execute(self) -> Result<()> {
        let certs = self
            .trust
            .into_iter()
            .map(|path| CertificateFile(&path).read())
            .collect::<Result<Vec<_>>>()?;
        let trust = Trust::from_certificates(certs)?;
        let bytes = fs::read(self.input).context("reading torrent")?;
        crate::torrent::Metainfo::parse(&bytes)?;
        let by = self
            .by
            .as_ref()
            .map(|id| Identity::try_from(id.as_bytes()))
            .transpose()?;
        let report = trust.inspect(&bytes)?;
        ensure!(!report.is_empty(), "unsigned torrent");
        let mut trusted = false;
        for (name, verdict) in report {
            if let Some(name) = name {
                println!("{name}  {verdict}");
                trusted |=
                    verdict == Verdict::Trusted && by.as_ref().is_none_or(|wanted| *wanted == name);
            } else {
                println!("Invalid signer identity");
            }
        }
        ensure!(trusted, "no matching trusted signature");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openssl::symm::Cipher;

    #[test]
    fn encrypted_key_and_explicit_publisher_are_local_to_the_command() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = |name: &str| dir.path().join(name);
        let id = SigningIdentity::fixture("org.example.publisher")?;
        fs::write(path("cert"), id.certificate.to_pem()?)?;
        fs::write(
            path("key"),
            id.key
                .private_key_to_pem_pkcs8_passphrase(Cipher::aes_256_cbc(), b"test passphrase")?,
        )?;
        fs::write(
            path("input"),
            hex::decode(include_str!("ut-signed.hex").trim())?,
        )?;
        let sign = || {
            Sign {
                input: path("input"),
                output: path("published"),
                key: path("key"),
                certificate: path("cert"),
                passphrase_file: Some(path("passphrase")),
                signature_info: None,
                exclude_cert: true,
            }
            .execute()
        };
        fs::write(path("passphrase"), b"wrong")?;
        assert!(sign().is_err());
        assert!(!path("published").exists());
        fs::write(path("passphrase"), b"test passphrase\r\n")?;
        sign()?;
        assert!(sign().is_err());
        let verify = |by: &str| {
            Verify {
                input: path("published"),
                trust: vec![path("cert")],
                by: Some(by.to_owned()),
            }
            .execute()
        };
        verify("org.example.publisher")?;
        assert!(verify("org.example.fixture").is_err());
        Ok(())
    }
}
