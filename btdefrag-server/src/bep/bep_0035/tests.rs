use super::*;
use crate::{bep::conformance, torrent::Metainfo};
use anyhow::Context;
use serde_json::json;
use trust::Verdict;

// The lexical order of outer keys is intentionally reversed.
fn torrent() -> Vec<u8> {
    b"d4:infod6:lengthi1e4:name1:x12:piece lengthi16384e6:pieces20:12345678901234567890e8:announce17:https://tracker/ae".to_vec()
}

const EXTRA: &[u8] = b"d10:update-url16:https://feed/abce";

#[test]
fn signed_info_roundtrip() -> Result<()> {
    let id = SigningIdentity::fixture("org.example.author")?;
    let issuer = PinnedOriginator::from_der(&id.certificate_der()?)?;
    let roots = Trust::from_certificates(vec![id.certificate.clone()])?;
    let bytes = torrent();
    for embed in [false, true] {
        let signed = id.sign(&bytes, Some(EXTRA), embed)?;
        let proof = issuer.verify(&signed)?;
        assert_eq!(
            proof.signed_bytes(b"update-url")?,
            Some(b"https://feed/abc".as_slice())
        );
        assert_eq!(proof.signed_bytes(b"missing")?, None);
        assert_eq!(roots.inspect(&signed)?[0].1, Verdict::Trusted);
        assert_eq!(
            Metainfo::parse(&bytes)?.info_hash,
            Metainfo::parse(&signed)?.info_hash
        );
    }
    Ok(())
}

// Public output from bittorrent/ut-signing-tool using an ephemeral test
// certificate. This is a wire vector, independent of wall-clock trust.
#[test]
fn understands_reference_tool_output() -> Result<()> {
    let bytes = hex::decode(include_str!("ut-signed.hex").trim())?;
    let envelope = Envelope::parse(&bytes)?;
    let name = Identity::try_from(b"org.example.fixture".as_slice())?;
    let record = envelope.endorsement(&name)?;
    let certificate =
        Identity::certificate(record.certificate.context("fixture lacks a certificate")?)?;
    assert_eq!(Identity::for_certificate(&certificate)?, name);
    assert!(record.verifies(&certificate)?);
    assert!(record.info.is_none());
    assert_eq!(
        Metainfo::parse(&bytes)?.info_hash,
        Metainfo::parse(&torrent())?.info_hash
    );
    Ok(())
}

#[test]
fn only_configured_certificates_and_their_direct_children_are_trusted() -> Result<()> {
    let ca = SigningIdentity::fixture("org.example.ca")?;
    let child = SigningIdentity::issued("org.example.author", Some(&ca), 2, true)?;
    let grandchild = SigningIdentity::issued("org.example.feed", Some(&child), 3, false)?;
    let installed = Trust::from_certificates(vec![ca.certificate.clone()])?;
    let signed = |identity: &SigningIdentity, embed| identity.sign(&torrent(), None, embed);
    assert_eq!(
        installed.inspect(&signed(&child, true)?)?[0].1,
        Verdict::Trusted
    );
    assert_eq!(
        installed.inspect(&signed(&child, false)?)?[0].1,
        Verdict::MissingCertificate
    );
    assert_eq!(
        installed.inspect(&signed(&grandchild, true)?)?[0].1,
        Verdict::Untrusted
    );
    assert!(
        PinnedOriginator::from_der(&ca.certificate_der()?)?
            .verify(&signed(&child, true)?)
            .is_err()
    );
    let explicitly_pinned = Trust::from_certificates(vec![grandchild.certificate.clone()])?;
    assert_eq!(
        explicitly_pinned.inspect(&signed(&grandchild, false)?)?[0].1,
        Verdict::Trusted
    );
    Ok(())
}

#[test]
fn rejects_ambiguous_or_malformed_signed_fields() -> Result<()> {
    let author = SigningIdentity::fixture("org.example.author")?;
    let encoded = author.certificate_der()?;
    assert!(PinnedOriginator::from_der(&[encoded.as_slice(), b"x"].concat()).is_err());
    for bad in [
        b"i1e".as_slice(),
        b"d1:ai1e1:ai2ee",
        b"dedee",
        b"d1:bi1e1:ai2ee",
    ] {
        assert!(author.sign(&torrent(), Some(bad), true).is_err());
    }
    for invalid in [
        b"unqualified".as_slice(),
        b"org.bad\nid",
        b"org.fake\0hidden",
        b".empty",
        b"org.-bad",
        b"org..test",
    ] {
        assert!(Identity::try_from(invalid).is_err());
    }
    let second = SigningIdentity::fixture("org.example.author")?;
    assert!(SigningIdentity::checked(author.certificate.clone(), second.key.clone()).is_err());
    let signed = second.sign(&torrent(), Some(EXTRA), true)?;
    let originator = PinnedOriginator::from_der(&encoded)?;
    assert!(originator.verify(&signed).is_err());
    let rotated = Trust::from_certificates(vec![author.certificate, second.certificate.clone()])?;
    assert_eq!(
        rotated.inspect(&second.sign(&torrent(), None, false)?)?[0].1,
        Verdict::Trusted
    );
    Ok(())
}

fn position(haystack: &[u8], needle: &[u8]) -> usize {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
        .expect("marker in sample")
}

fn sample(author: &SigningIdentity, embedded: bool, edit: u8) -> Result<Vec<u8>> {
    if edit == 10 {
        return Ok(torrent());
    }
    let mut bytes = author.sign(&torrent(), matches!(edit, 1 | 5).then_some(EXTRA), embedded)?;
    let marker = match edit {
        2 => b"https://tracker/a".as_slice(),
        3 => b"4:name1:x",
        5 => b"https://feed/abc",
        6 => author.publisher.as_ref(),
        9 => b"9:signature",
        4 => {
            let offset = position(&bytes, b"9:signature");
            bytes.splice(offset..offset, [b"4:info".as_slice(), EXTRA].concat());
            return Ok(bytes);
        }
        7 => {
            let last = bytes.len() - 4;
            bytes[last] ^= 1;
            return Ok(bytes);
        }
        8 => {
            bytes.pop();
            bytes.extend_from_slice(b"8:announce0:e");
            return Ok(bytes);
        }
        _ => return Ok(bytes),
    };
    let index = position(&bytes, marker) + marker.len() - 1;
    bytes[index] = b'z';
    Ok(bytes)
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0035() -> Result<()> {
    let root = SigningIdentity::fixture("org.example.root")?;
    let author = SigningIdentity::issued("org.example.author", Some(&root), 2, true)?;
    let grandchild = SigningIdentity::issued("org.example.feed", Some(&author), 3, false)?;
    let impostor = SigningIdentity::fixture("org.example.root")?;
    let installed = Trust::from_certificates(vec![root.certificate.clone()])?;
    let originator = PinnedOriginator::from_der(&root.certificate_der()?)?;
    let observe = |bytes: &[u8]| {
        let endorsed = originator.verify(bytes).ok();
        let trusted = installed
            .inspect(bytes)
            .is_ok_and(|entries| entries.iter().any(|(_, v)| *v == Verdict::Trusted));
        let update = endorsed
            .as_ref()
            .and_then(|proof| proof.signed_bytes(b"update-url").ok().flatten());
        json!({"imported":Metainfo::parse(bytes).is_ok(),"trusted":trusted,"originator":endorsed.is_some(),"override_url":update==Some(b"https://feed/abc".as_slice())})
    };
    let mut run = vec![json!({"state":observe(&torrent())})];
    for (cert, identity) in [&root, &author, &grandchild, &impostor]
        .into_iter()
        .enumerate()
    {
        for embedded in [false, true] {
            for edit in 0..=10 {
                let data = sample(identity, embedded, edit)?;
                run.push(
                    json!({"action":"inspect","args":[cert,embedded,edit],"state":observe(&data)}),
                );
            }
        }
    }
    conformance::trace(35, run);
    Ok(())
}

#[test]
#[ignore = "requires spock"]
fn spock_bep_0035_multiple() -> Result<()> {
    let authors = [
        SigningIdentity::fixture("org.example.alpha")?,
        SigningIdentity::fixture("org.example.beta")?,
    ];
    let installed =
        Trust::from_certificates(authors.iter().map(|a| a.certificate.clone()).collect())?;
    let mut file = torrent();
    let topic = Metainfo::parse(&file)?.info_hash;
    let observe = |bytes: &[u8]| -> Result<_> {
        let mut present = Vec::new();
        let mut authentic = Vec::new();
        for (name, verdict) in installed.inspect(bytes)? {
            let index = authors
                .iter()
                .position(|a| Some(&a.publisher) == name.as_ref())
                .context("unrecognized publisher")?;
            present.push(index);
            if verdict == Verdict::Trusted {
                authentic.push(index);
            }
        }
        Ok(
            json!({"present":present,"authentic":authentic,"same_topic":Metainfo::parse(bytes)?.info_hash==topic}),
        )
    };
    let mut run = vec![json!({"state":observe(&file)?})];
    for (action, index) in [
        ("sign", 0),
        ("sign", 1),
        ("tamper", 0),
        ("sign", 0),
        ("tamper", 1),
        ("tamper", 0),
        ("sign", 1),
    ] {
        if action == "sign" {
            file = authors[index].sign(&file, Some(EXTRA), index == 0)?;
        } else {
            let signature = Envelope::parse(&file)?
                .endorsement(&authors[index].publisher)?
                .signature;
            let offset = position(&file, signature);
            file[offset] ^= 1;
        }
        run.push(json!({"action":action,"args":[index],"state":observe(&file)?}));
    }
    conformance::trace_model("bep_0035_multiple", 35, run);
    Ok(())
}
