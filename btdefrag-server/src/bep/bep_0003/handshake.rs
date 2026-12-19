// BEP 3 68-byte handshake with BEP 10 extension bit.
//
// Protocol: <pstrlen=19><"BitTorrent protocol"><reserved[8]><info_hash[20]><peer_id[20]>

use crate::bep::bep_0004::Capabilities;
use anyhow::{Context, Result, bail, ensure};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PSTR: &[u8] = b"BitTorrent protocol";
const PSTR_LEN: u8 = 19;
const HANDSHAKE_LEN: usize = 1 + 19 + 8 + 20 + 20; // 68 bytes

#[derive(Debug, Clone)]
pub struct Handshake {
    reserved: Capabilities,
    info_hash: [u8; 20],
    peer_id: [u8; 20],
}

impl Handshake {
    pub fn new(info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        Self {
            reserved: Capabilities::BASE,
            info_hash,
            peer_id,
        }
    }

    pub fn advertising(self, reserved: Capabilities) -> Self {
        Self { reserved, ..self }
    }

    /// Use the responder's wire hash, including after a BEP 52 upgrade.
    pub fn fast_grants(
        &self,
        peer: std::net::IpAddr,
        pieces: u32,
    ) -> crate::bep::bep_0006::AllowedFastSet {
        match peer.to_canonical() {
            std::net::IpAddr::V4(ip) => {
                crate::bep::bep_0006::AllowedFastSet::generate(10, pieces, &self.info_hash, ip)
            }
            // BEP 6 defines no canonical set generation for IPv6.
            std::net::IpAddr::V6(_) => Default::default(),
        }
    }

    pub fn identifies(&self, swarm: &[u8; 20]) -> bool {
        self.info_hash == *swarm
    }

    /// Look up only the exact swarm requested by the remote.
    pub fn route<'a, R>(
        &self,
        routes: &'a std::collections::HashMap<[u8; 20], R>,
    ) -> Option<&'a R> {
        routes.get(&self.info_hash)
    }

    /// Validate the response against the offered identities before admitting a peer.
    /// A v2 upgrade requires the validated hybrid's exact second identity.
    pub fn accept(
        &self,
        remote: &Self,
        upgrade: Option<[u8; 20]>,
    ) -> Result<([u8; 20], Capabilities)> {
        ensure!(self.peer_id != remote.peer_id, "connected to ourselves");
        ensure!(
            self.info_hash == remote.info_hash
                || (self.reserved.upgrade() && upgrade == Some(remote.info_hash)),
            "info_hash mismatch in peer handshake"
        );
        Ok((remote.peer_id, self.reserved.negotiate(remote.reserved)))
    }

    pub fn response(
        &self,
        peer_id: [u8; 20],
        local: Capabilities,
        upgrade: Option<[u8; 20]>,
    ) -> Result<(Self, [u8; 20], Capabilities)> {
        ensure!(self.peer_id != peer_id, "connected to ourselves");
        let info_hash = if self.reserved.upgrade() {
            upgrade.unwrap_or(self.info_hash)
        } else {
            self.info_hash
        };
        Ok((
            Self {
                info_hash,
                peer_id,
                reserved: local,
            },
            self.peer_id,
            local.negotiate(self.reserved),
        ))
    }

    pub async fn write<W: AsyncWriteExt + Unpin>(&self, stream: &mut W) -> Result<()> {
        let mut buf = [0u8; HANDSHAKE_LEN];
        buf[0] = PSTR_LEN;
        buf[1..20].copy_from_slice(PSTR);
        buf[20..28].copy_from_slice(&<[u8; 8]>::from(self.reserved));
        buf[28..48].copy_from_slice(&self.info_hash);
        buf[48..68].copy_from_slice(&self.peer_id);
        stream
            .write_all(&buf)
            .await
            .context("failed to write handshake")?;
        Ok(())
    }

    pub async fn read<R: AsyncReadExt + Unpin>(stream: &mut R) -> Result<Self> {
        let mut buf = [0u8; HANDSHAKE_LEN];
        stream
            .read_exact(&mut buf)
            .await
            .context("failed to read handshake")?;

        if buf[0] != PSTR_LEN {
            bail!("invalid pstrlen: {}", buf[0]);
        }
        if &buf[1..20] != PSTR {
            bail!("invalid protocol string");
        }

        let mut reserved = [0u8; 8];
        reserved.copy_from_slice(&buf[20..28]);
        let mut info_hash = [0u8; 20];
        info_hash.copy_from_slice(&buf[28..48]);
        let mut peer_id = [0u8; 20];
        peer_id.copy_from_slice(&buf[48..68]);

        Ok(Self {
            reserved: reserved.into(),
            info_hash,
            peer_id,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn handshake_roundtrip() {
        let info_hash = [0xAA; 20];
        let peer_id = [0xBB; 20];
        let hs = Handshake::new(info_hash, peer_id);

        let (client, mut server) = tokio::io::duplex(256);
        let mut client = client;

        let write_handle = tokio::spawn(async move {
            hs.write(&mut client).await.unwrap();
        });

        let read_hs = Handshake::read(&mut server).await.unwrap();
        write_handle.await.unwrap();

        assert_eq!(read_hs.info_hash, info_hash);
        assert_eq!(read_hs.peer_id, peer_id);
    }

    #[tokio::test]
    async fn handshake_wire_format_68_bytes() {
        let info_hash = [0x01; 20];
        let peer_id = [0x02; 20];
        let hs = Handshake::new(info_hash, peer_id);

        let (client, mut server) = tokio::io::duplex(256);
        let mut client = client;

        tokio::spawn(async move {
            hs.write(&mut client).await.unwrap();
        });

        let mut buf = [0u8; HANDSHAKE_LEN];
        server.read_exact(&mut buf).await.unwrap();

        assert_eq!(buf.len(), 68);
        assert_eq!(buf[0], 19);
        assert_eq!(&buf[1..20], b"BitTorrent protocol");
        assert_eq!(buf[27], 0x04);
        assert_eq!(&buf[28..48], &info_hash);
        assert_eq!(&buf[48..68], &peer_id);
    }

    #[test]
    fn negotiation_requires_both_sides_and_an_active_dht() {
        let base = Handshake::new([10; 20], [1; 20]);
        let remote = Handshake::new([10; 20], [2; 20]).advertising(Capabilities::BASE.with_dht());
        let (_, common) = base.accept(&remote, None).unwrap();
        assert!(common.extensions() && common.fast() && !common.dht());
        let legacy = remote.advertising(Capabilities::default());
        assert_eq!(
            base.accept(&legacy, None).unwrap().1,
            Capabilities::default()
        );
    }

    #[tokio::test]
    async fn handshake_read_invalid_pstrlen() {
        let mut buf = [0u8; HANDSHAKE_LEN];
        buf[0] = 20; // wrong pstrlen
        buf[1..20].copy_from_slice(b"BitTorrent protocol");

        let mut cursor = &buf[..];
        let result = Handshake::read(&mut cursor).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("pstrlen"));
    }

    #[tokio::test]
    async fn handshake_read_invalid_protocol_string() {
        let mut buf = [0u8; HANDSHAKE_LEN];
        buf[0] = 19;
        buf[1..20].copy_from_slice(b"NotTorrent protocol");

        let mut cursor = &buf[..];
        let result = Handshake::read(&mut cursor).await;
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("protocol string"));
    }

    #[tokio::test]
    async fn handshake_read_truncated() {
        let buf = [0u8; 30]; // too short
        let mut cursor = &buf[..];
        let result = Handshake::read(&mut cursor).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn handshake_reserved_bytes_preserved() {
        let info_hash = [0xCC; 20];
        let peer_id = [0xDD; 20];
        let hs = Handshake::new(info_hash, peer_id)
            .advertising(Capabilities::from([0xff, 0, 0, 0, 0, 0, 0, 0x42]));

        let (client, mut server) = tokio::io::duplex(256);
        let mut client = client;

        let reserved_copy = hs.reserved;
        tokio::spawn(async move {
            hs.write(&mut client).await.unwrap();
        });

        let read_hs = Handshake::read(&mut server).await.unwrap();
        assert_eq!(read_hs.reserved, reserved_copy);
    }

    #[test]
    fn only_offered_hybrids_can_upgrade_to_their_own_hash() {
        let hybrid = [0x33; 20];
        let legacy = Handshake::new([0x22; 20], [1; 20]);
        let offer = legacy
            .clone()
            .advertising(Capabilities::BASE.with_upgrade());
        let response = offer
            .response([2; 20], Capabilities::BASE, Some(hybrid))
            .unwrap()
            .0;
        assert_eq!(response.info_hash, hybrid);
        assert!(offer.accept(&response, Some(hybrid)).is_ok());
        assert!(legacy.accept(&response, Some(hybrid)).is_err());
        assert!(offer.accept(&response, Some([0x44; 20])).is_err());
        let fallback = legacy
            .response([2; 20], Capabilities::BASE, Some(hybrid))
            .unwrap()
            .0;
        assert!(offer.accept(&fallback, Some(hybrid)).is_ok());
    }
}
