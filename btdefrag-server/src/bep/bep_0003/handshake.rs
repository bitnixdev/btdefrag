// BEP 3 68-byte handshake with BEP 10 extension bit.
//
// Protocol: <pstrlen=19><"BitTorrent protocol"><reserved[8]><info_hash[20]><peer_id[20]>

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const PSTR: &[u8] = b"BitTorrent protocol";
const PSTR_LEN: u8 = 19;
const HANDSHAKE_LEN: usize = 1 + 19 + 8 + 20 + 20; // 68 bytes

#[derive(Debug, Clone)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
}

impl Handshake {
    pub fn new(info_hash: [u8; 20], peer_id: [u8; 20]) -> Self {
        let mut reserved = [0u8; 8];
        // BEP 5 DHT support bit
        reserved[7] |= 0x01;
        // BEP 10 extension protocol support bit
        reserved[5] |= 0x10;
        // Neither live peer constructor negotiates BEP 6. Advertising it
        // makes complete seeds send HaveAll, which our connection rejects.
        Self {
            reserved,
            info_hash,
            peer_id,
        }
    }

    pub async fn write<W: AsyncWriteExt + Unpin>(&self, stream: &mut W) -> Result<()> {
        let mut buf = [0u8; HANDSHAKE_LEN];
        buf[0] = PSTR_LEN;
        buf[1..20].copy_from_slice(PSTR);
        buf[20..28].copy_from_slice(&self.reserved);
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
            reserved,
            info_hash,
            peer_id,
        })
    }

    pub fn supports_extensions(&self) -> bool {
        self.reserved[5] & 0x10 != 0
    }

    pub fn supports_fast_extension(&self) -> bool {
        self.reserved[7] & 0x04 != 0
    }

    pub fn supports_dht(&self) -> bool {
        self.reserved[7] & 0x01 != 0
    }

    /// BEP 52: set the v2 upgrade bit. Only set when connecting for a hybrid torrent.
    pub fn set_v2_upgrade(&mut self) {
        self.reserved[7] |= 0x10;
    }

    /// BEP 52: check if peer supports v2 upgrade.
    pub fn supports_v2_upgrade(&self) -> bool {
        self.reserved[7] & 0x10 != 0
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
        assert_eq!(buf[27] & 0x04, 0, "must not solicit FAST messages");
        assert_eq!(&buf[28..48], &info_hash);
        assert_eq!(&buf[48..68], &peer_id);
    }

    #[tokio::test]
    async fn handshake_bep10_extension_bit() {
        let hs = Handshake::new([0; 20], [0; 20]);
        assert!(hs.reserved[5] & 0x10 != 0);
        assert!(hs.supports_extensions());
    }

    #[tokio::test]
    async fn handshake_recognizes_remote_fast_extension_bit() {
        let mut hs = Handshake::new([0; 20], [0; 20]);
        hs.reserved[7] |= 0x04;
        assert!(hs.supports_fast_extension());
    }

    #[tokio::test]
    async fn handshake_fast_extension_not_set_by_old_peer() {
        let hs = Handshake {
            reserved: [0u8; 8],
            info_hash: [0; 20],
            peer_id: [0; 20],
        };
        assert!(!hs.supports_fast_extension());
    }

    #[tokio::test]
    async fn handshake_bep5_dht_bit() {
        let hs = Handshake::new([0; 20], [0; 20]);
        assert!(hs.reserved[7] & 0x01 != 0);
        assert!(hs.supports_dht());
    }

    #[tokio::test]
    async fn handshake_dht_not_set_by_old_peer() {
        let hs = Handshake {
            reserved: [0u8; 8],
            info_hash: [0; 20],
            peer_id: [0; 20],
        };
        assert!(!hs.supports_dht());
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
        let mut hs = Handshake::new(info_hash, peer_id);
        hs.reserved[0] = 0xFF;
        hs.reserved[7] = 0x42;

        let (client, mut server) = tokio::io::duplex(256);
        let mut client = client;

        let reserved_copy = hs.reserved;
        tokio::spawn(async move {
            hs.write(&mut client).await.unwrap();
        });

        let read_hs = Handshake::read(&mut server).await.unwrap();
        assert_eq!(read_hs.reserved, reserved_copy);
    }

    // -- BEP 52 v2 upgrade bit --

    #[tokio::test]
    async fn handshake_v2_upgrade_bit() {
        let mut hs = Handshake::new([0; 20], [0; 20]);
        assert!(!hs.supports_v2_upgrade());

        hs.set_v2_upgrade();
        assert!(hs.supports_v2_upgrade());
        assert!(hs.reserved[7] & 0x10 != 0);
    }

    #[tokio::test]
    async fn handshake_v2_upgrade_not_set_by_default() {
        let hs = Handshake::new([0; 20], [0; 20]);
        assert!(!hs.supports_v2_upgrade());
    }

    #[tokio::test]
    async fn handshake_v2_upgrade_does_not_interfere_with_other_bits() {
        let mut hs = Handshake::new([0; 20], [0; 20]);
        hs.set_v2_upgrade();
        // Upgrading must preserve the other capability bits.
        assert!(hs.supports_extensions());
        assert!(!hs.supports_fast_extension());
        assert!(hs.supports_dht());
    }
}
