// BEP 3 68-byte handshake with BEP 10 extension bit.
//
// Protocol: <pstrlen=19><"BitTorrent protocol"><reserved[8]><info_hash[20]><peer_id[20]>

use anyhow::{Context, Result, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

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
        // BEP 10 extension protocol support bit
        reserved[5] |= 0x10;
        Self {
            reserved,
            info_hash,
            peer_id,
        }
    }

    pub async fn write(&self, stream: &mut TcpStream) -> Result<()> {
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

    pub async fn read(stream: &mut TcpStream) -> Result<Self> {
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
}
