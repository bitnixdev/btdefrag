//! BEP 42 binds the high 21 bits of a DHT ID to the external IP.
//! The low three bits of its final byte choose one of eight prefixes.
use crate::bep::bep_0005::node_id::NodeId;
use crc::{CRC_32_ISCSI, Crc};
use std::net::IpAddr;

const CASTAGNOLI: Crc<u32> = Crc::<u32>::new(&CRC_32_ISCSI);

impl NodeId {
    /// Retain all 139 unconstrained bits, including the entire random last byte.
    pub(crate) fn bound_to(self, address: IpAddr) -> Self {
        let mut bytes: [u8; 20] = self.into();
        let salt = bytes[19] & 7;
        let checksum = match address.to_canonical() {
            IpAddr::V4(ip) => {
                let masked = (ip.to_bits() & 0x030f3fff) | (u32::from(salt) << 29);
                CASTAGNOLI.checksum(&masked.to_be_bytes())
            }
            IpAddr::V6(ip) => {
                let high = (ip.to_bits() >> 64) as u64;
                let masked = (high & 0x0103070f1f3f7fff) | (u64::from(salt) << 61);
                CASTAGNOLI.checksum(&masked.to_be_bytes())
            }
        };
        let [a, b, c, _] = checksum.to_be_bytes();
        bytes[0] = a;
        bytes[1] = b;
        bytes[2] = (c & 0xf8) | (bytes[2] & 7);
        Self::from(bytes)
    }

    /// Local peers are expressly exempt. This governs trust in a reply or
    /// storage target. Incoming requests always retain normal BEP 5 service.
    pub(crate) fn valid_for(self, address: IpAddr) -> bool {
        let address = address.to_canonical();
        let local = match address {
            IpAddr::V4(ip) => ip.is_private() || ip.is_loopback() || ip.is_link_local(),
            IpAddr::V6(ip) => {
                ip.is_unique_local() || ip.is_loopback() || ip.is_unicast_link_local()
            }
        };
        local || self == self.bound_to(address)
    }
}

#[cfg(test)]
mod replay;
