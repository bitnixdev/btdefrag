//! BEP 41 extends only a BEP 15 announce request, after its two-byte port.
use crate::tracker::AnnounceRequest;
use anyhow::{Context, Result, ensure};
use std::borrow::Cow;
use url::{Position, Url};

const URL_DATA: u8 = 2;
const CHUNK: usize = u8::MAX as usize;
// A non-jumbo UDP datagram's length includes its own eight-byte header.
const MAX_OPTIONS: usize = u16::MAX as usize - 8 - 98;

impl AnnounceRequest {
    pub(super) fn append_udp_options(&self, packet: &mut Vec<u8>) -> Result<()> {
        let url = Url::parse(&self.tracker_url)?;
        AnnounceOptions::from(&url).append(packet)
    }
}

/// The understood options in an announce. Absent URLData and explicit empty
/// URLData differ on the wire. Neither credentials nor fragments belong here.
pub struct AnnounceOptions<'a>(Option<Cow<'a, [u8]>>);

impl<'a> From<&'a Url> for AnnounceOptions<'a> {
    fn from(url: &'a Url) -> Self {
        let data = &url[Position::BeforePath..Position::AfterQuery];
        Self((!data.is_empty()).then_some(Cow::Borrowed(data.as_bytes())))
    }
}

impl AnnounceOptions<'_> {
    /// Emit a canonical sequence of URLData blocks, without optional padding.
    pub fn append(self, packet: &mut Vec<u8>) -> Result<()> {
        let Some(data) = self.0 else {
            return Ok(());
        };
        let size = data.len() + data.len().div_ceil(CHUNK).max(1) * 2;
        ensure!(size <= MAX_OPTIONS, "UDP tracker URL exceeds one datagram");
        packet.reserve(size);
        if data.is_empty() {
            packet.extend_from_slice(&[URL_DATA, 0]);
        }
        for chunk in data.chunks(CHUNK) {
            packet.extend_from_slice(&[URL_DATA, chunk.len() as u8]);
            packet.extend_from_slice(chunk);
        }
        Ok(())
    }
}

/// Parse the extension suffix at byte 98 of an already checked announce.
/// An incomplete option invalidates the suffix instead of yielding part of
/// an authentication token. Unknown options have the same length framing.
impl<'a> TryFrom<&'a [u8]> for AnnounceOptions<'a> {
    type Error = anyhow::Error;

    fn try_from(mut options: &'a [u8]) -> Result<Self> {
        ensure!(options.len() <= MAX_OPTIONS, "oversized UDP announce");
        let mut data: Option<Cow<'a, [u8]>> = None;
        while let Some((&kind, rest)) = options.split_first() {
            options = rest;
            match kind {
                0 => break,
                1 => continue,
                _ => {}
            }
            let (&length, rest) = options.split_first().context("missing option length")?;
            let (value, rest) = rest
                .split_at_checked(usize::from(length))
                .context("truncated option data")?;
            options = rest;
            if kind == URL_DATA {
                match &mut data {
                    Some(prefix) => prefix.to_mut().extend_from_slice(value),
                    None => data = Some(Cow::Borrowed(value)),
                }
            }
        }
        Ok(Self(data))
    }
}

impl From<AnnounceOptions<'_>> for Option<Vec<u8>> {
    fn from(options: AnnounceOptions<'_>) -> Self {
        options.0.map(Cow::into_owned)
    }
}

#[cfg(test)]
mod tests;
