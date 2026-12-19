//! A graceful shutdown drains outstanding writes. A dropped handshake
//! (notably a private tracker switch) revokes the actor and its retries.
use super::BUFFER;
use crate::bep::bep_0027::{PeerScope, TransportLease};
use std::{
    io,
    pin::Pin,
    task::{Context, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf, duplex};
use tokio::sync::oneshot;
use tokio_util::sync::{CancellationToken, DropGuard};

#[derive(Debug)]
pub(crate) struct UtpStream {
    abort: Option<DropGuard>,
    inner: DuplexStream,
    bind: Option<oneshot::Sender<TransportLease>>,
}

pub(super) struct Driver {
    abort: CancellationToken,
    device: DuplexStream,
    tracker: oneshot::Receiver<TransportLease>,
}

impl Driver {
    pub(super) fn split(self) -> (DuplexStream, impl Future<Output = ()>) {
        let revoked = async move {
            let lifetime = async {
                match self.tracker.await {
                    Ok(lease) => lease.revoked().await,
                    // A public stream can finish gracefully without a tracker.
                    Err(_) => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = self.abort.cancelled() => (),
                _ = lifetime => (),
            }
        };
        (self.device, revoked)
    }
}

impl UtpStream {
    pub(super) fn channel() -> (Self, Driver) {
        let (inner, device) = duplex(BUFFER);
        let abort = CancellationToken::new();
        let (bind, tracker) = oneshot::channel();
        (
            Self {
                inner,
                abort: Some(abort.clone().drop_guard()),
                bind: Some(bind),
            },
            Driver {
                device,
                abort,
                tracker,
            },
        )
    }

    /// Link the actor before the first infohash-bearing write. Once bound,
    /// neither a delayed handoff nor a graceful close can prolong its rights.
    pub(crate) fn bind(&mut self, scope: &PeerScope) -> anyhow::Result<()> {
        let bind = self
            .bind
            .take()
            .ok_or_else(|| io::Error::from(io::ErrorKind::AlreadyExists))?;
        bind.send(scope.transport()?)
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        Ok(())
    }
}

impl AsyncRead for UtpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for UtpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_shutdown(cx);
        if matches!(result, Poll::Ready(Ok(())))
            && let Some(abort) = self.abort.take()
        {
            abort.disarm();
        }
        result
    }
}
