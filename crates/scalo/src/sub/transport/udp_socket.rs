// Project:   scalo
// File:      crates/scalo/src/sub/transport/udp_socket.rs
// Purpose:   A bound UDP socket with a sized receive buffer, read in batches
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

pub(crate) mod kernel_drops;

use std::io::{self, IoSliceMut};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use quinn_udp::{RecvMeta, UdpSocketState};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::io::Interest;
use tokio::net::UdpSocket;

use super::error::{TransportError, TransportResult};
use super::listener::cut_short;

/// Room for the largest datagram, or for a run of equal datagrams from one
/// sender that the kernel joined by receive offload, which it caps at 64 KiB.
pub(crate) const MAX_DATAGRAM: usize = 64 * 1024;

/// Bind `addr` with a receive buffer of `recv_buffer_bytes`, saying when the
/// kernel granted less.
pub(crate) fn bind(
    addr: SocketAddr,
    recv_buffer_bytes: usize,
    transport: &'static str,
) -> TransportResult<UdpSocket> {
    let fail = |what: &str, e: io::Error| {
        TransportError::Connection(format!("{transport} UDP {addr}: {what}: {e}"))
    };
    let socket = Socket::new(Domain::for_address(addr), Type::DGRAM, Some(Protocol::UDP))
        .map_err(|e| fail("socket", e))?;
    socket
        .set_recv_buffer_size(recv_buffer_bytes)
        .map_err(|e| fail("SO_RCVBUF", e))?;
    match socket.recv_buffer_size() {
        Ok(reported) => {
            if let Some(granted) = cut_short(recv_buffer_bytes as u64, reported as u64) {
                tracing::warn!(
                    asked = recv_buffer_bytes,
                    granted,
                    transport,
                    "UDP receive buffer is smaller than asked: raise net.core.rmem_max"
                );
            }
        }
        Err(e) => tracing::debug!(error = %e, transport, "UDP receive buffer size unreadable"),
    }
    socket
        .set_nonblocking(true)
        .map_err(|e| fail("set_nonblocking", e))?;
    socket.bind(&addr.into()).map_err(|e| fail("bind", e))?;
    UdpSocket::from_std(socket.into()).map_err(|e| fail("register", e))
}

/// Buffers for one batch of datagrams, reused across reads. On Linux one
/// `recvmmsg` fills many of them, and elsewhere one read fills each.
pub(crate) struct Batch {
    state: UdpSocketState,
    buffers: Vec<Vec<u8>>,
    meta: Vec<RecvMeta>,
}

impl Batch {
    pub(crate) fn new(socket: &UdpSocket, size: usize) -> io::Result<Self> {
        let size = size.max(1);
        Ok(Self {
            state: UdpSocketState::new(socket.into())?,
            buffers: vec![vec![0; MAX_DATAGRAM]; size],
            meta: vec![RecvMeta::default(); size],
        })
    }

    /// Read the datagrams ready, until the buffers are full or none is left,
    /// handing each to `each` with its sender. A run joined by receive
    /// offload is handed over as the datagrams it joined.
    ///
    /// An error after some datagrams were read keeps them.
    pub(crate) fn receive(
        &mut self,
        socket: &UdpSocket,
        mut each: impl FnMut(&[u8], SocketAddr),
    ) -> io::Result<()> {
        let Self {
            state,
            buffers,
            meta,
        } = self;
        let mut used = 0;
        while used < buffers.len() {
            let mut slices: Vec<IoSliceMut<'_>> = buffers[used..]
                .iter_mut()
                .take(quinn_udp::BATCH_SIZE)
                .map(|buf| IoSliceMut::new(buf))
                .collect();
            let metas = &mut meta[used..used + slices.len()];
            let read = socket.try_io(Interest::READABLE, || {
                state.recv(socket.into(), &mut slices, metas)
            });
            drop(slices);
            let filled = match read {
                Ok(filled) => filled,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(e) => return Err(e),
            };
            for (buf, m) in buffers[used..].iter().zip(&meta[used..]).take(filled) {
                if m.len == 0 {
                    each(&[], m.addr);
                    continue;
                }
                // Receive offload joins equal datagrams from one sender, each
                // `stride` bytes but the last.
                let stride = m.stride.max(1);
                let mut start = 0;
                while start < m.len {
                    let end = (start + stride).min(m.len);
                    each(&buf[start..end], m.addr);
                    start = end;
                }
            }
            if filled == 0 {
                return Ok(());
            }
            used += filled;
        }
        Ok(())
    }
}

/// Says when a repeated log line is due, at most once per `every`.
pub(crate) struct LogEvery {
    every: Duration,
    last: Option<Instant>,
}

impl LogEvery {
    pub(crate) const fn new(every: Duration) -> Self {
        Self { every, last: None }
    }

    /// Whether to log now. True marks it logged.
    pub(crate) fn due(&mut self) -> bool {
        let due = self.last.is_none_or(|at| at.elapsed() >= self.every);
        if due {
            self.last = Some(Instant::now());
        }
        due
    }
}
