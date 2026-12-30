// Project:   scalo
// File:      crates/scalo/src/sub/transport/syslog/receive/udp.rs
// Purpose:   Syslog UDP listener: sized receive buffer, batched reads, one record per datagram
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use tokio::net::UdpSocket;
use tokio::sync::mpsc::error::TrySendError;
use tokio_util::sync::CancellationToken;

use super::{Inbox, SyslogReceiver};
use crate::transport::core::Meter;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::ip_filter::IpFilter;
use crate::transport::udp_socket::{Batch, LogEvery, MAX_DATAGRAM, bind};

/// One allocation that datagrams are copied into back to back, each record a
/// slice of it.
const BLOCK: usize = 16 * MAX_DATAGRAM;

/// The wait after a receive error, so one that persists does not spin the loop.
const ERROR_PAUSE: Duration = Duration::from_secs(1);

/// The least time between two logged receive errors, or two logged refusals.
const LOG_EVERY: Duration = Duration::from_secs(5);

/// A bound UDP listener and the buffers it reads a batch into.
pub(super) struct Listener {
    socket: UdpSocket,
    batch: Batch,
}

impl Listener {
    /// Bind `addr` as [`bind`] does, reading up to `batch` datagrams per wake.
    pub(super) fn bind(
        addr: SocketAddr,
        recv_buffer_bytes: usize,
        batch: usize,
    ) -> TransportResult<Self> {
        let socket = bind(addr, recv_buffer_bytes, SyslogReceiver::TRANSPORT)?;
        let batch = Batch::new(&socket, batch).map_err(|e| {
            TransportError::Connection(format!("syslog UDP {addr}: socket options: {e}"))
        })?;
        Ok(Self { socket, batch })
    }

    pub(super) fn socket(&self) -> &UdpSocket {
        &self.socket
    }

    /// Queue each datagram as one record until `shutdown`. A datagram from a
    /// sender `filter` refuses, one the full queue cannot take, or one that
    /// arrives while the pressure governor holds intake, is dropped and
    /// counted: UDP has no way to refuse or to ask the sender to wait. An
    /// empty datagram is no record, and is counted.
    pub(super) async fn read(
        mut self,
        filter: Arc<IpFilter>,
        inbox: Arc<Inbox>,
        shutdown: CancellationToken,
    ) {
        let mut pack = BytesMut::new();
        let mut errors = LogEvery::new(LOG_EVERY);
        let mut refusals = LogEvery::new(LOG_EVERY);
        loop {
            let ready = tokio::select! {
                biased;
                () = shutdown.cancelled() => return,
                ready = self.socket.readable() => ready,
            };
            if let Err(e) = ready {
                pause_after_error(&e, &mut errors, &shutdown).await;
                continue;
            }
            let timestamp_ms = crate::clock::epoch_millis();
            #[cfg(feature = "governor")]
            let held = inbox.held();
            let (mut records, mut bytes, mut closed) = (0_u64, 0_u64, false);
            let read = self.batch.receive(&self.socket, |data, peer| {
                if closed {
                    return;
                }
                if data.is_empty() {
                    count_dropped("empty");
                    return;
                }
                if !filter.admits(peer.ip()) {
                    count_dropped("ip_filter");
                    if refusals.due() {
                        tracing::info!(%peer, "syslog UDP: datagram refused by ip_filter");
                    }
                    return;
                }
                #[cfg(feature = "governor")]
                if held {
                    count_dropped("gate");
                    return;
                }
                let permit = match inbox.tx.try_reserve() {
                    Ok(permit) => permit,
                    Err(TrySendError::Full(())) => {
                        count_dropped("queue_full");
                        return;
                    }
                    Err(TrySendError::Closed(())) => {
                        closed = true;
                        return;
                    }
                };
                if !inbox.budget.queued.admit(data.len() as u64) {
                    count_dropped("bytes");
                    return;
                }
                if pack.capacity() < data.len() {
                    pack.reserve(BLOCK);
                }
                pack.extend_from_slice(data);
                permit.send(inbox.message(pack.split().freeze(), peer, timestamp_ms));
                records += 1;
                bytes += data.len() as u64;
            });
            if records > 0 {
                SyslogReceiver::count_received(records, bytes);
            }
            if closed {
                return;
            }
            if let Err(e) = read {
                pause_after_error(&e, &mut errors, &shutdown).await;
            }
        }
    }
}

/// Count a datagram or frame dropped in `transport_dropped_total`.
pub(super) fn count_dropped(reason: &'static str) {
    metrics::counter!(
        "transport_dropped_total",
        "transport" => "syslog",
        "reason" => reason
    )
    .increment(1);
}

/// Log a receive error, at most once per [`LOG_EVERY`], then wait
/// [`ERROR_PAUSE`] or for `shutdown`.
async fn pause_after_error(e: &io::Error, errors: &mut LogEvery, shutdown: &CancellationToken) {
    if errors.due() {
        tracing::warn!(error = %e, "syslog UDP: receive failed, pausing");
    }
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = tokio::time::sleep(ERROR_PAUSE) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A burst larger than one batch is read whole, in batches no larger than
    /// asked, each datagram as sent with its sender.
    #[tokio::test]
    async fn a_burst_is_read_in_batches_with_nothing_lost() {
        let mut listener = Listener::bind("127.0.0.1:0".parse().unwrap(), 256 * 1024, 64).unwrap();
        let to = listener.socket().local_addr().unwrap();
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let sent: Vec<String> = (0..150).map(|i| format!("<14>datagram {i}")).collect();
        for line in &sent {
            sender.send_to(line.as_bytes(), to).unwrap();
        }
        let from = sender.local_addr().unwrap();
        let mut got = Vec::new();
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        while got.len() < sent.len() && tokio::time::Instant::now() < until {
            listener.socket.readable().await.unwrap();
            let mut read = Vec::new();
            let Listener { socket, batch } = &mut listener;
            batch
                .receive(socket, |data, peer| {
                    assert_eq!(peer, from);
                    read.push(String::from_utf8(data.to_vec()).unwrap());
                })
                .unwrap();
            assert!(
                read.len() <= 64,
                "a batch of {} over the 64 asked",
                read.len()
            );
            got.extend(read);
        }
        assert_eq!(got, sent);
    }
}
