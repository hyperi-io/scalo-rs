// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/config.rs
// Purpose:   Config for receiving OTLP
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::net::SocketAddr;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::super::StoredCount;
use crate::sensitive::SensitiveString;
use crate::tls::ServerTlsConfig;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::filter::FilterRule;

/// A bearer token a sender may present.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReceiveToken {
    /// Who the token is for, handed over with each request. Several tokens can
    /// have one id, so the old one and the new one both work during a change.
    pub id: String,
    /// The token. Set this or `path`.
    #[serde(skip_serializing)]
    pub value: Option<SensitiveString>,
    /// A file of tokens, one a line, read again every `reload_interval_secs`.
    pub path: Option<PathBuf>,
}

/// OTLP receiving, read from `transport.otlp.listen` or from the `listen`
/// section of an [`OtlpConfig`](super::super::OtlpConfig).
///
/// One port takes OTLP over gRPC and over HTTP. An app that mounts an
/// [`OtlpService`](super::OtlpService) on its own server reads the same
/// section, and the keys for the listener itself (`address`, `tls`,
/// `allow_insecure_transport`, the two connection keys and the receive buffer)
/// have no effect there.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OtlpListenConfig {
    /// Listen address, `ip:port`. Required to listen.
    pub address: String,
    /// TLS for the listener: profile, certificate, key, client CAs,
    /// `client_auth` and reload.
    pub tls: Option<ServerTlsConfig>,
    /// Let a production listener off loopback go without `tls`.
    pub allow_insecure_transport: bool,
    /// The bearer tokens taken. Empty (default) asks for none.
    pub tokens: Vec<ReceiveToken>,
    /// How often a request reads the token files again, in seconds. Default 30,
    /// and 0 reads them once.
    pub reload_interval_secs: u64,
    /// The headers that say how many records each answer stored, added when
    /// the request has `sent_header`. Unset by default.
    pub stored_count: Option<StoredCount>,
    /// The largest request, as sent and once decompressed, in bytes. A larger
    /// one is refused as too large. Default 16 MiB.
    pub max_body_bytes: usize,
    /// The bytes of every request being read, decoded or handled, against which
    /// each reserves before it takes memory. One that doesn't fit for now is
    /// told to try again, and one that never could is refused as too large. A
    /// compressed body that could need all of them is decompressed alone.
    /// Default 256 MiB, and at least twice `max_body_bytes`. Decompressing takes
    /// up to one and a half times the size it is held to and the decoder, and
    /// decoding the request's size again and the room its lists grow to.
    pub max_in_flight_bytes: usize,
    /// The most repeated entries (records, attributes, points, spans) in a
    /// request, counted before it is decoded. Default 1,000,000.
    pub max_entries: usize,
    /// The time a request's body has to arrive, in milliseconds. Default 30000,
    /// and 0 waits for ever.
    pub body_timeout_ms: u64,
    /// The longest an answer is held for the app, in milliseconds. A gRPC
    /// sender's own deadline shortens it, and a governor with a `hop_depth` sets
    /// its own. Default 25000.
    pub max_hold_ms: u64,
    /// Bytes of requests whose answers are held, past which a request is told
    /// to try again. Read by [`OtlpReceiver`](super::OtlpReceiver).
    pub max_held_bytes: u64,
    /// Most connections open at once, 0 for no limit. Default 10000.
    pub max_connections: usize,
    /// The time a client has to send a request's headers, and the longest a
    /// connection stays open with no request, in milliseconds. Default 30000,
    /// and 0 for no limit.
    pub header_read_timeout_ms: u64,
    /// Receive buffer (`SO_RCVBUF`) of each connection, in bytes. 0 leaves the
    /// size to the kernel. Unset, 128 KiB with a pressure governor attached,
    /// else the kernel's.
    pub tcp_recv_buffer_bytes: Option<u32>,
    /// Requests queued for `recv`. Default 1000.
    pub recv_buffer_size: usize,
    /// How long `recv` waits for a first record, in milliseconds. Default 100.
    pub recv_timeout_ms: u64,
    /// Inbound message filters, applied on `recv`.
    pub filters_in: Vec<FilterRule>,
}

impl Default for OtlpListenConfig {
    fn default() -> Self {
        Self {
            address: String::new(),
            tls: None,
            allow_insecure_transport: false,
            tokens: Vec::new(),
            reload_interval_secs: 30,
            stored_count: None,
            max_body_bytes: 16 * 1024 * 1024,
            max_in_flight_bytes: 256 * 1024 * 1024,
            max_entries: 1_000_000,
            body_timeout_ms: 30_000,
            max_hold_ms: u64::try_from(
                crate::transport::hold::HoldLadder::DEFAULT
                    .top()
                    .as_millis(),
            )
            .unwrap_or(u64::MAX),
            max_held_bytes: crate::transport::ack::DEFAULT_MAX_HELD_BYTES,
            max_connections: 10_000,
            header_read_timeout_ms: 30_000,
            tcp_recv_buffer_bytes: None,
            recv_buffer_size: 1_000,
            recv_timeout_ms: 100,
            filters_in: Vec::new(),
        }
    }
}

impl crate::transport::traits::FromCascade for OtlpListenConfig {}

impl OtlpListenConfig {
    /// Load from the config cascade under `transport.otlp.listen`.
    ///
    /// The defaults, which ask for no token, when that section is absent,
    /// `config::setup` hasn't run or the `config` feature is off. An app that
    /// needs a token checks that `tokens` isn't empty.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the section is present but does not parse.
    pub fn from_cascade() -> TransportResult<Self> {
        <Self as crate::transport::traits::FromCascade>::from_cascade_key("transport.otlp.listen")
    }

    /// The limits every request is held to, whoever serves it.
    pub(super) fn validate(&self) -> TransportResult<()> {
        let refused = |text: String| Err(TransportError::Config(format!("OTLP listen: {text}")));
        for (key, is_zero) in [
            ("max_body_bytes", self.max_body_bytes == 0),
            ("max_entries", self.max_entries == 0),
            ("max_hold_ms", self.max_hold_ms == 0),
        ] {
            if is_zero {
                return refused(format!("{key} must be above 0"));
            }
        }
        if u32::try_from(self.max_body_bytes).is_err() {
            return refused(format!(
                "max_body_bytes {} is over the {} a gRPC message can have",
                self.max_body_bytes,
                u32::MAX
            ));
        }
        if self.max_in_flight_bytes < self.max_body_bytes.saturating_mul(2) {
            return refused(format!(
                "max_in_flight_bytes {} is below twice max_body_bytes {}: a request is held \
                 beside its decoded copy, which takes more with the lists in it",
                self.max_in_flight_bytes, self.max_body_bytes
            ));
        }
        Ok(())
    }

    /// The address to bind, with the rule every scalo listener has on
    /// plaintext in production.
    pub(super) fn listen_address(&self, is_production: bool) -> TransportResult<SocketAddr> {
        let address = self.address.parse().map_err(|e| {
            TransportError::Config(format!("OTLP listen: address {:?}: {e}", self.address))
        })?;
        crate::transport::check_listen(&crate::transport::Listening {
            address: &self.address,
            has_tls: self.tls.is_some(),
            allow_insecure_transport: self.allow_insecure_transport,
            is_production,
        })
        .map_err(|e| match e {
            TransportError::Config(why) => TransportError::Config(format!("OTLP listen: {why}")),
            other => other,
        })?;
        Ok(address)
    }
}
