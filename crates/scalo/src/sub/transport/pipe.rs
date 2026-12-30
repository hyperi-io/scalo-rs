// Project:   scalo
// File:      crates/scalo/src/sub/transport/pipe.rs
// Purpose:   Unix pipe transport (stdin/stdout)
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # Pipe Transport
//!
//! Reads from stdin and writes to stdout for Unix pipeline composition.
//! Newline-delimited: each line is one message.
//!
//! ## Example
//!
//! ```rust,ignore
//! use scalo::transport::{PipeTransport, PipeTransportConfig};
//!
//! let config = PipeTransportConfig::default();
//! let transport = PipeTransport::new(&config);
//!
//! // Send writes payload + newline to stdout
//! transport.send("ignored", bytes::Bytes::from_static(b"hello world")).await;
//!
//! // Recv reads lines from stdin
//! let records = transport.recv(10).await?.records;
//! ```

use super::core::{Lifecycle, Meter};
use super::error::{TransportError, TransportResult};
use super::traits::{CommitToken, RecvBatch, TransportBase, TransportReceiver, TransportSender};
use super::types::{Message, PayloadFormat, SendResult};
use super::work_batch::WorkBatch;
use crate::framing::{DecodeLimits, Frame, Framing, Lf, StreamDecoder};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

/// Commit token for pipe transport.
///
/// Contains a monotonic sequence number. Commit is a no-op
/// because stdin is a forward-only stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PipeToken {
    /// Message sequence number.
    pub seq: u64,
}

impl CommitToken for PipeToken {}

impl std::fmt::Display for PipeToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "pipe:{}", self.seq)
    }
}

/// Configuration for pipe transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipeTransportConfig {
    /// Receive timeout in milliseconds (0 = block until data). Default: 100.
    #[serde(default = "default_recv_timeout_ms")]
    pub recv_timeout_ms: u64,

    /// Inbound message filters (applied on recv before caller sees messages).
    #[serde(default)]
    pub filters_in: Vec<super::filter::FilterRule>,

    /// Outbound message filters (applied on send before transport dispatches).
    #[serde(default)]
    pub filters_out: Vec<super::filter::FilterRule>,

    /// Longest line read into memory, not counting its newline. Default
    /// 16 MiB. A longer line is read past without being held and returned as
    /// a dead letter carrying its first `max_line_bytes`.
    #[serde(default = "default_max_line_bytes")]
    pub max_line_bytes: usize,
}

fn default_recv_timeout_ms() -> u64 {
    100
}

fn default_max_line_bytes() -> usize {
    16 * 1024 * 1024
}

impl Default for PipeTransportConfig {
    fn default() -> Self {
        Self {
            recv_timeout_ms: default_recv_timeout_ms(),
            filters_in: Vec::new(),
            filters_out: Vec::new(),
            max_line_bytes: default_max_line_bytes(),
        }
    }
}

impl PipeTransportConfig {
    /// Load from the config cascade under the `transport.pipe` key, or the defaults
    /// when it is absent.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the section is present but does not parse.
    pub fn from_cascade() -> crate::transport::TransportResult<Self> {
        <Self as super::traits::FromCascade>::from_cascade_key("transport.pipe")
    }
}

/// Read side, kept across `recv` calls so a dropped call loses nothing.
struct ReadState {
    reader: BufReader<Box<dyn AsyncRead + Send + Unpin>>,
    /// Holds a line still waiting for its newline.
    decoder: StreamDecoder,
    /// Records read but not yet returned.
    pending: Vec<Message<PipeToken>>,
    /// Heads of lines over `max_line_bytes`, not yet returned as dead letters.
    too_long: Vec<super::filter::FilteredDlqEntry>,
}

/// Unix pipe transport (stdin/stdout).
///
/// Send writes newline-delimited payloads to stdout.
/// Receive reads lines from stdin, each becoming a message.
/// Commit is a no-op (stdin cannot be rewound).
pub struct PipeTransport {
    stdin: tokio::sync::Mutex<ReadState>,
    stdout: tokio::sync::Mutex<Box<dyn AsyncWrite + Send + Unpin>>,
    sequence: AtomicU64,
    lifecycle: Lifecycle,
    recv_timeout_ms: u64,
    /// `Err` holds the rule compile error, and send and recv refuse while it stands.
    filter_engine: Result<super::filter::TransportFilterEngine, String>,
}

impl PipeTransport {
    /// Create a new pipe transport.
    ///
    /// Filter rules compile against the `transport.filter_tiers` gates, as on
    /// every other backend. A rule that fails to compile leaves the transport
    /// unhealthy: `send` returns [`SendResult::Fatal`] and `recv` returns
    /// [`TransportError::Config`], both carrying the compile error, so a `drop`
    /// or `dlq` rule never silently stops applying. [`AnySender`](super::AnySender)
    /// and [`AnyReceiver`](super::AnyReceiver) refuse to build such a pipe.
    #[must_use]
    pub fn new(config: &PipeTransportConfig) -> Self {
        let filter_engine = Self::compile_filters(config).map_err(|e| match e {
            TransportError::Config(detail) => detail,
            other => other.to_string(),
        });
        if let Err(detail) = &filter_engine {
            tracing::error!(
                error = %detail,
                "Pipe transport filters failed to compile -- send and recv refuse until the rules are fixed"
            );
        }
        Self::with_filter_engine(
            config,
            filter_engine,
            Box::new(tokio::io::stdin()),
            Box::new(tokio::io::stdout()),
        )
    }

    /// Create a pipe transport, failing when a filter rule does not compile.
    ///
    /// The factory path, so a bad rule fails construction as on every other
    /// backend.
    pub(crate) fn try_new(config: &PipeTransportConfig) -> TransportResult<Self> {
        let filter_engine = Self::compile_filters(config)?;
        Ok(Self::with_filter_engine(
            config,
            Ok(filter_engine),
            Box::new(tokio::io::stdin()),
            Box::new(tokio::io::stdout()),
        ))
    }

    /// A pipe transport reading `input` and writing `output` in place of stdin and stdout.
    #[cfg(test)]
    fn with_io(
        config: &PipeTransportConfig,
        input: impl AsyncRead + Send + Unpin + 'static,
        output: impl AsyncWrite + Send + Unpin + 'static,
    ) -> TransportResult<Self> {
        let filter_engine = Self::compile_filters(config)?;
        Ok(Self::with_filter_engine(
            config,
            Ok(filter_engine),
            Box::new(input),
            Box::new(output),
        ))
    }

    fn compile_filters(
        config: &PipeTransportConfig,
    ) -> TransportResult<super::filter::TransportFilterEngine> {
        super::filter::TransportFilterEngine::new(
            &config.filters_in,
            &config.filters_out,
            &crate::transport::filter::TransportFilterTierConfig::from_cascade()?,
        )
    }

    fn with_filter_engine(
        config: &PipeTransportConfig,
        filter_engine: Result<super::filter::TransportFilterEngine, String>,
        input: Box<dyn AsyncRead + Send + Unpin>,
        output: Box<dyn AsyncWrite + Send + Unpin>,
    ) -> Self {
        #[cfg(feature = "logger")]
        tracing::info!(
            recv_timeout_ms = config.recv_timeout_ms,
            "Pipe transport opened"
        );

        let filters_compiled = filter_engine.is_ok();
        Self {
            stdin: tokio::sync::Mutex::new(ReadState {
                reader: BufReader::new(input),
                decoder: StreamDecoder::new(
                    Arc::new(Lf),
                    DecodeLimits {
                        max_record_bytes: config.max_line_bytes,
                        ..DecodeLimits::UNBOUNDED
                    },
                ),
                pending: Vec::new(),
                too_long: Vec::new(),
            }),
            stdout: tokio::sync::Mutex::new(output),
            sequence: AtomicU64::new(0),
            lifecycle: Lifecycle::new::<Self>(move || filters_compiled),
            recv_timeout_ms: config.recv_timeout_ms,
            filter_engine,
        }
    }

    /// The compiled filters, or the compile error to refuse traffic with.
    fn filters(&self) -> TransportResult<&super::filter::TransportFilterEngine> {
        self.filter_engine
            .as_ref()
            .map_err(|detail| TransportError::Config(detail.clone()))
    }
}

impl TransportBase for PipeTransport {
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();

        // Flush stdout before closing
        let mut stdout = self.stdout.lock().await;
        stdout
            .flush()
            .await
            .map_err(|e| TransportError::Internal(format!("stdout flush failed: {e}")))?;

        Ok(())
    }

    fn is_healthy(&self) -> bool {
        self.lifecycle.is_healthy()
    }

    fn name(&self) -> &'static str {
        Self::TRANSPORT
    }

    fn delivery_guarantee(&self) -> super::DeliveryGuarantee {
        super::DeliveryGuarantee::Written
    }
}

impl Meter for PipeTransport {
    const TRANSPORT: &'static str = "pipe";
}

impl TransportSender for PipeTransport {
    fn has_dead_letter_filter(&self) -> bool {
        self.filter_engine
            .as_ref()
            .is_ok_and(super::filter::TransportFilterEngine::has_dlq_filters_out)
    }

    /// A record an outbound `dlq` filter matches. Filters that did not compile
    /// refuse every send as `Fatal`, so they name none.
    fn dead_letter_reason(
        &self,
        record: &super::work_batch::Record,
    ) -> Option<super::ack::DeadLetterReason> {
        self.filter_engine
            .as_ref()
            .is_ok_and(|engine| engine.outbound_dead_letter(&record.payload))
            .then_some(super::ack::DeadLetterReason::OutboundFilter)
    }

    async fn send(&self, _destination: &str, payload: bytes::Bytes) -> SendResult {
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }
        let filter_engine = match self.filters() {
            Ok(engine) => engine,
            Err(e) => return SendResult::Fatal(e),
        };

        if let Some(settled) = filter_engine.outbound_one(&payload) {
            return settled;
        }

        let mut stdout = self.stdout.lock().await;

        let mut line = Vec::with_capacity(payload.len() + 1);
        let _ = Lf.encode(&[&payload], &mut line);
        if let Err(e) = stdout.write_all(&line).await {
            return SendResult::Fatal(TransportError::Send(format!("stdout write failed: {e}")));
        }
        if let Err(e) = stdout.flush().await {
            return SendResult::Fatal(TransportError::Send(format!("stdout flush failed: {e}")));
        }

        #[cfg(feature = "logger")]
        tracing::debug!(
            bytes = payload.len(),
            "Pipe transport: message sent to stdout"
        );

        Self::count_sent(1, payload.len() as u64);

        SendResult::Ok
    }
}

impl TransportReceiver for PipeTransport {
    type Token = PipeToken;

    async fn recv(&self, max: usize) -> TransportResult<WorkBatch<Self::Token>> {
        if self.lifecycle.is_closed() {
            return Err(TransportError::Closed);
        }
        let filter_engine = self.filters()?;

        let mut stdin = self.stdin.lock().await;
        // A dropped read leaves a partial line in the decoder, and `pending`
        // holds finished records, so a dropped call resumes here.
        let ReadState {
            reader,
            decoder,
            pending,
            too_long,
        } = &mut *stdin;

        for _ in pending.len()..max {
            let read = decoder.read(reader);
            let read_result = if self.recv_timeout_ms == 0 {
                // Block until data arrives
                read.await
            } else if pending.is_empty() {
                // First message: wait up to timeout
                match tokio::time::timeout(
                    std::time::Duration::from_millis(self.recv_timeout_ms),
                    read,
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => break, // Timeout, return what we have (empty)
                }
            } else {
                // Subsequent messages: non-blocking attempt via short timeout
                match tokio::time::timeout(std::time::Duration::from_millis(1), read).await {
                    Ok(result) => result,
                    Err(_) => break, // No more data ready
                }
            };

            let frame = match read_result {
                Ok(Some(frame)) => frame,
                // EOF on stdin: a last line with no newline is still a record.
                Ok(None) => {
                    decoder.finish();
                    match decoder.next_frame() {
                        Ok(Some(frame)) => frame,
                        Ok(None) if pending.is_empty() => return Err(TransportError::Closed),
                        Ok(None) => break,
                        Err(e) => {
                            return Err(TransportError::Recv(format!("stdin read failed: {e}")));
                        }
                    }
                }
                Err(e) => return Err(TransportError::Recv(format!("stdin read failed: {e}"))),
            };
            let payload_bytes = match frame {
                Frame::Record(payload) => payload,
                Frame::Oversize { head, len } => {
                    #[cfg(feature = "logger")]
                    tracing::warn!(
                        line_bytes = len,
                        "Pipe transport: a line over max_line_bytes is returned as a dead letter"
                    );
                    too_long.push(super::filter::FilteredDlqEntry {
                        reason: format!(
                            "line of {len} bytes exceeds max_line_bytes; the first {} bytes \
                             are kept",
                            head.len()
                        ),
                        payload: head,
                        key: None,
                    });
                    continue;
                }
            };

            let seq = self.sequence.fetch_add(1, Ordering::Relaxed);
            let format = PayloadFormat::detect(&payload_bytes);
            let timestamp_ms = crate::clock::epoch_millis();

            pending.push(Message {
                key: None,
                payload: payload_bytes,
                token: PipeToken { seq },
                timestamp_ms: Some(timestamp_ms),
                format,
                headers: Vec::new(),
            });
        }
        // A call with a smaller `max` than the dropped one leaves the rest queued.
        let rest = pending.split_off(pending.len().min(max));
        let messages = std::mem::replace(pending, rest);
        let too_long = std::mem::take(too_long);
        drop(stdin);

        // Apply inbound filters via the shared partition helper. DLQ entries
        // are returned in the RecvBatch for the caller to route onward.
        let batch = filter_engine.partition_batch(
            messages,
            |m| m.payload.as_ref(),
            |m| m.key.clone(),
            |m| m.token,
        );
        let messages = batch.messages;
        let mut dlq_entries = batch.dlq_entries;
        dlq_entries.extend(too_long);
        let filtered_tokens = batch.filtered_tokens;

        #[cfg(feature = "logger")]
        if !messages.is_empty() {
            tracing::debug!(
                lines = messages.len(),
                "Pipe transport: batch received from stdin"
            );
        }

        // Transport-level ingress (post-filter, batch-at-a-time).
        Self::count_received_messages(&messages);

        Ok(RecvBatch {
            messages,
            dlq_entries,
            filtered_tokens,
        }
        .into())
    }

    async fn commit(&self, _tokens: &[Self::Token]) -> TransportResult<()> {
        // No-op: stdin is a forward-only stream, cannot rewind or acknowledge
        Ok(())
    }
}

impl super::traits::FromCascade for PipeTransportConfig {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_display() {
        let token = PipeToken { seq: 42 };
        assert_eq!(token.to_string(), "pipe:42");
    }

    #[test]
    fn token_as_str() {
        let token = PipeToken { seq: 7 };
        assert_eq!(token.as_str(), "pipe:7");
    }

    #[test]
    fn token_clone() {
        let token = PipeToken { seq: 99 };
        let cloned = token;
        assert_eq!(token, cloned);
    }

    #[test]
    fn config_defaults() {
        let config = PipeTransportConfig::default();
        assert_eq!(config.recv_timeout_ms, 100);
    }

    #[test]
    fn config_serde_roundtrip() {
        let config = PipeTransportConfig {
            recv_timeout_ms: 500,
            ..Default::default()
        };
        let json = serde_json::to_string(&config).unwrap();
        let parsed: PipeTransportConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.recv_timeout_ms, 500);
    }

    #[test]
    fn config_serde_default_fields() {
        // Empty JSON should use defaults
        let parsed: PipeTransportConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(parsed.recv_timeout_ms, 100);
    }

    #[tokio::test]
    async fn new_transport_is_healthy() {
        let config = PipeTransportConfig::default();
        let transport = PipeTransport::new(&config);
        assert!(transport.is_healthy());
        assert_eq!(transport.name(), "pipe");
    }

    #[tokio::test]
    async fn close_marks_unhealthy() {
        let config = PipeTransportConfig::default();
        let transport = PipeTransport::new(&config);

        transport.close().await.unwrap();
        assert!(!transport.is_healthy());
    }

    #[tokio::test]
    async fn send_after_close_returns_fatal() {
        let config = PipeTransportConfig::default();
        let transport = PipeTransport::new(&config);

        transport.close().await.unwrap();
        let result = transport
            .send("key", bytes::Bytes::from_static(b"data"))
            .await;
        assert!(result.is_fatal());
    }

    #[tokio::test]
    async fn recv_after_close_returns_error() {
        let config = PipeTransportConfig::default();
        let transport = PipeTransport::new(&config);

        transport.close().await.unwrap();
        let result = transport.recv(1).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn commit_is_noop() {
        let config = PipeTransportConfig::default();
        let transport = PipeTransport::new(&config);

        let tokens = vec![PipeToken { seq: 0 }, PipeToken { seq: 1 }];
        let result = transport.commit(&tokens).await;
        assert!(result.is_ok());
    }

    /// A Tier 2 `dlq` rule: no cascade is installed in a unit test, so the
    /// default gates apply and reject it.
    fn config_with_uncompilable_rule() -> PipeTransportConfig {
        PipeTransportConfig {
            filters_in: vec![crate::transport::filter::FilterRule {
                expression: "tags == owner".into(),
                action: crate::transport::filter::FilterAction::Dlq,
            }],
            ..PipeTransportConfig::default()
        }
    }

    #[tokio::test]
    async fn uncompilable_filter_rule_refuses_traffic_instead_of_running_unfiltered() {
        let transport = PipeTransport::new(&config_with_uncompilable_rule());

        assert!(
            !transport.is_healthy(),
            "a pipe whose dlq rule did not compile must report unhealthy"
        );
        #[cfg(feature = "health")]
        assert!(
            crate::health::HealthRegistry::components()
                .iter()
                .any(|(name, status)| {
                    name == "transport:pipe" && *status == crate::health::HealthStatus::Unhealthy
                }),
            "the registered health probe must report the pipe unhealthy"
        );

        match transport.recv(1).await {
            Err(TransportError::Config(detail)) => assert!(
                detail.contains("filter_in[0]"),
                "recv must carry the compile error, got: {detail}"
            ),
            Err(other) => panic!("recv must refuse with the compile error, got: {other}"),
            Ok(batch) => panic!("recv must refuse, got {} records", batch.records.len()),
        }

        match transport
            .send("ignored", bytes::Bytes::from_static(br#"{"severity":5}"#))
            .await
        {
            SendResult::Fatal(TransportError::Config(detail)) => assert!(
                detail.contains("filter_in[0]"),
                "send must carry the compile error, got: {detail}"
            ),
            other => panic!("send must refuse with the compile error, got: {other:?}"),
        }
    }

    /// A transport reading the far end of a real OS pipe in place of stdin.
    #[cfg(unix)]
    fn piped(recv_timeout_ms: u64) -> (tokio::net::unix::pipe::Sender, PipeTransport) {
        let (tx, rx) = tokio::net::unix::pipe::pipe().unwrap();
        let config = PipeTransportConfig {
            recv_timeout_ms,
            ..PipeTransportConfig::default()
        };
        (
            tx,
            PipeTransport::with_io(&config, rx, tokio::io::sink()).unwrap(),
        )
    }

    #[cfg(unix)]
    fn payloads(batch: &WorkBatch<PipeToken>) -> Vec<&[u8]> {
        batch.records.iter().map(|r| r.payload.as_ref()).collect()
    }

    /// Drop `recv` after `ms` if it has not returned, as a losing `select!`
    /// arm does. `None` means it was dropped.
    #[cfg(unix)]
    async fn recv_within(
        transport: &PipeTransport,
        max: usize,
        ms: u64,
    ) -> Option<TransportResult<WorkBatch<PipeToken>>> {
        tokio::time::timeout(std::time::Duration::from_millis(ms), transport.recv(max))
            .await
            .ok()
    }

    /// A `recv` expected to return, bounded so a lost line fails the test
    /// rather than hanging it.
    #[cfg(unix)]
    async fn recv_now(
        transport: &PipeTransport,
        max: usize,
    ) -> TransportResult<WorkBatch<PipeToken>> {
        recv_within(transport, max, 5_000)
            .await
            .expect("recv returned within 5 s")
    }

    /// Dropping `recv` mid-line keeps both the line and the record read
    /// before it.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_recv_dropped_mid_line_loses_nothing() {
        let (mut tx, transport) = piped(0);

        tx.write_all(b"{\"n\":1}\n{\"n\":").await.unwrap();
        assert!(
            recv_within(&transport, 10, 50).await.is_none(),
            "recv waits for the rest of the second line"
        );

        tx.write_all(b"2}\n").await.unwrap();
        let batch = recv_now(&transport, 2).await.unwrap();
        assert_eq!(payloads(&batch), [&b"{\"n\":1}"[..], b"{\"n\":2}"]);
        let seqs: Vec<u64> = batch.commit_tokens.iter().map(|t| t.seq).collect();
        assert_eq!(seqs, [0, 1]);

        drop(tx);
        std::assert_matches!(
            recv_now(&transport, 10).await,
            Err(TransportError::Closed),
            "nothing further arrives before EOF"
        );
    }

    /// The receive timeout drops the read the same way a caller does.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_receive_timeout_keeps_a_partial_line() {
        let (mut tx, transport) = piped(20);

        tx.write_all(b"{\"part\":").await.unwrap();
        let first = recv_now(&transport, 10).await.unwrap();
        assert!(first.records.is_empty(), "the line is not finished yet");

        tx.write_all(b"\"whole\"}\n").await.unwrap();
        let second = recv_now(&transport, 10).await.unwrap();
        assert_eq!(payloads(&second), [&b"{\"part\":\"whole\"}"[..]]);
    }

    /// Records kept from a dropped call come back no more than `max` at a time.
    #[cfg(unix)]
    #[tokio::test]
    async fn records_kept_from_a_dropped_recv_respect_max() {
        let (mut tx, transport) = piped(0);

        tx.write_all(b"a\nb\nc\nd").await.unwrap();
        assert!(
            recv_within(&transport, 10, 50).await.is_none(),
            "recv waits for the rest of the fourth line"
        );

        assert_eq!(
            payloads(&recv_now(&transport, 2).await.unwrap()),
            [b"a", b"b"]
        );
        assert_eq!(payloads(&recv_now(&transport, 1).await.unwrap()), [b"c"]);
        tx.write_all(b"\n").await.unwrap();
        assert_eq!(payloads(&recv_now(&transport, 1).await.unwrap()), [b"d"]);
    }

    /// Each payload goes out followed by a newline, added even when it ends in one.
    #[tokio::test]
    async fn send_writes_each_payload_then_a_newline() {
        use tokio::io::AsyncReadExt as _;

        let (output, mut written) = tokio::io::duplex(1024);
        let transport =
            PipeTransport::with_io(&PipeTransportConfig::default(), tokio::io::empty(), output)
                .unwrap();
        for payload in [&b"a"[..], b"b\n", b""] {
            let sent = transport
                .send("ignored", bytes::Bytes::copy_from_slice(payload))
                .await;
            assert!(sent.is_ok(), "{sent:?}");
        }
        drop(transport);
        let mut bytes = Vec::new();
        written.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, b"a\nb\n\n\n");
    }

    /// A line loses its newline and every carriage return before it, a blank
    /// line is no record, and a last line cut off by EOF is one.
    #[tokio::test]
    async fn recv_strips_line_endings_and_skips_blank_lines() {
        let config = PipeTransportConfig {
            recv_timeout_ms: 0,
            ..PipeTransportConfig::default()
        };
        let input: &'static [u8] = b"a\r\n\r\n\nb\r\r\n c \nlast";
        let transport = PipeTransport::with_io(&config, input, tokio::io::sink()).unwrap();
        let batch = transport.recv(10).await.unwrap();
        let payloads: Vec<&[u8]> = batch.records.iter().map(|r| r.payload.as_ref()).collect();
        assert_eq!(payloads, [&b"a"[..], b"b", b" c ", b"last"]);
        std::assert_matches!(transport.recv(10).await, Err(TransportError::Closed));
    }

    /// A line past `max_line_bytes` is never held whole: its head comes back
    /// as a dead letter and the lines around it still arrive.
    #[tokio::test]
    async fn a_line_over_max_line_bytes_is_a_dead_letter_of_its_head() {
        let config = PipeTransportConfig {
            recv_timeout_ms: 0,
            max_line_bytes: 4,
            ..PipeTransportConfig::default()
        };
        let input: &'static [u8] = b"ok\nthis line is too long\nfine\n";
        let transport = PipeTransport::with_io(&config, input, tokio::io::sink()).unwrap();
        let batch = transport.recv(10).await.unwrap();
        let payloads: Vec<&[u8]> = batch.records.iter().map(|r| r.payload.as_ref()).collect();
        assert_eq!(payloads, [&b"ok"[..], b"fine"]);
        assert_eq!(batch.dlq_entries.len(), 1, "the long line is a dead letter");
        assert_eq!(batch.dlq_entries[0].payload, b"this");
    }

    #[tokio::test]
    async fn factory_refuses_a_pipe_whose_filter_rule_does_not_compile() {
        let config = crate::transport::TransportConfig {
            transport_type: crate::transport::TransportType::Pipe,
            pipe: Some(config_with_uncompilable_rule()),
            ..crate::transport::TransportConfig::default()
        };

        let sender = crate::transport::AnySender::from_transport_config(&config).await;
        assert!(
            matches!(sender, Err(TransportError::Config(_))),
            "AnySender must fail construction on a rule that does not compile"
        );

        let receiver = crate::transport::AnyReceiver::from_transport_config(&config).await;
        assert!(
            matches!(receiver, Err(TransportError::Config(_))),
            "AnyReceiver must fail construction on a rule that does not compile"
        );
    }
}
