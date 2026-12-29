// Project:   scalo
// File:      src/transport/udp/config.rs
// Purpose:   One-way UDP settings, for the sender and the receiver
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::net::SocketAddr;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::assemble::{Limits, message_cost};
use super::packet::{Layout, MAX_NAME, MIN_MESSAGE, MIN_PIECE, Repair, WIRE_BYTES};
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::filter::FilterRule;
use crate::transport::in_flight::InFlightBudget;
use crate::transport::ip_filter::{IpFilter, IpFilterConfig};
use crate::transport::traits::FromCascade;

/// The largest `max_message_bytes`: 64 MiB is 48,000 full packets of 1,400
/// bytes, near what a packet can number.
const LARGEST_MESSAGE: usize = 64 * 1024 * 1024;

/// The most a UDP datagram holds inside a 9,000-byte Ethernet frame.
const LARGEST_DATAGRAM: usize = 8972;

/// The longest repair delay. A close waits for two of them.
const LONGEST_DELAY: Duration = Duration::from_secs(30);

/// The most datagrams one read takes, `recvmmsg`'s vector limit on Linux.
const MAX_BATCH: usize = 1024;

/// One-way UDP: records sent with nothing expected back, as `type: udp`.
///
/// No record is ever confirmed, so a sender needs `delivery: none` beside it.
///
/// ```yaml
/// transport:
///   output:
///     type: udp
///     delivery: none
///     udp:
///       address: 192.0.2.10:7400
///       rate_bytes_per_sec: 12500000
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct UdpConfig {
    /// The receiver, `host:port` or `[v6]:port`. Required to send. A name is
    /// looked up again when a send fails.
    pub address: String,
    /// The name each record arrives under, in its `sender` header, up to 255
    /// bytes. Default the host name. Nothing proves it.
    pub sender: Option<String>,
    /// Largest datagram sent, in bytes, from 576 to 8972. It must fit the
    /// path: a datagram is never fragmented. Default 1400.
    pub datagram_bytes: usize,
    /// Most bytes sent as one message, which arrives whole or not at all. The
    /// receiver's limit must be at least this. A record that doesn't fit one is
    /// dead-lettered. Default 1048576.
    pub max_message_bytes: usize,
    /// Bytes sent a second, repair packets and 86 bytes of Ethernet, IP and UDP
    /// header a packet included. Above what the link or the receiver takes,
    /// packets are lost. Default 12500000, 100 Mbit/s.
    pub rate_bytes_per_sec: u64,
    /// Repair packets for each 100 data packets, from 0 to 100, beside those
    /// for `burst_packets`. Default 20, for 5% of packets lost at random.
    pub repair_percent: u8,
    /// The packets in a row one gap in the link can take. A message gets this
    /// many more repair packets, or as many as it has data packets, and 3 more.
    /// Default 100.
    pub burst_packets: u16,
    /// The least time between a message's data, the first half of its repair
    /// packets and the second, in ms. It is twice what `burst_packets` take
    /// where that is longer, 30 seconds at most, and the receiver's
    /// `message_idle_ms` must be over 5 times it, because the repair packets of
    /// many short messages wait for each other. Default 30.
    pub repair_delay_ms: u64,
    /// Milliseconds between heartbeats, which tell the receiver how many
    /// messages were sent. Default 1000.
    pub heartbeat_ms: u64,
    /// Outbound message filters.
    pub filters_out: Vec<FilterRule>,
    /// Receive instead: see [`UdpListenConfig`].
    pub listen: Option<UdpListenConfig>,
}

impl Default for UdpConfig {
    fn default() -> Self {
        Self {
            address: String::new(),
            sender: None,
            datagram_bytes: 1400,
            max_message_bytes: 1024 * 1024,
            rate_bytes_per_sec: 12_500_000,
            repair_percent: 20,
            burst_packets: 100,
            repair_delay_ms: 30,
            heartbeat_ms: 1000,
            filters_out: Vec::new(),
            listen: None,
        }
    }
}

impl FromCascade for UdpConfig {}

impl UdpConfig {
    /// Load from the config cascade under `transport.udp`, or the defaults
    /// when it is absent.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the section is present but does not parse.
    pub fn from_cascade() -> TransportResult<Self> {
        <Self as FromCascade>::from_cascade_key("transport.udp")
    }

    /// The name this sender goes by.
    pub(super) fn sender_name(&self) -> String {
        self.sender
            .clone()
            .or_else(|| sysinfo::System::host_name().ok())
            .unwrap_or_else(|| "unknown".to_owned())
    }

    pub(super) fn repair(&self) -> Repair {
        Repair {
            percent: usize::from(self.repair_percent),
            burst: usize::from(self.burst_packets),
        }
    }

    /// How long after a message's data its repair packets go: a gap in the link
    /// that took `burst_packets` of the first has passed by then.
    pub(super) fn repair_delay(&self) -> Duration {
        let burst = u64::from(self.burst_packets) * (self.datagram_bytes + WIRE_BYTES) as u64;
        let nanos = (burst * 2)
            .saturating_mul(1_000_000_000)
            .div_ceil(self.rate_bytes_per_sec.max(1));
        Duration::from_millis(self.repair_delay_ms).max(Duration::from_nanos(nanos))
    }

    /// Whether a sender can be built from these. The rules of `filters_out` are
    /// compiled, and checked, when it is.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` naming the setting that can't be used.
    pub fn validate(&self) -> TransportResult<()> {
        let fail = |what: &str| Err(TransportError::Config(format!("udp: {what}")));
        let is_address = |(host, port): (&str, &str)| {
            !host.is_empty() && port.parse::<u16>().is_ok_and(|port| port > 0)
        };
        if !self.address.rsplit_once(':').is_some_and(is_address) {
            return fail("address must be host:port");
        }
        if !(576..=LARGEST_DATAGRAM).contains(&self.datagram_bytes) {
            return fail("datagram_bytes must be from 576 to 8972");
        }
        if self.repair_percent > 100 {
            return fail("repair_percent must be at most 100");
        }
        if self.rate_bytes_per_sec == 0 || self.heartbeat_ms == 0 {
            return fail("rate_bytes_per_sec and heartbeat_ms must be above 0");
        }
        if self.repair_delay() > LONGEST_DELAY {
            return fail(
                "the repair delay, repair_delay_ms or twice what burst_packets take at \
                 rate_bytes_per_sec, must be at most 30 seconds",
            );
        }
        if self.sender_name().len() > MAX_NAME {
            return fail("sender must be at most 255 bytes");
        }
        check_message_bytes("udp", self.max_message_bytes)?;
        let largest = Layout::cut(self.max_message_bytes, self.datagram_bytes, self.repair());
        if largest.is_none() {
            return fail("max_message_bytes needs more packets than one message can have");
        }
        Ok(())
    }
}

/// Receives one-way UDP, read from `transport.udp.listen` or from the `listen`
/// section of a [`UdpConfig`].
///
/// ```yaml
/// transport:
///   input:
///     type: udp
///     udp:
///       listen:
///         address: 0.0.0.0:7400
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct UdpListenConfig {
    /// Listen address, `ip:port`. Required.
    pub address: String,
    /// Which senders datagrams are taken from. It's the only check there is:
    /// nothing is signed. Default `disabled`, every sender.
    pub ip_filter: IpFilterConfig,
    /// Socket receive buffer (`SO_RCVBUF`), in bytes. The kernel may grant
    /// less, and the listener logs what it got. Default 8 MiB.
    pub recv_buffer_bytes: usize,
    /// Most datagrams read in one wake, 1 to 1024. Each takes a 64 KiB buffer
    /// at bind. Default 64.
    pub batch_size: usize,
    /// Largest message taken. Default 1048576.
    pub max_message_bytes: usize,
    /// Bytes held at once, from a message's first packet until `recv` has taken
    /// its records. A message that doesn't fit is lost, and counted `refused`.
    /// Default 256 MiB.
    pub max_in_flight_bytes: usize,
    /// The same for one sender, so it can't use up what the rest need.
    /// Default 32 MiB.
    pub max_session_bytes: usize,
    /// Most senders at once. Default 2000.
    pub max_sessions: usize,
    /// A message with no new packet for this long, in ms, is given up, and one
    /// never seen is lost once a later one has been here this long. Default 3000.
    pub message_idle_ms: u64,
    /// A message is given up this long after its first packet, in ms.
    /// Default 30000.
    pub message_max_ms: u64,
    /// A sender is over after this long with no packet, in ms. Default 60000.
    pub session_idle_ms: u64,
    /// Messages with lost packets repaired at once, each on a thread of its
    /// own. Default 2.
    pub decoders: usize,
    /// How long `recv` waits for a first record, in ms. 0 takes what is queued and
    /// never waits. Default 100.
    pub recv_timeout_ms: u64,
    /// Inbound message filters, applied on `recv`.
    pub filters_in: Vec<FilterRule>,
}

impl Default for UdpListenConfig {
    fn default() -> Self {
        Self {
            address: String::new(),
            ip_filter: IpFilterConfig::default(),
            recv_buffer_bytes: 8 * 1024 * 1024,
            batch_size: 64,
            max_message_bytes: 1024 * 1024,
            max_in_flight_bytes: 256 * 1024 * 1024,
            max_session_bytes: 32 * 1024 * 1024,
            max_sessions: 2000,
            message_idle_ms: 3000,
            message_max_ms: 30_000,
            session_idle_ms: 60_000,
            decoders: 2,
            recv_timeout_ms: 100,
            filters_in: Vec::new(),
        }
    }
}

impl FromCascade for UdpListenConfig {}

impl UdpListenConfig {
    /// Load from the config cascade under `transport.udp.listen`, or the
    /// defaults when it is absent.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the section is present but does not parse.
    pub fn from_cascade() -> TransportResult<Self> {
        <Self as FromCascade>::from_cascade_key("transport.udp.listen")
    }

    pub(super) fn limits(&self) -> Limits {
        Limits {
            max_message: self.max_message_bytes,
            max_session_bytes: self.max_session_bytes,
            max_sessions: self.max_sessions,
            message_idle: Duration::from_millis(self.message_idle_ms),
            message_max: Duration::from_millis(self.message_max_ms),
            session_idle: Duration::from_millis(self.session_idle_ms),
        }
    }

    /// The address to bind, once every setting is one that works. The rules of
    /// `filters_in` are compiled, and checked, when a receiver is built.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` naming the setting that can't be used.
    pub fn validate(&self) -> TransportResult<SocketAddr> {
        let fail = |what: String| Err(TransportError::Config(format!("udp listen: {what}")));
        let address: SocketAddr = match self.address.parse() {
            Ok(address) => address,
            Err(e) => return fail(format!("address `{}` is not ip:port: {e}", self.address)),
        };
        check_message_bytes("udp listen", self.max_message_bytes)?;
        if self.max_sessions == 0 || self.decoders == 0 {
            return fail("max_sessions and decoders must be above 0".into());
        }
        if self.message_idle_ms == 0 || self.message_max_ms == 0 || self.session_idle_ms == 0 {
            return fail(
                "message_idle_ms, message_max_ms and session_idle_ms must be above 0".into(),
            );
        }
        if !(1..=MAX_BATCH).contains(&self.batch_size) {
            return fail(format!("batch_size must be from 1 to {MAX_BATCH}"));
        }
        let needed = most_held(self.max_message_bytes);
        if self.max_session_bytes < needed || self.max_in_flight_bytes < self.max_session_bytes {
            return fail(format!(
                "max_session_bytes must be at least {needed}, which the largest message takes \
                 before its records are read, and max_in_flight_bytes at least max_session_bytes"
            ));
        }
        InFlightBudget::new(self.max_in_flight_bytes)?;
        IpFilter::new(&self.ip_filter, "udp listen")?;
        Ok(address)
    }
}

/// No less than one message of `len` bytes is charged while it gathers: the
/// smallest pieces cost the most room, and the largest have the most padding.
fn most_held(len: usize) -> usize {
    LARGEST_DATAGRAM
        + message_cost(&Layout {
            len,
            crc: 0,
            data: len.div_ceil(MIN_PIECE),
            repair: 0,
            piece: MIN_PIECE,
        })
}

fn check_message_bytes(whose: &str, bytes: usize) -> TransportResult<()> {
    let least = MIN_MESSAGE + MAX_NAME + 1;
    if (least..=LARGEST_MESSAGE).contains(&bytes) {
        return Ok(());
    }
    Err(TransportError::Config(format!(
        "{whose}: max_message_bytes must be from {least} to {LARGEST_MESSAGE}"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A setting that can't work fails the build, and names itself.
    #[test]
    fn a_setting_out_of_range_is_named() {
        type Change<T> = fn(&mut T);
        let send: [(&str, Change<UdpConfig>); 14] = [
            ("address", |c| c.address = String::new()),
            ("address", |c| c.address = "host".into()),
            ("address", |c| c.address = "host:70000".into()),
            ("address", |c| c.address = "host:0".into()),
            ("address", |c| c.address = ":7400".into()),
            ("repair_delay_ms", |c| c.repair_delay_ms = 30_001),
            ("burst_packets", |c| c.rate_bytes_per_sec = 1000),
            ("datagram_bytes", |c| c.datagram_bytes = 575),
            ("datagram_bytes", |c| c.datagram_bytes = 8973),
            ("repair_percent", |c| c.repair_percent = 101),
            ("rate_bytes_per_sec", |c| c.rate_bytes_per_sec = 0),
            ("heartbeat_ms", |c| c.heartbeat_ms = 0),
            ("sender", |c| c.sender = Some("x".repeat(256))),
            ("max_message_bytes", |c| c.max_message_bytes = 64 << 20),
        ];
        for (named, change) in send {
            let mut config = UdpConfig {
                address: "[::1]:7400".into(),
                datagram_bytes: 576,
                ..UdpConfig::default()
            };
            config.validate().unwrap();
            change(&mut config);
            let error = config.validate().unwrap_err().to_string();
            assert!(error.contains(named), "{named}: {error}");
        }
        let listen: [(&str, Change<UdpListenConfig>); 13] = [
            ("address", |c| c.address = "host:7400".into()),
            ("max_message_bytes", |c| c.max_message_bytes = 10),
            ("max_message_bytes", |c| c.max_message_bytes = usize::MAX),
            ("max_sessions", |c| c.max_sessions = 0),
            ("decoders", |c| c.decoders = 0),
            ("message_idle_ms", |c| c.message_idle_ms = 0),
            ("message_max_ms", |c| c.message_max_ms = 0),
            ("session_idle_ms", |c| c.session_idle_ms = 0),
            ("batch_size", |c| c.batch_size = 1025),
            ("max_session_bytes", |c| {
                c.max_session_bytes = most_held(c.max_message_bytes) - 1;
            }),
            ("max_in_flight_bytes", |c| c.max_in_flight_bytes = 1 << 20),
            ("is over", |c| c.max_in_flight_bytes = usize::MAX),
            ("udp listen", |c| {
                c.ip_filter.mode = crate::transport::IpFilterMode::Allowlist;
            }),
        ];
        for (named, change) in listen {
            let mut config = UdpListenConfig {
                address: "[::1]:0".into(),
                ..UdpListenConfig::default()
            };
            config.validate().unwrap();
            change(&mut config);
            let error = config.validate().unwrap_err().to_string();
            assert!(error.contains(named), "{named}: {error}");
        }
    }

    /// The least `max_session_bytes` allowed holds the largest message, whatever
    /// datagrams it comes in.
    #[test]
    fn the_largest_message_fits_the_least_budget() {
        let mut least = UdpListenConfig {
            address: "[::1]:0".into(),
            ..UdpListenConfig::default()
        };
        least.max_session_bytes = most_held(least.max_message_bytes);
        least.validate().unwrap();
        let repair = UdpConfig::default().repair();
        for len in (300..20_000).step_by(61).chain([8192, 1 << 20]) {
            for datagram in (576..=LARGEST_DATAGRAM).step_by(4) {
                let layout = Layout::cut(len, datagram, repair).unwrap();
                let (cost, least) = (message_cost(&layout), most_held(len));
                assert!(cost <= least, "{len} in {datagram}: {cost} over {least}");
            }
        }
    }

    /// Repair packets wait out twice the time a burst takes at the rate set.
    #[test]
    fn the_repair_delay_covers_a_burst() {
        // (bytes a second, burst packets, microseconds)
        for (rate, burst, want) in [
            (12_500_000, 100, 30_000),
            (1_250_000, 100, 237_760),
            (125_000, 20, 475_520),
            (u64::MAX, u16::MAX, 30_000),
        ] {
            let config = UdpConfig {
                rate_bytes_per_sec: rate,
                burst_packets: burst,
                ..UdpConfig::default()
            };
            let delay = config.repair_delay();
            assert_eq!(delay, Duration::from_micros(want), "{rate} {burst}");
        }
    }
}
