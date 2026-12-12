// Project:   scalo
// File:      src/accept.rs
// Purpose:   Accept-error handling and connection caps shared by the crate's TCP listeners
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Accept-error handling and connection caps shared by the crate's TCP listeners.

#[cfg(any(
    feature = "metrics",
    all(feature = "http-server", feature = "tls"),
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
use std::io;
#[cfg(any(
    feature = "http-server",
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
use std::sync::Arc;
#[cfg(any(
    feature = "http-server",
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(any(
    feature = "metrics",
    all(feature = "http-server", feature = "tls"),
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
use std::time::Duration;

#[cfg(any(
    feature = "metrics",
    all(feature = "http-server", feature = "tls"),
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
/// How long a listener waits after an accept error that is not the client's.
const PAUSE: Duration = Duration::from_secs(1);

#[cfg(any(
    feature = "metrics",
    all(feature = "http-server", feature = "tls"),
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
/// The pause after a failed accept. A connection-level error is the client's
/// and costs nothing. Anything else, out of file descriptors say, comes back
/// on the next accept, so the loop would spin.
pub(crate) fn pause_for(kind: io::ErrorKind) -> Option<Duration> {
    match kind {
        io::ErrorKind::ConnectionRefused
        | io::ErrorKind::ConnectionAborted
        | io::ErrorKind::ConnectionReset => None,
        _ => Some(PAUSE),
    }
}

/// Log a failed accept on `listener` and back off unless it was the client's.
#[cfg(any(
    feature = "metrics",
    all(feature = "http-server", feature = "tls"),
    feature = "transport-syslog"
))]
pub(crate) async fn pause_after_error(listener: &'static str, e: &io::Error) {
    let Some(pause) = pause_for(e.kind()) else {
        return;
    };
    tracing::error!(error = %e, listener, "listener accept failed");
    tokio::time::sleep(pause).await;
}

/// A listener's cap on the connections it holds open. A `max` of 0 holds no
/// limit.
#[cfg(any(
    feature = "http-server",
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
#[derive(Debug)]
pub(crate) struct ConnectionCap {
    open: Arc<AtomicUsize>,
    max: usize,
}

#[cfg(any(
    feature = "http-server",
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
impl ConnectionCap {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            open: Arc::default(),
            max,
        }
    }

    /// A place for one more connection, held until it drops, or `None` at the
    /// cap. Only the listener's accept loop calls it, so a check then an add
    /// cannot overshoot.
    pub(crate) fn admit(&self) -> Option<ConnectionSlot> {
        if self.max > 0 && self.open.load(Ordering::Acquire) >= self.max {
            return None;
        }
        self.open.fetch_add(1, Ordering::AcqRel);
        Some(ConnectionSlot(Arc::clone(&self.open)))
    }
}

/// One connection's place under its listener's cap, given back on drop.
#[cfg(any(
    feature = "http-server",
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
#[derive(Debug)]
pub(crate) struct ConnectionSlot(Arc<AtomicUsize>);

#[cfg(any(
    feature = "http-server",
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
impl Drop for ConnectionSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(any(
        feature = "http-server",
        feature = "transport-grpc",
        feature = "transport-syslog"
    ))]
    #[test]
    fn a_cap_admits_up_to_max_and_frees_a_place_on_drop() {
        for (max, admitted) in [(0, 5), (1, 1), (3, 3)] {
            let cap = ConnectionCap::new(max);
            let slots: Vec<ConnectionSlot> = (0..5).map_while(|_| cap.admit()).collect();
            assert_eq!(slots.len(), admitted, "max {max}");
            drop(slots);
            assert!(
                cap.admit().is_some(),
                "max {max}: a dropped slot frees its place"
            );
        }
    }

    #[cfg(any(
        feature = "metrics",
        all(feature = "http-server", feature = "tls"),
        feature = "transport-grpc",
        feature = "transport-syslog"
    ))]
    #[test]
    fn only_a_client_error_skips_the_pause() {
        for (kind, pause) in [
            (io::ErrorKind::ConnectionRefused, None),
            (io::ErrorKind::ConnectionAborted, None),
            (io::ErrorKind::ConnectionReset, None),
            (io::ErrorKind::Other, Some(PAUSE)),
            (io::ErrorKind::OutOfMemory, Some(PAUSE)),
            (io::ErrorKind::PermissionDenied, Some(PAUSE)),
        ] {
            assert_eq!(pause_for(kind), pause, "{kind:?}");
        }
    }

    #[cfg(any(
        feature = "metrics",
        all(feature = "http-server", feature = "tls"),
        feature = "transport-grpc",
        feature = "transport-syslog"
    ))]
    /// EMFILE has no `ErrorKind` of its own, so it lands in the pausing arm.
    #[cfg(unix)]
    #[test]
    fn out_of_file_descriptors_pauses() {
        let emfile = io::Error::from_raw_os_error(24);
        assert_eq!(pause_for(emfile.kind()), Some(PAUSE));
    }
}
