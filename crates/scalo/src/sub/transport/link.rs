// Project:   scalo
// File:      crates/scalo/src/sub/transport/link.rs
// Purpose:   Why a destination that answers has not taken the records
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};

/// Why the link to a destination is down though something on it answers. The
/// send's own result says whether to send the records again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LinkFault {
    /// The proxy refuses to open a tunnel to the destination.
    ProxyRefused,
    /// The destination answers success without the count that says every record
    /// is stored.
    Unconfirmed,
    /// The destination refuses the records, though the sender counts only a
    /// confirmed store as an end to them.
    Refused,
    /// The destination turns the credential, the endpoint or the TLS settings
    /// down.
    Misconfigured,
    /// The destination answers with this success status, which the config
    /// doesn't count as stored.
    StatusNotStored(u16),
}

impl std::fmt::Display for LinkFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ProxyRefused => f.write_str("the proxy refused the tunnel"),
            Self::Unconfirmed => {
                f.write_str("answered success without confirming every record is stored")
            }
            Self::Refused => f.write_str("refused the records"),
            Self::Misconfigured => {
                f.write_str("turned the credential, endpoint or TLS settings down")
            }
            Self::StatusNotStored(status) => {
                write!(f, "answered {status}, which isn't counted as stored")
            }
        }
    }
}

/// [`Unstored`]'s value with no fault, and for each fault that is no status. A
/// status is itself, and starts at 100.
const NONE: u16 = 0;
/// Each added to the answer's own status, or to 0 with none.
const REFUSED: u16 = 0x1000;
const MISCONFIGURED: u16 = 0x2000;
const UNCONFIRMED: u16 = 0x3000;

/// Whether the destination's last answer left the records unstored.
#[derive(Debug, Clone, Default)]
pub(crate) struct Unstored(Arc<AtomicU16>);

impl Unstored {
    pub(crate) fn fault(&self) -> Option<LinkFault> {
        match self.0.load(Ordering::Relaxed) {
            NONE => None,
            UNCONFIRMED.. => Some(LinkFault::Unconfirmed),
            MISCONFIGURED.. => Some(LinkFault::Misconfigured),
            REFUSED.. => Some(LinkFault::Refused),
            status => Some(LinkFault::StatusNotStored(status)),
        }
    }

    pub(crate) fn is_clear(&self) -> bool {
        self.fault().is_none()
    }

    /// Record an answer that stored nothing, `status` being its own and `detail`
    /// what it said. Logged when the fault or its status changes.
    pub(crate) fn note(
        &self,
        fault: LinkFault,
        transport: &'static str,
        endpoint: &str,
        status: Option<u16>,
        detail: Option<&str>,
    ) {
        let own = status.unwrap_or(0);
        let code = match fault {
            LinkFault::StatusNotStored(status) => status,
            LinkFault::Unconfirmed => UNCONFIRMED + own,
            LinkFault::Refused => REFUSED + own,
            LinkFault::Misconfigured => MISCONFIGURED + own,
            LinkFault::ProxyRefused => return,
        };
        if self.0.swap(code, Ordering::Relaxed) != code {
            tracing::warn!(
                transport,
                endpoint,
                status,
                detail,
                "the destination {fault}, so the records aren't stored"
            );
        }
    }

    /// End the fault: the destination stored a send.
    pub(crate) fn clear(&self, transport: &'static str) {
        if !self.is_clear() && self.0.swap(NONE, Ordering::Relaxed) != NONE {
            tracing::info!(transport, "the destination stores the records again");
        }
    }
}
