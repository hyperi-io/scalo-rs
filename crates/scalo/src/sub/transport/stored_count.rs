// Project:   scalo
// File:      crates/scalo/src/sub/transport/stored_count.rs
// Purpose:   An answer that says how many records it stored
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use serde::{Deserialize, Serialize};

use super::error::{TransportError, TransportResult};
use super::filter::{FilterAction, FilterRule};

/// The two headers that make an answer say how many records it stored.
///
/// The request carries its record count in `sent_header`, and only an answer
/// with the same number in `stored_header` is a delivery. A proxy that answers
/// by itself never confirms a request, and one that adds a fixed number confirms
/// only a request of that many records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct StoredCount {
    /// Request header: the records in it.
    pub sent_header: String,
    /// Response header: the records stored.
    pub stored_header: String,
}

/// Headers the protocols and their servers set, which would confirm a send by
/// accident or break the request.
const PROTOCOL_HEADERS: [&str; 23] = [
    "accept",
    "authorization",
    "connection",
    "content-encoding",
    "content-length",
    "content-type",
    "date",
    "grpc-accept-encoding",
    "grpc-encoding",
    "grpc-message",
    "grpc-message-type",
    "grpc-status",
    "grpc-timeout",
    "host",
    "keep-alive",
    "proxy-connection",
    "retry-after",
    "te",
    "traceparent",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "user-agent",
];

impl StoredCount {
    /// The count sent in `sent_header` and answered in `stored_header`.
    pub fn new(sent_header: impl Into<String>, stored_header: impl Into<String>) -> Self {
        Self {
            sent_header: sent_header.into(),
            stored_header: stored_header.into(),
        }
    }

    /// The header names, lower case.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for a name that isn't one for text, one of
    /// [`PROTOCOL_HEADERS`], or the same name twice, which a server that echoes
    /// headers would confirm.
    pub(crate) fn compile(&self, transport: &str) -> TransportResult<CountHeaders> {
        if self.sent_header.eq_ignore_ascii_case(&self.stored_header) {
            return Err(TransportError::Config(format!(
                "{transport}: stored_count needs two different headers"
            )));
        }
        let name = |key: &str, name: &str| {
            reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .ok()
                // gRPC reads such a value as base64.
                .filter(|parsed| !parsed.as_str().ends_with("-bin"))
                .filter(|parsed| !PROTOCOL_HEADERS.contains(&parsed.as_str()))
                .ok_or_else(|| {
                    TransportError::Config(format!(
                        "{transport}: stored_count.{key} {name:?} is not a header name for text, or \
                         the protocol uses it"
                    ))
                })
        };
        Ok(CountHeaders {
            sent: name("sent_header", &self.sent_header)?,
            stored: name("stored_header", &self.stored_header)?,
        })
    }
}

/// Refuse a `stored_count` whose confirmation the config itself could forge or
/// go round.
///
/// # Errors
///
/// `TransportError::Config` for one of `headers` that it names, which a server
/// that echoes headers would confirm, or for an outbound drop filter, which
/// answers `Ok` for a record that is never sent.
pub(crate) fn check_count<'a>(
    transport: &str,
    count: Option<&StoredCount>,
    mut headers: impl Iterator<Item = &'a str>,
    filters_out: &[FilterRule],
) -> TransportResult<()> {
    let Some(count) = count else {
        return Ok(());
    };
    if let Some(name) = headers.find(|name| {
        name.eq_ignore_ascii_case(&count.sent_header)
            || name.eq_ignore_ascii_case(&count.stored_header)
    }) {
        return Err(TransportError::Config(format!(
            "{transport}: stored_count's {name:?} is a configured header too"
        )));
    }
    let mut filters = filters_out.iter();
    if filters.any(|filter| filter.action == FilterAction::Drop) {
        return Err(TransportError::Config(format!(
            "{transport}: stored_count is set beside an outbound drop filter, which answers Ok \
             for a record it never sends"
        )));
    }
    Ok(())
}

/// [`StoredCount`], checked.
#[derive(Debug, Clone)]
pub(crate) struct CountHeaders {
    pub(crate) sent: reqwest::header::HeaderName,
    pub(crate) stored: reqwest::header::HeaderName,
}

impl CountHeaders {
    /// Whether `answer` says that all `sent` records are stored.
    pub(crate) fn confirms(&self, answer: &reqwest::header::HeaderMap, sent: usize) -> bool {
        let mut counts = answer.get_all(&self.stored).iter();
        let stored = counts
            .next()
            .and_then(|count| count.to_str().ok()?.trim().parse::<usize>().ok());
        stored == Some(sent) && counts.next().is_none()
    }
}
