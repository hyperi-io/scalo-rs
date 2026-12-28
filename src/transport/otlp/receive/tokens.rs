// Project:   scalo
// File:      src/transport/otlp/receive/tokens.rs
// Purpose:   The bearer tokens an OTLP receiver takes, read again from files
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::sync::Arc;
use std::time::Duration;

use arc_swap::ArcSwap;
use http::HeaderMap;
use http::header::AUTHORIZATION;

use super::super::files::{Check, Files};
use super::config::ReceiveToken;
use crate::http_server::inbound::{BearerTokens, Rejection, weak_credential};
use crate::transport::error::{TransportError, TransportResult};

/// The accepted tokens, and whose each is.
struct Accepted {
    bearer: BearerTokens,
    /// By the token's place in `bearer`.
    ids: Vec<Arc<str>>,
}

/// The configured tokens as they are now.
pub(super) struct Tokens {
    accepted: Arc<ArcSwap<Accepted>>,
    configured: Arc<Vec<ReceiveToken>>,
    files: Files,
}

impl Tokens {
    /// `configured` read in, or `None` when no token is asked for.
    pub(super) fn new(
        configured: &[ReceiveToken],
        reload_interval: Duration,
    ) -> TransportResult<Option<Self>> {
        if configured.is_empty() {
            return Ok(None);
        }
        let paths = configured.iter().filter_map(|t| t.path.clone()).collect();
        let files = Files::new(paths, reload_interval);
        let accepted = read(configured)?;
        Ok(Some(Self {
            accepted: Arc::new(ArcSwap::from_pointee(accepted)),
            configured: Arc::new(configured.to_vec()),
            files,
        }))
    }

    /// The id of the token `headers` carry.
    pub(super) async fn check(&self, headers: &HeaderMap) -> Result<Arc<str>, Rejection> {
        let (accepted, configured) = (Arc::clone(&self.accepted), Arc::clone(&self.configured));
        self.files
            .check(Check::Due, move || {
                accepted.store(Arc::new(read(&configured).map_err(|e| e.to_string())?));
                Ok(())
            })
            .await;
        let presented = headers
            .get(AUTHORIZATION)
            .map(|value| value.to_str().map_err(|_| Rejection::Malformed))
            .transpose()?;
        let accepted = self.accepted.load();
        let place = accepted.bearer.matching(presented)?;
        accepted
            .ids
            .get(place)
            .cloned()
            .ok_or(Rejection::InvalidToken)
    }
}

/// Every token `configured` names, its files read.
fn read(configured: &[ReceiveToken]) -> TransportResult<Accepted> {
    let refused = |id: &str, what: String| {
        TransportError::Config(format!("OTLP listen: the token for {id:?}: {what}"))
    };
    let mut values = Vec::new();
    let mut ids = Vec::new();
    for token in configured {
        if token.id.is_empty() {
            return Err(refused(&token.id, "id is empty".to_string()));
        }
        let text = match (&token.value, &token.path) {
            (Some(value), None) => zeroize::Zeroizing::new(value.expose().to_string()),
            (None, Some(path)) => std::fs::read_to_string(path)
                .map(zeroize::Zeroizing::new)
                .map_err(|e| refused(&token.id, format!("{}: {e}", path.display())))?,
            _ => {
                return Err(refused(&token.id, "set one of value and path".to_string()));
            }
        };
        let id: Arc<str> = Arc::from(token.id.as_str());
        let before = values.len();
        for line in text.lines().map(str::trim).filter(|line| !line.is_empty()) {
            if let Some(weak) = weak_credential(line) {
                return Err(refused(&token.id, weak));
            }
            values.push(zeroize::Zeroizing::new(line.to_string()));
            ids.push(Arc::clone(&id));
        }
        if values.len() == before {
            return Err(refused(&token.id, "it is empty".to_string()));
        }
    }
    let bearer = BearerTokens::new(values.iter().map(|value| value.as_str()));
    Ok(Accepted { bearer, ids })
}
