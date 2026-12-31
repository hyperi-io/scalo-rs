// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/tokens.rs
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

use super::config::ReceiveToken;
use crate::http_server::inbound::{BearerTokens, Rejection, weak_bearer};
use crate::transport::credential_files::{Check, Files};
use crate::transport::error::{TransportError, TransportResult};

/// One configured entry's tokens, and whether this load read them.
type Entry = (Vec<zeroize::Zeroizing<String>>, bool);

/// The accepted tokens, and whose each is.
struct Accepted {
    /// The tokens of each configured entry, for one that can't be read later.
    values: Vec<Vec<zeroize::Zeroizing<String>>>,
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
        let paths = configured.iter().filter_map(|t| t.path.clone());
        let files = Files::new("otlp", paths.map(Into::into).collect(), reload_interval);
        let (accepted, unread) = read(configured, None);
        if let Some(refused) = unread.into_iter().next() {
            return Err(refused);
        }
        Ok(Some(Self {
            accepted: Arc::new(ArcSwap::from_pointee(accepted)),
            configured: Arc::new(configured.to_vec()),
            files: files.built(),
        }))
    }

    /// The id of the token `headers` carry.
    pub(super) async fn check(&self, headers: &HeaderMap) -> Result<Arc<str>, Rejection> {
        let (accepted, configured) = (Arc::clone(&self.accepted), Arc::clone(&self.configured));
        self.files
            .check(Check::Due, Files::LONGEST_WAIT, move || {
                // One bad file holds back no other: its last tokens stay.
                let (next, unread) = read(&configured, Some(&accepted.load()));
                accepted.store(Arc::new(next));
                let unread: Vec<String> = unread.iter().map(ToString::to_string).collect();
                if unread.is_empty() {
                    Ok(())
                } else {
                    Err(unread.join("; "))
                }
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

/// Every token `configured` names, its files read, and why any wasn't. An entry
/// that can't be read, or that has another's token, has the tokens it had in
/// `last`.
fn read(configured: &[ReceiveToken], last: Option<&Accepted>) -> (Accepted, Vec<TransportError>) {
    let mut unread = Vec::new();
    let mut turn_down = |place: usize, what: &str| -> Entry {
        let id = &configured[place].id;
        unread.push(TransportError::Config(format!(
            "OTLP listen: the token for {id:?}: {what}"
        )));
        let kept = last.and_then(|last| last.values.get(place).cloned());
        (kept.unwrap_or_default(), false)
    };
    let mut entries: Vec<Entry> = configured
        .iter()
        .enumerate()
        .map(|(place, token)| match tokens_of(token) {
            Ok(tokens) => (tokens, true),
            Err(what) => turn_down(place, &what),
        })
        .collect();
    // Each pass gives one entry its last tokens back, which no other had.
    while let Some((place, other)) = shared(configured, &entries, last) {
        let what = format!("{:?} has the same token", configured[other].id);
        entries[place] = turn_down(place, &what);
    }
    let values: Vec<_> = entries.into_iter().map(|(tokens, _)| tokens).collect();
    let bearer = BearerTokens::new(values.iter().flatten().map(|value| value.as_str()));
    let ids = configured
        .iter()
        .zip(&values)
        .flat_map(|(token, tokens)| {
            let id: Arc<str> = Arc::from(token.id.as_str());
            std::iter::repeat_n(id, tokens.len())
        })
        .collect();
    let accepted = Accepted {
        values,
        bearer,
        ids,
    };
    (accepted, unread)
}

/// The place of a newly read entry that has the token of one with another id, and
/// that one's. Of two new ones, the one that had the token in `last` keeps it.
fn shared(
    configured: &[ReceiveToken],
    entries: &[Entry],
    last: Option<&Accepted>,
) -> Option<(usize, usize)> {
    let shared_by = |a: usize, b: usize| {
        let mut tokens = entries[a].0.iter();
        tokens
            .find(|token| entries[b].0.contains(token))
            .filter(|_| configured[a].id != configured[b].id)
    };
    let had = |place: usize, token| {
        let values = last.and_then(|last| last.values.get(place));
        values.is_some_and(|values| values.contains(token))
    };
    (0..entries.len())
        .flat_map(|b| (0..b).map(move |a| (a, b)))
        .filter_map(|(a, b)| Some((a, b, shared_by(a, b)?)))
        .find_map(|(a, b, token)| match (entries[a].1, entries[b].1) {
            (true, true) if had(b, token) && !had(a, token) => Some((a, b)),
            (_, true) => Some((b, a)),
            (true, false) => Some((a, b)),
            (false, false) => None,
        })
}

/// The tokens of one configured entry, a line each.
fn tokens_of(token: &ReceiveToken) -> Result<Vec<zeroize::Zeroizing<String>>, String> {
    if token.id.is_empty() {
        return Err("id is empty".to_string());
    }
    let text = match (&token.value, &token.path) {
        (Some(value), None) => zeroize::Zeroizing::new(value.expose().to_string()),
        (None, Some(path)) => std::fs::read_to_string(path)
            .map(zeroize::Zeroizing::new)
            .map_err(|e| format!("{}: {e}", path.display()))?,
        _ => return Err("set one of value and path".to_string()),
    };
    let lines = text.lines().map(str::trim).filter(|line| !line.is_empty());
    let tokens = lines
        .map(|line| match weak_bearer(line) {
            Some(weak) => Err(weak),
            None => Ok(zeroize::Zeroizing::new(line.to_string())),
        })
        .collect::<Result<Vec<_>, String>>()?;
    if tokens.is_empty() {
        return Err("it is empty".to_string());
    }
    Ok(tokens)
}
