// Project:   scalo
// File:      src/transport/routed.rs
// Purpose:   Per-key routing transport for data originators (receiver, fetcher)
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Per-key routing transport for data originators -- the NAMED SINK SET.
//!
//! Routes `send(key, payload)` to different transport backends based on the
//! key. Used by data-originator services (receiver, fetcher) where data-based
//! routing determines the destination (topic, endpoint, stream), and by any
//! stage whose sink list is config-driven (a transform sending on to the
//! loader, a matched record fanning out to loader AND archiver).
//!
//! # Config
//!
//! ```yaml
//! transport:
//!   output:
//!     type: routed
//!     default: kafka
//!     routes:
//!       events.land:
//!         type: grpc
//!         grpc:
//!           endpoint: "http://loader-land:6000"
//!       events.load:
//!         type: kafka
//!       audit.land:
//!         type: grpc
//!         grpc:
//!           endpoint: "http://archiver:6000"
//!     kafka:
//!       brokers: ["kafka:9092"]
//! ```
//!
//! # Usage
//!
//! ```rust,ignore
//! let sender = RoutedSender::from_config("transport.output").await?;
//! // Routes to different backends based on key
//! sender.send("events.land", payload).await;  // -> gRPC to loader-land
//! sender.send("events.load", payload).await;  // -> Kafka topic
//! sender.send("audit.land", payload).await;   // -> gRPC to archiver
//! sender.send("unknown", payload).await;      // -> default (Kafka)
//! ```
//!
//! # Named destinations, and the wire key
//!
//! [`send`](TransportSender::send) uses ONE string for both the route lookup
//! and the backend's wire destination, which fits a routing table keyed by
//! topic. When the destination NAME is not the wire key -- a destination
//! called `loader` whose Kafka topic is `<source>_land`, computed per record
//! --  use [`send_to`](RoutedSender::send_to), which takes the two separately,
//! or [`send_fanout`](RoutedSender::send_fanout) to reach a LIST of named
//! destinations with one payload.
//!
//! ```rust,ignore
//! sender.send_to("loader", "orders_land", payload).await;
//! sender.send_fanout(&["loader", "archiver"], "orders_land", payload).await;
//! ```
//!
//! # Blocks
//!
//! [`send_batch`](TransportSender::send_batch) groups a block by the route each
//! record's key resolves to and sends each group in ONE call, so a routed block
//! keeps the backend's native batch instead of degrading to one send per
//! record. [`send_batch_fanout`](RoutedSender::send_batch_fanout) is the batch
//! form of `send_fanout`.
//!
//! # Screening and confirmation
//!
//! [`dead_letter_reason`](TransportSender::dead_letter_reason) answers for the
//! route a record's key selects, so a pipeline given a routed sender screens
//! each record against its own route's ceiling and filters.
//! [`confirms_delivery`](TransportSender::confirms_delivery) is the weakest
//! across every route and the default.
//!
//! # Backpressure
//!
//! A routed send NEVER retries and NEVER routes to a DLQ: it returns the
//! chosen backend's [`SendResult`] unchanged, so the caller applies its own
//! policy (the fetcher holds the batch and stalls its scheduler -- the receiver
//! back-pressures its ingest). Bounded retry with backoff is the `sink-stack`
//! feature's job and composes on top -- `RoutedSender` implements
//! [`TransportSender`], so a stack wraps it.
#![cfg_attr(
    feature = "sink-stack",
    doc = "See [`SinkStack`](crate::sink_stack::SinkStack)."
)]
//!
//! # Metrics
//!
//! A routed record is counted once, by the transport that sends it and only
//! once it has landed. The routed layer adds no `transport_sent_*` series.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::ack::{DeadLetterReason, SinkConfirmation};
use super::delivery::DeliveryGuarantee;
use super::error::{TransportError, TransportResult};
use super::factory::AnySender;
use super::traits::{TransportBase, TransportSender};
use super::types::{BlockOutcome, SendResult, TransportConfig};
use super::work_batch::Record;

/// A routing transport that dispatches `send()` to different backends
/// based on the key parameter.
///
/// Used by data-originator services (receiver, fetcher) where
/// data-based routing determines the destination.
pub struct RoutedSender {
    /// Per-key route overrides.
    routes: HashMap<String, Route>,
    /// Default sender for keys not in the routes map.
    default: Option<Route>,
    closed: std::sync::atomic::AtomicBool,
    /// Set once a reload has handed the routes on, and locked while one runs.
    /// Two successors could each close a route the other still uses.
    succeeded: tokio::sync::Mutex<bool>,
}

/// One destination: its sender, which a [`reload`](RoutedSender::reload) shares
/// with the sender it returns, and the config that built it.
#[derive(Clone)]
struct Route {
    sender: Arc<AnySender>,
    /// `None` for a sender the app built, which matches no config.
    config: Option<Arc<TransportConfig>>,
}

impl Route {
    fn built(sender: AnySender) -> Self {
        Self {
            sender: Arc::new(sender),
            config: None,
        }
    }

    async fn from_config(config: TransportConfig) -> TransportResult<Self> {
        let sender = AnySender::from_transport_config(&config).await?;
        Ok(Self {
            sender: Arc::new(sender),
            config: Some(Arc::new(config)),
        })
    }
}

/// The routes a [`reload`](RoutedSender::reload) took out of use.
#[must_use = "a retired route is closed only by `close`"]
pub struct RetiredRoutes(Vec<(String, Arc<AnySender>)>);

impl RetiredRoutes {
    /// The names of the routes, `default` for the default sender.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|(name, _)| name.as_str())
    }

    /// Wait for the sends still using each route, then close it.
    ///
    /// The [`RoutedSender`] the reload was called on uses them until it is
    /// dropped. A route still in use at `deadline` is closed anyway, so its
    /// sends in flight can fail.
    ///
    /// # Errors
    ///
    /// The first error a route's close returned, once every route is closed.
    pub async fn close(self, deadline: tokio::time::Instant) -> TransportResult<()> {
        let mut outcome = Ok(());
        for (name, sender) in self.0 {
            while Arc::strong_count(&sender) > 1 {
                if tokio::time::Instant::now() >= deadline {
                    tracing::warn!(route = %name, "retired route closed while still in use");
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let closed = sender.close().await;
            outcome = outcome.and(closed);
        }
        outcome
    }
}

impl RoutedSender {
    /// Create a new routed sender with explicit routes and optional default.
    #[must_use]
    pub fn new(routes: HashMap<String, AnySender>, default: Option<AnySender>) -> Self {
        let routes = routes
            .into_iter()
            .map(|(name, sender)| (name, Route::built(sender)))
            .collect();
        Self::over(routes, default.map(Route::built))
    }

    fn over(routes: HashMap<String, Route>, default: Option<Route>) -> Self {
        Self {
            routes,
            default,
            closed: std::sync::atomic::AtomicBool::new(false),
            succeeded: tokio::sync::Mutex::new(false),
        }
    }

    /// Every sender, the default last.
    fn senders(&self) -> impl Iterator<Item = &AnySender> {
        self.routes
            .values()
            .chain(self.default.as_ref())
            .map(|route| &*route.sender)
    }

    /// Create from a map of key -> `TransportConfig` plus a default config.
    ///
    /// Each route gets its own `AnySender` created from the corresponding config.
    pub async fn from_route_configs(
        routes: HashMap<String, TransportConfig>,
        default_config: Option<TransportConfig>,
    ) -> TransportResult<Self> {
        let empty = Self::over(HashMap::new(), None);
        let (sender, _) = empty.reload(routes, default_config).await?;
        Ok(sender)
    }

    /// The sender for a changed set of routes, and the routes it no longer
    /// uses.
    ///
    /// A route whose config is unchanged keeps its sender and what it has in
    /// flight. New and changed ones are built first, so on an error this sender
    /// goes on as it was. Put the new sender where this one is, drop this one
    /// and [`close`](RetiredRoutes::close) the retired routes. Don't close this
    /// one, because the new one shares its senders.
    ///
    /// A sender handed to [`new`](Self::new) matches no config, so it's always
    /// retired. A changed route that listens or spools can't be built at the
    /// address or path the old one holds, so change that too.
    ///
    /// # Errors
    ///
    /// [`TransportError::Closed`] when this sender is closed,
    /// [`TransportError::Config`] when a reload of it has already succeeded, or
    /// the first error from building a route.
    pub async fn reload(
        &self,
        routes: HashMap<String, TransportConfig>,
        default_config: Option<TransportConfig>,
    ) -> TransportResult<(Self, RetiredRoutes)> {
        // A config is several KiB, so the build is boxed off the caller's future.
        Box::pin(self.succeed(routes, default_config)).await
    }

    async fn succeed(
        &self,
        routes: HashMap<String, TransportConfig>,
        default_config: Option<TransportConfig>,
    ) -> TransportResult<(Self, RetiredRoutes)> {
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(TransportError::Closed);
        }
        let mut succeeded = self.succeeded.lock().await;
        if *succeeded {
            return Err(TransportError::Config(
                "this routed sender was already reloaded: reload the one that replaced it".into(),
            ));
        }
        let mut next = HashMap::with_capacity(routes.len());
        let mut default = None;
        let mut built: Vec<Arc<AnySender>> = Vec::new();
        let wanted: Vec<(Option<String>, TransportConfig)> = routes
            .into_iter()
            .map(|(name, config)| (Some(name), config))
            .chain(default_config.map(|config| (None, config)))
            .collect();
        for (name, config) in wanted {
            let current = match &name {
                Some(name) => self.routes.get(name),
                None => self.default.as_ref(),
            };
            let route = match current {
                Some(route) if route.config.as_deref() == Some(&config) => route.clone(),
                _ => match Box::pin(Route::from_config(config)).await {
                    Ok(route) => {
                        built.push(Arc::clone(&route.sender));
                        route
                    }
                    Err(e) => {
                        for sender in built {
                            let _ = sender.close().await;
                        }
                        return Err(e);
                    }
                },
            };
            match name {
                Some(name) => drop(next.insert(name, route)),
                None => default = Some(route),
            }
        }
        let next = Self::over(next, default);
        let retired = self
            .routes
            .iter()
            .map(|(name, route)| (name.as_str(), route))
            .chain(self.default.iter().map(|route| ("default", route)))
            .filter(|(_, old)| {
                let mut kept = next.routes.values().chain(next.default.as_ref());
                !kept.any(|new| Arc::ptr_eq(&new.sender, &old.sender))
            })
            .map(|(name, old)| (name.to_owned(), Arc::clone(&old.sender)))
            .collect();
        *succeeded = true;
        Ok((next, RetiredRoutes(retired)))
    }

    /// Get the list of configured route keys.
    #[must_use]
    pub fn route_keys(&self) -> Vec<&str> {
        self.routes.keys().map(String::as_str).collect()
    }

    /// Check if a specific route key is configured.
    #[must_use]
    pub fn has_route(&self, key: &str) -> bool {
        self.routes.contains_key(key)
    }

    /// Check if a default fallback sender is configured.
    #[must_use]
    pub fn has_default(&self) -> bool {
        self.default.is_some()
    }

    /// Per-destination health: the configured route name and whether its
    /// sender is currently healthy. The default sender, when configured,
    /// appears as `"default"`.
    #[must_use]
    pub fn destination_health(&self) -> Vec<(&str, bool)> {
        let mut out: Vec<(&str, bool)> = self
            .routes
            .iter()
            .map(|(name, route)| (name.as_str(), route.sender.is_healthy()))
            .collect();
        if let Some(ref default) = self.default {
            out.push(("default", default.sender.is_healthy()));
        }
        out
    }

    /// Whether the sender resolving `destination` is healthy. An unknown
    /// destination reports the default sender's health, or `false` when there
    /// is no default -- the same resolution [`send_to`](Self::send_to) uses.
    #[must_use]
    pub fn is_destination_healthy(&self, destination: &str) -> bool {
        self.resolve(destination).is_some_and(AnySender::is_healthy)
    }

    /// Whether AT LEAST ONE configured sender is healthy. Readiness gates that
    /// must not stall a whole originator on one sick destination use this;
    /// [`is_healthy`](TransportBase::is_healthy) is the all-of form.
    #[must_use]
    pub fn any_healthy(&self) -> bool {
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return false;
        }
        self.senders().any(AnySender::is_healthy)
    }

    /// Send to ONE named destination, with the wire key supplied separately.
    ///
    /// `destination` selects the route (falling back to the default);
    /// `key` is what the chosen backend receives as its destination -- the
    /// Kafka topic or the gRPC metadata routing key. Use this
    /// wherever the destination NAME and the wire key differ. The bare
    /// [`send`](TransportSender::send) is this call with the two equal.
    pub async fn send_to(&self, destination: &str, key: &str, payload: bytes::Bytes) -> SendResult {
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return SendResult::Fatal(TransportError::Closed);
        }

        let Some(sender) = self.resolve(destination) else {
            return unroutable(destination);
        };
        sender.send(key, payload).await
    }

    /// Fan one payload out to EVERY named destination in `destinations`.
    ///
    /// Acknowledged only when every destination has accepted: the first
    /// `Backpressured`/`Fatal` short-circuits and is returned, so the caller
    /// retries the whole fan-out. That re-delivers to the destinations that
    /// already accepted -- at-least-once, duplicates never loss, the same
    /// contract as [`TransportSender::send_batch`]'s per-record fallback. An
    /// empty destination list is `Ok` (nothing to deliver). A destination that
    /// answers `Reject` or `FilteredDlq` does not stop the others, and where
    /// none after it is busy or fatal the result is the first `Reject`, or
    /// `FilteredDlq`.
    pub async fn send_fanout(
        &self,
        destinations: &[&str],
        key: &str,
        payload: bytes::Bytes,
    ) -> SendResult {
        let mut handled = BlockOutcome::default();
        let mut refused = None;
        for destination in destinations {
            // Bytes clone is a refcount bump, not a payload copy.
            match handled.add(self.send_to(destination, key, payload.clone()).await) {
                None => {}
                Some(reject @ SendResult::Reject(_)) => refused = refused.or(Some(reject)),
                Some(failed) => return failed,
            }
        }
        refused.unwrap_or_else(|| handled.finish())
    }

    /// [`send_fanout`](Self::send_fanout) that a retry resumes instead of
    /// repeating.
    ///
    /// Each destination not in `taken` gets `payload` under the wire key
    /// `key_for(destination)`, and one that answers `Ok` is added to `taken`.
    /// Called again with the same `taken`, it sends only to the rest, so a
    /// destination that accepted gets no duplicate.
    ///
    /// A pass reaches every destination not taken unless one answers `Fatal`.
    /// The result is the first that applies: `Fatal` (the rest stay unsent),
    /// then `RetryAfter` with the longest wait, or `Backpressured`, then ONE
    /// `Reject` naming every destination that refused, then `FilteredDlq`,
    /// then `Ok`. A destination that refuses or answers `FilteredDlq` stays out
    /// of `taken` and answers the same on a retry.
    pub async fn send_fanout_resumable(
        &self,
        destinations: &[&str],
        key_for: impl Fn(&str) -> String,
        payload: bytes::Bytes,
        taken: &mut HashSet<String>,
    ) -> SendResult {
        let mut handled = BlockOutcome::default();
        let mut busy = false;
        let mut wait: Option<std::time::Duration> = None;
        let mut refused: Vec<&str> = Vec::new();
        for destination in destinations {
            if taken.contains(*destination) {
                continue;
            }
            let result = self
                .send_to(destination, &key_for(destination), payload.clone())
                .await;
            if result.is_ok() {
                taken.insert((*destination).to_string());
            }
            match handled.add(result) {
                None => {}
                Some(SendResult::Backpressured) => busy = true,
                Some(SendResult::RetryAfter(asked)) => wait = wait.max(Some(asked)),
                Some(SendResult::Reject(_)) => refused.push(*destination),
                Some(fatal) => return fatal,
            }
        }
        if busy || wait.is_some() {
            return wait.map_or(SendResult::Backpressured, SendResult::RetryAfter);
        }
        if !refused.is_empty() {
            return SendResult::Reject(TransportError::Send(format!(
                "refused by {}",
                refused.join(", ")
            )));
        }
        handled.finish()
    }

    /// Fan a whole BLOCK out to every named destination in `destinations`.
    ///
    /// The batch form of [`send_fanout`](Self::send_fanout): each destination
    /// receives the WHOLE block in ONE
    /// [`send_batch`](TransportSender::send_batch) call, with each record's own
    /// `key` as the wire destination. Acknowledged only when every destination
    /// has accepted. The first `Backpressured`/`Fatal` short-circuits and is
    /// returned, so the caller retries the whole fan-out (at-least-once --
    /// duplicates, never loss). An empty destination list or an empty block is
    /// `Ok`. A destination that answers `FilteredDlq` does not stop the others,
    /// and the result is then `FilteredDlq`.
    ///
    /// A `Reject` stops a block of several records, as the caller then sends
    /// its records again by themselves. For a block of one it does not stop the
    /// others, and where none after it is busy or fatal the result is the first
    /// `Reject`.
    pub async fn send_batch_fanout(&self, destinations: &[&str], records: &[Record]) -> SendResult {
        if destinations.is_empty() || records.is_empty() {
            return SendResult::Ok;
        }
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return SendResult::Fatal(TransportError::Closed);
        }

        let mut handled = BlockOutcome::default();
        let mut refused = None;
        for destination in destinations {
            let Some(sender) = self.resolve(destination) else {
                return unroutable(destination);
            };
            match handled.add(sender.send_batch(records).await) {
                None => {}
                Some(reject @ SendResult::Reject(_)) if records.len() == 1 => {
                    refused = refused.or(Some(reject));
                }
                Some(failed) => return failed,
            }
        }
        refused.unwrap_or_else(|| handled.finish())
    }

    /// The sender a key routes to: its route, else the default.
    fn resolve(&self, key: &str) -> Option<&AnySender> {
        self.routes
            .get(key)
            .or(self.default.as_ref())
            .map(|route| &*route.sender)
    }
}

impl TransportBase for RoutedSender {
    async fn close(&self) -> TransportResult<()> {
        self.closed
            .store(true, std::sync::atomic::Ordering::Relaxed);
        // Close all route senders
        for sender in self.senders() {
            sender.close().await?;
        }
        Ok(())
    }

    fn is_healthy(&self) -> bool {
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return false;
        }
        // Healthy if all configured senders are healthy
        self.senders().all(AnySender::is_healthy)
    }

    fn name(&self) -> &'static str {
        "routed"
    }

    /// The weakest guarantee across every route and the default, since a
    /// block can reach any of them. `Acknowledged` with no sender at all.
    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        self.senders()
            .map(AnySender::delivery_guarantee)
            .min()
            .unwrap_or(DeliveryGuarantee::Acknowledged)
    }
}

/// The `Fatal` a destination with no route and no default produces.
fn unroutable(destination: &str) -> SendResult {
    SendResult::Fatal(TransportError::Config(format!(
        "no route configured for destination '{destination}' and no default sender"
    )))
}

/// Where a block's records go.
enum Plan<'a, S> {
    /// The block holds no record.
    Empty,
    /// A record's key resolves to no sender: the answer for the whole block.
    Unroutable(SendResult),
    /// Every record goes to this one sender.
    One(&'a S),
    /// The records go to several senders: each with the positions of its
    /// records in the block, in first-appearance order of the senders.
    Mixed(Vec<(&'a S, Vec<usize>)>),
}

/// Resolve every record BEFORE anything reaches a sender: an unroutable record
/// fails the whole block with nothing sent, so a retry cannot re-deliver a
/// prefix that the deterministic routing will reject again.
///
/// `resolve` maps a record's wire key to its sender -- the same resolution
/// [`RoutedSender::send`] uses, passed in so the grouping is testable against
/// any sender.
fn plan<'a, S, F>(records: &[Record], resolve: F) -> Plan<'a, S>
where
    F: Fn(&str) -> Option<&'a S>,
{
    // Grouping is by SENDER identity: an unknown key and a route literally
    // named `default` are different sinks.
    let mut one_sender: Option<&'a S> = None;
    let mut mixed = false;
    for record in records {
        let destination = record.key.as_deref().unwrap_or("");
        let Some(resolved) = resolve(destination) else {
            return Plan::Unroutable(unroutable(destination));
        };
        match one_sender {
            None => one_sender = Some(resolved),
            Some(sender) => mixed |= !std::ptr::eq(sender, resolved),
        }
    }

    let Some(first_sender) = one_sender else {
        return Plan::Empty;
    };
    if !mixed {
        return Plan::One(first_sender);
    }

    let mut groups: Vec<(&'a S, Vec<usize>)> = Vec::new();
    for (position, record) in records.iter().enumerate() {
        let destination = record.key.as_deref().unwrap_or("");
        let Some(sender) = resolve(destination) else {
            return Plan::Unroutable(unroutable(destination));
        };
        if let Some((_, positions)) = groups.iter_mut().find(|(s, _)| std::ptr::eq(*s, sender)) {
            positions.push(position);
        } else {
            groups.push((sender, vec![position]));
        }
    }
    Plan::Mixed(groups)
}

/// The records at `positions`. `Record::clone` bumps the payload refcount
/// rather than copying it.
fn pick(records: &[Record], positions: &[usize]) -> Vec<Record> {
    positions.iter().map(|&at| records[at].clone()).collect()
}

/// Send a block by destination GROUP: one `send_batch` per resolved route,
/// never one send per record.
///
/// Groups are sent in first-appearance order and the first
/// `Backpressured`/`Fatal` short-circuits, leaving the later groups unsent for
/// the caller's retry -- the trait's own short-circuit contract, at group
/// granularity instead of record granularity. A block that resolves to ONE route
/// is handed to that sender as the caller's own slice, with no per-group copy.
async fn send_grouped<'a, S, F>(records: &[Record], resolve: F) -> SendResult
where
    S: TransportSender + 'a,
    F: Fn(&str) -> Option<&'a S>,
{
    match plan(records, resolve) {
        Plan::Empty => SendResult::Ok,
        Plan::Unroutable(refused) => refused,
        Plan::One(sender) => sender.send_batch(records).await,
        Plan::Mixed(groups) => {
            let mut handled = BlockOutcome::default();
            for (sender, positions) in groups {
                let group = pick(records, &positions);
                if let Some(failed) = handled.add(sender.send_batch(&group).await) {
                    return failed;
                }
            }
            handled.finish()
        }
    }
}

/// [`send_grouped`] answering each record: the results come back in the
/// caller's record order, whichever group a record went to.
///
/// A group whose answers hold a stopping one (see
/// [`SendResult::stops_block`]) leaves the later groups unsent, and each of their
/// records takes that answer. An unroutable record sends nothing, and every
/// record takes its `Fatal`.
async fn send_each_grouped<'a, S, F>(records: &[Record], resolve: F) -> Vec<SendResult>
where
    S: TransportSender + 'a,
    F: Fn(&str) -> Option<&'a S>,
{
    match plan(records, resolve) {
        Plan::Empty => Vec::new(),
        Plan::Unroutable(refused) => records.iter().map(|_| refused.clone()).collect(),
        Plan::One(sender) => sender.send_batch_each(records).await,
        Plan::Mixed(groups) => {
            let mut answers: Vec<Option<SendResult>> = Vec::new();
            answers.resize_with(records.len(), || None);
            let mut stopped: Option<SendResult> = None;
            for (sender, positions) in groups {
                let group_answers = match &stopped {
                    Some(stop) => positions.iter().map(|_| stop.clone()).collect(),
                    None => sender.send_batch_each(&pick(records, &positions)).await,
                };
                if stopped.is_none() {
                    stopped = group_answers
                        .iter()
                        .find(|answer| answer.stops_block())
                        .cloned();
                }
                for (position, answer) in positions.into_iter().zip(group_answers) {
                    answers[position] = Some(answer);
                }
            }
            answers
                .into_iter()
                .map(|answer| answer.unwrap_or_else(unanswered))
                .collect()
        }
    }
}

/// The `Fatal` for a record its sender gave no answer: a sender must answer
/// every record it is handed.
fn unanswered() -> SendResult {
    SendResult::Fatal(TransportError::Internal(
        "a sender answered fewer records than it was sent".into(),
    ))
}

impl TransportSender for RoutedSender {
    async fn send(&self, destination: &str, payload: bytes::Bytes) -> SendResult {
        self.send_to(destination, destination, payload).await
    }

    /// Hand the whole record, its headers included, to the sender its key
    /// routes to.
    async fn send_record(&self, record: &Record) -> SendResult {
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return SendResult::Fatal(TransportError::Closed);
        }
        let destination = record.key.as_deref().unwrap_or("");
        let Some(sender) = self.resolve(destination) else {
            return unroutable(destination);
        };
        sender.send_record(record).await
    }

    /// Send a block by destination GROUP -- one underlying `send_batch` per
    /// resolved route.
    ///
    /// Without this override the trait's default would degrade a routed block
    /// to one `send` per record, throwing away every backend's native batch RPC
    /// (gRPC's single `RouteBatch`) and its all-or-nothing acceptance. Records
    /// are grouped by the route their `key` resolves to -- the same resolution
    /// [`send`](TransportSender::send) uses -- and each group is handed to its
    /// sender in ONE call, keeping input order within the group.
    ///
    /// The result is `Ok` once every group is accepted, `FilteredDlq` once
    /// every group is handled and one answered `FilteredDlq`, otherwise the
    /// first `Backpressured`/`Fatal` in first-appearance order of the groups, which is the failure belonging to the earliest record that could
    /// have produced one. Groups after it are NOT sent, so the caller retries
    /// the whole block (at-least-once -- duplicates, never loss). An empty block
    /// is `Ok`. A block holding an unroutable record is `Fatal` with nothing
    /// sent at all.
    async fn send_batch(&self, records: &[Record]) -> SendResult {
        if records.is_empty() {
            return SendResult::Ok;
        }
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return SendResult::Fatal(TransportError::Closed);
        }
        send_grouped(records, |destination| self.resolve(destination)).await
    }

    /// [`send_batch`](TransportSender::send_batch) answering each record: the
    /// block is grouped by route as there, each group goes to its sender's own
    /// `send_batch_each`, and the answers come back in the caller's record order.
    ///
    /// The first group to answer `Backpressured`, `RetryAfter` or `Fatal` leaves
    /// the later groups unsent, and their records take that answer. A closed
    /// sender answers every record `Fatal`, and so does a block holding an
    /// unroutable record, with nothing sent.
    async fn send_batch_each(&self, records: &[Record]) -> Vec<SendResult> {
        if self.closed.load(std::sync::atomic::Ordering::Relaxed) {
            return records
                .iter()
                .map(|_| SendResult::Fatal(TransportError::Closed))
                .collect();
        }
        send_each_grouped(records, |destination| self.resolve(destination)).await
    }

    /// The weakest confirmation across every route and the default, since a
    /// block can reach any of them.
    fn confirms_delivery(&self) -> SinkConfirmation {
        self.senders()
            .map(AnySender::confirms_delivery)
            .reduce(SinkConfirmation::weakest)
            .unwrap_or_default()
    }

    /// Whether any route's sender, or the default, has one.
    fn has_dead_letter_filter(&self) -> bool {
        self.routes
            .values()
            .chain(self.default.as_ref())
            .any(AnySender::has_dead_letter_filter)
    }

    /// The answer of the sender this record's key routes to, as `send_batch`
    /// resolves it. An unroutable record has none: it fails the block instead.
    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        self.resolve(record.key.as_deref().unwrap_or(""))?
            .dead_letter_reason(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "transport-memory")]
    use crate::transport::memory::{MemoryConfig, MemoryTransport};

    #[cfg(feature = "transport-memory")]
    fn make_memory_sender() -> AnySender {
        AnySender::Memory(
            MemoryTransport::new(&MemoryConfig::default())
                .expect("memory transport with valid config must construct"),
        )
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn routes_to_correct_sender() {
        let mut route_map = HashMap::new();
        route_map.insert("events.land".into(), make_memory_sender());
        route_map.insert("events.load".into(), make_memory_sender());

        let sender = RoutedSender::new(route_map, Some(make_memory_sender()));

        let result_land = sender
            .send("events.land", bytes::Bytes::from_static(b"land-payload"))
            .await;
        assert!(result_land.is_ok());

        let result_load = sender
            .send("events.load", bytes::Bytes::from_static(b"load-payload"))
            .await;
        assert!(result_load.is_ok());

        // Unknown key falls through to default
        let result_default = sender
            .send("unknown.key", bytes::Bytes::from_static(b"default-payload"))
            .await;
        assert!(result_default.is_ok());

        assert!(sender.is_healthy());
        assert_eq!(sender.name(), "routed");
    }

    #[tokio::test]
    #[cfg(all(feature = "transport-memory", feature = "transport-grpc"))]
    async fn a_routed_sender_confirms_only_what_every_route_confirms() {
        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        // A lazily dialled client: nothing is sent, so no server is needed.
        let grpc = || async {
            AnySender::Grpc(
                GrpcTransport::new(&GrpcConfig::client("http://127.0.0.1:1"))
                    .await
                    .expect("grpc client"),
            )
        };

        let all_remote = RoutedSender::new(
            HashMap::from([("a".into(), grpc().await)]),
            Some(grpc().await),
        );
        assert_eq!(all_remote.confirms_delivery(), SinkConfirmation::Remote);

        let one_unconfirmed = RoutedSender::new(
            HashMap::from([("a".into(), grpc().await)]),
            Some(make_memory_sender()),
        );
        assert_eq!(
            one_unconfirmed.confirms_delivery(),
            SinkConfirmation::None,
            "a block can reach the memory default, which confirms nothing"
        );

        assert_eq!(
            RoutedSender::new(HashMap::new(), None).confirms_delivery(),
            SinkConfirmation::None
        );
    }

    #[tokio::test]
    async fn no_route_no_default_returns_fatal() {
        let sender = RoutedSender::new(HashMap::new(), None);

        let result = sender
            .send("unknown", bytes::Bytes::from_static(b"payload"))
            .await;
        assert!(result.is_fatal());
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn close_propagates_to_all_senders() {
        let mut route_map = HashMap::new();
        route_map.insert("a".into(), make_memory_sender());
        let sender = RoutedSender::new(route_map, Some(make_memory_sender()));

        assert!(sender.is_healthy());
        sender.close().await.unwrap();
        assert!(!sender.is_healthy());
    }

    #[test]
    fn route_keys_and_has_route() {
        let sender = RoutedSender::new(HashMap::new(), None);
        assert_eq!(sender.route_keys(), [] as [&str; 0]);
        assert!(!sender.has_route("anything"));
        assert!(!sender.has_default());
    }

    #[tokio::test]
    async fn send_after_close_returns_fatal() {
        let sender = RoutedSender::new(HashMap::new(), None);
        sender.close().await.unwrap();

        let result = sender
            .send("key", bytes::Bytes::from_static(b"payload"))
            .await;
        assert!(result.is_fatal());
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn send_to_routes_by_name_and_carries_the_wire_key() {
        let mut route_map = HashMap::new();
        route_map.insert("loader".into(), make_memory_sender());
        let sender = RoutedSender::new(route_map, None);

        // Name and wire key differ: the name resolves the route, the key
        // reaches the backend.
        let result = sender
            .send_to("loader", "orders_land", bytes::Bytes::from_static(b"p"))
            .await;
        assert!(result.is_ok());

        // An unknown name with no default is still fatal.
        let result = sender
            .send_to("nowhere", "orders_land", bytes::Bytes::from_static(b"p"))
            .await;
        assert!(result.is_fatal());
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn fanout_delivers_to_every_destination() {
        let mut route_map = HashMap::new();
        route_map.insert("loader".into(), make_memory_sender());
        route_map.insert("archiver".into(), make_memory_sender());
        let sender = RoutedSender::new(route_map, None);

        let result = sender
            .send_fanout(
                &["loader", "archiver"],
                "orders_land",
                bytes::Bytes::from_static(b"p"),
            )
            .await;
        assert!(result.is_ok());

        // Empty list is a no-op, not an error.
        assert!(
            sender
                .send_fanout(&[], "orders_land", bytes::Bytes::from_static(b"p"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn fanout_short_circuits_on_an_unroutable_destination() {
        let mut route_map = HashMap::new();
        route_map.insert("loader".into(), make_memory_sender());
        let sender = RoutedSender::new(route_map, None);

        let result = sender
            .send_fanout(
                &["loader", "missing"],
                "orders_land",
                bytes::Bytes::from_static(b"p"),
            )
            .await;
        assert!(
            result.is_fatal(),
            "a fan-out is acknowledged only when EVERY destination accepts"
        );
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn destination_health_reports_each_route_and_the_default() {
        let mut route_map = HashMap::new();
        route_map.insert("loader".into(), make_memory_sender());
        let sender = RoutedSender::new(route_map, Some(make_memory_sender()));

        let mut health = sender.destination_health();
        health.sort_unstable();
        assert_eq!(health, vec![("default", true), ("loader", true)]);
        assert!(sender.is_destination_healthy("loader"));
        // Unknown name resolves through the default.
        assert!(sender.is_destination_healthy("anything-else"));
        assert!(sender.any_healthy());

        sender.close().await.unwrap();
        assert!(!sender.any_healthy(), "closed set is healthy nowhere");
    }

    #[test]
    fn any_healthy_is_false_with_no_senders() {
        let sender = RoutedSender::new(HashMap::new(), None);
        assert!(!sender.any_healthy());
        assert!(!sender.is_destination_healthy("loader"));
    }

    // ---- send_batch: grouping, order, and short-circuit -------------------

    use super::super::types::PayloadFormat;
    use super::super::work_batch::RecordMeta;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A sender that records what reached it: one entry per `send_batch` or
    /// `send_batch_each` call holding that call's payloads in order, plus a
    /// count of per-record `send` calls (which must stay 0 when the batch path
    /// is taken). `send_batch_each` answers a `bad` payload `Reject` and every
    /// record `Backpressured` on a backpressured sender.
    #[derive(Default)]
    struct CountingSender {
        batches: Mutex<Vec<Vec<Vec<u8>>>>,
        sends: AtomicUsize,
        backpressure: bool,
        dead_letter: bool,
    }

    impl CountingSender {
        fn backpressured() -> Self {
            Self {
                backpressure: true,
                ..Self::default()
            }
        }

        fn dead_lettering() -> Self {
            Self {
                dead_letter: true,
                ..Self::default()
            }
        }

        /// The payloads of each `send_batch` call, as UTF-8, in call order.
        fn calls(&self) -> Vec<Vec<String>> {
            self.batches
                .lock()
                .expect("test mutex is never poisoned")
                .iter()
                .map(|batch| {
                    batch
                        .iter()
                        .map(|p| String::from_utf8_lossy(p).into_owned())
                        .collect()
                })
                .collect()
        }
    }

    impl TransportBase for CountingSender {
        async fn close(&self) -> TransportResult<()> {
            Ok(())
        }
        fn is_healthy(&self) -> bool {
            true
        }
        fn name(&self) -> &'static str {
            "counting"
        }

        fn delivery_guarantee(&self) -> crate::transport::DeliveryGuarantee {
            crate::transport::DeliveryGuarantee::Acknowledged
        }
    }

    impl TransportSender for CountingSender {
        async fn send(&self, _destination: &str, _payload: bytes::Bytes) -> SendResult {
            let _ = self.sends.fetch_add(1, Ordering::Relaxed);
            SendResult::Ok
        }

        async fn send_batch(&self, records: &[Record]) -> SendResult {
            self.batches
                .lock()
                .expect("test mutex is never poisoned")
                .push(records.iter().map(|r| r.payload.to_vec()).collect());
            if self.backpressure {
                SendResult::Backpressured
            } else if self.dead_letter {
                SendResult::FilteredDlq
            } else {
                SendResult::Ok
            }
        }

        async fn send_batch_each(&self, records: &[Record]) -> Vec<SendResult> {
            self.batches
                .lock()
                .expect("test mutex is never poisoned")
                .push(records.iter().map(|r| r.payload.to_vec()).collect());
            records
                .iter()
                .map(|record| {
                    if self.backpressure {
                        SendResult::Backpressured
                    } else if record.payload.as_ref() == b"bad" {
                        SendResult::Reject(TransportError::Send("refused".into()))
                    } else {
                        SendResult::Ok
                    }
                })
                .collect()
        }
    }

    fn rec(key: Option<&str>, payload: &'static [u8]) -> Record {
        Record {
            payload: bytes::Bytes::from_static(payload),
            key: key.map(std::sync::Arc::from),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        }
    }

    /// The same resolution `RoutedSender::resolve` performs, over fakes.
    fn resolve_fake<'a>(
        routes: &'a HashMap<String, CountingSender>,
        default: Option<&'a CountingSender>,
        key: &str,
    ) -> Option<&'a CountingSender> {
        routes.get(key).or(default)
    }

    #[tokio::test]
    async fn send_batch_reaches_each_destination_in_one_call() {
        let mut routes = HashMap::new();
        routes.insert("loader".to_string(), CountingSender::default());
        routes.insert("archiver".to_string(), CountingSender::default());

        // Interleaved so grouping, not input adjacency, does the work.
        let records = vec![
            rec(Some("loader"), b"l1"),
            rec(Some("archiver"), b"a1"),
            rec(Some("loader"), b"l2"),
            rec(Some("archiver"), b"a2"),
        ];

        let result = send_grouped(&records, |k| resolve_fake(&routes, None, k)).await;
        assert!(result.is_ok(), "every group accepted: {result:?}");

        let loader = &routes["loader"];
        let archiver = &routes["archiver"];
        assert_eq!(
            loader.calls(),
            vec![vec!["l1".to_string(), "l2".to_string()]],
            "one send_batch call carrying both loader records in input order"
        );
        assert_eq!(
            archiver.calls(),
            vec![vec!["a1".to_string(), "a2".to_string()]],
            "one send_batch call carrying both archiver records in input order"
        );
        assert_eq!(
            loader.sends.load(Ordering::Relaxed) + archiver.sends.load(Ordering::Relaxed),
            0,
            "the batch path must never degrade to per-record send"
        );
    }

    #[tokio::test]
    async fn send_batch_single_destination_sends_the_block_untouched() {
        let mut routes = HashMap::new();
        routes.insert("loader".to_string(), CountingSender::default());

        let records = vec![rec(Some("loader"), b"one"), rec(Some("loader"), b"two")];
        let result = send_grouped(&records, |k| resolve_fake(&routes, None, k)).await;

        assert!(result.is_ok());
        assert_eq!(
            routes["loader"].calls(),
            vec![vec!["one".to_string(), "two".to_string()]]
        );
    }

    /// A `FilteredDlq` answer reaches the caller as itself, from one route or
    /// from one group of several, once every group has been sent.
    #[tokio::test]
    async fn send_batch_passes_a_dead_letter_answer_through() {
        let mut routes = HashMap::new();
        routes.insert("loader".to_string(), CountingSender::dead_lettering());
        routes.insert("archiver".to_string(), CountingSender::default());

        let one = vec![rec(Some("loader"), b"one")];
        let single = send_grouped(&one, |k| resolve_fake(&routes, None, k)).await;
        assert!(single.is_filtered_dlq(), "{single:?}");

        let mixed = vec![rec(Some("loader"), b"two"), rec(Some("archiver"), b"three")];
        let both = send_grouped(&mixed, |k| resolve_fake(&routes, None, k)).await;
        assert!(both.is_filtered_dlq(), "{both:?}");
        assert_eq!(routes["archiver"].calls(), vec![vec!["three".to_string()]]);
    }

    #[tokio::test]
    async fn send_batch_backpressure_surfaces_for_that_group_only() {
        let mut routes = HashMap::new();
        routes.insert("loader".to_string(), CountingSender::default());
        routes.insert("archiver".to_string(), CountingSender::backpressured());
        routes.insert("audit".to_string(), CountingSender::default());

        // Group order is first appearance: loader, archiver, audit.
        let records = vec![
            rec(Some("loader"), b"l1"),
            rec(Some("archiver"), b"a1"),
            rec(Some("audit"), b"x1"),
            rec(Some("archiver"), b"a2"),
        ];

        let result = send_grouped(&records, |k| resolve_fake(&routes, None, k)).await;
        assert!(
            result.is_backpressured(),
            "the failing destination's result is the block's result: {result:?}"
        );
        assert_eq!(
            routes["loader"].calls(),
            vec![vec!["l1".to_string()]],
            "the group before the failure was sent"
        );
        assert_eq!(
            routes["archiver"].calls(),
            vec![vec!["a1".to_string(), "a2".to_string()]],
            "the backpressure covers exactly the failing destination's records"
        );
        assert!(
            routes["audit"].calls().is_empty(),
            "a group after the failure stays unsent for the caller's retry"
        );
    }

    #[tokio::test]
    async fn send_batch_unroutable_record_sends_nothing_at_all() {
        let mut routes = HashMap::new();
        routes.insert("loader".to_string(), CountingSender::default());

        // The routable record comes FIRST: the pre-flight resolve must still
        // stop it reaching the wire, so a retry cannot re-deliver a prefix.
        let records = vec![rec(Some("loader"), b"l1"), rec(Some("nowhere"), b"n1")];
        let result = send_grouped(&records, |k| resolve_fake(&routes, None, k)).await;

        assert!(result.is_fatal(), "unroutable block is fatal: {result:?}");
        assert!(
            routes["loader"].calls().is_empty(),
            "nothing is sent when any record in the block is unroutable"
        );
    }

    /// A sender that answers every `send` with its current `answer` and keeps
    /// the wire key of each call.
    #[derive(Clone)]
    struct ScriptedSender {
        answer: std::sync::Arc<Mutex<SendResult>>,
        keys: std::sync::Arc<Mutex<Vec<String>>>,
    }

    impl ScriptedSender {
        fn new(answer: SendResult) -> Self {
            Self {
                answer: std::sync::Arc::new(Mutex::new(answer)),
                keys: std::sync::Arc::default(),
            }
        }

        fn answer_with(&self, answer: SendResult) {
            *self.answer.lock().expect("test mutex is never poisoned") = answer;
        }

        fn keys(&self) -> Vec<String> {
            self.keys
                .lock()
                .expect("test mutex is never poisoned")
                .clone()
        }
    }

    impl TransportBase for ScriptedSender {
        async fn close(&self) -> TransportResult<()> {
            Ok(())
        }
        fn is_healthy(&self) -> bool {
            true
        }
        fn name(&self) -> &'static str {
            "scripted"
        }
        fn delivery_guarantee(&self) -> crate::transport::DeliveryGuarantee {
            crate::transport::DeliveryGuarantee::Acknowledged
        }
    }

    impl TransportSender for ScriptedSender {
        async fn send(&self, destination: &str, _payload: bytes::Bytes) -> SendResult {
            self.keys
                .lock()
                .expect("test mutex is never poisoned")
                .push(destination.to_string());
            self.answer
                .lock()
                .expect("test mutex is never poisoned")
                .clone()
        }
    }

    /// A payload or a lone record that `a` rejects goes on to the rest. The answer
    /// is that `Reject`, unless a later destination is busy or fatal: that one
    /// stops the pass, so the caller's retry reaches it. A block of two stops at
    /// `a`, because its caller sends the two again by themselves.
    #[tokio::test]
    async fn a_refusal_stops_a_block_and_not_a_lone_record() {
        let ok = || SendResult::Ok;
        let reject = |by: &str| SendResult::Reject(TransportError::Send(by.into()));
        let first = || reject("a");
        let fatal = || SendResult::Fatal(TransportError::Connection("down".into()));
        let records = [rec(Some("k"), b"r1"), rec(Some("k"), b"r2")];
        // (answers of a, b and c, the result, sends to b and c)
        for (answers, want, reached) in [
            ([first(), ok(), ok()], first(), [1, 1]),
            ([first(), reject("b"), ok()], first(), [1, 1]),
            ([first(), SendResult::FilteredDlq, ok()], first(), [1, 1]),
            ([SendResult::FilteredDlq, first(), ok()], first(), [1, 1]),
            (
                [first(), SendResult::Backpressured, ok()],
                SendResult::Backpressured,
                [1, 0],
            ),
            ([first(), fatal(), ok()], fatal(), [1, 0]),
        ] {
            // Records in the block, 0 for a payload of its own.
            for block in 0..=2 {
                let case = format!("{answers:?}, block {block}");
                let senders = answers.clone().map(ScriptedSender::new);
                let [a, b, c] = &senders;
                let routes = [("a", a), ("b", b), ("c", c)]
                    .map(|(route, sender)| (route.to_string(), AnySender::custom(sender.clone())))
                    .into();
                let fanout = RoutedSender::new(routes, None);
                let to = ["a", "b", "c"];
                let sent = match block {
                    0 => {
                        let payload = bytes::Bytes::from_static(b"p");
                        fanout.send_fanout(&to, "k", payload).await
                    }
                    len => fanout.send_batch_fanout(&to, &records[..len]).await,
                };
                let sends = [b.keys().len(), c.keys().len()];
                if block < 2 {
                    assert_eq!(format!("{sent:?}"), format!("{want:?}"), "{case}");
                    assert_eq!(sends, reached, "{case}");
                } else if answers[0].is_reject() {
                    assert!(sent.is_reject(), "{case}: got {sent:?}");
                    assert_eq!(sends, [0, 0], "{case}");
                }
            }
        }
    }

    /// A pass over `a`, `b` and `c` answers by severity and adds only the
    /// destinations that accepted to `taken`. The retry that follows sends to
    /// the rest and to none that were taken, each under its `key_for` key.
    #[tokio::test]
    async fn a_resumed_fan_out_sends_only_to_the_destinations_not_taken() {
        use std::time::Duration;

        let ok = || SendResult::Ok;
        let busy = || SendResult::Backpressured;
        let wait = |secs| SendResult::RetryAfter(Duration::from_secs(secs));
        let refuse = || SendResult::Reject(TransportError::Send("payload-bytes".into()));
        let fatal = || SendResult::Fatal(TransportError::Connection("down".into()));
        let dlq = || SendResult::FilteredDlq;

        // (case, answers of a, b and c, the first pass's result, who is taken after it)
        let cases: [(&str, [SendResult; 3], &str, &[&str]); 11] = [
            ("all accept", [ok(), ok(), ok()], "Ok", &["a", "b", "c"]),
            (
                "the middle one is busy and the third is still sent",
                [ok(), busy(), ok()],
                "Backpressured",
                &["a", "c"],
            ),
            (
                "the longest wait is returned",
                [wait(2), ok(), wait(5)],
                "RetryAfter(5s)",
                &["b"],
            ),
            (
                "a wait outranks a busy one",
                [busy(), wait(3), ok()],
                "RetryAfter(3s)",
                &["c"],
            ),
            (
                "a fatal answer stops the pass",
                [ok(), fatal(), ok()],
                "Fatal(Connection(\"down\"))",
                &["a"],
            ),
            (
                "a fatal answer outranks a busy one before it",
                [busy(), ok(), fatal()],
                "Fatal(Connection(\"down\"))",
                &["b"],
            ),
            (
                "one refusal names every destination that refused",
                [refuse(), ok(), refuse()],
                "Reject(Send(\"refused by a, c\"))",
                &["b"],
            ),
            (
                "a busy destination is answered before a refusal",
                [refuse(), busy(), ok()],
                "Backpressured",
                &["c"],
            ),
            (
                "a refusal outranks a dead letter",
                [dlq(), refuse(), ok()],
                "Reject(Send(\"refused by b\"))",
                &["c"],
            ),
            (
                "a dead letter is handled and not taken",
                [ok(), dlq(), ok()],
                "FilteredDlq",
                &["a", "c"],
            ),
            (
                "every destination refuses",
                [refuse(), refuse(), refuse()],
                "Reject(Send(\"refused by a, b, c\"))",
                &[],
            ),
        ];
        let names = ["a", "b", "c"];
        for (name, answers, want, want_taken) in cases {
            let senders: Vec<ScriptedSender> =
                answers.into_iter().map(ScriptedSender::new).collect();
            let routes: HashMap<String, AnySender> = names
                .iter()
                .zip(&senders)
                .map(|(route, sender)| ((*route).to_string(), AnySender::custom(sender.clone())))
                .collect();
            let fanout = RoutedSender::new(routes, None);
            let key_for = |destination: &str| format!("topic-{destination}");
            let payload = bytes::Bytes::from_static(b"payload-bytes");

            let mut taken = HashSet::new();
            let first = fanout
                .send_fanout_resumable(&names, key_for, payload.clone(), &mut taken)
                .await;
            assert_eq!(format!("{first:?}"), want, "{name}");
            let mut taken_now: Vec<&str> = taken.iter().map(String::as_str).collect();
            taken_now.sort_unstable();
            assert_eq!(taken_now, want_taken, "{name}: taken");
            if let SendResult::Reject(e) = &first {
                assert!(!e.to_string().contains("payload-bytes"), "{name}: {e}");
            }
            let sent_first: Vec<usize> = senders.iter().map(|s| s.keys().len()).collect();

            for sender in &senders {
                sender.answer_with(SendResult::Ok);
            }
            let retry = fanout
                .send_fanout_resumable(&names, key_for, payload, &mut taken)
                .await;
            assert!(retry.is_ok(), "{name}: the retry is accepted: {retry:?}");
            assert_eq!(taken.len(), 3, "{name}: every destination ends taken");
            for (i, (destination, sender)) in names.iter().zip(&senders).enumerate() {
                let resent = sender.keys().len() - sent_first[i];
                let was_taken = want_taken.contains(destination);
                assert_eq!(
                    resent,
                    usize::from(!was_taken),
                    "{name}: {destination} resent"
                );
                assert!(
                    sender.keys().iter().all(|key| *key == key_for(destination)),
                    "{name}: {destination} got the key from key_for"
                );
            }
        }

        let empty_fanout = RoutedSender::new(HashMap::new(), None);
        let mut taken = HashSet::new();
        let nowhere = empty_fanout
            .send_fanout_resumable(
                &["nowhere"],
                str::to_string,
                bytes::Bytes::from_static(b"x"),
                &mut taken,
            )
            .await;
        assert!(nowhere.is_fatal(), "an unroutable destination: {nowhere:?}");
        assert!(taken.is_empty());
        let empty = empty_fanout
            .send_fanout_resumable(&[], str::to_string, bytes::Bytes::new(), &mut taken)
            .await;
        assert!(empty.is_ok(), "no destinations is Ok: {empty:?}");
    }

    #[tokio::test]
    async fn send_batch_each_answers_every_record_in_the_callers_order() {
        let refused = "Reject(";
        // (case, archiver busy, block as (route, payload), answers by prefix, calls to loader, archiver and audit)
        let cases = [
            (
                "one route takes the block whole",
                false,
                vec![("loader", "l1"), ("loader", "bad")],
                vec!["Ok", refused],
                [1, 0, 0],
            ),
            (
                "a mixed block is answered in record order",
                false,
                vec![
                    ("loader", "l1"),
                    ("archiver", "bad"),
                    ("loader", "l2"),
                    ("archiver", "a2"),
                ],
                vec!["Ok", refused, "Ok", "Ok"],
                [1, 1, 0],
            ),
            (
                "a busy group leaves the later groups unsent",
                true,
                vec![
                    ("loader", "l1"),
                    ("archiver", "a1"),
                    ("audit", "x1"),
                    ("archiver", "a2"),
                ],
                vec!["Ok", "Backpressured", "Backpressured", "Backpressured"],
                [1, 1, 0],
            ),
            (
                "an unroutable record sends nothing and fails every record",
                false,
                vec![("loader", "l1"), ("nowhere", "n1")],
                vec!["Fatal(Config(", "Fatal(Config("],
                [0, 0, 0],
            ),
            ("an empty block", false, vec![], vec![], [0, 0, 0]),
        ];
        for (case, busy, block, want, calls) in cases {
            let mut routes = HashMap::new();
            routes.insert("loader".to_string(), CountingSender::default());
            routes.insert(
                "archiver".to_string(),
                if busy {
                    CountingSender::backpressured()
                } else {
                    CountingSender::default()
                },
            );
            routes.insert("audit".to_string(), CountingSender::default());
            let records: Vec<Record> = block
                .iter()
                .map(|&(key, payload)| rec(Some(key), payload.as_bytes()))
                .collect();

            let got = send_each_grouped(&records, |k| resolve_fake(&routes, None, k)).await;

            assert_eq!(got.len(), want.len(), "{case}: {got:?}");
            for (answer, prefix) in got.iter().zip(&want) {
                assert!(format!("{answer:?}").starts_with(prefix), "{case}: {got:?}");
            }
            let sent = ["loader", "archiver", "audit"].map(|route| routes[route].calls().len());
            assert_eq!(sent, calls, "{case}");
        }
    }

    #[tokio::test]
    async fn send_batch_keyless_records_go_to_the_default() {
        let routes = HashMap::new();
        let default = CountingSender::default();

        let records = vec![rec(None, b"d1"), rec(Some("unknown"), b"d2")];
        let result = send_grouped(&records, |k| resolve_fake(&routes, Some(&default), k)).await;

        assert!(result.is_ok());
        assert_eq!(
            default.calls(),
            vec![vec!["d1".to_string(), "d2".to_string()]],
            "both fall through to the default as ONE group"
        );
    }

    /// A route literally NAMED `default` and the fallback are different
    /// sinks, so grouping must split them.
    #[tokio::test]
    async fn send_batch_splits_a_default_named_route_from_the_fallback() {
        let mut routes = HashMap::new();
        routes.insert("default".to_string(), CountingSender::default());
        let fallback = CountingSender::default();

        let records = vec![
            rec(Some("default"), b"named"),
            rec(Some("unknown"), b"fell"),
        ];
        let result = send_grouped(&records, |k| resolve_fake(&routes, Some(&fallback), k)).await;

        assert!(result.is_ok());
        assert_eq!(routes["default"].calls(), vec![vec!["named".to_string()]]);
        assert_eq!(fallback.calls(), vec![vec!["fell".to_string()]]);
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn send_batch_empty_block_is_a_no_op() {
        let mut route_map = HashMap::new();
        route_map.insert("loader".into(), make_memory_sender());
        let sender = RoutedSender::new(route_map, None);

        assert!(sender.send_batch(&[]).await.is_ok());
        assert!(sender.send_batch_each(&[]).await.is_empty());

        // Still Ok after close -- an empty block never reaches a sender.
        sender.close().await.unwrap();
        assert!(sender.send_batch(&[]).await.is_ok());
        assert!(sender.send_batch_each(&[]).await.is_empty());
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn send_batch_surfaces_the_backpressured_destination() {
        // A one-slot channel for "slow", so a single record fills it.
        let slow = AnySender::Memory(
            MemoryTransport::new(&MemoryConfig {
                buffer_size: 1,
                ..MemoryConfig::default()
            })
            .expect("memory transport with valid config must construct"),
        );
        let mut route_map = HashMap::new();
        route_map.insert("slow".to_string(), slow);
        route_map.insert("fast".to_string(), make_memory_sender());
        let sender = RoutedSender::new(route_map, None);

        // Fill "slow" so its next accept backpressures.
        assert!(
            sender
                .send("slow", bytes::Bytes::from_static(b"fill"))
                .await
                .is_ok()
        );

        let records = vec![rec(Some("fast"), b"f1"), rec(Some("slow"), b"s1")];
        assert!(
            sender.send_batch(&records).await.is_backpressured(),
            "the routed block carries the failing destination's result up"
        );
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn send_batch_after_close_is_fatal() {
        let mut route_map = HashMap::new();
        route_map.insert("loader".into(), make_memory_sender());
        let sender = RoutedSender::new(route_map, None);
        sender.close().await.unwrap();

        let records = vec![rec(Some("loader"), b"l1"), rec(Some("loader"), b"l2")];
        assert!(sender.send_batch(&records).await.is_fatal());
        let each = sender.send_batch_each(&records).await;
        assert!(
            each.len() == 2 && each.iter().all(SendResult::is_fatal),
            "a closed sender answers every record Fatal: {each:?}"
        );
    }

    #[tokio::test]
    #[cfg(feature = "transport-memory")]
    async fn batch_fanout_delivers_the_whole_block_to_every_destination() {
        let mut route_map = HashMap::new();
        route_map.insert("loader".into(), make_memory_sender());
        route_map.insert("archiver".into(), make_memory_sender());
        let sender = RoutedSender::new(route_map, None);

        let records = vec![
            rec(Some("orders_land"), b"r1"),
            rec(Some("orders_land"), b"r2"),
        ];
        assert!(
            sender
                .send_batch_fanout(&["loader", "archiver"], &records)
                .await
                .is_ok()
        );

        // Empty list and empty block are both no-ops, not errors.
        assert!(sender.send_batch_fanout(&[], &records).await.is_ok());
        assert!(sender.send_batch_fanout(&["loader"], &[]).await.is_ok());

        // One unroutable name fails the whole fan-out.
        assert!(
            sender
                .send_batch_fanout(&["loader", "missing"], &records)
                .await
                .is_fatal()
        );
    }

    /// A routed record counts once in `transport_sent_total`, in the series of
    /// the transport that sent it, and only once it has landed.
    #[cfg(all(feature = "transport-grpc", feature = "metrics"))]
    #[tokio::test]
    async fn a_routed_send_counts_once_and_only_when_it_lands() {
        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        use crate::transport::traits::TransportReceiver;

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        // Current-thread runtime: the server's tasks run on this thread and see it.
        let _local = metrics::set_default_local_recorder(&recorder);

        let server = GrpcTransport::new(&GrpcConfig::server("127.0.0.1:0"))
            .await
            .expect("server");
        let addr = server.local_addr().expect("server bound");
        let live = GrpcTransport::new(&GrpcConfig::client(&format!("http://{addr}")))
            .await
            .expect("client");
        // Nothing listens on port 1, so every send there is refused.
        let dead = GrpcTransport::new(&GrpcConfig::client("http://127.0.0.1:1"))
            .await
            .expect("client");
        let mut route_map = HashMap::new();
        route_map.insert("loader".to_string(), AnySender::Grpc(live));
        route_map.insert("archiver".to_string(), AnySender::Grpc(dead));
        let sender = RoutedSender::new(route_map, None);

        let one = sender
            .send("loader", bytes::Bytes::from_static(b"{\"a\":1}"))
            .await;
        assert!(one.is_ok(), "{one:?}");
        let refused = sender
            .send("archiver", bytes::Bytes::from_static(b"{\"a\":2}"))
            .await;
        assert!(refused.is_backpressured(), "{refused:?}");
        let block = vec![
            rec(Some("loader"), b"{\"b\":1}"),
            rec(Some("loader"), b"{\"b\":2}"),
        ];
        let batch = sender.send_batch(&block).await;
        assert!(batch.is_ok(), "{batch:?}");
        let mut tagged = rec(Some("loader"), b"{\"c\":1}");
        tagged.headers = vec![("tenant".into(), bytes::Bytes::from_static(b"acme"))];
        let whole = sender.send_record(&tagged).await;
        assert!(whole.is_ok(), "{whole:?}");
        let got = server.recv(10).await.expect("recv").records;
        assert_eq!(got.len(), 4);
        assert_eq!(got[3].headers, tagged.headers);

        let rendered = handle.render();
        // Counters render as whole numbers.
        let total = |name: &str| -> u64 {
            let labelled = format!("{name}{{");
            let bare = format!("{name} ");
            rendered
                .lines()
                .filter(|line| line.starts_with(&labelled) || line.starts_with(&bare))
                .filter_map(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
                .sum()
        };
        assert_eq!(
            total("transport_sent_total"),
            4,
            "four records landed, one refused:\n{rendered}"
        );
        assert_eq!(
            total("transport_sent_bytes_total"),
            28,
            "four 7-byte records landed:\n{rendered}"
        );
    }

    /// A reload keeps the sender of an unchanged route, replaces a changed one,
    /// retires what's gone, and changes nothing when a route fails to build.
    #[cfg(feature = "transport-memory")]
    #[tokio::test]
    async fn a_reload_rebuilds_only_what_changed() {
        let memory = |buffer_size: usize| -> TransportConfig {
            serde_json::from_value(serde_json::json!({
                "type": "memory",
                "delivery": "none",
                "memory": {"buffer_size": buffer_size},
            }))
            .expect("the config parses")
        };
        let routes = |sizes: &[(&str, usize)]| -> HashMap<String, TransportConfig> {
            let route = |(name, size): &(&str, usize)| ((*name).to_string(), memory(*size));
            sizes.iter().map(route).collect()
        };
        let first = routes(&[("same", 4), ("changed", 4), ("gone", 4)]);
        let old = RoutedSender::from_route_configs(first, Some(memory(4)))
            .await
            .unwrap();

        let broken: TransportConfig =
            serde_json::from_value(serde_json::json!({"type": "no-such-type"})).unwrap();
        let mut bad = routes(&[("same", 4), ("changed", 8)]);
        bad.insert("broken".into(), broken);
        assert!(old.reload(bad, Some(memory(4))).await.is_err());
        assert!(
            old.is_healthy(),
            "a failed reload leaves the sender working"
        );

        let second = routes(&[("same", 4), ("changed", 8), ("new", 4)]);
        let (next, retired) = old.reload(second, Some(memory(4))).await.unwrap();
        let shared = |name: &str| {
            let (old, next) = (old.resolve(name).unwrap(), next.resolve(name).unwrap());
            std::ptr::eq(old, next)
        };
        assert!(shared("same") && shared("no such route, so the default"));
        assert!(!shared("changed"));
        let again = old.reload(HashMap::new(), None).await;
        std::assert_matches!(again.err(), Some(TransportError::Config(_)));
        let mut names: Vec<&str> = retired.names().collect();
        names.sort_unstable();
        assert_eq!(names, ["changed", "gone"]);

        // Closing waits for the old sender to go, and leaves the shared route open.
        let closing = tokio::spawn(
            retired.close(tokio::time::Instant::now() + std::time::Duration::from_secs(30)),
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!closing.is_finished(), "the old sender still uses them");
        drop(old);
        closing.await.unwrap().unwrap();
        assert!(next.is_healthy());
        assert!(
            next.send("same", bytes::Bytes::from_static(b"x"))
                .await
                .is_ok()
        );

        next.close().await.unwrap();
        let refused = next.reload(HashMap::new(), None).await;
        std::assert_matches!(refused.err(), Some(TransportError::Closed));
    }
}
