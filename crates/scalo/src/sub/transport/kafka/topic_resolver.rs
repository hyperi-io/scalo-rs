// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/topic_resolver.rs
// Purpose:   Kafka topic auto-discovery with configurable suppression rules and regex filters
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka topic resolver for auto-discovery with filter and suppression support.
//!
//! `TopicResolver` fetches the full topic list from the broker, applies
//! configurable suppression rules (e.g. `_load` suppresses `_land`), then
//! filters with include/exclude regex patterns before returning the resolved set.
//!
//! ## Example
//!
//! ```rust,ignore
//! use scalo::transport::kafka::{KafkaConfig, TopicResolver};
//!
//! let config = KafkaConfig {
//!     topic_include: vec!["^events_".to_string()],
//!     ..Default::default()
//! };
//!
//! let resolver = TopicResolver::new(&config)?;
//! let topics = resolver.resolve()?;
//! println!("Resolved topics: {:?}", topics);
//! ```

use std::collections::HashSet;
use std::sync::Arc;

use super::admin::{groupless_client, topic_names};
use super::config::{KafkaConfig, SuppressionRule};
use crate::strmatch::StrMatcherSet;
use crate::transport::error::{TransportError, TransportResult};

// ============================================================================
// TopicResolver
// ============================================================================

/// Resolves Kafka topics from the broker with filtering and suppression.
///
/// Holds the config, not a client: each [`resolve`](Self::resolve) builds one
/// with no consumer group, lists the topics and drops it. A client kept
/// between refreshes is never polled, so librdkafka's queued events on it are
/// never freed.
pub struct TopicResolver {
    config: KafkaConfig,
    suppression_rules: Vec<SuppressionRule>,
    filters: TopicFilters,
}

impl TopicResolver {
    /// Create a new `TopicResolver` from a `KafkaConfig`.
    ///
    /// Compiles include/exclude regex patterns at construction time so that
    /// `resolve()` is cheap to call repeatedly. Builds a client once, to
    /// refuse a config librdkafka refuses now, and drops it: each `resolve()`
    /// builds its own, so no idle client lives between refreshes.
    ///
    /// # Errors
    ///
    /// Returns error if scalo or librdkafka refuses the config, or any regex
    /// pattern is invalid. A key only a consumer refuses fails the consumer
    /// built on it, not this.
    pub fn new(config: &KafkaConfig) -> TransportResult<Self> {
        // Refuse a bad config now: a refresh treats a failure as transient.
        drop(groupless_client(config)?);
        let filters = TopicFilters::new(&config.topic_include, &config.topic_exclude)?;
        Ok(Self {
            suppression_rules: config.topic_suppression_rules.clone(),
            config: config.clone(),
            filters,
        })
    }

    /// Resolve the effective topic list from the broker.
    ///
    /// Steps:
    /// 1. Fetch all topics from the broker
    /// 2. Apply suppression rules (e.g. drop `_land` when `_load` exists)
    /// 3. Filter with include/exclude regex patterns
    /// 4. Add `topic_pins`, which none of the above can remove
    /// 5. Sort and deduplicate
    ///
    /// # Errors
    ///
    /// Returns error if the client cannot be built or the broker
    /// metadata fetch fails.
    pub fn resolve(&self) -> TransportResult<Vec<String>> {
        let all_topics = topic_names(&groupless_client(&self.config)?)?;
        tracing::debug!(total = all_topics.len(), "Fetched broker topic list");

        let resolved = settle_topics(
            all_topics,
            &self.suppression_rules,
            &self.filters,
            &self.config.topic_pins,
        );

        tracing::info!(count = resolved.len(), topics = ?resolved, "Resolved Kafka topics");
        Ok(resolved)
    }
}

impl std::fmt::Debug for TopicResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicResolver")
            .field(
                "suppression_rules",
                &self
                    .suppression_rules
                    .iter()
                    .map(|r| format!("{} -> {}", r.preferred_suffix, r.suppressed_suffix))
                    .collect::<Vec<_>>(),
            )
            .field("include_patterns", &self.config.topic_include)
            .field("exclude_patterns", &self.config.topic_exclude)
            .finish_non_exhaustive()
    }
}

/// The topics a listing leaves after the suppression rules and the filters,
/// with `pins` added whatever the broker lists, sorted and without repeats.
fn settle_topics(
    all_topics: Vec<String>,
    rules: &[SuppressionRule],
    filters: &TopicFilters,
    pins: &[String],
) -> Vec<String> {
    let mut resolved: Vec<String> = apply_suppression_rules(all_topics, rules)
        .into_iter()
        .filter(|t| filters.passes(t))
        .collect();
    add_pins(&mut resolved, pins);
    resolved.sort();
    resolved.dedup();
    resolved
}

/// Append each of `pins` that `topics` does not hold.
pub(super) fn add_pins(topics: &mut Vec<String>, pins: &[String]) {
    for pin in pins {
        if !topics.contains(pin) {
            topics.push(pin.clone());
        }
    }
}

/// The topics to read while no listing has worked: the pins, sorted as a
/// listing is, so one that adds no topic is no change.
pub(super) fn pins_alone(pins: &[String]) -> Vec<String> {
    let mut topics = Vec::new();
    add_pins(&mut topics, pins);
    topics.sort();
    topics
}

// ============================================================================
// Suppression Logic
// ============================================================================

/// Apply suppression rules to a topic list.
///
/// For each rule: collect base names that have a `preferred_suffix` topic,
/// then remove any topic with `suppressed_suffix` whose base name is in the set.
///
/// With the default rule (`_load` suppresses `_land`):
/// - `auth_load` + `auth_land` -> keeps `auth_load`, drops `auth_land`
/// - `events_land` (no `events_load`) -> kept
#[must_use]
pub fn apply_suppression_rules(topics: Vec<String>, rules: &[SuppressionRule]) -> Vec<String> {
    if rules.is_empty() {
        return topics;
    }

    let mut result = topics;
    for rule in rules {
        let preferred_bases: HashSet<String> = result
            .iter()
            .filter_map(|t| {
                t.strip_suffix(rule.preferred_suffix.as_str())
                    .map(String::from)
            })
            .collect();

        result.retain(|t| {
            if let Some(base) = t.strip_suffix(rule.suppressed_suffix.as_str()) {
                !preferred_bases.contains(base)
            } else {
                true
            }
        });
    }
    result
}

// ============================================================================
// Filter Logic
// ============================================================================

/// Include and exclude regex patterns over topic names.
///
/// - **Include**: if patterns exist, the topic MUST match at least one (OR).
///   Empty include list means all topics are accepted.
/// - **Exclude**: the topic MUST NOT match any pattern (OR). Exclude wins over include.
pub struct TopicFilters {
    include: Option<StrMatcherSet>,
    exclude: Option<StrMatcherSet>,
}

impl TopicFilters {
    /// Compile `include` and `exclude`, each read as one set.
    ///
    /// # Errors
    ///
    /// [`TransportError::Config`] naming the pattern a set refuses.
    pub fn new(include: &[String], exclude: &[String]) -> TransportResult<Self> {
        Ok(Self {
            include: compile_set(include)?,
            exclude: compile_set(exclude)?,
        })
    }

    /// Whether `topic` passes both lists.
    #[must_use]
    pub fn passes(&self, topic: &str) -> bool {
        self.include
            .as_ref()
            .is_none_or(|set| set.is_match(topic.as_bytes()))
            && !self
                .exclude
                .as_ref()
                .is_some_and(|set| set.is_match(topic.as_bytes()))
    }
}

impl std::fmt::Debug for TopicFilters {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicFilters")
            .field("include", &self.include.is_some())
            .field("exclude", &self.exclude.is_some())
            .finish()
    }
}

fn compile_set(patterns: &[String]) -> TransportResult<Option<StrMatcherSet>> {
    if patterns.is_empty() {
        return Ok(None);
    }
    StrMatcherSet::new(patterns)
        .map(Some)
        .map_err(|e| TransportError::Config(format!("Invalid topic filter regex: {e}")))
}

/// [`TopicResolver::resolve`] on tokio's blocking pool, where its broker
/// metadata fetch can wait out its 10 s timeout without holding a runtime worker.
///
/// Dropping the future leaves the fetch to finish on the blocking pool.
pub(super) async fn resolve_off_runtime(
    resolver: Arc<TopicResolver>,
) -> TransportResult<Vec<String>> {
    tokio::task::spawn_blocking(move || resolver.resolve())
        .await
        .map_err(|e| TransportError::Internal(format!("topic resolve task failed: {e}")))?
}

// ============================================================================
// TopicRefreshHandle
// ============================================================================

/// Handle for periodic topic refresh notifications.
///
/// The refresh loop runs on a background tokio task, re-resolves topics
/// periodically, and notifies via a watch channel when the list changes.
/// Use `check_changed()` from the main event loop to detect updates.
pub struct TopicRefreshHandle {
    rx: tokio::sync::watch::Receiver<Vec<String>>,
    last_seen: Vec<String>,
    _task: tokio::task::JoinHandle<()>,
}

impl TopicRefreshHandle {
    /// Check if topics changed since last check.
    ///
    /// Returns the new topic list if it has changed since the last call,
    /// or `None` if there are no changes.
    pub fn check_changed(&mut self) -> Option<Vec<String>> {
        if self.rx.has_changed().unwrap_or(false) {
            let current = self.rx.borrow_and_update().clone();
            if current == self.last_seen {
                return None;
            }
            self.last_seen.clone_from(&current);
            Some(current)
        } else {
            None
        }
    }

    /// Return the most recently resolved topic list without marking as seen.
    #[must_use]
    pub fn current(&self) -> Vec<String> {
        self.rx.borrow().clone()
    }

    /// Create a handle from a watch receiver (for testing without a background task).
    #[cfg(test)]
    #[must_use]
    pub fn new_for_test(rx: tokio::sync::watch::Receiver<Vec<String>>) -> Self {
        let last_seen = rx.borrow().clone();
        Self {
            rx,
            last_seen,
            _task: tokio::task::spawn(async {}),
        }
    }
}

impl std::fmt::Debug for TopicRefreshHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TopicRefreshHandle")
            .field("last_seen_count", &self.last_seen.len())
            .finish_non_exhaustive()
    }
}

impl TopicResolver {
    /// Start a background refresh loop. Returns a handle for change detection.
    ///
    /// The resolver is moved into the background task. The handle provides
    /// `check_changed()` for polling from the main event loop.
    ///
    /// The initial topic list comes from a `resolve()` on the calling thread,
    /// which waits up to 10 s when no broker answers: call this where blocking
    /// is allowed, such as inside `tokio::task::spawn_blocking`. The loop
    /// waits `interval` before its first refresh, and runs every refresh on
    /// tokio's blocking pool.
    ///
    /// The background task exits when the shutdown token is cancelled or the
    /// handle is dropped, without waiting for a refresh still in flight.
    #[must_use]
    pub fn start_refresh_loop(
        self,
        interval: std::time::Duration,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> TopicRefreshHandle {
        let initial = self.resolve().unwrap_or_else(|e| {
            tracing::warn!(error = %e, "First topic listing failed, starting with `topic_pins` alone");
            pins_alone(&self.config.topic_pins)
        });
        Arc::new(self).refresh_from(initial, interval, shutdown)
    }

    /// [`start_refresh_loop`](Self::start_refresh_loop) from `initial`, a
    /// topic list already resolved.
    pub(super) fn refresh_from(
        self: Arc<Self>,
        initial: Vec<String>,
        interval: std::time::Duration,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> TopicRefreshHandle {
        let (tx, rx) = tokio::sync::watch::channel(initial.clone());

        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.tick().await; // skip immediate first tick

            loop {
                let refresh = async {
                    ticker.tick().await;
                    resolve_off_runtime(Arc::clone(&self)).await
                };
                let resolved = tokio::select! {
                    biased;
                    () = shutdown.cancelled() => break,
                    () = tx.closed() => break,
                    resolved = refresh => resolved,
                };
                match resolved {
                    Ok(new_topics) => {
                        if tx.send(new_topics).is_err() {
                            break; // receiver dropped -- no point continuing
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "Topic refresh failed, retaining previous list");
                    }
                }
            }
            tracing::debug!("Topic refresh loop stopped");
        });

        TopicRefreshHandle {
            rx,
            last_seen: initial,
            _task: task,
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::super::client_gate;
    use super::*;

    #[test]
    fn the_resolver_refuses_the_configs_the_transport_refuses() {
        client_gate::assert_refuses_as_the_transport_does(|config| {
            client_gate::config_refusal(TopicResolver::new(config))
        });
    }

    /// A key librdkafka refuses fails construction, not every refresh after
    /// it, which would leave auto-discovery retrying a config that never works.
    #[test]
    fn a_config_librdkafka_refuses_fails_construction() {
        let config = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            ..Default::default()
        }
        .with_override("no.such.property", "1");
        let refused = TopicResolver::new(&config).err();
        std::assert_matches!(refused, Some(TransportError::Config(ref m)) if m.contains("no.such.property"),
            "{refused:?}");
    }

    #[test]
    fn the_resolver_builds_on_a_verified_config_under_production() {
        client_gate::assert_builds_under_production(|config| {
            client_gate::config_refusal(TopicResolver::new(config))
        });
    }

    #[test]
    fn default_suppression_load_over_land() {
        let rules = vec![SuppressionRule {
            preferred_suffix: "_load".into(),
            suppressed_suffix: "_land".into(),
        }];
        let topics = vec![
            "auth_land".into(),
            "auth_load".into(),
            "events_land".into(),
            "syslog_load".into(),
        ];
        let result = apply_suppression_rules(topics, &rules);
        assert!(!result.contains(&"auth_land".to_string()));
        assert!(result.contains(&"auth_load".to_string()));
        assert!(result.contains(&"events_land".to_string()));
        assert!(result.contains(&"syslog_load".to_string()));
        assert_eq!(result.len(), 3);
    }

    #[test]
    fn no_suppression_rules() {
        let topics = vec!["auth_land".into(), "auth_load".into()];
        let result = apply_suppression_rules(topics.clone(), &[]);
        assert_eq!(result, topics);
    }

    #[test]
    fn custom_suppression_rule() {
        let rules = vec![SuppressionRule {
            preferred_suffix: "_enriched".into(),
            suppressed_suffix: "_raw".into(),
        }];
        let topics = vec![
            "events_raw".into(),
            "events_enriched".into(),
            "other_raw".into(),
        ];
        let result = apply_suppression_rules(topics, &rules);
        assert!(!result.contains(&"events_raw".to_string()));
        assert!(result.contains(&"events_enriched".to_string()));
        assert!(result.contains(&"other_raw".to_string()));
    }

    #[test]
    fn multiple_suppression_rules() {
        let rules = vec![
            SuppressionRule {
                preferred_suffix: "_load".into(),
                suppressed_suffix: "_land".into(),
            },
            SuppressionRule {
                preferred_suffix: "_enriched".into(),
                suppressed_suffix: "_raw".into(),
            },
        ];
        let topics = vec![
            "auth_land".into(),
            "auth_load".into(),
            "events_raw".into(),
            "events_enriched".into(),
            "other_land".into(),
        ];
        let result = apply_suppression_rules(topics, &rules);
        assert_eq!(result.len(), 3);
        assert!(result.contains(&"auth_load".to_string()));
        assert!(result.contains(&"events_enriched".to_string()));
        assert!(result.contains(&"other_land".to_string()));
    }

    fn strings(patterns: &[&str]) -> Vec<String> {
        patterns.iter().map(|p| (*p).to_owned()).collect()
    }

    #[test]
    fn filters_apply_include_then_exclude() {
        // (include, exclude, topic, passes)
        let cases: [(&[&str], &[&str], &str, bool); 9] = [
            (&[], &[], "auth_land", true),
            (&["^auth"], &[], "auth_land", true),
            (&["^auth"], &[], "events_land", false),
            (&[], &["^test_"], "auth_land", true),
            (&[], &["^test_"], "test_land", false),
            (&["_land$"], &["^test_"], "auth_land", true),
            (&["_land$"], &["^test_"], "test_land", false),
            (&["_land$"], &["^test_"], "auth_load", false),
            (&["^auth", "_land$"], &[], "events_land", true),
        ];
        for (include, exclude, topic, passes) in cases {
            let filters = TopicFilters::new(&strings(include), &strings(exclude)).unwrap();
            assert_eq!(
                filters.passes(topic),
                passes,
                "{include:?} {exclude:?} {topic}"
            );
        }
    }

    #[test]
    fn default_excludes_drop_dlq_and_internal_topics() {
        let filters =
            TopicFilters::new(&[], &crate::transport::KafkaConfig::default().topic_exclude)
                .unwrap();
        for dropped in [
            "event_loader_dlq",
            "event_transform_dlq",
            "__consumer_offsets",
            "strimzi.cruisecontrol.metrics",
            "strimzi.cruisecontrol.partitionmetricsamples",
            "_confluent-metrics",
            "_redpanda.audit_log",
            "_schemas",
            "connect-configs",
            "connect-offsets",
            "connect-status",
        ] {
            assert!(!filters.passes(dropped), "{dropped} passed");
        }
        for kept in [
            "default_land",
            "strimzi_land",
            "my_schemas",
            "connect-events_land",
            "confluent_land",
        ] {
            assert!(filters.passes(kept), "{kept} was dropped");
        }
    }

    #[test]
    fn an_invalid_pattern_is_refused() {
        let err = TopicFilters::new(&strings(&["^auth", "[invalid"]), &[]).unwrap_err();
        assert!(
            err.to_string().contains("Invalid topic filter regex"),
            "{err}"
        );
    }

    /// A shutdown ends the loop at once, not when the broker metadata fetch of
    /// the refresh in flight gives up.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_ends_the_refresh_loop_while_a_refresh_waits_on_the_broker() {
        let unreachable = KafkaConfig {
            // A loopback port that refuses every connection.
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "refresh-shutdown".to_string(),
            auto_discover: true,
            ..KafkaConfig::default()
        };
        let resolver = TopicResolver::new(&unreachable).expect("resolver");
        let shutdown = tokio_util::sync::CancellationToken::new();
        let handle =
            resolver.start_refresh_loop(std::time::Duration::from_millis(50), shutdown.clone());
        // The first refresh is now waiting on a broker that never answers.
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;

        let cancelled = std::time::Instant::now();
        shutdown.cancel();
        // The loop task owns the sender, so the receiver errors once the task has ended.
        while handle.rx.has_changed().is_ok() {
            assert!(
                cancelled.elapsed() < std::time::Duration::from_secs(2),
                "the refresh loop was still running {:?} after shutdown",
                cancelled.elapsed()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Checked again here: a worker held by a refresh also holds back this test's timer.
        let took = cancelled.elapsed();
        assert!(
            took < std::time::Duration::from_secs(2),
            "the refresh loop ended {took:?} after shutdown"
        );
    }

    /// A pin survives every filter and a broker that does not list it, the
    /// settled list is sorted without repeats, and an explicit list keeps its
    /// order and gains only the pins it lacks.
    #[test]
    fn pins_survive_the_filters_the_suppression_and_a_missing_topic() {
        type Names = &'static [&'static str];
        let rules = vec![SuppressionRule {
            preferred_suffix: "_load".into(),
            suppressed_suffix: "_land".into(),
        }];
        // (broker lists, include, exclude, pins, settled)
        let cases: [(Names, Names, Names, Names, Names); 8] = [
            (&["b", "a"], &[], &[], &[], &["a", "b"]),
            (&["a", "test_a"], &[], &["^test_"], &[], &["a"]),
            (
                &["a", "test_a"],
                &[],
                &["^test_"],
                &["test_a"],
                &["a", "test_a"],
            ),
            (&["a", "b"], &["^a"], &[], &["b"], &["a", "b"]),
            (
                &["x_land", "x_load"],
                &[],
                &[],
                &["x_land"],
                &["x_land", "x_load"],
            ),
            (&["a"], &[], &[], &["absent"], &["a", "absent"]),
            (&["a"], &[], &[], &["a", "a"], &["a"]),
            (&[], &[], &["^z"], &["zed", "also"], &["also", "zed"]),
        ];
        for (broker, include, exclude, pins, settled) in cases {
            let filters = TopicFilters::new(&strings(include), &strings(exclude)).unwrap();
            let got = settle_topics(strings(broker), &rules, &filters, &strings(pins));
            assert_eq!(
                got, settled,
                "{broker:?} include {include:?} exclude {exclude:?} pins {pins:?}"
            );
        }

        let lists: [(&[&str], &[&str], &[&str]); 4] = [
            (&["b", "a"], &[], &["b", "a"]),
            (&["b", "a"], &["a"], &["b", "a"]),
            (&["b", "a"], &["c", "a", "c"], &["b", "a", "c"]),
            (&[], &["c"], &["c"]),
        ];
        for (topics, pins, expected) in lists {
            let mut list = strings(topics);
            add_pins(&mut list, &strings(pins));
            assert_eq!(list, expected, "{topics:?} + {pins:?}");
        }
    }

    #[test]
    fn suppression_no_matching_pairs() {
        let rules = vec![SuppressionRule {
            preferred_suffix: "_load".into(),
            suppressed_suffix: "_land".into(),
        }];
        // No _load topics present -- nothing should be suppressed
        let topics = vec!["auth_land".into(), "events_land".into()];
        let result = apply_suppression_rules(topics.clone(), &rules);
        assert_eq!(result, topics);
    }
}
