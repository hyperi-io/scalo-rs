// Project:   scalo
// File:      tests/common/kafka.rs
// Purpose:   The run's shared Kafka broker, and brokers a test holds alone
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka for the real-broker tests: the run's one shared broker, or a broker
//! one test holds alone because it stops and starts it.

use scalo::deployment::test_support::shared_service::{self, OwnedContainer};
use scalo::transport::kafka::test_support::{KAFKA_PORT, kafka_spec, shared_kafka};

use super::SUITE;

/// The run's shared broker's bootstrap address.
pub async fn shared_bootstrap() -> String {
    shared_kafka(SUITE).await.addr(KAFKA_PORT)
}

/// A KIP-848 group session past any outage plus broker restart. The broker
/// sets it, and its 45 s default drops a member a stopped broker held.
const CONSUMER_SESSION_TIMEOUT_MS: &str = "240000";

/// A broker only `test` uses, on a host port that survives a restart, and its
/// bootstrap address. Removed when the holder drops or this process exits.
pub async fn broker_alone(test: &str) -> (OwnedContainer, String) {
    let mut attempt = 1;
    let node = loop {
        let mut spec = kafka_spec(Some(free_port()));
        for key in [
            "KAFKA_GROUP_CONSUMER_SESSION_TIMEOUT_MS",
            "KAFKA_GROUP_CONSUMER_MAX_SESSION_TIMEOUT_MS",
        ] {
            spec.env
                .push((key.to_string(), CONSUMER_SESSION_TIMEOUT_MS.to_string()));
        }
        let service = format!("kafka-{attempt}");
        let name = shared_service::container_name(&SUITE, Some(test), &service);
        let failed = name.clone();
        let start = move || shared_service::start_alone(&SUITE, &spec, &name);
        match tokio::task::spawn_blocking(start).await {
            Ok(node) => break node,
            Err(e) => {
                let panic = e.into_panic();
                // Nothing holds a free port until Docker binds it.
                if attempt < START_ATTEMPTS && lost_the_port(&*panic) {
                    // Made and never started.
                    let _ = shared_service::docker(&["rm", "--force", "--volumes", &failed]);
                    attempt += 1;
                    continue;
                }
                std::panic::resume_unwind(panic);
            }
        }
    };
    let bootstrap = node.container.addr(KAFKA_PORT);
    (node, bootstrap)
}

/// Starts [`broker_alone`] makes when another process takes its port first.
const START_ATTEMPTS: u32 = 5;

/// Whether `docker start` failed because the host port was taken.
fn lost_the_port(panic: &(dyn std::any::Any + Send)) -> bool {
    panic.downcast_ref::<String>().is_some_and(|said| {
        said.contains("port is already allocated") || said.contains("address already in use")
    })
}

/// Stop `node` at once, off the async runtime.
pub async fn stop(node: &OwnedContainer) {
    let name = node.container.name.clone();
    tokio::task::spawn_blocking(move || {
        let out = shared_service::docker(&["stop", "--time", "0", &name]);
        assert!(
            out.status.success(),
            "docker stop {name}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    })
    .await
    .unwrap_or_else(|e| panic!("docker stop: {e}"));
}

/// Freeze `node`'s processes, so the broker holds connections and answers
/// nothing, off the async runtime.
pub async fn pause(node: &OwnedContainer) {
    docker_on(node, "pause").await;
}

/// Thaw `node` after [`pause`].
pub async fn unpause(node: &OwnedContainer) {
    docker_on(node, "unpause").await;
}

async fn docker_on(node: &OwnedContainer, verb: &'static str) {
    let name = node.container.name.clone();
    tokio::task::spawn_blocking(move || {
        let out = shared_service::docker(&[verb, &name]);
        assert!(
            out.status.success(),
            "docker {verb} {name}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    })
    .await
    .unwrap_or_else(|e| panic!("docker {verb}: {e}"));
}

/// Start `node` again, off the async runtime. The broker is serving once a
/// produce to it is delivered.
pub async fn restart(node: &OwnedContainer) {
    docker_on(node, "start").await;
}

/// The ports [`free_port`] gives: below the range outgoing connections and
/// `:0` binds take theirs from, 20 to a process by its pid.
const PORT_BASE: u32 = 14_000;
const PORT_WINDOW: u32 = 20;
const PORT_WINDOWS: u32 = 300;

/// A loopback port nothing holds, for a broker that starts later or keeps it
/// across a restart.
pub fn free_port() -> u16 {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let window = PORT_BASE + std::process::id() % PORT_WINDOWS * PORT_WINDOW;
    for _ in 0..PORT_WINDOW {
        let next = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = u16::try_from(window + next % PORT_WINDOW).expect("under 65536");
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
    panic!("no free port from {window}");
}
