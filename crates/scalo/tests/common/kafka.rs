// Project:   scalo
// File:      crates/scalo/tests/common/kafka.rs
// Purpose:   The run's shared Kafka broker, and brokers a test holds alone
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka for the real-broker tests: the run's one shared broker, or a broker
//! one test holds alone because it stops and starts it.

use scalo::deployment::test_support::shared_service::{self, OwnedContainer};
use scalo::transport::kafka::test_support::{KAFKA_PORT, kafka_spec, shared_kafka};

use scalo_testkit::free_port;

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
                    let remove =
                        move || shared_service::docker(&["rm", "--force", "--volumes", &failed]);
                    let _ = tokio::task::spawn_blocking(remove).await;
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
    let said = panic.downcast_ref::<String>();
    said.is_some_and(|said| shared_service::port_is_taken(said))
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
///
/// A stopped broker's port is free, and some hosts give such a port to an
/// outgoing connection, so this waits for up to 30 seconds to have it back.
pub async fn restart(node: &OwnedContainer) {
    for seconds in 0.. {
        let name = node.container.name.clone();
        let start = move || shared_service::docker(&["start", &name]);
        let out = tokio::task::spawn_blocking(start).await;
        let out = out.unwrap_or_else(|e| panic!("docker start: {e}"));
        if out.status.success() {
            return;
        }
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(
            shared_service::port_is_taken(&said) && seconds < 30,
            "docker start: {said}"
        );
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}
