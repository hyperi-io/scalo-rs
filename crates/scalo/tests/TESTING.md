# Testing

The general rules are hyperi-ai's testing standard (`standards/universal/testing.md` in hyperi-ai). This page covers what scalo-rs does on top of them.

## Levels

| Level | Runs | Command |
| --- | --- | --- |
| core | locally, every push and PR | `cargo nextest run --all-features` |
| full | nightly (`schedule` in `.github/workflows/ci.yml`) and before every release (`test.full.required_for_release: true`) | `cargo nextest run --all-features --run-ignored all --ignore-default-filter` |
| proofs | every push to main that changes more than docs, and before every release | `cargo kani` |

Core is nextest's default selection. The `default-filter` in `.config/nextest.toml` holds every test that needs a real broker, OpenBao or a docker build out of it, bar one main-cases test per service and `kafka_tls_floor`. Full adds those and the `#[ignore]` tests. hyperi-ci runs core on push and PR, and full on the schedule, on a release, or on a dispatch with `test-tier: full`.

The test profile in `Cargo.toml` sets `debug = "line-tables-only"`: panic backtraces keep file and line, and debugger variables are not available in test binaries.

Core holds:

- the unit tests in `crates/scalo/src/`, the smoke test and most integration tests that need no server (the filter leaves out whole Kafka modules)
- `transport_pairs`: the gRPC, HTTP, OTLP, file, syslog, UDP, signed-files (Unix) and Kafka senders, each against its own receiver and both built from config, Kafka on the shared broker
- `secrets_vault_resolve`: a `vault:` spec resolving a real secret, a missing path and a refused token, on the shared OpenBao

The last two share one Kafka and one OpenBao container per run. `kafka_tls_floor` is in core too and starts a TLS broker of its own.

Full adds the rest of the real-broker tests (`kafka_send_batch`, `kafka_recv_runtime`, `kafka_pause_gate`, `kafka_consumer_outage`, `dlq_kafka_durable`, `kafka_tls`, the `e2e::kafka` modules), the OpenBao rotation tests in `secrets_refresh`, the `e2e::contract_artefacts` docker builds, and the ignored OTLP collector, Prometheus and operational tests.

The proofs are the `#[cfg(kani)]` modules beside the decoders. Each covers every input within the bounds its harness sets. `[workspace.metadata.kani]` in the root `Cargo.toml` names their features, so a proof behind another feature needs it added there. A proof through `format!` or a value built on the heap is too slow to run, so stub the first with `crate::no_text` and prove the reader rather than what it builds.

## Services, one instance each per run

| Service | Image | Container port |
| --- | --- | --- |
| Kafka | `apache/kafka` | 9092 PLAINTEXT |
| OpenBao | `openbao/openbao` | 8200, dev mode, root token `root` |

The Kafka pin is `transport::kafka::test_support::KAFKA_IMAGE`, the line the tests pin. The OpenBao pin lives in `crates/scalo/tests/common/openbao.rs`.

`deployment::test_support::shared_service` gives every test process in a run the same container per service, the way it does for every consumer of scalo's test support:

- The first process to ask creates it, named `<prefix>-integration-<service>-r<run>`, where `<run>` is the start of `NEXTEST_RUN_ID` and `<prefix>` is `HYPERI_TEST_CONTAINER_PREFIX`, else `scalo-rs-test`. Every other process joins it by that name.
- The creator starts a watcher in its own process group that removes the container once the nextest process exits, whether the run passed, failed or was interrupted.
- Containers carry `io.hyperi.test.suite=scalo-rs-integration`, `io.hyperi.test.run`, and the owner: `owner-host`, `owner-pidns`, `owner-pid`, `owner-start` and `lease-until`. Each create sweeps the suite's containers whose owner has gone on this host, and another host's only once their 4-hour lease has lapsed.
- Ports bind 127.0.0.1 on the daemon host. An `ssh://` daemon gets an `ssh -L` tunnel per port, and a remote `tcp://` daemon is refused unless `HYPERI_TEST_DOCKER_BIND` names a private address on it.

Tests on the shared instances keep to their own topics (four `test_kafka_*` ones share `scalo-test` and its group, and the DLQ ones a warm-up topic), consumer groups and secret paths, unique to the test as well as the process because `cargo test` runs a whole file in one process (`scalo_testkit::unique`, `common::openbao::kv_path(scalo::test_name!())`). A test that stops or pauses its broker holds one alone (`common::kafka::broker_alone`, `shared_service::start_alone`), on a host port kept across the restart: the outage tests and the DLQ tests that take the broker away. A broker-down-at-start test starts its own on a port its client was given first. `broker_alone` names it `<prefix>-integration-<test>-kafka-<attempt>-p<pid>`, and the broker-down-at-start tests leave out the attempt. nextest runs at most three of those at once (`own-broker`). `TlsBroker` is one of its own too, with the certificates from a named openssl container.

The OTLP collector and Prometheus tests start their containers through testcontainers, and the operational tests through `docker run` in their scripts. Each pauses, configures or builds a container for one test, so none can share, and none is yet named for the suite.
