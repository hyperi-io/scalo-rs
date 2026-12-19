# Features outside full

These features are left out of `full` because they are diagnostic, smoke-test or specialty features. Enable them explicitly when you need them. The feature tree is in [feature-flags.md](feature-flags.md).

## Diagnostics and tools

The list names each feature and what it adds.

- `deployment-smoke` -- Runs `docker build` + `docker run` on the generated Dockerfile as part of tests. Needs a Docker daemon.
- `worker-msgpack` -- MsgPack payload decoding in the `BatchEngine` parse stage (`rmpv`).
- `top` -- The `ratatui` TUI metrics dashboard. Pulls `cli-service`.
- `dangerous-diagnostics` -- `dump_effective_unredacted()`, the effective config with no redaction, for one-off operator debugging. Off in every shipping build.

## WebAssembly

The list names each wasm feature and what it adds.

- `wasm` -- `scalo::wasm`: WebAssembly component plugins on wasmtime 48 LTS, under CPU, memory, table, stack and import caps, loaded only when a trusted signer signed them. Pulls `wasmtime` with Cranelift, `wasmtime-wasi`, `sigstore-verify`, `sha2`, `arc-swap` and `metrics-core`. Out of `full` because it adds a compiler to the build. See [api/wasm.md](api/wasm.md).
- `wasm-test-support` -- `wasm` plus `wat`, so tests can write guests as WAT. Never in a shipping build.
- `wasm-oci` -- `wasm` plus `scalo::wasm::oci`, which pulls a plugin's `.wasm` and signature layers from an OCI registry over HTTPS. Pulls `oci-client` and its reqwest TLS stack on the aws-lc-rs provider. Out of `full`, and nothing calls the pull by default. See [api/wasm.md](api/wasm.md#pulling-from-a-registry).

## Deployment test support

`deployment-test-support` adds test helpers for consumer suites: tool probes, kind clusters, `assert_peak_memory` (a test's peak resident set fails over the contract's memory limit and warns over its request, read from `ResourcesContract`, so no test hard-codes a budget). `assert_peak_memory_of` judges a peak the caller measured, for a child process. With `transport` + `worker-batch` it adds the delivery conformance harness ([deployment/conformance.md](deployment/conformance.md)).

On Unix it adds `test_support::shared_service`: one container per backing service per test run, which the first nextest process creates and every other joins by name, removed by a watcher once the run's nextest process exits. Ports bind the daemon host's loopback, an ssh daemon gets an `ssh -L` tunnel per port, and a remote `tcp://` daemon is refused without `HYPERI_TEST_DOCKER_BIND`.

Containers are named under `HYPERI_TEST_CONTAINER_PREFIX` (else `<repo>-test`) and labelled with their owner's host, PID namespace, pid and start time, so a create sweeps a dead owner's containers, and another host's only once their 4 h lease lapses. `start_alone` starts one a test holds by itself, `container_name` and `test_name!` name it, and `lookup` and `pets_allowed` read the `HYPERI_TEST_*` settings from the environment, the project `.env` and the file `HYPERI_TEST_ENV_FILE` names. The feature pulls `dotenvy` and `tempfile`.

## Transport test support

These features give tests a real broker, a real proxy or send-path fixtures.

- `transport-kafka-test-support` -- Kafka fixtures for a consumer's tests, Unix only, in `scalo::transport::kafka::test_support`. It holds `KAFKA_IMAGE` (the one pinned `apache/kafka` image, as `image:tag@digest`), `kafka_tag()` for `testcontainers-modules`, `require_docker()` (skip without Docker locally, fail when `CI` is set), `shared_kafka(suite)`, the run's one PLAINTEXT broker through `shared_service`, `kafka_spec(host_port)` for a broker a test holds alone, and `TlsBroker`, a single-node broker with TLS, mTLS, SASL_SSL SCRAM-SHA-512, TLS 1.2-only and TLS 1.3-only listeners and the certificates for them, driven through the docker CLI and named for the suite. Enable it on a dev-dependency. It pulls `transport-kafka`, `deployment-test-support`, `tempfile` and tokio's `process`, and needs a Docker daemon when the tests run.
- `transport-proxy-test-support` -- A real Squid for proxy tests, Unix only, in `scalo::transport::proxy::squid`. `Squid::shared()` is the run's one container through `shared_service`, with a URL for a proxy that opens any tunnel, one that opens port 443 only (403), one that wants credentials (407) and the same with the right ones. `TARGET_HOST` resolves only inside Squid, to the machine running the tests, and `password()` is the run's random proxy password. The Docker daemon has to run on that machine. It pulls `transport-proxy`, `deployment-test-support` and `uuid`.
- `transport-test-support` -- Send-path fixtures in `scalo::transport::test_support`. `shaped::ShapedSender` is a `TransportSender` whose call latency, per-record and per-KiB cost, confirmation window, all-or-nothing or per-record outcome, byte-capped queue, calls-in-flight cap and faults (slow, down, refuse a record, stall) are set by `ShapedConfig`, on tokio's clock so a paused-time test runs it in virtual time. `kafka_like()` and `grpc_like()` are the two presets, and `PRESETS_CALIBRATED` says whether their numbers came from the real transports. `delivery` holds the `DeliveryApproach` trait, its registry by name, and the memory-guard lease every approach takes for a batch. The `delivery_path` bench and `tests/delivery_invariants.rs` run on it. Pulls `transport`, `memory` and `futures-util`.
- `testcontainers` -- Builds scalo's real-broker tests, and with `secrets-vault` its OpenBao tests, which need a Docker daemon. Implies `transport-kafka-test-support`, which holds the image pin, and `transport-proxy-test-support`. They run on the run's shared broker and shared OpenBao, except a test that stops or pauses its broker, which holds one alone. nextest runs at most three of those at once, the `own-broker` test group in `.config/nextest.toml`. [tests/TESTING.md](../tests/TESTING.md) says which tests are core and which full.
