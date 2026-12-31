# Features outside full

These features are left out of `full` because they are diagnostic, smoke-test or specialty features. Enable them explicitly when you need them. The feature tree is in [feature-flags.md](feature-flags.md).

## Diagnostics and tools

`top` and `worker-msgpack` belong in an app and `deployment-smoke` and `dangerous-diagnostics` belong in a test or a debugging session.

- `deployment-smoke` -- Runs `docker build` + `docker run` on the generated Dockerfile as part of tests. Needs a Docker daemon.
- `worker-msgpack` -- MsgPack payload decoding in the `BatchEngine` parse stage (`rmpv`).
- `top` -- The `ratatui` TUI metrics dashboard. Pulls `cli-service`, `grippo/format-prometheus` (reads the scrape) and `grippo/strmatch` (the filter).
- `dangerous-diagnostics` -- `dump_effective_unredacted()`, the effective config with no redaction, for one-off operator debugging. Off in every shipping build.

## WebAssembly

`wasm` is the runtime and the other two add test guests and an OCI pull on top of it.

- `wasm` -- `scalo::wasm`: WebAssembly component plugins on the wasmtime LTS that [`Cargo.toml`](../crates/scalo/Cargo.toml) pins, under CPU, memory, table, stack and import caps, loaded only when a trusted signer signed them, unless `allow_unsigned` is set. Pulls `wasmtime` with Cranelift, `wasmtime-wasi`, `sigstore-verify`, `sha2`, `arc-swap` and `metrics-core`. Out of `full` because it adds a compiler to the build. See [api/wasm.md](api/wasm.md).
- `wasm-test-support` -- `wasm` plus `wat` so tests can write guests as WAT. Never in a shipping build.
- `wasm-oci` -- `wasm` plus `scalo::wasm::oci`, which pulls a plugin's `.wasm` and signature layers from an OCI registry over HTTPS. Pulls `oci-client` and its reqwest TLS stack on the aws-lc-rs provider. Out of `full`. Nothing calls the pull by default. See [api/wasm.md](api/wasm.md#pulling-from-a-registry).

## Deployment test support

`deployment-test-support` adds test helpers for consumer suites: tool probes, kind clusters and `assert_peak_memory`. A test's peak resident set fails over the contract's memory limit and warns over its request, read from `ResourcesContract`. No test hard-codes a budget. `assert_peak_memory_of` judges a peak the caller measured, for a child process. With `transport` + `worker-batch` it adds the delivery conformance harness ([deployment/conformance.md](deployment/conformance.md)).

On Unix it adds `test_support::shared_service`: one container per backing service per test run. The first nextest process creates it and every other joins by name. A watcher removes it once the run's nextest process exits. Ports bind the daemon host's loopback. An ssh daemon gets an `ssh -L` tunnel per port. A remote `tcp://` daemon is refused without `HYPERI_TEST_DOCKER_BIND`.

Containers are named under `HYPERI_TEST_CONTAINER_PREFIX` (else `<repo>-test`). They carry labels for their owner's host, PID namespace, pid and start time. A create sweeps a dead owner's containers. It sweeps another host's only once their 4 h lease lapses. `start_alone` starts one a test holds by itself. `container_name` and `test_name!` name it. `lookup` and `pets_allowed` read the `HYPERI_TEST_*` settings from the environment, the project `.env` and the file `HYPERI_TEST_ENV_FILE` names. The feature pulls `dotenvy` and `tempfile`.

## Transport test support

These features give tests a real broker, a real proxy or send-path fixtures.

- `transport-kafka-test-support` -- Kafka fixtures for a consumer's tests, Unix only, in `scalo::transport::kafka::test_support`. Enable it on a dev-dependency. It pulls `transport-kafka`, `deployment-test-support`, `tempfile` and tokio's `process`. It needs a Docker daemon when the tests run. It holds:
  - `KAFKA_IMAGE`, the one pinned `apache/kafka` image, as `image:tag@digest`.
  - `kafka_tag()` for `testcontainers-modules`.
  - `require_docker()`, which skips without Docker locally and fails when `CI` is set.
  - `shared_kafka(suite)`, the run's one PLAINTEXT broker through `shared_service`.
  - `kafka_spec(host_port)` for a broker a test holds alone.
  - `TlsBroker`, a single-node broker with TLS, mTLS, SASL_SSL SCRAM-SHA-512, TLS 1.2-only and TLS 1.3-only listeners and the certificates for them. It is driven through the docker CLI and named for the suite.
- `transport-proxy-test-support` -- A real Squid for proxy tests, Unix only, in `scalo::transport::proxy::squid`. `Squid::shared()` is the run's one container through `shared_service`. It gives a URL for a proxy that opens any tunnel, one that opens port 443 only (403), one that wants credentials (407) and the same with the right ones. `TARGET_HOST` resolves only inside Squid, to the machine running the tests. `password()` is the run's random proxy password. The Docker daemon has to run on that machine. It pulls `transport-proxy`, `deployment-test-support` and `uuid`.
- `transport-test-support` -- Send-path fixtures in `scalo::transport::test_support`. `shaped::ShapedSender` is a `TransportSender` on tokio's clock. A paused-time test runs it in virtual time. `ShapedConfig` sets its call latency, per-record and per-KiB cost, confirmation window and outcome (all-or-nothing or per-record). It also sets the byte-capped queue, the calls-in-flight cap and the faults (slow, down, refuse a record, stall). `kafka_like()` and `grpc_like()` are the two presets. `PRESETS_CALIBRATED` says whether their numbers came from the real transports. `delivery` holds the `DeliveryApproach` trait, its registry by name and the memory-guard lease every approach takes for a batch. The `delivery_path` bench and `crates/scalo/tests/delivery_invariants.rs` run on it. Pulls `transport`, `memory` and `futures-util`.
- `testcontainers` -- Builds scalo's real-broker tests and with `secrets-vault` its OpenBao tests, which need a Docker daemon. Implies `transport-kafka-test-support` (which holds the image pin) and `transport-proxy-test-support`. They run on the run's shared broker and shared OpenBao. A test that stops or pauses its broker holds one alone. nextest runs at most three of those at once, the `own-broker` test group in `.config/nextest.toml`. [crates/scalo/tests/TESTING.md](../crates/scalo/tests/TESTING.md) says which tests are core and which full.

## Logging and grippo

The `full` list in `crates/scalo/Cargo.toml` leaves these five out.

- `logger-phone` -- `logger` + phone numbers masked by value in log lines, through grippo's `scrub-phone`. Its `rlibphonenumber` crate needs `protoc` at build time.
- `grippo-format-http` -- grippo's HTTP request and response parser.
- `grippo-format-prometheus` -- grippo's Prometheus text exposition parser.
- `grippo-tokio` -- `grippo::framing::tokio`, a tokio-util codec and async forms of the framing I/O helpers.
- `grippo-windows` -- A Windows command line split into arguments as the C runtime and PowerShell read it.

The modules each grippo feature adds are in [pipeline/grippo.md](pipeline/grippo.md).
