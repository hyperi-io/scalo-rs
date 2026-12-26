# Greeter

A small HTTP service with config, logs, metrics, health probes and a generated Dockerfile. All of its code is in [src/main.rs](src/main.rs).

## Run it

You need [Rust](https://rustup.rs/) 1.100 or later. From a clone of scalo-rs:

```bash
cd examples/greeter
cargo run
```

Ask it for a greeting from another terminal:

```bash
curl http://localhost:8080/hello/Kay
```

```json
{"message":"Hello, Kay"}
```

## Change the greeting

The greeting is in `settings.yaml`. An environment variable beats the file. Stop the service with Ctrl+C and start it again:

```bash
GREETER_GREETING=Kia-ora cargo run
```

`GREETER_HTTP_PORT` moves the public port the same way. `cargo run -- config-check` prints the config it would run with and exits.

## Look at the probes and metrics

Probes and metrics listen on port 9090. The public port never serves them:

```bash
curl http://localhost:8080/hello/Kay
curl http://localhost:9090/livez
curl http://localhost:9090/readyz
curl http://localhost:9090/metrics | grep greetings_total
```

## Build the image

The ports, the health check and the start command come from `deployment_contract()`. The image takes a Linux binary, so build it in the Rust container:

```bash
mkdir -p image
docker run --rm -u "$(id -u)" -v "$PWD":/greeter -w /greeter rust:1 cargo build --release --target-dir target/linux
cp target/linux/release/greeter image/
cargo run -- emit-dockerfile > image/Dockerfile
docker build -t greeter:local image
docker run --rm -p 8080:8080 -p 9090:9090 greeter:local
```

The image has no `settings.yaml` in it, so it says Hello. To give it one, add `-v ./settings.yaml:/config/settings.yaml:ro`.

## Run it on Kubernetes

With [kind](https://kind.sigs.k8s.io/) and kubectl installed:

```bash
kind create cluster --name greeter
kind load docker-image greeter:local --name greeter
kubectl apply -f k8s.yaml
kubectl rollout status deployment/greeter
kubectl port-forward service/greeter 8080:8080
```

The same curl now answers from the pod. `kind delete cluster --name greeter` removes it all.

For a Helm chart with autoscaling, `cargo run -- generate-artefacts` writes the contract that the [scalo-service chart](../../charts/scalo-service/README.md) reads.

## Make it yours

Copy this directory, rename `greeter` in `Cargo.toml` and `src/main.rs`, and replace the `hello` route.
