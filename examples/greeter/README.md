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

The ports, the health check and the start command come from `deployment_contract()`. Stop the service first, because the container takes the same ports. The image takes a Linux binary, so build it in the Rust container:

```bash
mkdir -p image
docker run --rm --pull always -u "$(id -u)" -v "$PWD":/greeter -w /greeter rust:1 cargo build --release --target-dir target/linux
cp target/linux/release/greeter image/
cargo run -- emit-dockerfile > image/Dockerfile
docker build -t greeter:local image
docker run --rm -p 127.0.0.1:8080:8080 -p 127.0.0.1:9090:9090 greeter:local
```

The image has no `settings.yaml` in it, so it says Hello. To give it one you have edited, add `-v "$PWD/settings.yaml":/config/settings.yaml:ro`.

## Run it on Kubernetes

With [kind](https://kind.sigs.k8s.io/) and kubectl installed, and the container stopped:

```bash
kind create cluster --name greeter
kind load docker-image greeter:local --name greeter
kubectl --context kind-greeter apply -f k8s.yaml
kubectl --context kind-greeter rollout status deployment/greeter
kubectl --context kind-greeter port-forward service/greeter 8080:8080
```

The same curl now answers from the pod. `kind delete cluster --name greeter` removes the cluster, and `docker image rm greeter:local` the image.

For a Helm chart, `cargo run -- generate-artefacts` writes `docs/deployment-contract.json`. Copy it to `files/contract.json` in a thin chart built on the [scalo-service chart](../../charts/scalo-service/README.md).

## Make it yours

Copy this directory and rename `greeter` in `Cargo.toml`, `src/main.rs`, `k8s.yaml` and the commands above, `GREETER` too. Then replace the `hello` route.
