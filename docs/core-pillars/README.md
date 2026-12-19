# Core pillars

The seven pillars a service built on `run_app` gets. `run_app` starts them before `run_service` runs. `config` and `logger` are default features, and `cli-service` adds `health`, `metrics`, `shutdown` and `lifecycle`. `metrics` brings `otel-tracing` with it.

These are singletons on purpose: a service has one config, one log stream, one
metrics registry. Making them global removes the wiring that every service
would otherwise write, identically, and get subtly wrong.

- [config.md](config.md) -- 7-layer cascade, YAML rules, section registry, flat-env bridge
- [config-reload.md](config-reload.md) -- hot reload and the `/config` endpoint
- [managed-config.md](managed-config.md) -- opt-in Group Policy and MDM config layer
- [logging.md](logging.md) -- tracing setup, JSON/text autodetect, writer queue, flood control
- [masking.md](masking.md) -- field-name and text masking, hashed tokens, scrub options, credentials in text
- [metrics.md](metrics.md) -- Prometheus exporter, endpoints, OTel mode
- [metrics-manifest.md](metrics-manifest.md) -- the manifest catalogue and counting each series once
- [transport-metrics.md](transport-metrics.md) -- transport throughput, outage and acknowledgement series
- [tracing.md](tracing.md) -- OTel, W3C traceparent, transport propagation
- [health.md](health.md) -- `HealthRegistry`, `/livez` / `/readyz`
- [shutdown.md](shutdown.md) -- `CancellationToken`, K8s pre-stop delay, then the drain
- [lifecycle.md](lifecycle.md) -- idle until configured: `WorkState`, the gate, `pipeline_idle`

Start with [../auto-wiring.md](../auto-wiring.md) if you want to know what is
wired automatically and what you still have to call yourself.
