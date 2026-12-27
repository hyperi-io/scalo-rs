// Project:   scalo
// File:      examples/greeter/src/main.rs
// Purpose:   Example service with probes, metrics and a generated image
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A service that says hello, with config, logs, metrics and probes from scalo.

use axum::{Json, Router, extract::Path, routing::get};
use clap::Parser as _;
use scalo::cli::{CliError, CommonArgs, ServiceApp, ServiceRuntime, StandardCommand, VersionInfo};
use scalo::deployment::{DeploymentContract, PortContract};
use scalo::http_server::{HttpServer, HttpServerConfig};
use scalo::metrics::{Counter, MetricsManager};

#[derive(Debug, serde::Deserialize)]
#[serde(default)]
struct Config {
    greeting: String,
    http_port: u16,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            greeting: "Hello".into(),
            http_port: 8080,
        }
    }
}

/// Says hello.
#[derive(clap::Parser)]
struct Greeter {
    #[command(flatten)]
    common: CommonArgs,
    #[command(subcommand)]
    command: Option<StandardCommand>,
}

impl ServiceApp for Greeter {
    type Config = Config;

    fn name(&self) -> &'static str {
        "greeter"
    }

    fn env_prefix(&self) -> &'static str {
        "GREETER"
    }

    fn version_info(&self) -> VersionInfo {
        VersionInfo::new("greeter", env!("CARGO_PKG_VERSION"))
    }

    fn common_args(&self) -> &CommonArgs {
        &self.common
    }

    fn command(&self) -> Option<&StandardCommand> {
        self.command.as_ref()
    }

    fn load_config(&self, _path: Option<&str>) -> Result<Config, CliError> {
        // `run_app` has read the `--config` file and the environment by now.
        Ok(scalo::config::get().unmarshal()?)
    }

    async fn run_service(&self, config: Config, runtime: ServiceRuntime) -> Result<(), CliError> {
        let greetings = greetings(&runtime.metrics);
        let hello = move |Path(name): Path<String>| {
            greetings.increment(1);
            tracing::info!(name, "greeted");
            let message = format!("{}, {name}", config.greeting);
            std::future::ready(Json(serde_json::json!({ "message": message })))
        };
        // Kubernetes sets GREETER_PORT to a URL for a Service named greeter, so the setting isn't `port`.
        let server = HttpServer::new(HttpServerConfig {
            enable_health_endpoints: false,
            ..HttpServerConfig::new(format!("0.0.0.0:{}", config.http_port))
        });
        server
            .serve_with_shutdown(
                Router::new().route("/hello/{name}", get(hello)),
                runtime.shutdown.cancelled_owned(),
            )
            .await
            .map_err(|e| CliError::Service(e.to_string()))
    }

    fn register_metrics(&self, manager: &MetricsManager) {
        let _ = greetings(manager);
    }

    fn deployment_contract(&self) -> Option<DeploymentContract> {
        Some(DeploymentContract {
            app_name: "greeter".into(),
            env_prefix: "GREETER".into(),
            config_mount_path: "/config/settings.yaml".into(),
            image_registry: "localhost".into(),
            extra_ports: vec![PortContract::tcp("http", 8080)],
            default_config: Some(serde_json::json!({ "greeting": "Hello" })),
            ..DeploymentContract::default()
        })
    }
}

/// Registered here for the service and for the metrics manifest it generates.
fn greetings(manager: &MetricsManager) -> Counter {
    manager.counter("greetings_total", "Greetings sent")
}

#[tokio::main]
async fn main() -> Result<(), CliError> {
    scalo::cli::run_app(Greeter::parse()).await
}
