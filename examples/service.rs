// Project:   scalo
// File:      examples/service.rs
// Purpose:   A small service that writes its own Dockerfile
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A service that logs a greeting until it's told to stop, and writes the files
//! that deploy it.
//!
//! ```bash
//! cargo run --example service --features cli-service,deployment
//! HELLO__GREETING=gday cargo run --example service --features cli-service,deployment
//! cargo run --example service --features cli-service,deployment -- emit-dockerfile
//! cargo run --example service --features cli-service,deployment -- generate-artefacts --output-dir ci
//! ```
//!
//! While it runs, `curl localhost:9090/metrics` and `curl localhost:9090/readyz`
//! answer. Ctrl-C stops it.

use std::time::Duration;

use clap::Parser;
use scalo::cli::{
    CliError, CommonArgs, ServiceApp, ServiceRuntime, StandardCommand, VersionInfo, run_app,
};
use scalo::config::flat_env::{ApplyFlatEnv, Normalize};
use scalo::deployment::DeploymentContract;
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
#[serde(default)]
struct HelloConfig {
    greeting: String,
    interval_secs: u64,
}

impl Default for HelloConfig {
    fn default() -> Self {
        Self {
            greeting: "hello".into(),
            interval_secs: 5,
        }
    }
}

// `HELLO__GREETING` works without this. It's for one-underscore names.
impl ApplyFlatEnv for HelloConfig {
    fn apply_flat_env(&mut self, _prefix: &str) {}
}

impl Normalize for HelloConfig {}

#[derive(Parser)]
struct Hello {
    #[command(flatten)]
    common: CommonArgs,
    #[command(subcommand)]
    command: Option<StandardCommand>,
}

impl ServiceApp for Hello {
    type Config = HelloConfig;

    fn name(&self) -> &'static str {
        "hello"
    }

    fn env_prefix(&self) -> &'static str {
        "HELLO"
    }

    fn version_info(&self) -> VersionInfo {
        VersionInfo::new("hello", env!("CARGO_PKG_VERSION"))
    }

    fn common_args(&self) -> &CommonArgs {
        &self.common
    }

    fn command(&self) -> Option<&StandardCommand> {
        self.command.as_ref()
    }

    fn load_config(&self, path: Option<&str>) -> Result<HelloConfig, CliError> {
        scalo::config::load_typed(path, self.env_prefix()).map_err(CliError::from)
    }

    async fn run_service(
        &self,
        config: HelloConfig,
        runtime: ServiceRuntime,
    ) -> Result<(), CliError> {
        let mut tick = tokio::time::interval(Duration::from_secs(config.interval_secs.max(1)));
        loop {
            tokio::select! {
                () = runtime.shutdown.cancelled() => return Ok(()),
                _ = tick.tick() => tracing::info!(greeting = %config.greeting, "tick"),
            }
        }
    }

    fn deployment_contract(&self) -> Option<DeploymentContract> {
        Some(contract())
    }
}

/// What the Dockerfile and the Kubernetes chart are made from.
fn contract() -> DeploymentContract {
    DeploymentContract {
        app_name: "hello".into(),
        description: "Logs a greeting".into(),
        env_prefix: "HELLO".into(),
        metric_prefix: "hello".into(),
        config_mount_path: "/etc/hello/config.yaml".into(),
        image_registry: "registry.example.com/team".into(),
        ..DeploymentContract::default()
    }
}

#[tokio::main]
async fn main() -> Result<(), CliError> {
    run_app(Hello::parse()).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_dockerfile_runs_the_service() {
        let dockerfile = scalo::deployment::generate_dockerfile(&contract(), None).unwrap();
        for line in [
            "FROM ",
            "ENTRYPOINT ",
            "EXPOSE 9090",
            "HEALTHCHECK ",
            "USER ",
        ] {
            assert!(dockerfile.contains(line), "no {line}in\n{dockerfile}");
        }
        assert!(dockerfile.contains("/hello"), "{dockerfile}");
    }

    #[test]
    fn the_commands_parse() {
        for args in [
            &["hello"][..],
            &["hello", "emit-dockerfile"],
            &["hello", "generate-artefacts", "--output-dir", "ci"],
        ] {
            assert!(Hello::try_parse_from(args).is_ok(), "{args:?}");
        }
    }
}
