// Project:   scalo
// File:      crates/scalo/src/sub/cli/commands.rs
// Purpose:   Standard CLI subcommands for data-plane services
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Standard subcommands shared across all data-plane services.
//!
//! Every data-plane service gets `run`, `version`, and `config-check` for free.
//! The `top` subcommand is available when the `top` feature is enabled.

// clap would print a doc comment here as the description of every app that embeds
// the enum, so only rustdoc sees it.
#[cfg_attr(
    doc,
    doc = "Standard subcommands provided by scalo.

Apps embed these via `#[command(flatten)]` in their own subcommand enum:

```rust,ignore
use clap::Subcommand;
use scalo::cli::StandardCommand;

#[derive(Subcommand)]
enum Commands {
    #[command(flatten)]
    Standard(StandardCommand),
    // App-specific subcommands here
}
```"
)]
#[derive(Debug, Clone, clap::Subcommand)]
pub enum StandardCommand {
    /// Start the service (default if no subcommand given).
    Run,

    /// Print version information and exit.
    Version,

    /// Validate configuration and exit.
    #[command(name = "config-check")]
    ConfigCheck,

    /// Print metrics manifest JSON and exit.
    ///
    /// Outputs the full metric catalogue (names, types, labels, groups, buckets)
    /// for this service. Use in CI to generate `docs/metrics-manifest.json`.
    #[command(name = "metrics-manifest")]
    MetricsManifest,

    /// Generate all CI artefacts and exit.
    ///
    /// Produces metrics manifest, deployment contract, and container spec
    /// in the specified output directory. Use in CI post-build:
    /// `my-service generate-artefacts --output-dir docs/`
    #[command(name = "generate-artefacts")]
    GenerateArtefacts(GenerateArtefactsArgs),

    /// Print the full Dockerfile for the deployment contract and exit.
    ///
    /// The same text `generate_dockerfile` renders, to stdout, so CI and a
    /// checked-in Dockerfile drift test read one source:
    /// `my-service emit-dockerfile > Dockerfile`
    #[command(name = "emit-dockerfile")]
    EmitDockerfile,

    /// Print the Docker Compose service fragment for the deployment contract
    /// and exit.
    #[command(name = "emit-compose")]
    EmitCompose,

    /// Print the deployment contract JSON and exit.
    ///
    /// The bytes `generate-artefacts` writes to `deployment-contract.json`,
    /// without the memory profile.
    #[command(name = "emit-contract")]
    EmitContract,

    /// Emit the reflectable config artefacts and exit.
    ///
    /// Writes `config-schema.{json,yaml}` + `capability-catalog.{json,yaml}`
    /// derived from the app's `Config` and capability catalog into the target
    /// directory (scalo-rs#6). Also produced by `generate-artefacts`. Use to
    /// refresh the committed contract. A drift test then keeps it honest:
    /// `my-service config-schema --dir docs/`
    #[command(name = "config-schema")]
    ConfigSchema(ConfigSchemaArgs),

    /// Measure the service's memory under the standard load and exit.
    ///
    /// Runs the app's `ServiceApp::bench_pipeline` between an in-memory source
    /// offering the load and a sink that discards what arrives, samples the
    /// process's memory over the window, and writes the profile JSON that
    /// `generate-artefacts --memory-profile` puts in the contract. Needs the
    /// `bench-memory` feature, and exits non-zero for an app with no bench
    /// pipeline: `my-service bench-memory --output ci/memory-profile.json`
    #[command(name = "bench-memory")]
    BenchMemory(BenchMemoryArgs),

    /// Live metrics dashboard in the terminal: a sortable table polled from the
    /// service's Prometheus `/metrics` endpoint.
    #[cfg(feature = "top")]
    Top(TopArgs),

    /// TLS profiles and the names a TLS exception takes.
    #[cfg(feature = "tls")]
    #[command(subcommand)]
    Tls(TlsCommand),
}

/// The `tls` subcommands.
#[cfg(feature = "tls")]
#[derive(Debug, Clone, clap::Subcommand)]
pub enum TlsCommand {
    /// Print each profile's lists, every name each exception axis takes, and
    /// what each preset adds, then exit.
    Names,
}

/// Arguments for the `generate-artefacts` subcommand.
#[derive(Debug, Clone, clap::Args)]
pub struct GenerateArtefactsArgs {
    /// Output directory for generated artefacts.
    #[arg(long = "output-dir", default_value = "docs")]
    pub output_dir: String,

    /// A profile `bench-memory` wrote, put in the contract as its `memory`
    /// block. Without it the contract has none.
    #[arg(long = "memory-profile")]
    pub memory_profile: Option<String>,
}

/// Arguments for the `bench-memory` subcommand. The defaults are the standard
/// load, and the profile records whatever a run used.
#[derive(Debug, Clone, clap::Args)]
pub struct BenchMemoryArgs {
    /// JSON records a second offered to the pipeline, across all sources.
    #[arg(
        long = "records-per-second",
        default_value_t = 5000,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub records_per_second: u64,

    /// Bytes in each record, 16 to 16 MiB.
    #[arg(
        long = "record-bytes",
        default_value_t = 1024,
        value_parser = clap::value_parser!(u64).range(16..=16_777_216)
    )]
    pub record_bytes: u64,

    /// Producers feeding the source at once, each offering an even share of
    /// the rate. No more than the records a second.
    #[arg(
        long = "sources",
        default_value_t = 1,
        value_parser = clap::value_parser!(u32).range(1..=1024)
    )]
    pub sources: u32,

    /// Seconds the load runs before the first sample.
    #[arg(long = "warmup-seconds", default_value_t = 30)]
    pub warmup_seconds: u32,

    /// Seconds the samples span.
    #[arg(
        long = "window-seconds",
        default_value_t = 120,
        value_parser = clap::value_parser!(u32).range(1..)
    )]
    pub window_seconds: u32,

    /// Milliseconds between samples, no more than the window.
    #[arg(
        long = "sample-interval-ms",
        default_value_t = 1000,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub sample_interval_ms: u64,

    /// File the profile JSON is written to.
    #[arg(long = "output", default_value = "memory-profile.json")]
    pub output: String,
}

/// Arguments for the `config-schema` subcommand.
#[derive(Debug, Clone, clap::Args)]
pub struct ConfigSchemaArgs {
    /// Output directory for the config artefacts (`config-schema.*`,
    /// `capability-catalog.*`).
    #[arg(long = "dir", default_value = "docs")]
    pub dir: String,
}

/// Arguments for the `top` subcommand.
#[cfg(feature = "top")]
#[derive(Debug, Clone, clap::Args)]
pub struct TopArgs {
    /// Metrics endpoint URL to poll.
    #[arg(
        long = "metrics-url",
        env = "METRICS_URL",
        default_value = "http://127.0.0.1:9090/metrics"
    )]
    pub metrics_url: String,

    /// Poll interval in seconds.
    #[arg(long = "interval", default_value = "2")]
    pub interval: u64,

    /// Single scrape: print metrics to stdout and exit (no TUI).
    #[arg(long = "once")]
    pub once: bool,

    /// Output as JSON (implies --once).
    #[arg(long = "json")]
    pub json: bool,

    /// Show only metrics whose name matches this regex.
    #[arg(long = "filter", short = 'f')]
    pub filter: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_standard_command_variants() {
        // Verify the enum variants exist and are constructible
        let _ = StandardCommand::Run;
        let _ = StandardCommand::Version;
        let _ = StandardCommand::ConfigCheck;
    }

    /// `--help` describes the app, in its own words or not at all.
    #[test]
    fn an_app_keeps_its_own_description() {
        use clap::CommandFactory as _;

        /// Loads records.
        #[derive(clap::Parser)]
        struct Described {
            #[command(flatten)]
            _common: crate::cli::CommonArgs,
            #[command(subcommand)]
            _command: Option<StandardCommand>,
        }
        #[derive(clap::Parser)]
        struct Bare {
            #[command(subcommand)]
            _command: Option<StandardCommand>,
        }

        for (command, about) in [
            (Described::command(), Some("Loads records")),
            (Bare::command(), None),
        ] {
            assert_eq!(
                command.get_about().map(ToString::to_string).as_deref(),
                about
            );
            assert_eq!(command.get_long_about().map(ToString::to_string), None);
        }
    }

    /// The `emit-*` names are what the fleet's own commands were called.
    #[test]
    fn emit_commands_parse_under_their_fleet_names() {
        use clap::Parser;

        #[derive(clap::Parser)]
        struct Cli {
            #[command(subcommand)]
            command: StandardCommand,
        }

        for (arg, want) in [
            ("emit-dockerfile", "EmitDockerfile"),
            ("emit-compose", "EmitCompose"),
            ("emit-contract", "EmitContract"),
        ] {
            let cli = Cli::try_parse_from(["probe", arg]).expect(arg);
            assert_eq!(format!("{:?}", cli.command), want, "{arg}");
        }
    }
}
