// Project:   scalo
// File:      crates/scalo/tests/service_start.rs
// Purpose:   What a real service does and logs from its start to its first ready answer
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A service started with a low open-file limit raises it, names what keeps
//! `/readyz` at 503, and logs a task's panic as one masked line.
//!
//! The test binary re-runs itself as that service. A test finding
//! [`PROBE_CONFIG`] in its environment is the re-run.

#![cfg(all(unix, feature = "cli-service", feature = "logger"))]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use clap::Parser;
use scalo::cli::{CliError, CommonArgs, ServiceApp, ServiceRuntime, VersionInfo};
use scalo::health::{HealthRegistry, HealthStatus};
use scalo::metrics::ReadinessFn;
use serde_json::Value;

/// The probe's settings file, set only in the re-run.
const PROBE_CONFIG: &str = "START_PROBE_CONFIG";

/// The soft and hard limits the probe starts with.
const LIMITS: (u64, u64) = (256, 4096);

#[derive(Parser)]
#[command(name = "start-probe")]
struct ProbeCli {
    #[command(flatten)]
    common: CommonArgs,
}

struct ProbeApp {
    cli: ProbeCli,
    address: String,
    is_ready: Arc<AtomicBool>,
}

impl ServiceApp for ProbeApp {
    type Config = ();

    fn name(&self) -> &'static str {
        "start-probe"
    }

    fn env_prefix(&self) -> &'static str {
        "START_PROBE"
    }

    fn version_info(&self) -> VersionInfo {
        VersionInfo::new("start-probe", "1.2.3")
    }

    fn common_args(&self) -> &CommonArgs {
        &self.cli.common
    }

    fn load_config(&self, _path: Option<&str>) -> Result<(), CliError> {
        Ok(())
    }

    fn readiness_check(&self, _config: &()) -> Option<ReadinessFn> {
        let is_ready = Arc::clone(&self.is_ready);
        Some(Arc::new(move || is_ready.load(Ordering::Relaxed)))
    }

    async fn run_service(&self, _config: (), _runtime: ServiceRuntime) -> Result<(), CliError> {
        let database = Arc::clone(&self.is_ready);
        HealthRegistry::register("database", move || {
            if database.load(Ordering::Relaxed) {
                HealthStatus::Healthy
            } else {
                HealthStatus::Unhealthy
            }
        });
        for _ in 0..3 {
            let answer = self.get("/readyz").await;
            assert!(answer.starts_with("HTTP/1.1 503"), "{answer}");
            let body = answer.lines().last();
            assert_eq!(body, Some(r#"{"status":"not_ready"}"#), "{answer}");
        }
        self.is_ready.store(true, Ordering::Relaxed);
        for _ in 0..3 {
            let answer = self.get("/readyz").await;
            assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        }
        let task = tokio::spawn(async { panic!("a task ends, password=hunter2") });
        assert!(task.await.is_err());
        // The process gauges come with the first refresh.
        let mut most = None;
        while most.is_none() && cfg!(target_os = "linux") {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let scraped = self.get("/metrics").await;
            most = scraped
                .lines()
                .find_map(|line| line.strip_prefix("process_max_fds "))
                .map(ToString::to_string);
        }
        println!("\nmost {}", most.unwrap_or_default());
        Ok(())
    }
}

impl ProbeApp {
    /// The whole answer to one GET of the metrics listener.
    async fn get(&self, path: &'static str) -> String {
        let address = self.address.clone();
        let asked = tokio::task::spawn_blocking(move || {
            let mut socket = TcpStream::connect(&address)?;
            let request =
                format!("GET {path} HTTP/1.1\r\nHost: probe\r\nConnection: close\r\n\r\n");
            socket.write_all(request.as_bytes())?;
            let mut answer = String::new();
            socket.read_to_string(&mut answer)?;
            Ok::<String, std::io::Error>(answer)
        });
        asked.await.expect("the request ends").expect("an answer")
    }
}

/// In the re-run, run the probe and say so. Anywhere else, do nothing.
fn ran_as_probe() -> bool {
    let Ok(settings) = std::env::var(PROBE_CONFIG) else {
        return false;
    };
    let address = format!("127.0.0.1:{}", scalo_testkit::free_port());
    let command_line = [
        "start-probe",
        "--config",
        &settings,
        "--log-format",
        "json",
        "--metrics-addr",
        &address,
    ];
    let app = ProbeApp {
        cli: ProbeCli::try_parse_from(command_line).expect("the probe's own arguments parse"),
        address: address.clone(),
        is_ready: Arc::default(),
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime for the probe")
        .block_on(scalo::cli::run_app(app))
        .expect("the probe ends by itself");
    true
}

/// Run the probe with `settings` added to its config, and return the limit it
/// reported and its log.
fn probe(settings: &str) -> (Option<u64>, Vec<Value>) {
    let dir = tempfile::tempdir().expect("config dir");
    let path = dir.path().join("settings.yaml");
    let quiet = "metrics:\n  update_interval_secs: 1\n  otel:\n    enabled: false\n\
                 otel_tracing:\n  enabled: false\nversion_check:\n  enabled: false\n";
    std::fs::write(&path, format!("{quiet}{settings}")).expect("write settings.yaml");
    let (soft, hard) = LIMITS;
    let ended = Command::new("sh")
        .args([
            "-c",
            r#"ulimit -Sn "$0" && ulimit -Hn "$1" && shift && exec "$@""#,
        ])
        .args([soft.to_string(), hard.to_string()])
        .arg(std::env::current_exe().expect("the test binary"))
        .args([TEST, "--exact", "--nocapture", "--test-threads=1"])
        .env(PROBE_CONFIG, &path)
        .env("PRESTOP_DELAY_SECS", "0")
        .env_remove("RUST_BACKTRACE")
        .env_remove("RUST_LOG")
        .env_remove("LOG_LEVEL")
        .output()
        .expect("the test binary re-runs");
    let stdout = String::from_utf8_lossy(&ended.stdout);
    let stderr = String::from_utf8_lossy(&ended.stderr);
    assert!(ended.status.success(), "{stdout}\n{stderr}");
    assert!(!stderr.contains("hunter2"), "{stderr}");
    let most = stdout
        .lines()
        .find_map(|line| line.strip_prefix("most ")?.parse().ok());
    let log = stderr
        .lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}")))
        .collect();
    (most, log)
}

const TEST: &str = "a_service_raises_its_limit_and_names_what_is_not_ready";

#[test]
fn a_service_raises_its_limit_and_names_what_is_not_ready() {
    if ran_as_probe() {
        return;
    }
    let (soft, hard) = LIMITS;
    for (settings, limit) in [("", hard), ("open_files:\n  raise_limit: false\n", soft)] {
        let (most, log) = probe(settings);
        let with = |level: &str, text: &str| -> Vec<&Value> {
            log.iter()
                .filter(|line| line["level"] == level)
                .filter(|line| {
                    let message = line["fields"]["message"].as_str();
                    message.is_some_and(|message| message.contains(text))
                })
                .collect()
        };
        if cfg!(target_os = "linux") {
            assert_eq!(most, Some(limit), "{settings}");
        }
        let raised = with("INFO", "raised the open-file limit");
        assert_eq!(raised.len(), usize::from(limit == hard), "{settings}");
        for line in raised {
            assert_eq!(line["fields"]["from"], soft, "{line}");
            assert_eq!(line["fields"]["to"], hard, "{line}");
        }

        let unhealthy = with("WARN", "a component is unhealthy");
        assert_eq!(unhealthy.len(), 1, "{log:#?}");
        assert_eq!(unhealthy[0]["fields"]["component"], "database");
        let back = with("INFO", "failed readiness is back");
        assert_eq!(back.len(), 1, "{log:#?}");
        assert_eq!(back[0]["fields"]["component"], "database");
        assert_eq!(with("WARN", "the app's readiness check fails").len(), 1);
        assert_eq!(with("INFO", "readiness check passes again").len(), 1);

        let panics = with("ERROR", "a task ends");
        assert_eq!(panics.len(), 1, "{log:#?}");
        assert_eq!(panics[0]["target"], "panic");
        assert_eq!(panics[0]["filename"], file!());
    }
}
