// Project:   scalo
// File:      crates/scalo/tests/artefact_commands.rs
// Purpose:   The artefact subcommands, read off a real process
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `metrics-manifest`, `generate-artefacts` and `config-schema` run the way a
//! service binary runs them: in a process of their own, so what they print is read off real
//! stdout and stderr, and the config cascade installs fresh for each command.
//!
//! The test binary re-runs itself as that process. A test finding
//! [`PROBE_ARGS`] in its environment is the re-run: it runs the probe service
//! on those arguments and returns.

#![cfg(all(feature = "cli-service", feature = "deployment"))]

use std::path::Path;
use std::process::{Command, Output};

use clap::Parser;
use scalo::cli::{CliError, CommonArgs, ServiceApp, ServiceRuntime, StandardCommand, VersionInfo};
use scalo::config::{ConfigError, ConfigOptions};
use scalo::deployment::{
    DEFAULT_BASE_IMAGE, DeploymentContract, HealthContract, ImageProfile, NativeDepsContract,
    OciLabels, base_image_from_cascade,
};

/// The probe's command lines, one argument per line and a blank line between
/// two, set only in the re-run.
const PROBE_ARGS: &str = "ARTEFACT_PROBE_ARGS";

/// A base image no default produces, so finding it proves the cascade was read.
const CONFIGURED_BASE_IMAGE: &str = "registry.example/base:configured";

#[derive(Parser)]
#[command(name = "artefact-probe")]
struct ProbeCli {
    #[command(flatten)]
    common: CommonArgs,

    #[command(subcommand)]
    command: Option<StandardCommand>,
}

/// A service whose contract reads its base image from the config cascade, as a
/// real one does.
struct ProbeApp {
    cli: ProbeCli,
}

impl ServiceApp for ProbeApp {
    type Config = ();

    fn name(&self) -> &'static str {
        "artefact-probe"
    }

    fn env_prefix(&self) -> &'static str {
        "ARTEFACT_PROBE"
    }

    fn version_info(&self) -> VersionInfo {
        VersionInfo::new("artefact-probe", "1.2.3")
    }

    fn common_args(&self) -> &CommonArgs {
        &self.cli.common
    }

    fn command(&self) -> Option<&StandardCommand> {
        self.cli.command.as_ref()
    }

    /// Installs the cascade, then reads it whole, which is where a settings
    /// file that is not YAML fails.
    fn load_config(&self, path: Option<&str>) -> Result<(), CliError> {
        let dir =
            path.ok_or_else(|| CliError::Config("the probe is always given --config".into()))?;
        match scalo::config::setup(ConfigOptions {
            config_paths: vec![dir.into()],
            ..ConfigOptions::default()
        }) {
            Ok(()) | Err(ConfigError::AlreadyInitialised) => {}
            Err(e) => return Err(CliError::Config(e.to_string())),
        }
        scalo::config::get()
            .unmarshal::<serde_json::Value>()
            .map(drop)
            .map_err(|e| CliError::Config(e.to_string()))
    }

    fn run_service(
        &self,
        _config: (),
        _runtime: ServiceRuntime,
    ) -> impl Future<Output = Result<(), CliError>> + Send {
        std::future::ready(Ok(()))
    }

    fn deployment_contract(&self) -> Option<DeploymentContract> {
        Some(DeploymentContract {
            schema_version: 3,
            app_name: "artefact-probe".into(),
            binary_name: String::new(),
            description: String::new(),
            metrics_port: 9090,
            health: HealthContract::default(),
            env_prefix: "ARTEFACT_PROBE".into(),
            metric_prefix: String::new(),
            config_mount_path: "/etc/artefact-probe/config.yaml".into(),
            image_registry: "ghcr.io/example".into(),
            extra_ports: vec![],
            unbound_listen_paths: vec![],
            entrypoint_args: vec![],
            secrets: vec![],
            default_config: None,
            depends_on: vec![],
            keda: None,
            base_image: base_image_from_cascade(),
            native_deps: NativeDepsContract::default(),
            image_profile: ImageProfile::Production,
            oci_labels: OciLabels::default(),
            config_schema: None,
            capabilities: vec![],
            writable_paths: vec![],
            termination_grace_seconds: 45,
            resources: scalo::deployment::ResourcesContract::default(),
            security: scalo::deployment::SecurityContract::default(),
            singleton: false,
            service_account: scalo::deployment::ServiceAccount::Own,
            hot_paths: vec![],
            openssl_conf: scalo::deployment::DEFAULT_OPENSSL_CONF.to_string(),
            addons: Vec::new(),
            memory: None,
        })
    }
}

/// In the re-run, run the probe on the arguments it was handed and say so;
/// anywhere else, do nothing.
fn ran_as_probe() -> bool {
    let Ok(args) = std::env::var(PROBE_ARGS) else {
        return false;
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime for the probe");
    for command in args.split("\n\n") {
        let command_line = std::iter::once("artefact-probe").chain(command.lines());
        let app = ProbeApp {
            cli: ProbeCli::try_parse_from(command_line).expect("the probe's own arguments parse"),
        };
        runtime
            .block_on(scalo::cli::run_app(app))
            .expect("the command succeeds");
    }
    true
}

/// What one probe process wrote to its two streams.
struct Streams {
    stdout: String,
    stderr: String,
}

/// Re-run this test binary as the probe, on `config` and each of `commands` in
/// one process, with `envs` set.
fn rerun(test: &str, config: &Path, commands: &[&[&str]], envs: &[(&str, &Path)]) -> Output {
    let command_lines: Vec<String> = commands
        .iter()
        .map(|args| [&["--config", path_str(config)], *args].concat().join("\n"))
        .collect();
    Command::new(std::env::current_exe().expect("the test binary"))
        .args([test, "--exact", "--nocapture", "--test-threads=1"])
        .env(PROBE_ARGS, command_lines.join("\n\n"))
        .envs(envs.iter().copied())
        .output()
        .expect("the test binary re-runs")
}

/// [`rerun`] on a command that succeeds, and what it wrote.
fn probe(test: &str, config: &Path, args: &[&str]) -> Streams {
    succeeded(&rerun(test, config, &[args], &[]))
}

fn succeeded(output: &Output) -> Streams {
    let streams = Streams {
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
    };
    assert!(
        output.status.success(),
        "the probe failed:\n{}\n{}",
        streams.stdout,
        streams.stderr
    );
    streams
}

/// The pretty JSON document in a probe's stdout, from its opening brace to its
/// closing line, with the trailing newline an artefact file ends in.
///
/// The harness prints the test's name on the line the document starts on, so
/// the document is found by its first brace rather than by a line of its own.
fn printed_json(stdout: &str) -> String {
    let start = stdout
        .find('{')
        .unwrap_or_else(|| panic!("no JSON document on stdout:\n{stdout}"));
    let mut json = String::new();
    for line in stdout[start..].lines() {
        json.push_str(line);
        json.push('\n');
        if line == "}" {
            return json;
        }
    }
    panic!("an unterminated JSON document on stdout:\n{stdout}");
}

fn settings_dir(settings: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("config tempdir");
    std::fs::write(dir.path().join("settings.yaml"), settings).expect("write settings.yaml");
    dir
}

fn path_str(path: &Path) -> &str {
    path.to_str().expect("a UTF-8 tempdir")
}

fn read(dir: &Path, name: &str) -> String {
    std::fs::read_to_string(dir.join(name)).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// `metrics-manifest` prints exactly the file `generate-artefacts` writes, and
/// a second run prints the same bytes: nothing in it is stamped per run.
#[test]
fn metrics_manifest_prints_what_generate_artefacts_writes() {
    const TEST: &str = "metrics_manifest_prints_what_generate_artefacts_writes";
    if ran_as_probe() {
        return;
    }
    let config = settings_dir("metrics:\n  namespace: probe\n");
    let out = tempfile::tempdir().expect("artefact tempdir");

    let first = printed_json(&probe(TEST, config.path(), &["metrics-manifest"]).stdout);
    let second = printed_json(&probe(TEST, config.path(), &["metrics-manifest"]).stdout);
    probe(
        TEST,
        config.path(),
        &["generate-artefacts", "--output-dir", path_str(out.path())],
    );
    let written = read(out.path(), "metrics-manifest.json");

    assert_eq!(first, second, "two runs printed different manifests");
    assert_eq!(first, written, "stdout and the written file differ");
    let manifest: serde_json::Value = serde_json::from_str(&written).expect("JSON");
    assert_eq!(
        manifest["registered_at"], "",
        "an offline manifest is not stamped"
    );
    assert_eq!(manifest["namespace"], "probe", "the cascade was read");
}

/// The contract is built after the config loads, so what it reads from the
/// cascade is the service's config rather than the defaults.
#[test]
fn the_contract_follows_the_config_cascade() {
    const TEST: &str = "the_contract_follows_the_config_cascade";
    if ran_as_probe() {
        return;
    }
    let config = settings_dir(&format!(
        "deployment:\n  base_image: \"{CONFIGURED_BASE_IMAGE}\"\n"
    ));
    let out = tempfile::tempdir().expect("artefact tempdir");

    probe(
        TEST,
        config.path(),
        &["generate-artefacts", "--output-dir", path_str(out.path())],
    );

    let contract: serde_json::Value =
        serde_json::from_str(&read(out.path(), "deployment-contract.json")).expect("JSON");
    assert_eq!(contract["base_image"], CONFIGURED_BASE_IMAGE);
    assert!(
        read(out.path(), "Dockerfile.runtime").contains(CONFIGURED_BASE_IMAGE),
        "the runtime stage builds on the configured base"
    );
}

/// A config that does not load is named on stderr, and every artefact is still
/// written from the defaults.
#[test]
fn a_config_that_does_not_load_is_warned_about_and_artefacts_still_written() {
    const TEST: &str = "a_config_that_does_not_load_is_warned_about_and_artefacts_still_written";
    if ran_as_probe() {
        return;
    }
    let config = settings_dir("deployment: [unclosed\n");
    let out = tempfile::tempdir().expect("artefact tempdir");

    let streams = probe(
        TEST,
        config.path(),
        &["generate-artefacts", "--output-dir", path_str(out.path())],
    );

    assert!(
        streams.stderr.contains("[warn] config did not load"),
        "no warning on stderr:\n{}",
        streams.stderr
    );
    assert_eq!(
        streams.stderr.matches("config did not load").count(),
        1,
        "the config is loaded once per command:\n{}",
        streams.stderr
    );
    for name in [
        "metrics-manifest.json",
        "deployment-contract.json",
        "container-manifest.json",
        "Dockerfile.runtime",
    ] {
        assert!(out.path().join(name).is_file(), "{name} not written");
    }
    let contract: serde_json::Value =
        serde_json::from_str(&read(out.path(), "deployment-contract.json")).expect("JSON");
    assert_eq!(contract["base_image"], DEFAULT_BASE_IMAGE);
}

/// `config-schema` loads the config as `generate-artefacts` does: a config that
/// does not load is named on stderr once, and the command still succeeds.
#[test]
fn config_schema_loads_the_config_and_survives_a_broken_one() {
    const TEST: &str = "config_schema_loads_the_config_and_survives_a_broken_one";
    if ran_as_probe() {
        return;
    }
    let broken = settings_dir("deployment: [unclosed\n");
    let out = tempfile::tempdir().expect("artefact tempdir");

    let streams = probe(
        TEST,
        broken.path(),
        &["config-schema", "--dir", path_str(out.path())],
    );
    assert_eq!(
        streams.stderr.matches("config did not load").count(),
        1,
        "the config is loaded once, and its failure named:\n{}",
        streams.stderr
    );

    let good = settings_dir("metrics:\n  namespace: probe\n");
    let streams = probe(
        TEST,
        good.path(),
        &["config-schema", "--dir", path_str(out.path())],
    );
    assert!(
        !streams.stderr.contains("config did not load"),
        "a config that loads draws no warning:\n{}",
        streams.stderr
    );
}

/// `generate-artefacts` writes no ArgoCD Application, whatever the cascade
/// says about one: the scalo-service chart deploys from the contract.
#[test]
fn generate_artefacts_writes_no_argocd_application() {
    const TEST: &str = "generate_artefacts_writes_no_argocd_application";
    if ran_as_probe() {
        return;
    }
    let config = settings_dir(
        "deployment:\n  argocd:\n    repo_url: https://git.example.com/team/artefact-probe\n",
    );
    let out = tempfile::tempdir().expect("artefact tempdir");

    let streams = probe(
        TEST,
        config.path(),
        &["generate-artefacts", "--output-dir", path_str(out.path())],
    );

    assert!(
        !out.path().join("argocd-application.yaml").exists(),
        "an Application was written"
    );
    assert!(
        !streams.stderr.contains("argocd"),
        "stderr still names ArgoCD:\n{}",
        streams.stderr
    );
    assert!(out.path().join("deployment-contract.json").is_file());
}

/// With `OPENSSL_CONF` naming a missing file scalo can't write, as on a
/// read-only filesystem, each command that only prints or writes artefacts
/// still reads the config, and `config-check` fails as `run` would, also after
/// one of them in the same process. A file others can write fails every command.
#[cfg(feature = "transport-kafka")]
#[test]
fn an_unwritable_floor_file_stops_no_artefact_command() {
    const TEST: &str = "an_unwritable_floor_file_stops_no_artefact_command";
    if ran_as_probe() {
        return;
    }
    let config = settings_dir(&format!(
        "deployment:\n  base_image: \"{CONFIGURED_BASE_IMAGE}\"\n"
    ));
    let out = tempfile::tempdir().expect("artefact tempdir");
    let dir = path_str(out.path());
    let artefact_commands: [&[&str]; 6] = [
        &["config-schema", "--dir", dir],
        &["generate-artefacts", "--output-dir", dir],
        &["metrics-manifest"],
        &["emit-contract"],
        &["emit-dockerfile"],
        &["emit-compose"],
    ];
    let refused = |commands: &[&[&str]], floor: &Path| {
        let output = rerun(TEST, config.path(), commands, &[("OPENSSL_CONF", floor)]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains("OPENSSL_CONF names a TLS floor file"),
            "{commands:?}:\n{stderr}"
        );
    };

    let unwritable = out.path().join("no-such-dir").join("floor.cnf");
    for args in artefact_commands {
        let output = rerun(
            TEST,
            config.path(),
            &[args],
            &[("OPENSSL_CONF", &unwritable)],
        );
        let streams = succeeded(&output);
        assert!(
            !streams.stderr.contains("config did not load"),
            "{args:?} fell back to the defaults:\n{}",
            streams.stderr
        );
    }
    let contract: serde_json::Value =
        serde_json::from_str(&read(out.path(), "deployment-contract.json")).expect("JSON");
    assert_eq!(contract["base_image"], CONFIGURED_BASE_IMAGE);
    refused(&[&["config-check"]], &unwritable);

    let first = tempfile::tempdir().expect("artefact tempdir");
    let generate: &[&str] = &["generate-artefacts", "--output-dir", path_str(first.path())];
    refused(&[generate, &["config-check"]], &unwritable);
    assert!(
        first.path().join("deployment-contract.json").is_file(),
        "generate-artefacts ran before config-check failed in the same process"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let open = out.path().join("open.cnf");
        std::fs::write(&open, "openssl_conf = site\n").expect("write open.cnf");
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o666)).expect("chmod");
        for args in artefact_commands {
            refused(&[args], &open);
        }
    }
}
