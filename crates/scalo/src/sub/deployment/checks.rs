// Project:   scalo
// File:      crates/scalo/src/sub/deployment/checks.rs
// Purpose:   The contract check every generator that can refuse runs first
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The one check a contract passes before an artefact is generated from it.

use std::collections::{BTreeMap, BTreeSet};

use super::contract::{DeploymentContract, PortCondition, PortContract, WritablePath};
use super::error::DeploymentError;

/// The protocols Kubernetes takes on a container or Service port.
const KUBERNETES_PROTOCOLS: [&str; 3] = ["TCP", "UDP", "SCTP"];

/// The longest port name Kubernetes takes (an RFC 6335 `IANA_SVC_NAME`).
const MAX_PORT_NAME_LEN: usize = 15;

/// The longest Kubernetes Service name (an RFC 1035 label).
const MAX_APP_NAME_LEN: usize = 63;

/// Why a port of 0 is refused.
const PORT_ZERO: &str = "is 0, and Kubernetes takes a port of 1 to 65535";

/// The longest writable path name, so `writable-<name>` stays a 63-character volume name.
const MAX_WRITABLE_NAME_LEN: usize = 50;

impl DeploymentContract {
    /// Check that every artefact generated from this contract comes out valid.
    ///
    /// [`generate_container_manifest`](super::generate_container_manifest) and
    /// the `generate-artefacts` subcommand run it before writing anything.
    ///
    /// `app_name` is a Kubernetes Service name -- 1 to 63 lowercase letters,
    /// digits and inner hyphens, starting with a letter -- because every object
    /// the scalo-service chart renders is named after it.
    ///
    /// `image_registry` must be set: there is no default, and an image named
    /// without one resolves to Docker Hub's library namespace. `metrics_port`
    /// and every extra port are 1 to 65535.
    ///
    /// Each extra port needs a name Kubernetes takes -- 1 to 15 lowercase
    /// letters, digits and single inner hyphens, with at least one letter --
    /// and a protocol of TCP, UDP or SCTP in any case. No `when` path or value
    /// and no `bound_from` may hold a control character, because the generators
    /// print them onto one line and a newline there starts an instruction or a
    /// key of its own. KEDA left on needs a trigger to scale on, and a
    /// ScaledObject whose only trigger is CPU needs `min_replicas` of at least
    /// one, because KEDA's CPU scaler cannot wake a workload from zero. A
    /// `singleton` runs one pod, so it cannot leave KEDA on.
    ///
    /// Each writable path needs a unique name of 1 to 50 lowercase letters,
    /// digits and inner hyphens, a unique absolute path, and a claim size when
    /// it is persistent. Each hot path is a unique dotted path of letters,
    /// digits, `_` and `-` segments, and needs a config file. Each added
    /// capability is an upper-case Linux capability name such as `NET_ADMIN`.
    /// `openssl_conf` is empty or an absolute path a Dockerfile ENV line takes
    /// unquoted. Each add-on has a name of its own, an `https://` URL whose host
    /// is fixed, and a SHA-256 for each architecture it pins (see
    /// [`AddonBinary`](super::AddonBinary)). A `memory` profile has no zero figure, and its min, average
    /// and max bytes rise in that order. Every `x-scalo-dial` marker in `config_schema` is `big` or
    /// `small`, and every `$ref` the dial search follows resolves.
    ///
    /// # Errors
    ///
    /// [`DeploymentError::InvalidContract`] naming the first field at fault.
    pub fn validate(&self) -> Result<(), DeploymentError> {
        if let Some(fault) = app_name_fault(&self.app_name) {
            return Err(invalid(
                "app_name".to_string(),
                format!(
                    "{:?} {fault}, and every object the chart renders is named after it, so it \
                     must be a Kubernetes Service name: 1 to {MAX_APP_NAME_LEN} lowercase \
                     letters, digits and inner hyphens, starting with a letter",
                    self.app_name
                ),
            ));
        }
        if self.image_registry.trim().is_empty() {
            return Err(invalid(
                "image_registry".to_string(),
                "no registry is set, so the chart, compose file and container manifest would \
                 name an image nothing pushed. Set `image_registry` in the contract, or \
                 `deployment.image_registry` in the config cascade"
                    .to_string(),
            ));
        }
        if self.metrics_port == 0 {
            return Err(invalid("metrics_port".to_string(), PORT_ZERO.to_string()));
        }
        for (index, port) in self.extra_ports.iter().enumerate() {
            check_port(index, port)?;
        }
        self.check_writable_paths()?;
        self.check_hot_paths()?;
        if !self.openssl_conf.is_empty()
            && (!self.openssl_conf.starts_with('/')
                || self
                    .openssl_conf
                    .chars()
                    .any(|c| c.is_whitespace() || matches!(c, '"' | '\'' | '$' | '\\')))
        {
            return Err(invalid(
                "openssl_conf".to_string(),
                format!(
                    "{:?} must be empty or an absolute path with no space, quote, `$` or `\\`, \
                     because it is written into a Dockerfile ENV line",
                    self.openssl_conf
                ),
            ));
        }
        self.check_security()?;
        self.check_addons()?;
        self.check_apt_repos()?;
        if let Some((field, reason)) = self.memory.as_ref().and_then(super::MemoryProfile::fault) {
            return Err(invalid(format!("memory.{field}"), reason));
        }
        if let Some(schema) = &self.config_schema {
            super::dials(schema)
                .map_err(|e| invalid("config_schema".to_string(), e.to_string()))?;
        }
        if self.singleton && self.enabled_keda().is_some() {
            return Err(invalid(
                "keda".to_string(),
                "a singleton runs exactly one pod, so KEDA must be off; set `keda: None`"
                    .to_string(),
            ));
        }
        self.check_keda()
    }

    /// The `writable_paths` half of [`validate`](Self::validate).
    fn check_writable_paths(&self) -> Result<(), DeploymentError> {
        let mut names = BTreeSet::new();
        let mut paths = BTreeSet::new();
        for (index, writable) in self.writable_paths.iter().enumerate() {
            check_writable_path(index, writable)?;
            let field = |part: &str| format!("writable_paths[{}].{part}", writable.name);
            if !names.insert(writable.name.as_str()) {
                return Err(invalid(field("name"), "is declared twice".to_string()));
            }
            if !paths.insert(writable.path.trim_end_matches('/')) {
                return Err(invalid(
                    field("path"),
                    format!("{:?} is mounted by another writable path", writable.path),
                ));
            }
        }
        Ok(())
    }

    /// The `hot_paths` half of [`validate`](Self::validate).
    fn check_hot_paths(&self) -> Result<(), DeploymentError> {
        let mut seen = BTreeSet::new();
        for (index, path) in self.hot_paths.iter().enumerate() {
            let field = format!("hot_paths[{index}]");
            let named = path.split('.').all(|segment| {
                !segment.is_empty()
                    && segment
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            });
            if !named {
                return Err(invalid(
                    field,
                    format!(
                        "{path:?} is not a dotted config path of letters, digits, '_' and '-' \
                         segments, e.g. routing.rules"
                    ),
                ));
            }
            if !seen.insert(path.as_str()) {
                return Err(invalid(field, format!("{path:?} is listed twice")));
            }
        }
        if !self.hot_paths.is_empty() && self.config_mount_path.is_empty() {
            return Err(invalid(
                "hot_paths".to_string(),
                "names config paths, but the contract mounts no config file to reload them \
                 from. Set config_mount_path"
                    .to_string(),
            ));
        }
        Ok(())
    }

    /// The `addons` half of [`validate`](Self::validate).
    fn check_addons(&self) -> Result<(), DeploymentError> {
        let mut names = BTreeSet::from([self.binary()]);
        for (index, addon) in self.addons.iter().enumerate() {
            let label = if addon.name.is_empty() {
                index.to_string()
            } else {
                addon.name.clone()
            };
            if let Some((part, reason)) = addon.fault() {
                return Err(invalid(format!("addons[{label}].{part}"), reason));
            }
            if !names.insert(addon.name.as_str()) {
                return Err(invalid(
                    format!("addons[{label}].name"),
                    "is the app's binary or another add-on's name, and both install to \
                     /usr/local/bin"
                        .to_string(),
                ));
            }
        }
        Ok(())
    }

    /// The `native_deps.apt_repos` half of [`validate`](Self::validate).
    fn check_apt_repos(&self) -> Result<(), DeploymentError> {
        let mut lists = BTreeMap::new();
        for (index, repo) in self.native_deps.apt_repos.iter().enumerate() {
            let field = |part: &str| format!("native_deps.apt_repos[{index}].{part}");
            let pin = &repo.key_fingerprint;
            let hex = |b: u8| b.is_ascii_digit() || matches!(b, b'A'..=b'F');
            let whole = matches!(pin.len(), 40 | 64) && pin.bytes().all(hex);
            if !whole && !pin.is_empty() {
                return Err(invalid(
                    field("key_fingerprint"),
                    format!(
                        "{pin:?} is not a fingerprint: write the primary key's as uppercase hex \
                         with no spaces, or leave it empty to skip the check. It takes 40 or 64 \
                         digits"
                    ),
                ));
            }
            if !is_keyring_path(&repo.keyring) {
                return Err(invalid(
                    field("keyring"),
                    format!(
                        "{:?} is not a keyring path: write an absolute path ending in .gpg, such \
                         as /usr/share/keyrings/vendor.gpg. Each part takes letters, digits, \
                         \".\", \"_\" and \"-\", and can't start with a dot",
                        repo.keyring
                    ),
                ));
            }
            let list = std::path::Path::new(&repo.keyring).file_stem();
            if let Some(first) = lists.insert(list, index) {
                return Err(invalid(
                    field("keyring"),
                    format!(
                        "{:?} has the file name of native_deps.apt_repos[{first}]'s keyring, and \
                         each repo's sources list is named after it. Give each repo a keyring \
                         name of its own",
                        repo.keyring
                    ),
                ));
            }
        }
        Ok(())
    }

    /// The `security` half of [`validate`](Self::validate).
    fn check_security(&self) -> Result<(), DeploymentError> {
        for (index, capability) in self.security.capabilities_add.iter().enumerate() {
            let named = !capability.is_empty()
                && capability
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_');
            if !named {
                return Err(invalid(
                    format!("security.capabilities_add[{index}]"),
                    format!(
                        "{capability:?} is not a Linux capability name; write it upper case \
                         without the CAP_ prefix, e.g. NET_ADMIN"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// The KEDA half of [`validate`](Self::validate).
    fn check_keda(&self) -> Result<(), DeploymentError> {
        let Some(keda) = self.enabled_keda() else {
            return Ok(());
        };
        if keda.kafka_trigger.enabled {
            return Ok(());
        }
        if !keda.cpu_enabled {
            return Err(invalid(
                "keda".to_string(),
                "the Kafka lag trigger and the CPU trigger are both off, so KEDA would have \
                 nothing to scale on; set `keda: None` to turn autoscaling off"
                    .to_string(),
            ));
        }
        if keda.min_replicas == 0 {
            return Err(invalid(
                "keda.min_replicas".to_string(),
                "CPU is the only trigger, and KEDA's CPU scaler cannot wake a workload from \
                 zero; set min_replicas to 1 or more, or keep the Kafka lag trigger"
                    .to_string(),
            ));
        }
        Ok(())
    }
}

/// Check one extra port, naming it by index until its name is known to be printable.
fn check_port(index: usize, port: &PortContract) -> Result<(), DeploymentError> {
    if let Some(fault) = port_name_fault(&port.name) {
        return Err(invalid(
            format!("extra_ports[{index}].name"),
            format!(
                "{:?} {fault}, and Kubernetes takes a port name of 1 to {MAX_PORT_NAME_LEN} \
                 lowercase letters, digits and single inner hyphens, with at least one letter",
                port.name
            ),
        ));
    }
    let field = |part: &str| format!("extra_ports[{}].{part}", port.name);
    if port.port == 0 {
        return Err(invalid(field("port"), PORT_ZERO.to_string()));
    }
    if !KUBERNETES_PROTOCOLS
        .iter()
        .any(|known| port.protocol.eq_ignore_ascii_case(known))
    {
        return Err(invalid(
            field("protocol"),
            format!(
                "{:?} is not a protocol Kubernetes takes -- use TCP, UDP or SCTP",
                port.protocol
            ),
        ));
    }
    if let Some(text) = port
        .when
        .as_ref()
        .and_then(|when| condition_texts(when).find(|text| has_control(text)))
    {
        return Err(invalid(field("when"), holds_a_control_character(text)));
    }
    if let Some(path) = port.bound_from.as_deref().filter(|path| has_control(path)) {
        return Err(invalid(
            field("bound_from"),
            holds_a_control_character(path),
        ));
    }
    if has_control(&port.app_protocol) {
        return Err(invalid(
            field("app_protocol"),
            holds_a_control_character(&port.app_protocol),
        ));
    }
    Ok(())
}

/// Check one writable path, naming it by index until its name is known to be printable.
fn check_writable_path(index: usize, writable: &WritablePath) -> Result<(), DeploymentError> {
    if let Some(fault) = writable_name_fault(&writable.name) {
        return Err(invalid(
            format!("writable_paths[{index}].name"),
            format!(
                "{:?} {fault}, and a writable path name is 1 to {MAX_WRITABLE_NAME_LEN} \
                 lowercase letters, digits and inner hyphens",
                writable.name
            ),
        ));
    }
    let field = |part: &str| format!("writable_paths[{}].{part}", writable.name);
    if !writable.path.starts_with('/') || has_control(&writable.path) {
        return Err(invalid(
            field("path"),
            format!("{:?} is not an absolute path on one line", writable.path),
        ));
    }
    if writable.persistent && writable.size.trim().is_empty() {
        return Err(invalid(
            field("size"),
            "a persistent path needs a size for its claim, e.g. \"1Gi\"".to_string(),
        ));
    }
    for (part, text) in [
        ("size", &writable.size),
        ("size_limit", &writable.size_limit),
    ] {
        if has_control(text) {
            return Err(invalid(field(part), holds_a_control_character(text)));
        }
    }
    if let Some(text) = writable
        .when
        .as_ref()
        .and_then(|when| condition_texts(when).find(|text| has_control(text)))
    {
        return Err(invalid(field("when"), holds_a_control_character(text)));
    }
    Ok(())
}

/// Why `name` is not a writable path name, or `None` when it is one.
fn writable_name_fault(name: &str) -> Option<&'static str> {
    if name.is_empty() || name.len() > MAX_WRITABLE_NAME_LEN {
        return Some("is not 1 to 50 characters long");
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Some("holds a character other than a lowercase letter, a digit or '-'");
    }
    if name.starts_with('-') || name.ends_with('-') {
        return Some("starts or ends with '-'");
    }
    None
}

/// Why `name` is not a Kubernetes Service name, or `None` when it is one.
fn app_name_fault(name: &str) -> Option<&'static str> {
    if name.is_empty() || name.len() > MAX_APP_NAME_LEN {
        return Some("is not 1 to 63 characters long");
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Some("holds a character other than a lowercase letter, a digit or '-'");
    }
    if !name.starts_with(|c: char| c.is_ascii_lowercase()) {
        return Some("does not start with a lowercase letter");
    }
    if name.ends_with('-') {
        return Some("ends with '-'");
    }
    None
}

/// Why `name` is not a port name Kubernetes takes, or `None` when it is one.
fn port_name_fault(name: &str) -> Option<&'static str> {
    if name.is_empty() || name.len() > MAX_PORT_NAME_LEN {
        return Some("is not 1 to 15 characters long");
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return Some("holds a character other than a lowercase letter, a digit or '-'");
    }
    if !name.bytes().any(|b| b.is_ascii_lowercase()) {
        return Some("has no letter");
    }
    if name.starts_with('-') || name.ends_with('-') || name.contains("--") {
        return Some("starts or ends with '-', or has two in a row");
    }
    None
}

/// Every string a port condition carries: its path, then its value or values.
fn condition_texts(condition: &PortCondition) -> impl Iterator<Item = &str> {
    let values: &[String] = match condition {
        PortCondition::Enabled { .. } => &[],
        PortCondition::Equals { value, .. } => std::slice::from_ref(value),
        PortCondition::OneOf { values, .. } => values,
    };
    std::iter::once(condition.path()).chain(values.iter().map(String::as_str))
}

fn has_control(text: &str) -> bool {
    text.chars().any(char::is_control)
}

fn holds_a_control_character(text: &str) -> String {
    format!(
        "{text:?} holds a control character, which would break the line a generator prints \
         it on"
    )
}

fn invalid(field: String, reason: String) -> DeploymentError {
    DeploymentError::InvalidContract { field, reason }
}

/// Whether `path` matches `(/[A-Za-z0-9_-][A-Za-z0-9._-]*)+\.gpg`: a path the
/// shell, `COPY` and a sources list each read the same way. APT takes `.gpg` as
/// a binary key and skips a sources list whose name starts with a dot.
fn is_keyring_path(path: &str) -> bool {
    let is_part = |part: &str| {
        !part.is_empty()
            && !part.starts_with('.')
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    };
    path.strip_suffix(".gpg")
        .and_then(|path| path.strip_prefix('/'))
        .is_some_and(|parts| parts.split('/').all(is_part))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deployment::{
        HealthContract, ImageProfile, KedaContract, NativeDepsContract, OciLabels,
        ResourcesContract, SecurityContract, ServiceAccount,
    };

    fn contract() -> DeploymentContract {
        DeploymentContract {
            schema_version: crate::deployment::CONTRACT_SCHEMA_VERSION,
            app_name: "app".into(),
            binary_name: String::new(),
            description: String::new(),
            metrics_port: 9090,
            health: HealthContract::default(),
            env_prefix: "APP".into(),
            metric_prefix: "app".into(),
            config_mount_path: String::new(),
            image_registry: "registry.example.com".into(),
            extra_ports: vec![],
            unbound_listen_paths: vec![],
            entrypoint_args: vec![],
            secrets: vec![],
            default_config: None,
            depends_on: vec![],
            keda: None,
            base_image: "debian:trixie-slim".into(),
            native_deps: NativeDepsContract::default(),
            image_profile: ImageProfile::default(),
            oci_labels: OciLabels::default(),
            config_schema: None,
            capabilities: vec![],
            writable_paths: vec![],
            termination_grace_seconds: 45,
            resources: ResourcesContract::default(),
            security: SecurityContract::default(),
            singleton: false,
            service_account: ServiceAccount::Own,
            hot_paths: vec![],
            openssl_conf: crate::deployment::DEFAULT_OPENSSL_CONF.to_string(),
            addons: Vec::new(),
            memory: None,
        }
    }

    fn refused_field(contract: &DeploymentContract) -> String {
        match contract.validate() {
            Err(DeploymentError::InvalidContract { field, .. }) => field,
            other => panic!("the contract passed: {other:?}"),
        }
    }

    #[test]
    fn hot_paths_are_dotted_unique_and_need_a_config_file() {
        let mut c = contract();
        c.config_mount_path = "/etc/app/config.yaml".into();
        c.hot_paths = vec!["rules".into(), "routing.source-rules".into()];
        c.validate().unwrap();

        for (paths, field) in [
            (vec!["rules", "rules"], "hot_paths[1]"),
            (vec!["routing..rules"], "hot_paths[0]"),
            (vec!["rules."], "hot_paths[0]"),
            (vec!["a b"], "hot_paths[0]"),
            (vec![""], "hot_paths[0]"),
        ] {
            c.hot_paths = paths.iter().map(|p| (*p).to_string()).collect();
            assert_eq!(refused_field(&c), field, "{paths:?}");
        }

        c.hot_paths = vec!["rules".into()];
        c.config_mount_path = String::new();
        assert_eq!(refused_field(&c), "hot_paths");
    }

    /// `openssl_conf` is empty or a path a Dockerfile ENV line takes unquoted.
    #[test]
    fn openssl_conf_is_empty_or_a_plain_absolute_path() {
        let mut c = contract();
        for good in ["", "/tmp/scalo-openssl.cnf", "/var/run/app/openssl.cnf"] {
            c.openssl_conf = good.into();
            c.validate().unwrap();
        }
        for bad in [
            "tmp/openssl.cnf",
            "/tmp/open ssl.cnf",
            "/tmp/$HOME.cnf",
            "/tmp/\"x\".cnf",
            "/tmp/a\\b.cnf",
        ] {
            c.openssl_conf = bad.into();
            assert_eq!(refused_field(&c), "openssl_conf", "{bad:?}");
        }
    }

    /// A memory profile passes with rising figures, and one no bench run writes
    /// is refused at the field at fault.
    #[test]
    fn a_memory_profile_no_bench_writes_is_refused() {
        use crate::deployment::{BenchLoad, MemoryProfile, MemoryReading};

        let good = MemoryProfile {
            min_bytes: 10,
            avg_bytes: 20,
            max_bytes: 30,
            load: BenchLoad {
                records_per_second: 5000,
                record_bytes: 1024,
                sources: 1,
            },
            warmup_seconds: 0,
            window_seconds: 120,
            samples: 120,
            reading: MemoryReading::ProcStatus,
            sustained_records_per_second: Some(4990),
            process_rss_bytes: Some(25),
        };
        let mut c = contract();
        c.memory = Some(good.clone());
        c.validate().unwrap();

        let faults: [(fn(&mut MemoryProfile), &str); 10] = [
            (|p| p.min_bytes = 0, "memory.min_bytes"),
            (|p| p.avg_bytes = 5, "memory.avg_bytes"),
            (|p| p.max_bytes = 15, "memory.avg_bytes"),
            (|p| p.window_seconds = 0, "memory.window_seconds"),
            (|p| p.samples = 0, "memory.samples"),
            (
                |p| p.load.records_per_second = 0,
                "memory.load.records_per_second",
            ),
            (|p| p.load.record_bytes = 0, "memory.load.record_bytes"),
            (|p| p.load.sources = 0, "memory.load.sources"),
            (
                |p| p.sustained_records_per_second = Some(0),
                "memory.sustained_records_per_second",
            ),
            (
                |p| p.process_rss_bytes = Some(0),
                "memory.process_rss_bytes",
            ),
        ];
        for (fault, field) in faults {
            let mut profile = good.clone();
            fault(&mut profile);
            c.memory = Some(profile);
            assert_eq!(refused_field(&c), field);
        }
    }

    #[test]
    fn writable_paths_with_good_names_and_paths_pass() {
        let mut c = contract();
        c.writable_paths = vec![
            WritablePath::new("spool", "/var/lib/app/spool").size_limit("2Gi"),
            WritablePath::new("state-2", "/var/lib/app/state").persistent("5Gi"),
        ];
        c.validate().unwrap();
    }

    #[test]
    fn a_bad_writable_path_is_refused_with_its_field() {
        let cases = [
            (
                WritablePath::new("Spool", "/spool"),
                "writable_paths[0].name",
            ),
            (
                WritablePath::new("-spool", "/spool"),
                "writable_paths[0].name",
            ),
            (WritablePath::new("", "/spool"), "writable_paths[0].name"),
            (
                WritablePath::new("a".repeat(51), "/spool"),
                "writable_paths[0].name",
            ),
            (
                WritablePath::new("spool", "spool"),
                "writable_paths[spool].path",
            ),
            (
                WritablePath::new("spool", "/sp\nool"),
                "writable_paths[spool].path",
            ),
            (
                WritablePath::new("spool", "/spool").persistent(""),
                "writable_paths[spool].size",
            ),
            (
                WritablePath::new("spool", "/spool").when(PortCondition::Enabled {
                    path: "config.a\nb".into(),
                }),
                "writable_paths[spool].when",
            ),
        ];
        for (writable, field) in cases {
            let mut c = contract();
            c.writable_paths = vec![writable.clone()];
            assert_eq!(refused_field(&c), field, "{writable:?}");
        }
    }

    #[test]
    fn a_writable_name_or_path_declared_twice_is_refused() {
        let mut c = contract();
        c.writable_paths = vec![
            WritablePath::new("spool", "/a"),
            WritablePath::new("spool", "/b"),
        ];
        assert_eq!(refused_field(&c), "writable_paths[spool].name");
        c.writable_paths = vec![
            WritablePath::new("one", "/data/"),
            WritablePath::new("two", "/data"),
        ];
        assert_eq!(refused_field(&c), "writable_paths[two].path");
    }

    #[test]
    fn a_singleton_cannot_leave_keda_on() {
        let mut c = contract();
        c.singleton = true;
        c.keda = Some(KedaContract::default());
        assert_eq!(refused_field(&c), "keda");
        c.keda = None;
        c.validate().unwrap();
    }

    /// KEDA left on needs a trigger, and KEDA's CPU scaler cannot wake a
    /// workload from zero, so CPU alone refuses a minimum of zero.
    #[test]
    fn keda_needs_a_trigger_and_cpu_alone_cannot_scale_from_zero() {
        let cpu_only = KedaContract::default()
            .with_kafka_trigger(crate::deployment::KafkaLagTrigger::disabled());
        let mut c = contract();

        let mut keda = cpu_only.clone();
        keda.cpu_enabled = false;
        c.keda = Some(keda);
        assert_eq!(refused_field(&c), "keda");

        let mut keda = cpu_only.clone();
        keda.min_replicas = 0;
        c.keda = Some(keda);
        assert_eq!(refused_field(&c), "keda.min_replicas");

        c.keda = Some(cpu_only);
        c.validate().unwrap();

        // With the Kafka lag trigger on, lag wakes the workload from zero.
        c.keda = Some(KedaContract {
            min_replicas: 0,
            ..KedaContract::default()
        });
        c.validate().unwrap();
    }

    #[test]
    fn an_added_capability_must_be_a_capability_name() {
        let mut c = contract();
        c.security.capabilities_add = vec!["NET_ADMIN".into()];
        c.validate().unwrap();
        for bad in ["net_admin", "CAP NET", ""] {
            c.security.capabilities_add = vec![bad.into()];
            assert_eq!(refused_field(&c), "security.capabilities_add[0]", "{bad:?}");
        }
    }

    #[test]
    fn a_dial_marker_outside_the_tiers_is_refused() {
        let mut c = contract();
        c.config_schema = Some(serde_json::json!({
            "properties": { "rows": { "type": "integer", "x-scalo-dial": "big" } }
        }));
        c.validate().unwrap();
        c.config_schema = Some(serde_json::json!({
            "properties": { "rows": { "type": "integer", "x-scalo-dial": "huge" } }
        }));
        assert_eq!(refused_field(&c), "config_schema");
    }

    #[test]
    fn a_control_character_in_an_app_protocol_is_refused() {
        let mut c = contract();
        c.extra_ports = vec![PortContract::tcp("grpc", 6000).app_protocol("h2c\nx")];
        assert_eq!(refused_field(&c), "extra_ports[grpc].app_protocol");
    }

    #[test]
    fn an_app_name_is_checked_as_a_service_name() {
        for good in [
            "app",
            "my-app",
            "a",
            "event-receiver",
            "app2",
            "a--b",
            &"a".repeat(63),
        ] {
            assert_eq!(app_name_fault(good), None, "{good:?}");
        }
        for bad in [
            "",
            &"a".repeat(64),
            "My-app",
            "my_app",
            "my.app",
            "1app",
            "-app",
            "app-",
            "app\n",
            "my app",
        ] {
            assert!(app_name_fault(bad).is_some(), "{bad:?} passed");
        }
    }

    #[test]
    fn a_port_of_zero_is_refused() {
        let mut c = contract();
        c.metrics_port = 0;
        assert_eq!(refused_field(&c), "metrics_port");
        c.metrics_port = 9090;
        c.extra_ports = vec![PortContract::tcp("http", 0)];
        assert_eq!(refused_field(&c), "extra_ports[http].port");
    }

    #[test]
    fn a_control_character_in_a_size_limit_names_size_limit() {
        let mut c = contract();
        c.writable_paths = vec![WritablePath::new("spool", "/spool").size_limit("2G\ni")];
        assert_eq!(refused_field(&c), "writable_paths[spool].size_limit");
    }

    #[test]
    fn a_contract_whose_app_name_is_not_a_service_name_is_refused() {
        let mut c = contract();
        c.app_name = "Event_Stage".into();
        assert_eq!(refused_field(&c), "app_name");
        c.app_name = "event-stage".into();
        c.validate().unwrap();
    }

    #[test]
    fn a_port_name_is_checked_as_kubernetes_checks_it() {
        for good in [
            "http",
            "grpc",
            "syslog-udp",
            "a",
            "h2c",
            "web-api-2",
            "abcdefghijklmno",
        ] {
            assert_eq!(port_name_fault(good), None, "{good:?}");
        }
        for bad in [
            "",
            "abcdefghijklmnop",
            "Web",
            "web_api",
            "web.api",
            "8080",
            "-web",
            "web-",
            "we--b",
            "web\n",
            "web api",
        ] {
            assert!(port_name_fault(bad).is_some(), "{bad:?} passed");
        }
    }

    #[test]
    fn every_string_a_condition_carries_is_checked() {
        fn texts(condition: &PortCondition) -> Vec<&str> {
            condition_texts(condition).collect()
        }
        assert_eq!(
            texts(&PortCondition::Enabled {
                path: "config.a".into()
            }),
            ["config.a"]
        );
        assert_eq!(
            texts(&PortCondition::Equals {
                path: "config.a".into(),
                value: "on".into()
            }),
            ["config.a", "on"]
        );
        assert_eq!(
            texts(&PortCondition::OneOf {
                path: "config.a".into(),
                values: vec!["x".into(), "y".into()]
            }),
            ["config.a", "x", "y"]
        );
    }

    /// A sound add-on passes, and each add-on rule names `addons[<name>].<field>`.
    #[test]
    fn add_ons_are_checked_and_named() {
        let tool = crate::deployment::addon::tests::addon();
        let mut ok = contract();
        ok.addons = vec![tool.clone()];
        ok.validate().unwrap();

        let rows: [(&str, fn(&mut DeploymentContract), &str); 4] = [
            (
                "no checksum",
                |c| c.addons[0].sha256.clear(),
                "addons[tool].sha256",
            ),
            (
                "http",
                |c| c.addons[0].url_template = "http://dl.example.com/t".into(),
                "addons[tool].url_template",
            ),
            (
                "the app's own name",
                |c| c.addons[0].name = "app".into(),
                "addons[app].name",
            ),
            (
                "a second add-on of one name",
                |c| c.addons.push(c.addons[0].clone()),
                "addons[tool].name",
            ),
        ];
        for (what, change, field) in rows {
            let mut bad = contract();
            bad.addons = vec![tool.clone()];
            change(&mut bad);
            assert_eq!(refused_field(&bad), field, "{what}");
        }
    }

    /// Each APT repo needs a keyring name of its own and a pin that can match.
    #[test]
    fn apt_repos_are_checked_and_numbered() {
        let repo = |keyring: &str, pin: &str| crate::deployment::AptRepoContract {
            key_url: "https://apt.vendor.example/archive.key".into(),
            keyring: keyring.into(),
            url: "https://apt.vendor.example/deb".into(),
            codename: String::new(),
            key_fingerprint: pin.into(),
            packages: vec![],
            install_env: BTreeMap::default(),
        };
        let pin = "0123456789ABCDEF0123456789ABCDEF01234567";
        let mut ok = contract();
        ok.native_deps.apt_repos = vec![repo("/k/a.gpg", pin), repo("/k/b.gpg", "")];
        ok.validate().unwrap();

        for (what, second, field) in [
            ("one keyring", repo("/k/a.gpg", pin), "keyring"),
            (
                "one name in two folders",
                repo("/etc/a.gpg", pin),
                "keyring",
            ),
            (
                "lowercase",
                repo("/k/b.gpg", &pin.to_lowercase()),
                "key_fingerprint",
            ),
            ("spaces", repo("/k/b.gpg", "0123 4567"), "key_fingerprint"),
            (
                "a short id",
                repo("/k/b.gpg", "89ABCDEF"),
                "key_fingerprint",
            ),
        ] {
            let mut bad = contract();
            bad.native_deps.apt_repos = vec![repo("/k/a.gpg", pin), second];
            let want = format!("native_deps.apt_repos[1].{field}");
            assert_eq!(refused_field(&bad), want, "{what}");
        }
    }

    #[test]
    fn a_keyring_is_a_plain_absolute_gpg_path() {
        for good in [
            "/usr/share/keyrings/vendor.gpg",
            "/v.gpg",
            "/a-b/_c/d.1.gpg",
        ] {
            assert!(is_keyring_path(good), "{good}");
        }
        for bad in [
            "",
            "/",
            "/.gpg",
            "vendor.gpg",
            "/k/",
            "/usr/share/keyrings",
            "/k/vendor.asc",
            "/k/.v.gpg",
            "/.k/v.gpg",
            "/a/../b/v.gpg",
            "//v.gpg",
            "/k/v .gpg",
            "/k/v\n.gpg",
            "/k/$(id).gpg",
            "/k/\u{e9}.gpg",
        ] {
            assert!(!is_keyring_path(bad), "{bad:?}");
        }
    }
}
