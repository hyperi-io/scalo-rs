// Project:   scalo
// File:      src/deployment/contract.rs
// Purpose:   Deployment contract types
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Deployment contract types.

use serde::{Deserialize, Serialize};

use super::AddonBinary;
use super::error::DeploymentError;
use super::keda::KedaContract;
use super::native_deps::NativeDepsContract;

/// Container image profile -- controls what goes into the generated Dockerfile.
///
/// Both profiles use the same linking strategy (dynamic). The difference is
/// optimisation level, debug tooling, and image metadata.
///
/// # Image tags
///
/// The profile sets what goes into the image, not its tag. The release
/// pipeline tags images:
///
/// | Build | Tags | Example |
/// |-------|------|---------|
/// | Release channel | `:v<version>`, `:latest`, `:sha-<short>` | `myapp:v1.15.0` |
/// | Pre-GA channel | `:v<version>-<channel>`, `:sha-<short>` | `myapp:v1.15.0-beta` |
/// | Branch dev image | `:branch-<slug>`, `:branch-<slug>-sha-<short>` | `myapp:branch-fix-x` |
///
/// Version tags carry the `v`. There is no `-dev` tag: a `Development` image
/// is built from its own Dockerfile where it is needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum ImageProfile {
    /// Minimal production image -- stripped binary, no debug tools.
    #[default]
    Production,
    /// Development image -- includes diagnostic tools (bash, strace, tcpdump,
    /// procps, dnsutils, net-tools). Same binary, same linking.
    Development,
}

/// The contract schema version this crate writes and reads.
///
/// The JSON Schema for it ships as
/// `charts/scalo-service/schema/deployment-contract.v4.schema.json`.
pub const CONTRACT_SCHEMA_VERSION: u32 = 4;

/// Deployment-facing contract points derived from the app config cascade.
///
/// Apps build this from their `Config::default()`. `validate_dockerfile`
/// compares a Dockerfile against these values, the generation functions create
/// the Dockerfile, Compose fragment and container manifest from scratch, and
/// the scalo-service library chart renders the Kubernetes objects from the
/// serialised contract.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct DeploymentContract {
    /// Contract schema version. A reader refuses a version it does not support.
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,

    /// Application name (e.g., "my-app") -- matched against Chart.yaml `name`.
    /// Every object the chart renders is named after it, so it is a Kubernetes
    /// Service name: 1 to 63 lowercase letters, digits and inner hyphens,
    /// starting with a letter.
    #[cfg_attr(
        feature = "config-schema",
        schemars(regex(pattern = r"^[a-z]([-a-z0-9]{0,61}[a-z0-9])?$"))
    )]
    pub app_name: String,

    /// Binary name (e.g., "my-app"). Defaults to app_name if empty.
    #[serde(default)]
    pub binary_name: String,

    /// One-line description for Chart.yaml.
    #[serde(default)]
    pub description: String,

    /// Metrics/health listen port (e.g., 9090), 1 to 65535.
    #[cfg_attr(feature = "config-schema", schemars(range(min = 1)))]
    pub metrics_port: u16,

    /// Health probe endpoint paths.
    pub health: HealthContract,

    /// Environment variable prefix (e.g., "MY_APP").
    /// Used with `__` nesting for figment config cascade.
    pub env_prefix: String,

    /// Prometheus metric namespace/prefix (e.g., "loader").
    pub metric_prefix: String,

    /// Config file mount path (e.g., "/etc/my-app/config.yaml"). Empty means
    /// the app reads no config file, so no ConfigMap is mounted.
    #[serde(default)]
    pub config_mount_path: String,

    /// Container registry base the image is pushed to and pulled from (e.g.,
    /// "registry.example.com/team"). Required: there is no default, and
    /// [`validate`](Self::validate) refuses an empty value. Read it from the
    /// cascade with [`image_registry_from_cascade`](super::image_registry_from_cascade).
    #[serde(default)]
    pub image_registry: String,

    /// Additional ports beyond metrics (e.g., HTTP data port for receiver).
    #[serde(default)]
    pub extra_ports: Vec<PortContract>,

    /// `default_config` listen paths that need no port, e.g. the bind address
    /// of a client that only sends. Waives them from
    /// [`undeclared_listeners`](Self::undeclared_listeners). No generated
    /// artefact changes with it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unbound_listen_paths: Vec<String>,

    /// Default ENTRYPOINT args (e.g., `["--config", "/etc/my-app/config.yaml"]`).
    #[serde(default)]
    pub entrypoint_args: Vec<String>,

    /// Secret groups injected from K8s Secrets.
    #[serde(default)]
    pub secrets: Vec<SecretGroupContract>,

    /// App-specific config YAML for values.yaml (serialised as serde_json::Value).
    #[serde(default)]
    pub default_config: Option<serde_json::Value>,

    /// Docker Compose service dependencies (e.g., `["kafka", "clickhouse"]`).
    #[serde(default)]
    pub depends_on: Vec<String>,

    /// KEDA autoscaling contract (None if KEDA not used).
    pub keda: Option<KedaContract>,

    /// Base container image for the runtime stage.
    #[serde(default = "default_base_image")]
    pub base_image: String,

    /// Runtime native dependencies for the container image.
    ///
    /// Use [`NativeDepsContract::for_scalo_features`] to auto-populate from
    /// scalo feature flags. The Dockerfile generator emits the correct
    /// APT repo setup and package installation commands.
    #[serde(default)]
    pub native_deps: NativeDepsContract,

    /// Image profile -- production (minimal) or development (debug tools).
    ///
    /// Defaults to [`ImageProfile::Production`]. Use [`with_dev_profile`](Self::with_dev_profile)
    /// to derive a development variant from an existing contract.
    #[serde(default)]
    pub image_profile: ImageProfile,

    /// OCI image labels (static -- dynamic labels injected by CI at build time).
    #[serde(default)]
    pub oci_labels: OciLabels,

    /// Reflectable JSON Schema (draft 2020-12) of the app's full `Config`,
    /// derived via schemars (scalo-rs#6). `None` when the app does not provide
    /// one. Secret fields carry the `x-scalo-secret` marker, and operator dials
    /// carry `x-scalo-dial` (`big` or `small`, see [`DIAL_KEYWORD`](super::DIAL_KEYWORD)).
    /// Carried inline so a single fetch of the contract gives the schema. Also
    /// written to `config-schema.{json,yaml}` by [`emit_config_artifacts`](super::emit_config_artifacts).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "config-schema",
        schemars(with = "Option<super::contract_schema::ConfigSchemaNode>")
    )]
    pub config_schema: Option<serde_json::Value>,

    /// Capability catalog -- the runtime-data surface schemars cannot derive
    /// (service names + their knobs). Hand-authored per app. Empty when the app
    /// does not provide one. Also written to `capability-catalog.{json,yaml}`.
    /// See [`Capability`](super::Capability).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<super::Capability>,

    /// Directories the app writes at run time, so the root filesystem can stay
    /// read-only. A chart always adds a scratch `/tmp` beside these.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writable_paths: Vec<WritablePath>,

    /// Seconds between SIGTERM and SIGKILL. The default leaves time for a
    /// pre-stop pause, a gRPC drain and a final commit after the endpoints
    /// drop the pod.
    #[serde(default = "default_termination_grace_seconds")]
    pub termination_grace_seconds: u32,

    /// The app's own CPU and memory requests and limits. Empty values leave
    /// the chart's defaults in place. Deployment values override both.
    #[serde(default, skip_serializing_if = "ResourcesContract::is_empty")]
    pub resources: ResourcesContract,

    /// Memory the service held under the standard load, from a `bench-memory`
    /// run. Only `generate-artefacts --memory-profile` sets it, and
    /// `generate-artefacts` rejects a contract that sets it in code. Left out
    /// of the serialised contract while `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<super::MemoryProfile>,

    /// The user, group and Linux capabilities the image runs with.
    #[serde(default)]
    pub security: SecurityContract,

    /// Exactly one pod may run: replicas stay at one, nothing autoscales it, and
    /// a new pod starts only after the old one has stopped.
    #[serde(default)]
    pub singleton: bool,

    /// Whether the chart gives the pod a ServiceAccount of its own. Left out of
    /// the serialised contract while it is [`ServiceAccount::Own`].
    #[serde(default, skip_serializing_if = "ServiceAccount::is_own")]
    // schemars drops the default of a field serde skips at its default, and a reader outside Rust needs it.
    #[cfg_attr(feature = "config-schema", schemars(extend("default" = "own")))]
    pub service_account: ServiceAccount,

    /// Dotted config paths the app reloads while it runs, e.g. `rules`. The
    /// scalo-service chart leaves them out of the pod's config checksum, so an
    /// edit there reaches the mounted file without rolling the pods. Each
    /// segment is letters, digits, `_` or `-`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(
        feature = "config-schema",
        schemars(inner(regex(pattern = r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$")))
    )]
    pub hot_paths: Vec<String>,

    /// The file `OPENSSL_CONF` names in the image and the pod, where a Kafka
    /// client writes its OpenSSL TLS floor (`docs/tls-kafka.md`). Empty
    /// sets no `OPENSSL_CONF`, for an app with no Kafka client whose child
    /// processes should read the distro's OpenSSL config. Left out of the
    /// serialised contract at its default.
    #[serde(
        default = "default_openssl_conf",
        skip_serializing_if = "is_default_openssl_conf"
    )]
    #[cfg_attr(
        feature = "config-schema",
        schemars(extend("default" = DEFAULT_OPENSSL_CONF))
    )]
    pub openssl_conf: String,

    /// Binaries the image downloads at build time and installs beside the
    /// app's, each pinned to a SHA-256 per architecture. See [`AddonBinary`].
    /// Left out of the serialised contract while empty, and the chart reads
    /// none of it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub addons: Vec<AddonBinary>,
}

/// The metrics and health port a contract names when it sets none.
pub const DEFAULT_METRICS_PORT: u16 = 9090;

/// The file `OPENSSL_CONF` names when a contract sets none: under /tmp, which
/// the image and the chart keep writable. OpenSSL ignores it until a Kafka
/// TLS client writes it.
pub const DEFAULT_OPENSSL_CONF: &str = "/tmp/scalo-openssl.cnf";

fn default_openssl_conf() -> String {
    DEFAULT_OPENSSL_CONF.to_string()
}

fn is_default_openssl_conf(path: &str) -> bool {
    path == DEFAULT_OPENSSL_CONF
}

/// Every field at its documented default, so a consumer writes
/// `..DeploymentContract::default()` and a field added later does not break
/// its build.
///
/// `app_name`, `env_prefix`, `metric_prefix` and `image_registry` are empty,
/// and [`validate`](Self::validate) refuses a contract until they are set.
impl Default for DeploymentContract {
    fn default() -> Self {
        Self {
            schema_version: default_schema_version(),
            app_name: String::new(),
            binary_name: String::new(),
            description: String::new(),
            metrics_port: DEFAULT_METRICS_PORT,
            health: HealthContract::default(),
            env_prefix: String::new(),
            metric_prefix: String::new(),
            config_mount_path: String::new(),
            image_registry: String::new(),
            extra_ports: Vec::new(),
            unbound_listen_paths: Vec::new(),
            entrypoint_args: Vec::new(),
            secrets: Vec::new(),
            default_config: None,
            depends_on: Vec::new(),
            keda: None,
            base_image: default_base_image(),
            native_deps: NativeDepsContract::default(),
            image_profile: ImageProfile::default(),
            oci_labels: OciLabels::default(),
            config_schema: None,
            capabilities: Vec::new(),
            writable_paths: Vec::new(),
            termination_grace_seconds: default_termination_grace_seconds(),
            resources: ResourcesContract::default(),
            memory: None,
            security: SecurityContract::default(),
            singleton: false,
            service_account: ServiceAccount::default(),
            hot_paths: Vec::new(),
            openssl_conf: default_openssl_conf(),
            addons: Vec::new(),
        }
    }
}

/// Whether the chart gives the pod a ServiceAccount of its own.
///
/// Serialised lower case: `own` or `none`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum ServiceAccount {
    /// The chart creates a ServiceAccount named after the app and runs the pod
    /// as it.
    #[default]
    Own,
    /// The chart creates no ServiceAccount and names none, so the pod runs as
    /// its namespace's `default` account. For an app that calls no Kubernetes
    /// API.
    None,
}

impl ServiceAccount {
    /// True for [`ServiceAccount::Own`], the value the serialised contract omits.
    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde's `skip_serializing_if` passes a reference"
    )]
    fn is_own(&self) -> bool {
        *self == Self::Own
    }
}

fn default_termination_grace_seconds() -> u32 {
    crate::env::DEFAULT_TERMINATION_GRACE_SECONDS
}

/// A directory the app writes at run time.
///
/// A chart mounts each one as a volume, so the container's root filesystem can
/// stay read-only. An ephemeral path is an `emptyDir`. A persistent one is a
/// claim that outlives the pod. Build one with [`new`](Self::new).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct WritablePath {
    /// Volume name: 1 to 50 lowercase letters, digits and inner hyphens
    /// (e.g. "spool"). A persistent path's claim is named `<chart name>-<name>`.
    #[cfg_attr(
        feature = "config-schema",
        schemars(regex(pattern = r"^[a-z0-9]([-a-z0-9]{0,48}[a-z0-9])?$"))
    )]
    pub name: String,
    /// Absolute mount path (e.g. "/var/lib/my-app/spool").
    #[cfg_attr(feature = "config-schema", schemars(regex(pattern = r"^/")))]
    pub path: String,
    /// Size cap for an ephemeral path, as a Kubernetes quantity (e.g. "2Gi").
    /// Empty means no cap.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub size_limit: String,
    /// Keep the contents across pod restarts with a persistent volume claim.
    #[serde(default, skip_serializing_if = "is_false")]
    pub persistent: bool,
    /// Requested size of a persistent path's claim, as a Kubernetes quantity.
    #[serde(default = "default_volume_size")]
    pub size: String,
    /// The values condition under which the app writes here. `None` means always.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<PortCondition>,
}

fn default_volume_size() -> String {
    "1Gi".to_string()
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde's `skip_serializing_if` passes a reference"
)]
fn is_false(b: &bool) -> bool {
    !*b
}

impl WritablePath {
    /// An ephemeral path with no size cap.
    #[must_use]
    pub fn new(name: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            path: path.into(),
            size_limit: String::new(),
            persistent: false,
            size: default_volume_size(),
            when: None,
        }
    }

    /// Cap an ephemeral path at `limit`, a Kubernetes quantity such as "2Gi".
    #[must_use]
    pub fn size_limit(mut self, limit: impl Into<String>) -> Self {
        self.size_limit = limit.into();
        self
    }

    /// Keep the contents across restarts in a claim of `size`.
    #[must_use]
    pub fn persistent(mut self, size: impl Into<String>) -> Self {
        self.persistent = true;
        self.size = size.into();
        self
    }

    /// Mount only while `condition` holds.
    #[must_use]
    pub fn when(mut self, condition: PortCondition) -> Self {
        self.when = Some(condition);
        self
    }
}

/// CPU and memory requests and limits, as Kubernetes quantities.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct ResourcesContract {
    /// What the scheduler reserves for the container.
    #[serde(default, skip_serializing_if = "ResourceList::is_empty")]
    pub requests: ResourceList,
    /// The most the container may use.
    #[serde(default, skip_serializing_if = "ResourceList::is_empty")]
    pub limits: ResourceList,
}

impl ResourcesContract {
    /// True when no request or limit is set.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.requests.is_empty() && self.limits.is_empty()
    }
}

/// One CPU and memory pair. An empty value is unset.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct ResourceList {
    /// CPU, e.g. "250m" or "2".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cpu: String,
    /// Memory, e.g. "256Mi".
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub memory: String,
}

impl ResourceList {
    /// True when neither CPU nor memory is set.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cpu.is_empty() && self.memory.is_empty()
    }
}

/// The identity and privileges the container runs with.
///
/// The defaults match the image the Dockerfile generator writes: uid and gid
/// 1000, a read-only root filesystem and no added capability.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct SecurityContract {
    /// Numeric user the process runs as; 0 lets it run as root.
    #[serde(default = "default_id")]
    pub run_as_user: u32,
    /// Numeric primary group.
    #[serde(default = "default_id")]
    pub run_as_group: u32,
    /// Group that owns mounted volumes.
    #[serde(default = "default_id")]
    pub fs_group: u32,
    /// Mount the root filesystem read-only. Writes go to `writable_paths`.
    #[serde(default = "default_true")]
    pub read_only_root_filesystem: bool,
    /// Linux capabilities added after every other one is dropped (e.g. "NET_ADMIN").
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities_add: Vec<String>,
}

fn default_id() -> u32 {
    1000
}

fn default_true() -> bool {
    true
}

impl Default for SecurityContract {
    fn default() -> Self {
        Self {
            run_as_user: default_id(),
            run_as_group: default_id(),
            fs_group: default_id(),
            read_only_root_filesystem: true,
            capabilities_add: Vec::new(),
        }
    }
}

/// Reverse-DNS namespace of the labels and annotations scalo writes itself.
pub const DEFAULT_LABEL_NAMESPACE: &str = "io.scalo";

/// OCI image labels for the container.
///
/// Static labels are set from the contract. Dynamic labels (source, revision,
/// version, created) are injected by CI at build time via `--build-arg`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct OciLabels {
    /// Image title (defaults to app_name).
    #[serde(default)]
    pub title: String,
    /// Image description.
    #[serde(default)]
    pub description: String,
    /// Image vendor, the `org.opencontainers.image.vendor` label. Empty by
    /// default, and an empty vendor writes no label.
    #[serde(default)]
    pub vendor: String,
    /// Reverse-DNS namespace of the keys scalo stamps itself:
    /// `<namespace>.profile`, `<namespace>.app` and `<namespace>.metrics_port`
    /// on the image, and the three `<namespace>.contract.*` identity keys on
    /// every artefact. Defaults to [`DEFAULT_LABEL_NAMESPACE`].
    #[serde(default = "default_label_namespace")]
    pub label_namespace: String,
    /// The app's licence (SPDX). Drives BOTH the OCI
    /// `org.opencontainers.image.licenses` label AND the generated Dockerfile's
    /// `# License` header comment. Empty by default, and an empty licence
    /// writes neither.
    #[serde(default)]
    pub licenses: String,
    /// The app's copyright line for the generated Dockerfile's `# Copyright`
    /// header comment. Empty by default, and an empty copyright writes no line.
    #[serde(default)]
    pub copyright: String,
}

impl Default for OciLabels {
    fn default() -> Self {
        Self {
            title: String::new(),
            description: String::new(),
            vendor: String::new(),
            label_namespace: default_label_namespace(),
            licenses: String::new(),
            copyright: String::new(),
        }
    }
}

fn default_label_namespace() -> String {
    DEFAULT_LABEL_NAMESPACE.to_string()
}

fn default_schema_version() -> u32 {
    CONTRACT_SCHEMA_VERSION
}

/// Health probe endpoint paths.
///
/// There is no startup path. A `startupProbe` targets `liveness_path`:
/// Kubernetes suspends liveness until the startup probe passes, so one path
/// gives both a generous boot budget and a tight liveness period without the
/// two drifting apart.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct HealthContract {
    /// Liveness probe path (e.g., "/livez").
    pub liveness_path: String,

    /// Readiness probe path (e.g., "/readyz").
    pub readiness_path: String,

    /// Prometheus metrics path (e.g., "/metrics").
    pub metrics_path: String,

    /// Longest the app may take from start to a passing liveness probe, in
    /// seconds. The chart's startup probe allows this long before it restarts
    /// the pod.
    #[serde(default = "default_startup_budget_seconds")]
    #[cfg_attr(feature = "config-schema", schemars(range(min = 1)))]
    pub startup_budget_seconds: u32,
}

fn default_startup_budget_seconds() -> u32 {
    150
}

/// Additional container port beyond the metrics port.
///
/// Build one with [`tcp`](Self::tcp) or [`udp`](Self::udp), then say when its
/// listener exists with [`when`](Self::when()) and which listen address it
/// serves with [`bound_from`](Self::bound_from()).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct PortContract {
    /// Port name (e.g., "http").
    pub name: String,
    /// Port number (e.g., 8080), 1 to 65535.
    #[cfg_attr(feature = "config-schema", schemars(range(min = 1)))]
    pub port: u16,
    /// Protocol (default: "TCP").
    #[serde(default = "default_protocol")]
    pub protocol: String,
    /// The values condition under which the listener behind this port exists.
    /// `None` means it always listens. A gated port renders in the chart only
    /// while the condition holds, and stays out of the Dockerfile `EXPOSE`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<PortCondition>,
    /// Dotted `default_config` path of the listen address this port serves,
    /// e.g. `grpc.listen`. Read only by
    /// [`undeclared_listeners`](DeploymentContract::undeclared_listeners). No
    /// generated artefact changes with it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_from: Option<String>,
    /// Clients outside the cluster connect here. A chart can put such ports on
    /// a load balancer. Whether it does is a deployment choice.
    #[serde(default, skip_serializing_if = "is_false")]
    pub public: bool,
    /// The application protocol a proxy speaks to this port, written to the
    /// Service port's `appProtocol` (e.g. "kubernetes.io/h2c" for gRPC without
    /// TLS). Empty writes none.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub app_protocol: String,
}

impl PortContract {
    /// A TCP port that always listens.
    #[must_use]
    pub fn tcp(name: impl Into<String>, port: u16) -> Self {
        Self {
            name: name.into(),
            port,
            protocol: "TCP".to_string(),
            when: None,
            bound_from: None,
            public: false,
            app_protocol: String::new(),
        }
    }

    /// Mark the port as one clients outside the cluster connect to.
    #[must_use]
    pub fn public(mut self) -> Self {
        self.public = true;
        self
    }

    /// Name the application protocol a proxy speaks to this port.
    #[must_use]
    pub fn app_protocol(mut self, protocol: impl Into<String>) -> Self {
        self.app_protocol = protocol.into();
        self
    }

    /// A UDP port that always listens.
    #[must_use]
    pub fn udp(name: impl Into<String>, port: u16) -> Self {
        Self {
            protocol: "UDP".to_string(),
            ..Self::tcp(name, port)
        }
    }

    /// Listen only while `condition` holds.
    #[must_use]
    pub fn when(mut self, condition: PortCondition) -> Self {
        self.when = Some(condition);
        self
    }

    /// Listen only while the value at `path` counts as true, e.g. `config.grpc.enabled`.
    #[must_use]
    pub fn when_enabled(self, path: impl Into<String>) -> Self {
        self.when(PortCondition::Enabled { path: path.into() })
    }

    /// Listen only while the value at `path` equals `value`.
    #[must_use]
    pub fn when_equals(self, path: impl Into<String>, value: impl Into<String>) -> Self {
        self.when(PortCondition::Equals {
            path: path.into(),
            value: value.into(),
        })
    }

    /// Listen only while the value at `path` is one of `values`, for a setting
    /// that accepts an alias.
    #[must_use]
    pub fn when_one_of<I, S>(self, path: impl Into<String>, values: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.when(PortCondition::OneOf {
            path: path.into(),
            values: values.into_iter().map(Into::into).collect(),
        })
    }

    /// Name the `default_config` listen address this port serves, e.g. `grpc.listen`.
    #[must_use]
    pub fn bound_from(mut self, path: impl Into<String>) -> Self {
        self.bound_from = Some(path.into());
        self
    }
}

/// When a port's listener exists, as a test on a chart values path.
///
/// `path` is dotted and `.Values`-relative, and each segment must be a Go
/// identifier, e.g. `config.source.transport`. The chart reads app config under
/// `config`, so only a path under `config.` can be checked against
/// `default_config`. A missing or null value never satisfies a condition.
///
/// `Equals` and `OneOf` compare the chart's `toString` of the value, so gate on
/// a string or boolean setting. A numeric one compares unreliably: Helm reads a
/// large number in `values.yaml` as a float and prints `1e+06` where the config
/// says `1000000`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum PortCondition {
    /// The value counts as true: anything but false, null, zero or empty.
    Enabled {
        /// Values path of the switch.
        path: String,
    },
    /// The value, as a string, equals `value`.
    Equals {
        /// Values path of the setting.
        path: String,
        /// The value that turns the listener on.
        value: String,
    },
    /// The value, as a string, is one of `values`.
    OneOf {
        /// Values path of the setting.
        path: String,
        /// The values that turn the listener on.
        values: Vec<String>,
    },
}

impl PortCondition {
    /// The values path the condition reads.
    #[must_use]
    pub fn path(&self) -> &str {
        match self {
            Self::Enabled { path } | Self::Equals { path, .. } | Self::OneOf { path, .. } => path,
        }
    }

    /// Whether the condition holds for `default_config` read under `config`,
    /// as the scalo-service chart evaluates it when values set nothing.
    ///
    /// `None` when the path is not under `config.` or names nothing in
    /// `default_config`, so the answer depends on values set at install time.
    /// The chart steps through maps alone, so a path through a list is `None`.
    #[must_use]
    pub fn holds_in(&self, default_config: &serde_json::Value) -> Option<bool> {
        let value = map_value_at(default_config, self.path().strip_prefix("config.")?)?;
        Some(match self {
            Self::Enabled { .. } => helm_truthy(value),
            Self::Equals { value: wanted, .. } => helm_string(value).as_ref() == Some(wanted),
            Self::OneOf { values, .. } => {
                helm_string(value).is_some_and(|value| values.contains(&value))
            }
        })
    }
}

impl std::fmt::Display for PortCondition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Enabled { path } => write!(f, "{path} is true"),
            Self::Equals { path, value } => write!(f, "{path} is \"{value}\""),
            Self::OneOf { path, values } => {
                write!(f, "{path} is one of ")?;
                for (index, value) in values.iter().enumerate() {
                    let sep = if index == 0 { "" } else { ", " };
                    write!(f, "{sep}\"{value}\"")?;
                }
                Ok(())
            }
        }
    }
}

/// Helm's truthiness: false, null, zero and empty strings, lists and maps are false.
fn helm_truthy(value: &serde_json::Value) -> bool {
    use serde_json::Value;
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|n| n != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

/// What the chart's `toString` makes of a scalar. `None` for null, a list or a map.
fn helm_string(value: &serde_json::Value) -> Option<String> {
    use serde_json::Value;
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::Null | Value::Array(_) | Value::Object(_) => None,
    }
}

/// The value at a dotted path under `root`, where a numeric segment indexes a list.
pub(crate) fn value_at<'a>(
    root: &'a serde_json::Value,
    path: &str,
) -> Option<&'a serde_json::Value> {
    path.split('.').try_fold(root, |node, key| match node {
        serde_json::Value::Array(items) => key.parse::<usize>().ok().and_then(|i| items.get(i)),
        _ => node.get(key),
    })
}

/// The value at a dotted path under `root` through maps alone, as the chart
/// reads a port condition's path.
fn map_value_at<'a>(root: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    path.split('.')
        .try_fold(root, |node, key| node.as_object()?.get(key))
}

/// A group of secrets from the same K8s Secret (e.g., "kafka", "clickhouse").
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct SecretGroupContract {
    /// Group name (e.g., "kafka", "clickhouse").
    /// Used in values.yaml section name and helper template names.
    pub group_name: String,

    /// Environment variables injected from this secret group.
    pub env_vars: Vec<SecretEnvContract>,

    /// The app starts without this group, so a missing Secret or key leaves
    /// the variable unset instead of stopping the pod.
    #[serde(default, skip_serializing_if = "is_false")]
    pub optional: bool,
}

impl SecretGroupContract {
    /// A required group of `env_vars` read from one Secret.
    #[must_use]
    pub fn new(group_name: impl Into<String>, env_vars: Vec<SecretEnvContract>) -> Self {
        Self {
            group_name: group_name.into(),
            env_vars,
            optional: false,
        }
    }

    /// Let the app start when the Secret or a key in it is missing.
    #[must_use]
    pub fn optional(mut self) -> Self {
        self.optional = true;
        self
    }
}

/// A single environment variable sourced from a K8s Secret.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct SecretEnvContract {
    /// Full env var name (e.g., "MY_APP__KAFKA__PASSWORD").
    pub env_var: String,

    /// Key name in values.yaml secretKeys and default values
    /// (e.g., "password", "username").
    pub key_name: String,

    /// Default K8s secret key name (e.g., "kafka-password").
    pub secret_key: String,
}

fn default_base_image() -> String {
    super::DEFAULT_BASE_IMAGE.to_string()
}

fn default_protocol() -> String {
    "TCP".to_string()
}

impl DeploymentContract {
    /// Get the effective binary name (falls back to app_name).
    #[must_use]
    pub fn binary(&self) -> &str {
        if self.binary_name.is_empty() {
            &self.app_name
        } else {
            &self.binary_name
        }
    }

    /// Get the config file name from the mount path (e.g., "loader.yaml").
    #[must_use]
    pub fn config_filename(&self) -> &str {
        self.config_mount_path
            .rsplit('/')
            .next()
            .unwrap_or("config.yaml")
    }

    /// Get the config mount directory (e.g., "/etc/my-app").
    #[must_use]
    pub fn config_dir(&self) -> &str {
        self.config_mount_path
            .rsplit_once('/')
            .map_or("/etc", |(dir, _)| dir)
    }

    /// Serialise the contract to JSON for `--emit-contract` CLI support.
    ///
    /// # Errors
    ///
    /// [`DeploymentError::Serialise`] when the contract cannot be serialised.
    pub fn to_json(&self) -> Result<String, DeploymentError> {
        serde_json::to_string_pretty(self).map_err(|e| DeploymentError::Serialise {
            what: "deployment contract JSON".to_string(),
            message: e.to_string(),
        })
    }

    /// Serialise the contract to YAML, checked to read back to the same value.
    ///
    /// # Errors
    ///
    /// [`DeploymentError::Serialise`] when the contract cannot be serialised or
    /// its YAML would not read back to it.
    pub fn to_yaml(&self) -> Result<String, DeploymentError> {
        crate::yaml::to_string(self).map_err(|e| DeploymentError::Serialise {
            what: "deployment contract YAML".to_string(),
            message: e.message().to_string(),
        })
    }

    /// Return a clone with [`ImageProfile::Development`] set.
    ///
    /// Useful for generating both production and dev Dockerfiles from a single
    /// contract definition.
    #[must_use]
    pub fn with_dev_profile(&self) -> Self {
        let mut dev = self.clone();
        dev.image_profile = ImageProfile::Development;
        dev
    }

    /// Mount the file DLQ's directory writable, so the file backend still
    /// starts on the read-only root filesystem.
    ///
    /// Adds a `dlq` [`WritablePath`] at `dlq.file.path` when `dlq` writes
    /// files: the DLQ and its file backend on, in any mode but `kafka_only`.
    /// A writable path already at that directory, or above it, leaves the
    /// contract as it is. Pass the config the app spawns its DLQ with, so the
    /// mount is the directory the backend opens.
    ///
    /// ```
    /// use scalo::deployment::DeploymentContract;
    /// use scalo::dlq::DlqConfig;
    ///
    /// let contract = DeploymentContract::default().with_dlq(&DlqConfig::default());
    /// assert_eq!(contract.writable_paths[0].path, "/var/spool/scalo/dlq");
    /// ```
    #[cfg(feature = "dlq")]
    #[cfg_attr(docsrs, doc(cfg(feature = "dlq")))]
    #[must_use]
    pub fn with_dlq(mut self, dlq: &crate::dlq::DlqConfig) -> Self {
        let writes_files =
            dlq.enabled && dlq.file.enabled && dlq.mode != crate::dlq::DlqMode::KafkaOnly;
        let dir = dlq.file.path.as_path();
        let covered = self
            .writable_paths
            .iter()
            .any(|w| dir.starts_with(std::path::Path::new(&w.path)));
        if writes_files && !covered {
            self.writable_paths
                .push(WritablePath::new("dlq", dir.to_string_lossy()));
        }
        self
    }

    /// The KEDA contract when it turns KEDA on. `None` when absent or disabled.
    pub(crate) fn enabled_keda(&self) -> Option<&KedaContract> {
        self.keda.as_ref().filter(|keda| keda.enabled)
    }

    /// `.Values` paths the scalo-service chart reads that `default_config` does
    /// not supply.
    ///
    /// The chart reads `default_config` under `config`, so only a path under
    /// `config.` can resolve. A path that resolves to null is reported as well,
    /// because the chart refuses to render a Kafka lag trigger without a value,
    /// except a port gate's path, where null reads as off. An empty result
    /// means every path the chart reads has a value unless values unset it.
    #[must_use]
    pub fn unresolved_values_paths(&self) -> Vec<String> {
        self.chart_values_paths()
            .into_iter()
            .filter(|&(path, read)| !self.default_config_supplies(path, read))
            .map(|(path, _)| path.to_owned())
            .collect()
    }

    /// Every `.Values` path the scalo-service chart reads from app config, gathered
    /// from each part of the contract that names one.
    fn chart_values_paths(&self) -> Vec<(&str, ValuesRead)> {
        let mut paths = Vec::new();
        if let Some(keda) = self.enabled_keda()
            && keda.kafka_trigger.enabled
        {
            paths.extend(
                keda.kafka_trigger
                    .paths()
                    .map(|path| (path, ValuesRead::Rendered)),
            );
        }
        for gate in self.extra_ports.iter().filter_map(|p| p.when.as_ref()) {
            if !paths.iter().any(|&(path, _)| path == gate.path()) {
                paths.push((gate.path(), ValuesRead::Gate));
            }
        }
        paths
    }

    /// True when `path` names a value in `default_config` that the chart can
    /// use the way `read` says it is used.
    fn default_config_supplies(&self, path: &str, read: ValuesRead) -> bool {
        let Some((config, path)) = self
            .default_config
            .as_ref()
            .zip(path.strip_prefix("config."))
        else {
            return false;
        };
        match read {
            ValuesRead::Rendered => value_at(config, path).is_some_and(|value| !value.is_null()),
            ValuesRead::Gate => map_value_at(config, path).is_some(),
        }
    }
}

/// How the chart uses a values path, which decides whether null counts as supplied.
#[derive(Debug, Clone, Copy)]
enum ValuesRead {
    /// Written into a manifest, where null renders empty.
    Rendered,
    /// Tested by a port gate, where null is plain off.
    Gate,
}

impl Default for HealthContract {
    fn default() -> Self {
        Self {
            liveness_path: "/livez".to_string(),
            readiness_path: "/readyz".to_string(),
            metrics_path: "/metrics".to_string(),
            startup_budget_seconds: default_startup_budget_seconds(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_health_contract_defaults() {
        let h = HealthContract::default();
        assert_eq!(h.liveness_path, "/livez");
        assert_eq!(h.readiness_path, "/readyz");
        assert_eq!(h.metrics_path, "/metrics");
    }

    #[test]
    fn test_contract_to_json() {
        let contract = DeploymentContract {
            app_name: "test-app".into(),
            metrics_port: 9090,
            health: HealthContract::default(),
            env_prefix: "TEST_APP".into(),
            metric_prefix: "test".into(),
            config_mount_path: "/etc/test/config.yaml".into(),
            keda: None,
            binary_name: String::new(),
            description: String::new(),
            image_registry: "registry.example.com".into(),
            extra_ports: vec![],
            unbound_listen_paths: vec![],
            entrypoint_args: vec![],
            secrets: vec![],
            default_config: None,
            depends_on: vec![],
            base_image: "ubuntu:24.04".into(),
            native_deps: NativeDepsContract::default(),
            image_profile: ImageProfile::default(),
            schema_version: 3,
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
            openssl_conf: DEFAULT_OPENSSL_CONF.to_string(),
            addons: Vec::new(),
            memory: None,
        };
        let json = contract.to_json().unwrap();
        assert!(json.contains("test-app"));
        assert!(json.contains("9090"));

        // The YAML reads back to the same value the JSON carries.
        let yaml = contract.to_yaml().unwrap();
        let from_yaml: serde_json::Value =
            crate::yaml::from_str(&yaml, "contract.yaml", crate::yaml::Profile::Trusted).unwrap();
        let from_json: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(from_yaml, from_json);
    }

    #[test]
    fn test_contract_roundtrip_json() {
        // The spread form a consumer writes: a field added later has a default
        // and does not break this literal.
        let contract = DeploymentContract {
            app_name: "roundtrip".into(),
            metrics_port: 8080,
            env_prefix: "RT".into(),
            metric_prefix: "rt".into(),
            config_mount_path: "/config.yaml".into(),
            image_registry: "registry.example.com".into(),
            ..DeploymentContract::default()
        };
        let json = contract.to_json().unwrap();
        let parsed: DeploymentContract = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.app_name, "roundtrip");
        assert_eq!(parsed.metrics_port, 8080);
        contract
            .validate()
            .expect("the spread form with the required fields set is valid");
    }

    /// `Default` and the serde field defaults are two statements of one
    /// contract, so JSON naming only the required fields reads back as
    /// `Default` with those fields set.
    #[test]
    fn default_agrees_with_the_serde_field_defaults() {
        let minimal = serde_json::json!({
            "app_name": "minimal",
            "metrics_port": DEFAULT_METRICS_PORT,
            "health": HealthContract::default(),
            "env_prefix": "MINIMAL",
            "metric_prefix": "minimal",
            "keda": null,
        });
        let read: DeploymentContract = serde_json::from_value(minimal).unwrap();
        let spread = DeploymentContract {
            app_name: "minimal".into(),
            env_prefix: "MINIMAL".into(),
            metric_prefix: "minimal".into(),
            ..DeploymentContract::default()
        };
        assert_eq!(read.to_json().unwrap(), spread.to_json().unwrap());
    }

    #[test]
    fn a_default_contract_is_refused_until_its_required_fields_are_set() {
        let cases = [
            ("all defaults", DeploymentContract::default()),
            (
                "no image registry",
                DeploymentContract {
                    app_name: "app".into(),
                    env_prefix: "APP".into(),
                    metric_prefix: "app".into(),
                    ..DeploymentContract::default()
                },
            ),
        ];
        for (name, contract) in cases {
            assert!(contract.validate().is_err(), "{name} must be refused");
        }
    }

    #[test]
    fn test_binary_name_fallback() {
        let contract = DeploymentContract {
            app_name: "my-app".into(),
            binary_name: String::new(),
            metrics_port: 9090,
            health: HealthContract::default(),
            env_prefix: "MY_APP".into(),
            metric_prefix: "app".into(),
            config_mount_path: "/etc/app/config.yaml".into(),
            keda: None,
            description: String::new(),
            image_registry: "registry.example.com".into(),
            extra_ports: vec![],
            unbound_listen_paths: vec![],
            entrypoint_args: vec![],
            secrets: vec![],
            default_config: None,
            depends_on: vec![],
            base_image: "ubuntu:24.04".into(),
            native_deps: NativeDepsContract::default(),
            image_profile: ImageProfile::default(),
            schema_version: 3,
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
            openssl_conf: DEFAULT_OPENSSL_CONF.to_string(),
            addons: Vec::new(),
            memory: None,
        };
        assert_eq!(contract.binary(), "my-app");
    }

    #[test]
    fn test_config_filename() {
        let contract = DeploymentContract {
            app_name: "test".into(),
            config_mount_path: "/etc/event-loader/loader.yaml".into(),
            metrics_port: 9090,
            health: HealthContract::default(),
            env_prefix: "T".into(),
            metric_prefix: "t".into(),
            keda: None,
            binary_name: String::new(),
            description: String::new(),
            image_registry: "registry.example.com".into(),
            extra_ports: vec![],
            unbound_listen_paths: vec![],
            entrypoint_args: vec![],
            secrets: vec![],
            default_config: None,
            depends_on: vec![],
            base_image: "ubuntu:24.04".into(),
            native_deps: NativeDepsContract::default(),
            image_profile: ImageProfile::default(),
            schema_version: 3,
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
            openssl_conf: DEFAULT_OPENSSL_CONF.to_string(),
            addons: Vec::new(),
            memory: None,
        };
        assert_eq!(contract.config_filename(), "loader.yaml");
        assert_eq!(contract.config_dir(), "/etc/event-loader");
    }

    /// A contract with KEDA on and the given `default_config`.
    fn keda_contract(default_config: Option<serde_json::Value>) -> DeploymentContract {
        DeploymentContract {
            app_name: "test".into(),
            config_mount_path: "/etc/test/config.yaml".into(),
            metrics_port: 9090,
            health: HealthContract::default(),
            env_prefix: "T".into(),
            metric_prefix: "t".into(),
            keda: Some(KedaContract::default()),
            binary_name: String::new(),
            description: String::new(),
            image_registry: "registry.example.com".into(),
            extra_ports: vec![],
            unbound_listen_paths: vec![],
            entrypoint_args: vec![],
            secrets: vec![],
            default_config,
            depends_on: vec![],
            base_image: "ubuntu:24.04".into(),
            native_deps: NativeDepsContract::default(),
            image_profile: ImageProfile::default(),
            schema_version: 3,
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
            openssl_conf: DEFAULT_OPENSSL_CONF.to_string(),
            addons: Vec::new(),
            memory: None,
        }
    }

    #[test]
    fn test_unresolved_values_paths_finds_a_missing_path_and_passes_a_present_one() {
        let contract = keda_contract(Some(serde_json::json!({
            "kafka": {
                "brokers": ["kafka:9092"],
                "group_id": null,
            }
        })));
        // brokers is set. group_id is null and topics is absent, and the chart
        // would render both empty.
        assert_eq!(
            contract.unresolved_values_paths(),
            vec![
                "config.kafka.group_id".to_string(),
                "config.kafka.topics".to_string()
            ]
        );

        let complete = keda_contract(Some(serde_json::json!({
            "kafka": { "brokers": ["kafka:9092"], "group_id": "g", "topics": ["t"] }
        })));
        assert_eq!(
            complete.unresolved_values_paths(),
            [] as [std::string::String; 0]
        );
    }

    /// A contract written before `when`, `bound_from` and
    /// `unbound_listen_paths` existed must load, and one that uses none of
    /// them must serialise without their keys.
    #[test]
    fn test_contract_without_listener_fields_loads_and_serialises_without_them() {
        let json = r#"{
            "app_name": "old", "metrics_port": 9090,
            "health": { "liveness_path": "/livez", "readiness_path": "/readyz",
                        "metrics_path": "/metrics" },
            "env_prefix": "OLD", "metric_prefix": "old",
            "config_mount_path": "/etc/old/config.yaml", "keda": null,
            "extra_ports": [ { "name": "http", "port": 8080 } ]
        }"#;
        let contract: DeploymentContract = serde_json::from_str(json).unwrap();
        assert_eq!(contract.extra_ports, vec![PortContract::tcp("http", 8080)]);
        assert_eq!(
            contract.unbound_listen_paths,
            [] as [std::string::String; 0]
        );

        let out = contract.to_json().unwrap();
        for key in ["\"when\"", "\"bound_from\"", "\"unbound_listen_paths\""] {
            assert!(!out.contains(key), "{key} serialised when unset:\n{out}");
        }
    }

    /// A contract without `service_account` loads as `own` and writes no key, so
    /// every contract written before the field existed emits the same bytes;
    /// `none` round-trips, and a value outside the two is refused.
    #[test]
    fn test_service_account_defaults_to_own_and_is_written_only_as_none() {
        let json = r#"{
            "app_name": "app", "metrics_port": 9090,
            "health": { "liveness_path": "/livez", "readiness_path": "/readyz",
                        "metrics_path": "/metrics" },
            "env_prefix": "APP", "metric_prefix": "app", "keda": null
        }"#;
        let mut contract: DeploymentContract = serde_json::from_str(json).unwrap();
        assert_eq!(contract.service_account, ServiceAccount::Own);
        assert_eq!(ServiceAccount::default(), ServiceAccount::Own);
        assert!(!contract.to_json().unwrap().contains("service_account"));

        contract.service_account = ServiceAccount::None;
        let value: serde_json::Value = serde_json::from_str(&contract.to_json().unwrap()).unwrap();
        assert_eq!(value["service_account"], "none");
        let back: DeploymentContract = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(back.service_account, ServiceAccount::None);

        let mut own = value.clone();
        own["service_account"] = "own".into();
        let own: DeploymentContract = serde_json::from_value(own).unwrap();
        assert_eq!(own.service_account, ServiceAccount::Own);

        for bad in ["None", "external", ""] {
            let mut broken = value.clone();
            broken["service_account"] = bad.into();
            assert!(
                serde_json::from_value::<DeploymentContract>(broken).is_err(),
                "service_account {bad:?} loaded"
            );
        }
    }

    /// The labels name no vendor, licence or copyright of their own, so an app
    /// gets none it did not set.
    #[test]
    fn test_oci_labels_default_to_no_vendor_licence_or_copyright() {
        let labels = OciLabels::default();
        assert_eq!(labels.vendor, "");
        assert_eq!(labels.licenses, "");
        assert_eq!(labels.copyright, "");
        assert_eq!(labels.label_namespace, "io.scalo");
        assert_eq!(labels.label_namespace, DEFAULT_LABEL_NAMESPACE);
    }

    /// Labels written before `label_namespace` existed load under the default
    /// namespace and keep the vendor, licence and copyright they name.
    #[test]
    fn test_oci_labels_without_a_namespace_load_under_the_default() {
        let labels: OciLabels = serde_json::from_str(
            r#"{ "vendor": "Example Ltd", "licenses": "MIT", "copyright": "(c) 2026 Example Ltd" }"#,
        )
        .unwrap();
        assert_eq!(labels.vendor, "Example Ltd");
        assert_eq!(labels.licenses, "MIT");
        assert_eq!(labels.copyright, "(c) 2026 Example Ltd");
        assert_eq!(labels.label_namespace, DEFAULT_LABEL_NAMESPACE);
    }

    /// A contract that names no registry still loads, and `validate` refuses it.
    #[test]
    fn test_contract_without_a_registry_loads_with_an_empty_one() {
        let json = r#"{
            "app_name": "old", "metrics_port": 9090,
            "health": { "liveness_path": "/livez", "readiness_path": "/readyz",
                        "metrics_path": "/metrics" },
            "env_prefix": "OLD", "metric_prefix": "old",
            "config_mount_path": "/etc/old/config.yaml", "keda": null
        }"#;
        let contract: DeploymentContract = serde_json::from_str(json).unwrap();
        assert_eq!(contract.image_registry, "");
        match contract.validate() {
            Err(crate::deployment::DeploymentError::InvalidContract { field, reason }) => {
                assert_eq!(field, "image_registry");
                assert!(reason.contains("deployment.image_registry"), "{reason}");
            }
            other => panic!("an empty registry passed validate: {other:?}"),
        }
    }

    #[test]
    fn test_port_condition_serde_shape() {
        let port = PortContract::udp("relay", 6000)
            .when_one_of("config.source.transport", ["direct", "grpc"])
            .bound_from("source.grpc.listen");
        let json = serde_json::to_value(&port).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "name": "relay", "port": 6000, "protocol": "UDP",
                "when": { "kind": "one_of", "path": "config.source.transport",
                          "values": ["direct", "grpc"] },
                "bound_from": "source.grpc.listen",
            })
        );
        let back: PortContract = serde_json::from_value(json).unwrap();
        assert_eq!(back, port);

        for (condition, shape) in [
            (
                PortCondition::Enabled {
                    path: "config.grpc.enabled".into(),
                },
                serde_json::json!({ "kind": "enabled", "path": "config.grpc.enabled" }),
            ),
            (
                PortCondition::Equals {
                    path: "config.transport".into(),
                    value: "grpc".into(),
                },
                serde_json::json!({ "kind": "equals", "path": "config.transport", "value": "grpc" }),
            ),
        ] {
            assert_eq!(serde_json::to_value(&condition).unwrap(), shape);
        }
    }

    #[test]
    fn test_port_condition_holds_in_uses_chart_truthiness() {
        let config = serde_json::json!({
            "on": true, "off": false, "none": null, "zero": 0, "one": 1,
            "empty": "", "text": "x", "list": [], "items": [1], "map": {},
            "source": { "transport": "direct" }, "port": 6000,
        });
        let enabled = |path: &str| {
            PortCondition::Enabled {
                path: format!("config.{path}"),
            }
            .holds_in(&config)
        };
        for truthy in ["on", "one", "text", "items", "source"] {
            assert_eq!(enabled(truthy), Some(true), "{truthy}");
        }
        for falsy in ["off", "none", "zero", "empty", "list", "map"] {
            assert_eq!(enabled(falsy), Some(false), "{falsy}");
        }
        // Absent from the config, so only install-time values can decide.
        assert_eq!(enabled("missing"), None);
        assert_eq!(enabled("source.missing"), None);
        // The chart reads no list index.
        assert_eq!(enabled("items.0"), None);
        // Not under `config.`, so `default_config` cannot answer for it.
        assert_eq!(
            PortCondition::Enabled { path: "on".into() }.holds_in(&config),
            None
        );

        let equals = |path: &str, value: &str| {
            PortCondition::Equals {
                path: format!("config.{path}"),
                value: value.into(),
            }
            .holds_in(&config)
        };
        assert_eq!(equals("source.transport", "direct"), Some(true));
        assert_eq!(equals("source.transport", "bus"), Some(false));
        assert_eq!(equals("port", "6000"), Some(true));
        assert_eq!(equals("on", "true"), Some(true));
        assert_eq!(equals("none", "direct"), Some(false));
        assert_eq!(equals("missing", "direct"), None);

        let one_of = PortCondition::OneOf {
            path: "config.source.transport".into(),
            values: vec!["grpc".into(), "direct".into()],
        };
        assert_eq!(one_of.holds_in(&config), Some(true));
        let other = PortCondition::OneOf {
            path: "config.source.transport".into(),
            values: vec!["grpc".into()],
        };
        assert_eq!(other.holds_in(&config), Some(false));
    }

    #[test]
    fn test_port_condition_reads_as_a_sentence() {
        let port = |p: PortContract| p.when.map_or_default(|w| w.to_string());
        assert_eq!(
            port(PortContract::tcp("g", 1).when_enabled("config.grpc.enabled")),
            "config.grpc.enabled is true"
        );
        assert_eq!(
            port(PortContract::tcp("p", 1).when_equals("config.source.transport", "direct")),
            "config.source.transport is \"direct\""
        );
        assert_eq!(
            port(PortContract::tcp("v", 1).when_one_of("config.t", ["direct", "grpc"])),
            "config.t is one of \"direct\", \"grpc\""
        );
    }

    /// A gate the config cannot answer is reported like any other unresolved
    /// values path. A gate whose key is null is off, not unresolved. One through
    /// a list is unresolved, since the chart reads no list index.
    #[test]
    fn test_unresolved_values_paths_reports_a_gate_the_config_lacks() {
        let mut contract = keda_contract(Some(serde_json::json!({
            "kafka": { "brokers": ["k:9092"], "group_id": "g", "topics": ["t"] },
            "grpc": { "enabled": null },
        })));
        contract.extra_ports = vec![
            PortContract::tcp("grpc", 6000).when_enabled("config.grpc.enabled"),
            PortContract::tcp("push", 6001).when_equals("config.source.transport", "direct"),
            PortContract::tcp("again", 6002).when_equals("config.source.transport", "grpc"),
            PortContract::tcp("top", 6003).when_enabled("push.enabled"),
            PortContract::tcp("always", 6004),
            PortContract::tcp("listed", 6005).when_equals("config.kafka.topics.0", "t"),
        ];
        assert_eq!(
            contract.unresolved_values_paths(),
            vec![
                "config.source.transport".to_string(),
                "push.enabled".to_string(),
                "config.kafka.topics.0".to_string(),
            ]
        );
    }

    #[test]
    fn test_unresolved_values_paths_follows_the_trigger_and_keda_switches() {
        let source = serde_json::json!({
            "source": { "brokers": "kafka:9092", "group_id": "g", "topics": "t" }
        });

        // The default trigger reads config.kafka, which a source-shaped config lacks.
        assert_eq!(
            keda_contract(Some(source.clone()))
                .unresolved_values_paths()
                .len(),
            3
        );

        let mut pointed = keda_contract(Some(source));
        pointed.keda = pointed.keda.map(|k| {
            k.with_kafka_trigger(crate::deployment::KafkaLagTrigger::under("config.source"))
        });
        assert_eq!(
            pointed.unresolved_values_paths(),
            [] as [std::string::String; 0]
        );

        // No config at all resolves nothing.
        assert_eq!(keda_contract(None).unresolved_values_paths().len(), 3);

        // Nothing is read when the trigger or KEDA itself is off.
        let mut no_trigger = keda_contract(None);
        no_trigger.keda = no_trigger
            .keda
            .map(|k| k.with_kafka_trigger(crate::deployment::KafkaLagTrigger::disabled()));
        assert_eq!(
            no_trigger.unresolved_values_paths(),
            [] as [std::string::String; 0]
        );

        let mut keda_off = keda_contract(None);
        if let Some(keda) = keda_off.keda.as_mut() {
            keda.enabled = false;
        }
        assert_eq!(
            keda_off.unresolved_values_paths(),
            [] as [std::string::String; 0]
        );
    }

    /// `addons` is left out of the JSON while empty, a contract without the key
    /// reads as having none, and a set one reads back whole.
    #[test]
    fn addons_are_omitted_when_empty_and_round_trip_when_set() {
        let mut contract = DeploymentContract::default();
        let text = contract.to_json().unwrap();
        assert!(!text.contains("addons"), "{text}");
        let none: DeploymentContract = serde_json::from_str(&text).unwrap();
        assert_eq!(none.addons, Vec::new());

        contract.addons = vec![crate::deployment::addon::tests::addon()];
        let back: DeploymentContract = serde_json::from_str(&contract.to_json().unwrap()).unwrap();
        assert_eq!(back.addons, contract.addons);
    }
}
