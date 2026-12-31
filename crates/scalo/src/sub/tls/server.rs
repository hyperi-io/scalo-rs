// Project:   scalo
// File:      crates/scalo/src/sub/tls/server.rs
// Purpose:   Server TLS: certificate reload from file or secret, shared accept helper
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Server TLS with certificate reload.
//!
//! [`ServerTls`] reads a certificate, its key and an optional client CA from
//! files or secret specs and builds a rustls [`ServerConfig`] on the config's
//! [`CryptoProfile`]. The certificate sits in a [`CertResolver`] that
//! every handshake asks, so swapping it reaches every listener built from the
//! same `ServerTls` on its next handshake. A changed client CA rebuilds the
//! config, which [`ServerTls::acceptor`] and [`ServerTls::accept`] pick up per
//! connection.
//!
//! Sources are polled every `reload_interval_secs`. Polling sees a Kubernetes
//! Secret volume's symlink swap and a rotated secret alike. A source that fails
//! to read or parse, or a key that does not match its certificate, keeps the
//! certificate in service. The failure is logged once, and again only when it
//! changes.

use std::fmt;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as SyncMutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, SystemTime};

use arc_swap::ArcSwap;
use rustls::crypto::CryptoProvider;
use rustls::server::danger::ClientCertVerifier;
use rustls::server::{Acceptor, ClientHello, ResolvesServerCert, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::{NamedGroup, ProtocolVersion, RootCertStore, ServerConfig, SignatureScheme};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Mutex;
use tokio_rustls::server::TlsStream;
use tokio_rustls::{LazyConfigAcceptor, TlsAcceptor};

use super::expiry::{ExpiryWatch, Role};
use super::profile::ProfileSettings;
use super::refusal::{Offer, Refusal, RefusalLog};
use super::{TlsError, check_path};
use crate::crypto::KeyShare;
use crate::tls_config::{ClientAuth, ServerTlsConfig, TlsFailure};

/// How often the expiries are looked at, however long a reload is away.
const EXPIRY_INTERVAL: Duration = Duration::from_hours(1);

/// Code-side choices for a [`ServerTls`], as opposed to deployment config.
#[derive(Debug, Clone, Default)]
pub struct ServerTlsOptions {
    /// ALPN protocols offered, most preferred first. Empty offers none.
    pub alpn_protocols: Vec<Vec<u8>>,
    /// The listener's name in the exception's startup log, so each listener
    /// that names one logs it. `None` logs it once a process.
    pub connection: Option<String>,
}

impl ServerTlsOptions {
    /// Options for an HTTP listener: ALPN `h2` then `http/1.1`.
    #[must_use]
    pub fn http() -> Self {
        Self {
            alpn_protocols: vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            connection: None,
        }
    }

    /// Name the listener in the exception's startup log.
    #[must_use]
    pub fn with_connection(mut self, name: impl Into<String>) -> Self {
        self.connection = Some(name.into());
        self
    }
}

/// What a [`ServerTls::reload`] changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Reloaded {
    /// The certificate and key in service were replaced.
    pub certificate: bool,
    /// The client CA was replaced.
    pub client_ca: bool,
}

/// Why a TLS handshake did not complete.
#[derive(Debug, thiserror::Error)]
pub enum HandshakeError {
    /// The client did not finish within the handshake timeout.
    #[error("TLS handshake did not finish within {0:?}")]
    Timeout(Duration),
    /// The handshake failed: no common protocol, a refused client
    /// certificate, a reset connection.
    #[error("TLS handshake failed: {0}")]
    Failed(#[source] std::io::Error),
}

/// The certificate in service, swapped in place by a reload.
///
/// rustls asks it for the certificate on every handshake, so a `ServerConfig`
/// built on it serves a reloaded certificate without being rebuilt.
pub struct CertResolver {
    current: ArcSwap<CertifiedKey>,
}

impl CertResolver {
    fn new(key: CertifiedKey) -> Self {
        Self {
            current: ArcSwap::from_pointee(key),
        }
    }

    /// The certificate and key in service.
    #[must_use]
    pub fn current(&self) -> Arc<CertifiedKey> {
        self.current.load_full()
    }
}

impl fmt::Debug for CertResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CertResolver")
            .field("chain_len", &self.current.load().cert.len())
            .finish_non_exhaustive()
    }
}

impl ResolvesServerCert for CertResolver {
    fn resolve(&self, _client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.current.load_full())
    }
}

/// Server TLS whose certificate reloads from its sources.
///
/// Clones share one certificate, one config and one background task. The task
/// stops once the last clone is dropped.
#[derive(Clone)]
pub struct ServerTls {
    inner: Arc<Inner>,
}

struct Inner {
    config: ServerTlsConfig,
    options: ServerTlsOptions,
    settings: ProfileSettings,
    provider: Arc<CryptoProvider>,
    resolver: Arc<CertResolver>,
    server_config: ArcSwap<ServerConfig>,
    state: Mutex<ReloadState>,
    /// Held while a change of client CA replaces `server_config`.
    client_ca: SyncMutex<ClientCa>,
    refusals: RefusalLog,
    expiry: ExpiryWatch,
}

/// What the last successful load read, and the reload failure being reported.
struct ReloadState {
    identity: u64,
    failure: Option<String>,
}

/// Where the client CA in service came from, with its change detector.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ClientCa {
    Sources(u64),
    App(u64),
}

impl ClientCa {
    fn app(mode: ClientAuth, cas: &[CertificateDer<'_>]) -> Self {
        let mut hasher = DefaultHasher::new();
        std::mem::discriminant(&mode).hash(&mut hasher);
        cas.hash(&mut hasher);
        Self::App(hasher.finish())
    }
}

impl fmt::Debug for ServerTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerTls")
            .field("config", &self.inner.config)
            .field("settings", &self.inner.settings)
            .finish_non_exhaustive()
    }
}

impl ServerTls {
    /// Load with the default [`ServerTlsOptions`].
    ///
    /// # Errors
    ///
    /// As [`load_with`](Self::load_with).
    pub async fn load(config: &ServerTlsConfig) -> Result<Self, TlsError> {
        Self::load_with(config, ServerTlsOptions::default()).await
    }

    /// Read the sources, build the config, and start the task that reloads
    /// them every `reload_interval_secs` and reports when the certificates
    /// expire. Call inside a tokio runtime.
    ///
    /// # Errors
    ///
    /// [`TlsError::MissingSource`] or [`TlsError::ConflictingSource`] for a
    /// certificate, key or CA set up wrongly, [`TlsError::ClientCaRequired`]
    /// when client certificates are asked for with no CA, a read or parse
    /// error for any source, [`TlsError::Profiles`] for a refused
    /// `tls.profiles` section or a client-only profile, [`TlsError::Exception`] for a refused
    /// exception, and [`TlsError::Build`] for a key that does not match its
    /// certificate.
    pub async fn load_with(
        config: &ServerTlsConfig,
        options: ServerTlsOptions,
    ) -> Result<Self, TlsError> {
        Self::load_from(config, options, None).await
    }

    /// [`load_with`](Self::load_with), checking clients against `cas` in place
    /// of the config's CA, which isn't read. For an app that picks its CAs
    /// itself and passes later ones to [`set_client_ca`](Self::set_client_ca).
    ///
    /// # Errors
    ///
    /// As `load_with`, and [`TlsError::ClientCaRequired`] when `client_auth`
    /// asks for a certificate and `cas` is empty.
    pub async fn load_with_client_ca(
        config: &ServerTlsConfig,
        options: ServerTlsOptions,
        cas: Vec<CertificateDer<'static>>,
    ) -> Result<Self, TlsError> {
        Self::load_from(config, options, Some(cas)).await
    }

    async fn load_from(
        config: &ServerTlsConfig,
        options: ServerTlsOptions,
        app_cas: Option<Vec<CertificateDer<'static>>>,
    ) -> Result<Self, TlsError> {
        let sources = Sources::of(config, app_cas.is_none())?;
        if config.client_auth == ClientAuth::None
            && (!config.ca_files.is_empty() || config.ca_secret.is_some())
        {
            tracing::warn!("TLS client CA is set but client_auth is none, so it is unused");
        }
        crate::crypto::check_tls_section().map_err(TlsError::Profiles)?;
        let profile = config
            .profile
            .for_server()
            .map_err(|e| TlsError::Profiles(e.to_string()))?;
        let settings = ProfileSettings::new(profile, KeyShare::Profile);
        let settings = match &config.exception {
            Some(exception) => settings.with_exception(exception)?,
            None => settings,
        };
        let material = sources.read().await?;
        let provider = settings.provider();

        let key = certified_key(&material.cert, &material.key, &provider)?;
        let resolver = Arc::new(CertResolver::new(key));
        let (cas, client_ca) = match app_cas {
            Some(cas) => {
                let set = ClientCa::app(config.client_auth, &cas);
                (in_use(config.client_auth, cas), set)
            }
            None => (
                material.client_cas()?,
                ClientCa::Sources(material.client_ca()),
            ),
        };
        let verifier = client_verifier(config.client_auth, cas.as_deref(), &provider)?;
        let server_config =
            build_server_config(&options, &settings, &provider, verifier, &resolver)?;
        settings.log_exception(options.connection.as_deref());
        tracing::info!(
            connection = options.connection.as_deref().unwrap_or(""),
            profile = settings.profile().as_str(),
            exception = settings.exception_name().unwrap_or(crate::crypto::NO_EXCEPTION),
            client_verification = %config.client_auth,
            "TLS server config built"
        );
        let connection = options.connection.as_deref();
        warn_of_a_key_outside(&settings, &resolver.current(), connection);

        let expiry = ExpiryWatch::new(options.connection.as_deref());
        expiry.hold(Role::Server, &resolver.current().cert);
        if let Some(cas) = &cas {
            expiry.hold(Role::ClientCa, cas);
        }
        expiry.report(SystemTime::now());

        let tls = Self {
            inner: Arc::new(Inner {
                config: config.clone(),
                options,
                settings,
                provider,
                resolver,
                server_config: ArcSwap::from_pointee(server_config),
                state: Mutex::new(ReloadState {
                    identity: material.identity(),
                    failure: None,
                }),
                client_ca: SyncMutex::new(client_ca),
                refusals: RefusalLog::default(),
                expiry,
            }),
        };
        tls.spawn_upkeep();
        Ok(tls)
    }

    /// The config in service. Its certificate reloads in place. A client CA
    /// change replaces the config, so hold this only as long as one handshake.
    #[must_use]
    pub fn server_config(&self) -> Arc<ServerConfig> {
        self.inner.server_config.load_full()
    }

    /// The profile, with its settings, every config from this `ServerTls` is
    /// built on.
    #[must_use]
    pub fn profile_settings(&self) -> ProfileSettings {
        self.inner.settings.clone()
    }

    /// The certificate resolver every config from this `ServerTls` uses.
    #[must_use]
    pub fn resolver(&self) -> Arc<CertResolver> {
        Arc::clone(&self.inner.resolver)
    }

    /// An acceptor on the config in service, for a caller running its own
    /// handshake. Take one per connection.
    #[must_use]
    pub fn acceptor(&self) -> TlsAcceptor {
        TlsAcceptor::from(self.server_config())
    }

    /// How long [`accept`](Self::accept) gives a client to finish.
    #[must_use]
    pub fn handshake_timeout(&self) -> Duration {
        Duration::from_millis(self.inner.config.handshake_timeout_ms)
    }

    /// Run the server handshake on `io`, bounded by the handshake timeout.
    ///
    /// Counts `tls_handshakes_total{protocol, key_exchange, exception}` on
    /// success, `exception` holding the exception's name or `none`, and
    /// `tls_handshake_failures_total{reason}` on failure. A TLS 1.2 handshake
    /// is warned and counted on `tls_tls12_handshakes_total` as well. `peer`
    /// goes into the failure's log and security event. What a client offered is
    /// logged when the listener accepts none of it, once an hour an address.
    ///
    /// # Errors
    ///
    /// [`HandshakeError::Timeout`] when the client is too slow, and
    /// [`HandshakeError::Failed`] for any other failure.
    pub async fn accept<IO>(
        &self,
        io: IO,
        peer: Option<SocketAddr>,
    ) -> Result<TlsStream<IO>, HandshakeError>
    where
        IO: AsyncRead + AsyncWrite + Unpin,
    {
        let limit = self.handshake_timeout();
        let mut offer = None;
        let handshake = async {
            let start = LazyConfigAcceptor::new(Acceptor::default(), io).await?;
            offer = Some(Offer::of(&start.client_hello()));
            start.into_stream(self.server_config()).await
        };
        match tokio::time::timeout(limit, handshake).await {
            Ok(Ok(stream)) => {
                let (_, connection) = stream.get_ref();
                record_handshake(
                    connection.protocol_version(),
                    connection.negotiated_key_exchange_group().map(|g| g.name()),
                    &self.inner.settings,
                );
                Ok(stream)
            }
            Ok(Err(e)) => {
                let refusal = Refusal::of(&e);
                self.inner.refusals.record(refusal, peer, &e.to_string());
                if refusal == Refusal::Offer
                    && let (Some(offer), Some(peer)) = (&offer, peer)
                {
                    let why = TlsFailure::find(&e, &self.inner.settings)
                        .map_or_else(|| e.to_string(), |failure| failure.to_string());
                    let connection = self.inner.options.connection.as_deref().unwrap_or("");
                    self.inner.refusals.log_offer(connection, peer, offer, &why);
                }
                Err(HandshakeError::Failed(e))
            }
            Err(_) => {
                let refusals = &self.inner.refusals;
                refusals.record(Refusal::Timeout, peer, "handshake_timeout");
                Err(HandshakeError::Timeout(limit))
            }
        }
    }

    /// Re-read the sources and swap in whatever changed.
    ///
    /// A new certificate and a new CA are both built before either is
    /// swapped, so a failure changes nothing. The reload task calls this, and
    /// a caller with its own trigger (a secrets rotation event, a signal) can
    /// too. Concurrent calls run one at a time.
    ///
    /// # Errors
    ///
    /// Any read, parse or build error. The certificate and CA in service stay.
    pub async fn reload(&self) -> Result<Reloaded, TlsError> {
        let mut state = self.inner.state.lock().await;
        let before = *self.inner.client_ca();
        let mut result = self.inner.try_reload(&mut state).await;
        // An error can come from a CA the app has replaced since it was read.
        if result.is_err() && *self.inner.client_ca() != before {
            result = self.inner.try_reload(&mut state).await;
        }
        match &result {
            Ok(reloaded) => {
                if state.failure.take().is_some() {
                    tracing::info!("TLS certificate sources readable again");
                }
                if reloaded.certificate || reloaded.client_ca {
                    tracing::info!(
                        certificate_changed = reloaded.certificate,
                        client_ca = reloaded.client_ca,
                        "TLS certificate reloaded"
                    );
                    record_reload("success");
                    #[cfg(feature = "logger")]
                    crate::logger::security::tls_event(
                        "cert_reload",
                        crate::logger::security::SecurityOutcome::Success,
                        None,
                        None,
                    );
                }
            }
            Err(e) => {
                let reason = e.to_string();
                if state.failure.as_deref() != Some(reason.as_str()) {
                    tracing::warn!(
                        error = %reason,
                        "TLS certificate reload failed, keeping the certificate in service"
                    );
                    #[cfg(feature = "logger")]
                    crate::logger::security::tls_event(
                        "cert_reload",
                        crate::logger::security::SecurityOutcome::Failure,
                        Some(&reason),
                        None,
                    );
                    state.failure = Some(reason);
                }
                record_reload("failure");
            }
        }
        result
    }

    /// Check client certificates against `cas` as `mode` says, from the next
    /// handshake on. For an app that picks its CAs itself, such as one a tenant.
    ///
    /// From the first call `client_auth`, `ca_files` and `ca_secret` are no
    /// longer read, and a reload replaces the server certificate alone. The same
    /// `mode` and `cas` again change nothing. Pass the first CAs to
    /// [`load_with_client_ca`](Self::load_with_client_ca), so no client is
    /// admitted before they are in service.
    ///
    /// # Errors
    ///
    /// [`TlsError::ClientCaRequired`] when `mode` asks for a certificate and
    /// `cas` is empty, and [`TlsError::InvalidPem`] or [`TlsError::Build`] when
    /// none of them is a CA rustls can use. The CAs in service stay.
    pub fn set_client_ca(
        &self,
        mode: ClientAuth,
        cas: Vec<CertificateDer<'static>>,
    ) -> Result<(), TlsError> {
        let inner = &self.inner;
        let new = ClientCa::app(mode, &cas);
        let mut client_ca = inner.client_ca();
        if *client_ca == new {
            return Ok(());
        }
        let cas = in_use(mode, cas);
        let verifier = client_verifier(mode, cas.as_deref(), &inner.provider)?;
        let config = inner.build(verifier)?;
        let cas = cas.unwrap_or_default();
        inner.expiry.hold(Role::ClientCa, &cas);
        inner.server_config.store(Arc::new(config));
        *client_ca = new;
        drop(client_ca);
        inner.expiry.report(SystemTime::now());
        tracing::info!(
            connection = inner.options.connection.as_deref().unwrap_or(""),
            client_verification = %mode,
            ca_count = cas.len(),
            "TLS client CA set by the app"
        );
        Ok(())
    }

    /// Poll the sources every `reload_interval_secs` and report the expiries
    /// while a clone is alive.
    fn spawn_upkeep(&self) {
        let every = |period| {
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker
        };
        let period = Duration::from_secs(self.inner.config.reload_interval_secs);
        let mut reload = (!period.is_zero()).then(|| every(period));
        let mut expiry = every(EXPIRY_INTERVAL);
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            // The first tick of each is at once, and the load has just run.
            expiry.tick().await;
            if let Some(reload) = &mut reload {
                reload.tick().await;
            }
            loop {
                let next_reload = async {
                    match &mut reload {
                        Some(reload) => reload.tick().await,
                        None => std::future::pending().await,
                    }
                };
                let is_reload = tokio::select! {
                    _ = next_reload => true,
                    _ = expiry.tick() => false,
                };
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let tls = ServerTls { inner };
                if is_reload {
                    // reload logs and counts its own outcome.
                    let _ = tls.reload().await;
                }
                tls.inner.expiry.report(SystemTime::now());
            }
        });
    }
}

impl Inner {
    fn client_ca(&self) -> MutexGuard<'_, ClientCa> {
        self.client_ca
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// The config that checks clients with `verifier`.
    fn build(&self, verifier: Arc<dyn ClientCertVerifier>) -> Result<ServerConfig, TlsError> {
        build_server_config(
            &self.options,
            &self.settings,
            &self.provider,
            verifier,
            &self.resolver,
        )
    }

    async fn try_reload(&self, state: &mut ReloadState) -> Result<Reloaded, TlsError> {
        let in_service = *self.client_ca();
        let is_apps = matches!(in_service, ClientCa::App(_));
        let sources = Sources::of(&self.config, !is_apps)?;
        let material = sources.read().await?;
        let identity = material.identity();
        let client_ca = ClientCa::Sources(material.client_ca());

        let key = if identity == state.identity {
            None
        } else {
            Some(certified_key(
                &material.cert,
                &material.key,
                &self.provider,
            )?)
        };
        let server_config = if is_apps || client_ca == in_service {
            None
        } else {
            let cas = material.client_cas()?;
            let verifier =
                client_verifier(self.config.client_auth, cas.as_deref(), &self.provider)?;
            Some((self.build(verifier)?, cas.unwrap_or_default()))
        };

        let mut reloaded = Reloaded::default();
        if let Some(key) = key {
            self.expiry.hold(Role::Server, &key.cert);
            warn_of_a_key_outside(&self.settings, &key, self.options.connection.as_deref());
            self.resolver.current.store(Arc::new(key));
            state.identity = identity;
            reloaded.certificate = true;
        }
        if let Some((server_config, cas)) = server_config {
            let mut current = self.client_ca();
            // The app can set its own while the sources are read.
            if *current == in_service {
                self.expiry.hold(Role::ClientCa, &cas);
                self.server_config.store(Arc::new(server_config));
                *current = client_ca;
                reloaded.client_ca = true;
            }
        }
        self.expiry.report(SystemTime::now());
        Ok(reloaded)
    }
}

/// One of the three things a server reads.
#[derive(Clone, Copy)]
enum Part {
    Cert,
    Key,
    Ca,
}

impl Part {
    fn file_field(self) -> &'static str {
        match self {
            Self::Cert => "cert_file",
            Self::Key => "key_file",
            Self::Ca => "ca_files",
        }
    }

    fn secret_field(self) -> &'static str {
        match self {
            Self::Cert => "cert_secret",
            Self::Key => "key_secret",
            Self::Ca => "ca_secret",
        }
    }
}

#[derive(Clone, Copy)]
enum Source<'a> {
    /// One file, or several read as one PEM in order.
    Files(&'a [PathBuf], Part),
    Secret(&'a str, Part),
}

impl<'a> Source<'a> {
    fn of(
        files: &'a [PathBuf],
        secret: Option<&'a String>,
        part: Part,
    ) -> Result<Option<Self>, TlsError> {
        match (files.is_empty(), secret) {
            (false, Some(_)) => Err(TlsError::ConflictingSource {
                file: part.file_field(),
                secret: part.secret_field(),
            }),
            (false, None) => Ok(Some(Self::Files(files, part))),
            (true, Some(spec)) => Ok(Some(Self::Secret(spec, part))),
            (true, None) => Ok(None),
        }
    }

    fn required(
        file: Option<&'a PathBuf>,
        secret: Option<&'a String>,
        part: Part,
    ) -> Result<Self, TlsError> {
        Self::of(file.map_or_default(std::slice::from_ref), secret, part)?.ok_or(
            TlsError::MissingSource {
                file: part.file_field(),
                secret: part.secret_field(),
            },
        )
    }

    async fn read(self) -> Result<Vec<u8>, TlsError> {
        match self {
            Self::Files(paths, part) => {
                let mut pem = Vec::new();
                for path in paths {
                    check_path(part.file_field(), path)?;
                    let bytes = tokio::fs::read(path).await.map_err(|e| TlsError::PemRead {
                        path: path.clone(),
                        reason: e.to_string(),
                    })?;
                    pem.extend_from_slice(&bytes);
                    pem.push(b'\n');
                }
                Ok(pem)
            }
            Self::Secret(spec, part) => read_secret(spec, part).await,
        }
    }
}

#[cfg(feature = "secrets")]
async fn read_secret(spec: &str, part: Part) -> Result<Vec<u8>, TlsError> {
    crate::secrets::resolve(spec)
        .await
        .map(String::into_bytes)
        .map_err(|e| TlsError::SecretRead {
            field: part.secret_field(),
            reason: e.to_string(),
        })
}

#[cfg(not(feature = "secrets"))]
#[allow(
    clippy::unused_async,
    reason = "same signature as the secrets-enabled build"
)]
async fn read_secret(_spec: &str, part: Part) -> Result<Vec<u8>, TlsError> {
    Err(TlsError::SecretsUnsupported {
        field: part.secret_field(),
    })
}

/// A config's sources, checked for shape before anything is read.
struct Sources<'a> {
    cert: Source<'a>,
    key: Source<'a>,
    ca: Option<Source<'a>>,
}

impl<'a> Sources<'a> {
    /// The sources in `config`, without its CA unless `reads_ca`.
    fn of(config: &'a ServerTlsConfig, reads_ca: bool) -> Result<Self, TlsError> {
        let cert = Source::required(
            config.cert_file.as_ref(),
            config.cert_secret.as_ref(),
            Part::Cert,
        )?;
        let key = Source::required(
            config.key_file.as_ref(),
            config.key_secret.as_ref(),
            Part::Key,
        )?;
        if !reads_ca {
            return Ok(Self {
                cert,
                key,
                ca: None,
            });
        }
        let ca = Source::of(&config.ca_files, config.ca_secret.as_ref(), Part::Ca)?;
        let ca = match (config.client_auth, ca) {
            (ClientAuth::Optional | ClientAuth::Required, None) => {
                return Err(TlsError::ClientCaRequired {
                    mode: config.client_auth,
                });
            }
            // With client_auth none a CA checks nothing, so it is not read.
            (ClientAuth::None, Some(_)) => {
                for path in &config.ca_files {
                    check_path("ca_files", path)?;
                }
                None
            }
            (_, ca) => ca,
        };
        Ok(Self { cert, key, ca })
    }

    async fn read(&self) -> Result<Material, TlsError> {
        let ca = match self.ca {
            Some(source) => Some(source.read().await?),
            None => None,
        };
        Ok(Material {
            cert: self.cert.read().await?,
            key: self.key.read().await?,
            ca,
        })
    }
}

/// The bytes one read of the sources returned.
struct Material {
    cert: Vec<u8>,
    key: Vec<u8>,
    ca: Option<Vec<u8>>,
}

impl Material {
    /// Change detector for the certificate and key, not a security digest.
    fn identity(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.cert.hash(&mut hasher);
        self.key.hash(&mut hasher);
        hasher.finish()
    }

    fn client_cas(&self) -> Result<Option<Vec<CertificateDer<'static>>>, TlsError> {
        self.ca
            .as_deref()
            .map(|pem| certificates("client CA", pem))
            .transpose()
    }

    /// Change detector for the client CA.
    fn client_ca(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.ca.hash(&mut hasher);
        hasher.finish()
    }
}

/// Every certificate in `pem`. The parser's error can quote the input, and the
/// file may hold the key too, so the error says only `what` is malformed.
fn certificates(what: &'static str, pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    CertificateDer::pem_slice_iter(pem)
        .collect::<Result<_, _>>()
        .map_err(|_| TlsError::InvalidPem {
            what,
            reason: "malformed PEM: each BEGIN and END line needs a line of its own".to_string(),
        })
}

/// Parse a PEM chain and key into a certificate rustls can serve, refusing a
/// key that does not match the leaf.
fn certified_key(
    cert_pem: &[u8],
    key_pem: &[u8],
    provider: &CryptoProvider,
) -> Result<CertifiedKey, TlsError> {
    let chain = certificates("certificate", cert_pem)?;
    if chain.is_empty() {
        return Err(TlsError::InvalidPem {
            what: "certificate",
            reason: "no certificate in the PEM data".to_string(),
        });
    }
    // The parser's error can quote the input, so it is not passed on.
    let key = PrivateKeyDer::from_pem_slice(key_pem).map_err(|_| TlsError::InvalidPem {
        what: "private key",
        reason: super::NO_KEY.to_string(),
    })?;
    CertifiedKey::from_der(chain, key, provider)
        .map_err(|e| TlsError::Build(format!("certificate and private key: {e}")))
}

/// rustls serves a key of any kind, and a client on the listener's own profile
/// then fails its handshake, so say it here.
fn warn_of_a_key_outside(settings: &ProfileSettings, key: &CertifiedKey, connection: Option<&str>) {
    let mut taken = settings.signatures().supported_schemes();
    if !settings.allow_tls12() {
        // TLS 1.3 takes these on a CA's signature and never a handshake's.
        taken.retain(|scheme| {
            !matches!(
                scheme,
                SignatureScheme::RSA_PKCS1_SHA256
                    | SignatureScheme::RSA_PKCS1_SHA384
                    | SignatureScheme::RSA_PKCS1_SHA512
            )
        });
    }
    if key.key.choose_scheme(&taken).is_none() {
        tracing::warn!(
            connection = connection.unwrap_or(""),
            profile = settings.profile().as_str(),
            key = ?key.key.algorithm(),
            "the certificate's key is not one the TLS profile takes, so a client on that \
             profile can't connect"
        );
    }
}

/// The CAs `mode` checks clients against, `None` when it has none to check.
fn in_use(
    mode: ClientAuth,
    cas: Vec<CertificateDer<'static>>,
) -> Option<Vec<CertificateDer<'static>>> {
    (mode != ClientAuth::None && !cas.is_empty()).then_some(cas)
}

/// The client-certificate check for `mode`, against `cas`.
fn client_verifier(
    mode: ClientAuth,
    cas: Option<&[CertificateDer<'static>]>,
    provider: &Arc<CryptoProvider>,
) -> Result<Arc<dyn ClientCertVerifier>, TlsError> {
    if mode == ClientAuth::None {
        return Ok(WebPkiClientVerifier::no_client_auth());
    }
    let cas = cas.ok_or(TlsError::ClientCaRequired { mode })?;
    let mut roots = RootCertStore::empty();
    let (added, _ignored) = roots.add_parsable_certificates(cas.iter().cloned());
    if added == 0 {
        return Err(TlsError::InvalidPem {
            what: "client CA",
            reason: "no CA certificate that can be read".to_string(),
        });
    }
    let builder =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(provider));
    let builder = match mode {
        ClientAuth::Optional => builder.allow_unauthenticated(),
        ClientAuth::None | ClientAuth::Required => builder,
    };
    builder
        .build()
        .map_err(|e| TlsError::Build(format!("client certificate verifier: {e}")))
}

fn build_server_config(
    options: &ServerTlsOptions,
    settings: &ProfileSettings,
    provider: &Arc<CryptoProvider>,
    verifier: Arc<dyn ClientCertVerifier>,
    resolver: &Arc<CertResolver>,
) -> Result<ServerConfig, TlsError> {
    let resolver: Arc<dyn ResolvesServerCert> = Arc::clone(resolver) as _;
    let mut config = ServerConfig::builder_with_provider(Arc::clone(provider))
        .with_protocol_versions(&settings.versions())
        .map_err(|e| TlsError::Build(e.to_string()))?
        .with_client_cert_verifier(verifier)
        .with_cert_resolver(resolver);
    config.alpn_protocols.clone_from(&options.alpn_protocols);
    Ok(config)
}

#[cfg_attr(
    not(feature = "metrics-core"),
    allow(
        unused_variables,
        reason = "`group` is read only with the `metrics-core` feature"
    )
)]
fn record_handshake(
    protocol: Option<ProtocolVersion>,
    group: Option<NamedGroup>,
    settings: &ProfileSettings,
) {
    if protocol == Some(ProtocolVersion::TLSv1_2) {
        super::pin::note_tls12("server", settings.profile());
    }
    #[cfg(feature = "metrics-core")]
    {
        let protocol = match protocol {
            Some(ProtocolVersion::TLSv1_3) => "1.3",
            Some(ProtocolVersion::TLSv1_2) => "1.2",
            _ => "other",
        };
        metrics::counter!(
            "tls_handshakes_total",
            "protocol" => protocol,
            "key_exchange" => super::profile::key_exchange_label(group),
            "exception" => settings.exception_name().unwrap_or(crate::crypto::NO_EXCEPTION).to_string()
        )
        .increment(1);
    }
}

#[cfg_attr(
    not(feature = "metrics-core"),
    allow(unused_variables, reason = "read only with the `metrics-core` feature")
)]
fn record_reload(result: &'static str) {
    #[cfg(feature = "metrics-core")]
    metrics::counter!("tls_certificate_reloads_total", "result" => result).increment(1);
}

#[cfg(test)]
#[path = "server_tests.rs"]
mod tests;
