// Project:   scalo
// File:      crates/scalo/src/sub/tls/client.rs
// Purpose:   The one client TLS builder: profile, trust choice, CA files, identity and pins
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Client TLS from a profile, a trust choice, CA files, an optional client
//! identity and key pins.
//!
//! [`ClientTls`] is what a transport's [`ClientTlsConfig`] maps onto, and
//! [`build_client_tls`] turns it into a rustls [`ClientConfig`]. reqwest takes
//! it as a preconfigured TLS config, the gRPC transports run it over each
//! stream they dial, and syslog over its own socket.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::client::{KeyShareSelection, KeyShareSelector, WebPkiServerVerifier};
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, TrustAnchor, UnixTime};

use super::pin;
use super::profile::{ProfileSettings, is_post_quantum};
use super::{TlsError, check_path};
use crate::crypto::{CryptoProfile, KeyShare, TlsException};
use crate::tls_config::{
    ClientIdentityPem, ClientIdentitySource, ClientTlsConfig, SpkiPin, TrustChoice,
};

/// A client certificate chain and its private key, both PEM, for mutual TLS.
///
/// The two paths may name one file holding both.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientIdentity {
    /// The certificate, followed by any intermediates the server needs.
    pub cert_path: PathBuf,
    /// The private key: PKCS#8, PKCS#1 or SEC1.
    pub key_path: PathBuf,
}

/// What a client TLS config is built from.
///
/// The default is the default profile, no exception, [`TrustChoice::Native`],
/// no CA file or root, no client certificate and no pin.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClientTls {
    /// The profile the versions, suites and groups come from.
    pub profile: CryptoProfile,
    /// What the connection adds to the profile, as in [`TlsException`].
    pub exception: Option<TlsException>,
    /// The key share sent first.
    pub key_share: KeyShare,
    /// Which certificates the client accepts the server's from.
    pub trust: TrustChoice,
    /// CA PEM files, each holding one certificate or a bundle.
    pub ca_paths: Vec<PathBuf>,
    /// Roots held in memory, trusted as the CA files are. The OS verifier of
    /// [`TrustChoice::Platform`] takes none, so the build fails with both.
    pub roots: Vec<TrustAnchor<'static>>,
    /// The certificate the client presents, when the server asks for one.
    pub identity: Option<ClientIdentity>,
    /// The certificate the client presents, as PEM bytes, in place of
    /// `identity`. Setting both fails the build.
    pub identity_pem: Option<ClientIdentityPem>,
    /// Pins on the server's public key, checked after its chain verifies.
    /// Empty checks no key.
    pub pin_sha256: Vec<SpkiPin>,
    /// The name the server's certificate is checked against, in place of the
    /// endpoint's host.
    pub server_name: Option<String>,
    /// The connection's name in the exception's startup log, so each
    /// connection that names one logs it. `None` logs it once a process.
    pub connection: Option<String>,
}

impl ClientTls {
    /// `trust` with no CA file and no client certificate.
    #[must_use]
    pub fn new(trust: TrustChoice) -> Self {
        Self {
            trust,
            ..Self::default()
        }
    }

    /// Trust only the CA in `pem_path`.
    #[must_use]
    pub fn pinned(pem_path: impl Into<PathBuf>) -> Self {
        Self::new(TrustChoice::Bundle).with_ca(pem_path)
    }

    /// Trust the CA file at `pem_path` as well.
    #[must_use]
    pub fn with_ca(mut self, pem_path: impl Into<PathBuf>) -> Self {
        self.ca_paths.push(pem_path.into());
        self
    }

    /// Trust `roots` as well: `webpki_roots::TLS_SERVER_ROOTS.iter().cloned()`, or
    /// the `roots` of a [`RootCertStore`]. Under [`TrustChoice::Bundle`] with no CA
    /// file they are all the client trusts.
    #[must_use]
    pub fn with_roots(mut self, roots: impl IntoIterator<Item = TrustAnchor<'static>>) -> Self {
        self.roots.extend(roots);
        self
    }

    /// Present the certificate at `cert_path` with the key at `key_path`.
    #[must_use]
    pub fn with_identity(
        mut self,
        cert_path: impl Into<PathBuf>,
        key_path: impl Into<PathBuf>,
    ) -> Self {
        self.identity = Some(ClientIdentity {
            cert_path: cert_path.into(),
            key_path: key_path.into(),
        });
        self
    }

    /// Present the certificate and key in `pem`, bytes the app already read.
    #[must_use]
    pub fn with_identity_pem(mut self, pem: ClientIdentityPem) -> Self {
        self.identity_pem = Some(pem);
        self
    }

    /// Whether the client presents a certificate, from files or bytes.
    #[must_use]
    pub fn presents_identity(&self) -> bool {
        self.identity.is_some() || self.identity_pem.is_some()
    }

    /// Accept the server's key when it matches `pin`, or any other pin given.
    #[must_use]
    pub fn with_pin(mut self, pin: SpkiPin) -> Self {
        self.pin_sha256.push(pin);
        self
    }

    /// Build on `profile`.
    #[must_use]
    pub fn with_profile(mut self, profile: CryptoProfile) -> Self {
        self.profile = profile;
        self
    }

    /// Widen the profile by `exception`.
    #[must_use]
    pub fn with_exception(mut self, exception: TlsException) -> Self {
        self.exception = Some(exception);
        self
    }

    /// Send `key_share` first.
    #[must_use]
    pub fn with_key_share(mut self, key_share: KeyShare) -> Self {
        self.key_share = key_share;
        self
    }

    /// Check the server's certificate against `name`.
    #[must_use]
    pub fn with_server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = Some(name.into());
        self
    }

    /// Name the connection in the exception's startup log. A URL is cut to
    /// its host and port, so no credentials or path reach the log.
    #[must_use]
    pub fn with_connection(mut self, name: &str) -> Self {
        self.connection = Some(connection_name(name));
        self
    }

    /// The profile widened by the exception, if any.
    ///
    /// # Errors
    ///
    /// [`TlsError::Profiles`] when the `tls.profiles` cascade section does
    /// not parse or is refused, and [`TlsError::Exception`] when the
    /// exception is.
    pub fn profile_settings(&self) -> Result<ProfileSettings, TlsError> {
        crate::crypto::check_tls_section().map_err(TlsError::Profiles)?;
        let settings = ProfileSettings::new(self.profile, self.key_share);
        Ok(match &self.exception {
            Some(exception) => settings.with_exception(exception)?,
            None => settings,
        })
    }
}

impl ClientTlsConfig {
    /// The [`ClientTls`] this section names.
    ///
    /// # Errors
    ///
    /// [`TlsError::Build`] when only one of the client certificate and key is
    /// set.
    pub fn client_tls(&self) -> Result<ClientTls, TlsError> {
        let mut tls = ClientTls {
            profile: self.profile,
            exception: self.exception.clone(),
            key_share: self.key_share,
            trust: self.trust,
            ca_paths: self.ca_paths.clone(),
            roots: Vec::new(),
            identity: None,
            identity_pem: None,
            pin_sha256: self.pin_sha256.clone(),
            server_name: self.server_name.clone(),
            connection: None,
        };
        match self.identity().map_err(TlsError::Build)? {
            Some(ClientIdentitySource::Paths { cert, key }) => tls = tls.with_identity(cert, key),
            Some(ClientIdentitySource::Pem(pem)) => tls = tls.with_identity_pem(pem.clone()),
            None => {}
        }
        Ok(tls)
    }

    /// The [`ClientTls`] a call to `endpoint` runs: `section`, or the defaults
    /// when there is none, for `https://`, and none for any other scheme.
    ///
    /// # Errors
    ///
    /// A `section` beside any other scheme, and the errors of
    /// [`client_tls`](Self::client_tls), as text.
    #[cfg(any(
        feature = "transport-grpc",
        feature = "otel-metrics",
        feature = "otel-tracing"
    ))]
    pub(crate) fn for_endpoint(
        section: Option<&Self>,
        endpoint: &str,
    ) -> Result<Option<ClientTls>, String> {
        match (super::is_https(endpoint), section) {
            (false, None) => Ok(None),
            (false, Some(_)) => Err("TLS: a tls section needs an https:// endpoint".to_string()),
            (true, section) => section
                .cloned()
                .unwrap_or_default()
                .client_tls()
                .map(|tls| Some(tls.with_connection(endpoint)))
                .map_err(|e| e.to_string()),
        }
    }
}

/// Stands in for a connection name that may hold a password.
const NOT_SHOWN: &str = "<not shown>";

/// `name`, or its host and port when it is a URL, without credentials or path.
fn connection_name(name: &str) -> String {
    let Some((_, url)) = name.split_once("://") else {
        // A URL parser takes `https:/host/path` too.
        let may_hold_one = name.contains('@') || super::is_https(name);
        return if may_hold_one { NOT_SHOWN } else { name }.to_string();
    };
    let (authority, rest) = url.split_at(url.find(['/', '?', '#']).unwrap_or(url.len()));
    // A password with an unescaped `/`, `?` or `#` puts an `@` behind the authority.
    if rest.contains('@') || authority.is_empty() {
        return NOT_SHOWN.to_string();
    }
    match authority.rsplit_once('@') {
        Some((_, host)) => host.to_string(),
        None => authority.to_string(),
    }
}

/// Build a rustls [`ClientConfig`] for `tls`.
///
/// Every file is read here, so a missing or wrong file fails the build and
/// not the first handshake.
///
/// # Errors
///
/// [`TlsError::PemRead`] or [`TlsError::NoCertsFound`] for a CA or certificate
/// file, [`TlsError::InvalidPem`] for a key file with no key,
/// [`TlsError::EmptyTrustStore`] when nothing is trusted (`bundle` with no CA
/// file or root), [`TlsError::Profiles`] for a refused `tls.profiles` section,
/// [`TlsError::Exception`] for a refused exception, and
/// [`TlsError::Build`] when the OS verifier cannot start, the key does not
/// match the certificate, the identity is set as files and as PEM bytes, or
/// `platform` is given `roots`.
pub fn build_client_tls(tls: &ClientTls) -> Result<Arc<ClientConfig>, TlsError> {
    build_client_tls_with(tls, NoRoots::Fail)
}

/// What `trust: native` does when the OS root store is empty and no CA file
/// is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoRoots {
    /// Fail the build with [`TlsError::EmptyTrustStore`].
    Fail,
    /// Build a config that refuses every server certificate, for a client
    /// that may only ever call `http://`.
    #[cfg_attr(
        not(feature = "http"),
        allow(dead_code, reason = "only HttpClient builds with no roots")
    )]
    RefuseEveryServer,
}

/// [`build_client_tls`], with `no_roots` deciding an empty native store.
pub(crate) fn build_client_tls_with(
    tls: &ClientTls,
    no_roots: NoRoots,
) -> Result<Arc<ClientConfig>, TlsError> {
    let settings = tls.profile_settings()?;
    let provider = settings.provider();
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&settings.versions())
        .map_err(|e| TlsError::Build(e.to_string()))?;
    let verifier: Arc<dyn ServerCertVerifier> = match tls.trust {
        TrustChoice::Native => match root_store(tls, Roots::WithOs) {
            Ok(roots) => webpki_verifier(roots, provider)?,
            Err(TlsError::EmptyTrustStore) if no_roots == NoRoots::RefuseEveryServer => {
                tracing::warn!(
                    "TLS: the OS root store is empty and tls.ca_paths is unset, so every \
                     https:// call fails as untrusted"
                );
                Arc::new(NoRootVerifier {
                    schemes: provider
                        .signature_verification_algorithms
                        .supported_schemes(),
                })
            }
            Err(e) => return Err(e),
        },
        TrustChoice::Bundle => webpki_verifier(root_store(tls, Roots::Only)?, provider)?,
        TrustChoice::Platform if !tls.roots.is_empty() => {
            return Err(TlsError::Build(
                "trust platform takes no roots from memory: use native or bundle".to_string(),
            ));
        }
        TrustChoice::Platform => platform_verifier(&tls.ca_paths, provider)?,
    };
    let builder = builder
        .dangerous()
        .with_custom_certificate_verifier(pin::checked(
            verifier,
            &tls.pin_sha256,
            tls.profile,
            settings.exception_name(),
        ));
    let identity = match (&tls.identity, &tls.identity_pem) {
        (Some(_), Some(_)) => {
            return Err(TlsError::Build(
                "a client identity takes files or PEM bytes, not both".to_string(),
            ));
        }
        (Some(files), None) => Some(read_identity(files)?),
        (None, Some(pem)) => Some(parse_identity_pem(pem)?),
        (None, None) => None,
    };
    let mut config = match identity {
        Some((chain, key)) => builder
            .with_client_auth_cert(chain, key)
            .map_err(|e| TlsError::Build(format!("client certificate: {e}")))?,
        None => builder.with_no_client_auth(),
    };
    config.kx_selector = match tls.key_share {
        KeyShare::Classical => &OneShare { takes_large: false },
        KeyShare::Profile => &OneShare { takes_large: true },
    };
    settings.log_exception(tls.connection.as_deref());
    tracing::info!(
        connection = tls.connection.as_deref().unwrap_or(""),
        profile = settings.profile().as_str(),
        exception = settings.exception_name().unwrap_or(crate::crypto::NO_EXCEPTION),
        trust = %tls.trust,
        ca_files = tls.ca_paths.len(),
        roots = tls.roots.len(),
        mutual_tls = tls.presents_identity(),
        key_pins = tls.pin_sha256.len(),
        "TLS client config built"
    );
    Ok(Arc::new(config))
}

/// Sends one key share, for the group the server last agreed or the first. rustls
/// would add its first classical one, and it counts the P-384 hybrid as that.
#[derive(Debug)]
struct OneShare {
    /// Whether the group last agreed can be a post-quantum one.
    takes_large: bool,
}

impl KeyShareSelector for OneShare {
    fn select_key_shares(
        &self,
        hint: Option<usize>,
        groups: &[&'static dyn SupportedKxGroup],
    ) -> KeyShareSelection {
        let is_small = |at: usize| groups.get(at).is_some_and(|g| !is_post_quantum(g.name()));
        let last = hint.filter(|&at| self.takes_large || is_small(at));
        KeyShareSelection::new().with(last.unwrap_or(0))
    }
}

/// A verifier with nothing to trust: every server's issuer is unknown.
#[derive(Debug)]
#[cfg_attr(
    not(feature = "http"),
    allow(dead_code, reason = "only HttpClient builds with no roots")
)]
struct NoRootVerifier {
    schemes: Vec<SignatureScheme>,
}

impl ServerCertVerifier for NoRootVerifier {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            CertificateError::UnknownIssuer,
        ))
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            CertificateError::UnknownIssuer,
        ))
    }

    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::InvalidCertificate(
            CertificateError::UnknownIssuer,
        ))
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.schemes.clone()
    }
}

/// rustls's WebPKI verifier over `roots`.
fn webpki_verifier(
    roots: RootCertStore,
    provider: Arc<CryptoProvider>,
) -> Result<Arc<dyn ServerCertVerifier>, TlsError> {
    let verifier = WebPkiServerVerifier::builder_with_provider(Arc::new(roots), provider)
        .build()
        .map_err(|e| TlsError::Build(format!("certificate verifier: {e}")))?;
    Ok(verifier)
}

/// Whether a root store holds the OS roots beside the CA files.
#[derive(Debug, Clone, Copy)]
enum Roots {
    WithOs,
    Only,
}

/// A root store of `tls`'s roots and CA files, with the OS roots for
/// [`Roots::WithOs`].
fn root_store(tls: &ClientTls, roots: Roots) -> Result<RootCertStore, TlsError> {
    let mut store = RootCertStore::empty();
    store.roots.extend(tls.roots.iter().cloned());
    if matches!(roots, Roots::WithOs) {
        add_native_roots(&mut store);
    }
    for path in &tls.ca_paths {
        check_path("ca_paths", path)?;
        let (added, _ignored) = store.add_parsable_certificates(read_certs(path)?);
        if added == 0 {
            return Err(TlsError::NoCertsFound { path: path.clone() });
        }
    }
    if store.is_empty() {
        return Err(TlsError::EmptyTrustStore);
    }
    Ok(store)
}

/// Add the OS root store to `store`, warning for each certificate it could not
/// read.
fn add_native_roots(store: &mut RootCertStore) {
    let result = rustls_native_certs::load_native_certs();
    let (added, ignored) = store.add_parsable_certificates(result.certs);
    for err in result.errors {
        let error = native_root_error(&err);
        tracing::warn!(error, "TLS: error loading a native root (continuing)");
    }
    tracing::debug!(added, ignored, "TLS: OS root store read");
}

/// `err` without the text of a file `SSL_CERT_FILE` names, or of a key pasted
/// into that variable.
fn native_root_error(err: &rustls_native_certs::Error) -> String {
    use rustls_native_certs::ErrorKind;

    match &err.kind {
        ErrorKind::Pem(_) => "a root certificate file holds malformed PEM".to_string(),
        ErrorKind::Io { inner, path } if crate::tls_config::is_pasted_text(path) => {
            format!("{inner}: {}", crate::tls_config::NOT_A_PATH)
        }
        _ => err.to_string(),
    }
}

/// The OS verifier, trusting the CA files at `paths` beside the OS store.
fn platform_verifier(
    paths: &[PathBuf],
    provider: Arc<CryptoProvider>,
) -> Result<Arc<rustls_platform_verifier::Verifier>, TlsError> {
    let mut cas = Vec::new();
    for path in paths {
        check_path("ca_paths", path)?;
        cas.extend(read_certs(path)?);
    }
    let build = |e: rustls::Error| TlsError::Build(format!("OS certificate verifier: {e}"));
    let verifier = if cas.is_empty() {
        rustls_platform_verifier::Verifier::new(provider).map_err(build)?
    } else {
        platform_verifier_with_roots(cas, provider).map_err(build)?
    };
    Ok(Arc::new(verifier))
}

#[cfg(any(all(unix, not(target_os = "android")), windows))]
fn platform_verifier_with_roots(
    cas: Vec<CertificateDer<'static>>,
    provider: Arc<CryptoProvider>,
) -> Result<rustls_platform_verifier::Verifier, rustls::Error> {
    rustls_platform_verifier::Verifier::new_with_extra_roots(cas, provider)
}

/// `rustls-platform-verifier` takes no extra roots on this OS.
#[cfg(not(any(all(unix, not(target_os = "android")), windows)))]
fn platform_verifier_with_roots(
    _cas: Vec<CertificateDer<'static>>,
    _provider: Arc<CryptoProvider>,
) -> Result<rustls_platform_verifier::Verifier, rustls::Error> {
    Err(rustls::Error::General(
        "this OS's verifier takes no CA file: use `native` or `bundle`".to_string(),
    ))
}

/// The certificates parsed from the PEM file at `path`.
///
/// Blocks that are not certificates, and text between blocks, are skipped, so
/// a bundle carrying comments or a key still yields its certificates.
///
/// # Errors
///
/// [`TlsError::PemRead`] when the file cannot be read, and
/// [`TlsError::NoCertsFound`] when it holds no certificate.
pub(super) fn read_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    // Read as bytes: `pem_file_iter` loops forever on a directory (rustls/pki-types#98).
    let bytes = std::fs::read(path).map_err(|e| TlsError::PemRead {
        path: path.to_path_buf(),
        reason: e.to_string(),
    })?;
    let mut certs = Vec::new();
    for block in CertificateDer::pem_slice_iter(&bytes) {
        if let Ok(cert) = block {
            certs.push(cert.into_owned());
        } else {
            // The parser's error can quote the input, and a bundle may hold a key.
            tracing::trace!(path = %path.display(), "TLS: PEM block skipped");
        }
    }
    if certs.is_empty() {
        return Err(TlsError::NoCertsFound {
            path: path.to_path_buf(),
        });
    }
    tracing::debug!(path = %path.display(), certs = certs.len(), "TLS: certificate file read");
    Ok(certs)
}

/// The key parsed from the PEM key file at `path`.
///
/// # Errors
///
/// [`TlsError::PemRead`] when the file cannot be read, and
/// [`TlsError::InvalidPem`] when it holds no private key.
fn read_key(path: &Path) -> Result<PrivateKeyDer<'static>, TlsError> {
    let bytes = std::fs::read(path).map_err(|e| TlsError::PemRead {
        path: path.to_path_buf(),
        reason: e.to_string(),
    })?;
    // The parser's error can quote the input, so it is not passed on.
    let key = PrivateKeyDer::from_pem_slice(&bytes).map_err(|_| TlsError::InvalidPem {
        what: "client key",
        reason: format!("{}: {}", path.display(), super::NO_KEY),
    })?;
    tracing::debug!(path = %path.display(), "TLS: client key read");
    Ok(key)
}

/// The certificate chain and key of `identity`.
fn read_identity(
    identity: &ClientIdentity,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), TlsError> {
    check_path("client_cert_path", &identity.cert_path)?;
    check_path("client_key_path", &identity.key_path)?;
    let chain = read_certs(&identity.cert_path)?;
    let key = read_key(&identity.key_path)?;
    Ok((chain, key))
}

/// The certificate chain and key parsed from `pem`. Errors never quote the
/// key bytes.
fn parse_identity_pem(
    pem: &ClientIdentityPem,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), TlsError> {
    let chain: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(pem.cert_pem())
        .filter_map(Result::ok)
        .collect();
    if chain.is_empty() {
        return Err(TlsError::InvalidPem {
            what: "client certificate",
            reason: "client_identity_pem holds no certificate".to_string(),
        });
    }
    let key = PrivateKeyDer::from_pem_slice(pem.key_pem()).map_err(|_| TlsError::InvalidPem {
        what: "client key",
        reason: format!("client_identity_pem: {}", super::NO_KEY),
    })?;
    Ok((chain, key))
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod tests;
