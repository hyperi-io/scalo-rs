// Project:   scalo
// File:      crates/scalo/src/sub/http_server/server.rs
// Purpose:   HTTP server implementation
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! HTTP server implementation using axum.

use crate::http_server::Connections;
use crate::http_server::listen::Bound;
use crate::http_server::serve::places;
use crate::http_server::{HttpServerConfig, HttpServerError, Result};
#[cfg(feature = "tls")]
use crate::tls::{ServerTls, ServerTlsOptions};
use axum::{Router, http::StatusCode, response::IntoResponse, routing::get};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
#[cfg(not(feature = "shutdown"))]
use tokio::signal;
use tokio::sync::watch;
use tower::limit::GlobalConcurrencyLimitLayer;
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::TraceLayer;

/// High-performance HTTP server built on axum.
///
/// Provides graceful shutdown, health endpoints, and Tower middleware support.
pub struct HttpServer {
    config: HttpServerConfig,
    ready: Arc<AtomicBool>,
    #[cfg(feature = "tls")]
    tls: Option<ServerTls>,
    connections: Connections,
    /// The services, each with its own checks.
    services: Router,
    /// The server's health check, removed once the server and its serve
    /// future are gone.
    #[cfg(feature = "health")]
    health: crate::health::HealthRegistration,
}

// `admit` and the services are only called, so a panic elsewhere leaves nothing
// half done in them.
impl std::panic::UnwindSafe for HttpServer {}
impl std::panic::RefUnwindSafe for HttpServer {}

impl HttpServer {
    /// Create a new HTTP server with the given configuration.
    #[must_use]
    pub fn new(config: HttpServerConfig) -> Self {
        let ready = Arc::new(AtomicBool::new(true));

        #[cfg(feature = "health")]
        let health = {
            let r = Arc::clone(&ready);
            crate::health::HealthRegistry::register_scoped("http_server", move || {
                if r.load(Ordering::Relaxed) {
                    crate::health::HealthStatus::Healthy
                } else {
                    crate::health::HealthStatus::Unhealthy
                }
            })
        };

        let connections = config.connections();
        Self {
            config,
            ready,
            #[cfg(feature = "tls")]
            tls: None,
            connections,
            services: Router::new(),
            #[cfg(feature = "health")]
            health,
        }
    }

    /// Create a new HTTP server bound to the specified address.
    #[must_use]
    pub fn bind(address: impl Into<String>) -> Self {
        Self::new(HttpServerConfig::new(address))
    }

    /// Terminate TLS with `tls`, for one `ServerTls` shared with other
    /// listeners. Load it with [`ServerTlsOptions::http`] so clients can
    /// negotiate HTTP/2. The config's `tls` section must then be unset.
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn with_tls(mut self, tls: ServerTls) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Change how connections are taken, from what the config sets.
    ///
    /// ```
    /// # use scalo::http_server::HttpServer;
    /// let server = HttpServer::bind("0.0.0.0:8080")
    ///     .connections(|c| c.admit(|address| address.ip().is_loopback()));
    /// ```
    #[must_use]
    pub fn connections(mut self, change: impl FnOnce(&mut Connections)) -> Self {
        change(&mut self.connections);
        self
    }

    /// Serve `service` beside the app's router and the other services.
    ///
    /// It has the limits it names. The body cap, the request timeout and the cap on
    /// requests at once in the config are for the app's router alone.
    #[cfg(any(
        feature = "transport-http",
        feature = "transport-otlp",
        feature = "transport-grpc"
    ))]
    #[must_use]
    pub fn service(mut self, service: impl super::Service) -> Self {
        self.services = self.services.merge(super::mount(service));
        self
    }

    /// Set the readiness state for the /readyz endpoint.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::SeqCst);
    }

    /// Get the current readiness state.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::SeqCst)
    }

    /// Get a clone of the readiness flag for use in application state.
    #[must_use]
    pub fn ready_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.ready)
    }

    /// Serve the given router until SIGTERM/SIGINT, then drain gracefully.
    ///
    /// # Errors
    ///
    /// Returns an error if binding fails or the server encounters an error.
    pub async fn serve(self, app: Router) -> Result<()> {
        #[cfg(feature = "shutdown")]
        {
            let token = crate::shutdown::install_signal_handler();
            self.serve_with_shutdown(app, token.cancelled_owned()).await
        }
        #[cfg(not(feature = "shutdown"))]
        {
            self.serve_with_shutdown(app, shutdown_signal()).await
        }
    }

    /// Serve with a custom shutdown signal.
    ///
    /// This is useful for testing or when you need custom shutdown logic.
    ///
    /// # Errors
    ///
    /// Returns an error if the config is invalid, TLS fails to load, binding
    /// fails, or the server encounters an error.
    pub async fn serve_with_shutdown<F>(self, app: Router, shutdown: F) -> Result<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let listener = self.bind_listener().await?;
        self.prepare(listener, app).await?.run(shutdown).await
    }

    /// Serve and return a handle for programmatic shutdown.
    ///
    /// Returns a `ShutdownHandle` that can be used to trigger shutdown.
    ///
    /// # Errors
    ///
    /// Returns an error if the config is invalid, TLS fails to load, or
    /// binding fails.
    pub async fn serve_with_handle(self, app: Router) -> Result<(ShutdownHandle, ServerFuture)> {
        let listener = self.bind_listener().await?;
        let prepared = self.prepare(listener, app).await?;
        let (tx, rx) = watch::channel(());
        let handle = ShutdownHandle { sender: tx };
        let signal = async move {
            let _ = rx.clone().changed().await;
        };
        let future = ServerFuture {
            inner: Box::pin(prepared.run(signal)),
        };
        Ok((handle, future))
    }

    /// Validate the config and bind its address.
    async fn bind_listener(&self) -> Result<TcpListener> {
        // A config asking for TLS this build cannot serve fails here, not by
        // binding cleartext.
        self.config.validate().map_err(HttpServerError::TlsConfig)?;
        let addr: SocketAddr =
            self.config
                .bind_address
                .parse()
                .map_err(|e| HttpServerError::Bind {
                    address: self.config.bind_address.clone(),
                    source: std::io::Error::new(std::io::ErrorKind::InvalidInput, e),
                })?;
        TcpListener::bind(addr)
            .await
            .map_err(|e| HttpServerError::Bind {
                address: self.config.bind_address.clone(),
                source: e,
            })
    }

    /// Load TLS and build the router, so every startup error surfaces before
    /// the first request.
    async fn prepare(self, listener: TcpListener, app: Router) -> Result<Prepared> {
        let no_protocol = !self.connections.http1 && !self.connections.http2;
        let why = no_protocol.then_some("neither HTTP/1 nor HTTP/2 is on");
        let no_place = self.config.max_connections == 0;
        if let Some(why) = why.or(no_place.then_some("max_connections 0 lets no request in")) {
            return Err(HttpServerError::Bind {
                address: self.config.bind_address.clone(),
                source: std::io::Error::new(std::io::ErrorKind::InvalidInput, why),
            });
        }
        #[cfg(feature = "tls")]
        let tls = match (self.tls.clone(), self.config.tls.clone()) {
            (Some(_), Some(_)) => {
                return Err(HttpServerError::TlsConfig(
                    "TLS is set both by with_tls and by the tls section".to_string(),
                ));
            }
            (Some(tls), None) => Some(tls),
            (None, Some(config)) => {
                let loaded = ServerTls::load_with(&config, self.tls_options()).await;
                Some(loaded.map_err(|e| HttpServerError::TlsConfig(e.to_string()))?)
            }
            (None, None) => None,
        };
        Ok(Prepared {
            app: self.build_router(app),
            bound: Bound {
                listener,
                #[cfg(feature = "tls")]
                tls,
                connections: self.connections,
                server: "http",
            },
            ready: Arc::clone(&self.ready),
            shutdown_timeout: self.config.shutdown_timeout(),
            #[cfg(feature = "health")]
            health: self.health,
        })
    }

    /// The options for the config's own `tls` section, offering the protocols
    /// that are served.
    #[cfg(feature = "tls")]
    fn tls_options(&self) -> ServerTlsOptions {
        let name = format!("http listener {}", self.config.bind_address);
        let mut options = ServerTlsOptions::http().with_connection(name);
        let Connections { http1, http2, .. } = self.connections;
        options.alpn_protocols.retain(|protocol| match &**protocol {
            b"h2" => http2,
            _ => http1,
        });
        options
    }

    /// Build the final router with optional health endpoints + middleware.
    ///
    /// Applies `tower_http::TraceLayer` (per-request `tracing` spans, default
    /// DEBUG level so probe traffic doesn't flood at INFO) and
    /// `tower_http::TimeoutLayer` (per-request deadline from
    /// [`HttpServerConfig::request_timeout`], on the app's routes).
    fn build_router(&self, app: Router) -> Router {
        // Requests over the cap wait, and upstream sees backpressure through its
        // send timeout. A probe never waits behind them.
        let cap = Arc::new(places(self.config.max_connections));
        let cap = GlobalConcurrencyLimitLayer::with_semaphore(cap);
        // A request's time starts once it has a place.
        let limit = self.config.request_timeout();
        let limit = TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, limit);
        let mut router = app.layer(limit).layer(cap);

        if self.config.enable_health_endpoints {
            // /livez and /readyz are the whole surface -- no aliases. A second
            // path meaning the same thing eventually stops meaning the same
            // thing, and an alias that keeps answering 200 hides a probe still
            // aimed at a retired name. A startupProbe targets /livez:
            // Kubernetes suspends liveness until it passes, so one path gives
            // both a generous boot budget and a tight liveness period.
            let ready = Arc::clone(&self.ready);
            router = router
                .route("/livez", get(health_live))
                .route("/readyz", get(move || health_ready(Arc::clone(&ready))));
        }

        #[cfg(all(feature = "health", feature = "serde_json"))]
        if self.config.enable_health_endpoints {
            router = router.route("/health/detailed", get(health_detailed));
        }

        #[cfg(feature = "config")]
        if self.config.enable_config_endpoint {
            router = router.route("/config", get(config_dump));
        }

        // Every route, extractor or not, gets the cap, so a custom extractor or
        // a streamed body cannot buffer past it.
        if self.config.max_body_bytes > 0 {
            router = router.layer(RequestBodyLimitLayer::new(self.config.max_body_bytes));
        }

        let router = router.layer(TraceLayer::new_for_http());
        // Merged into the app's router, which keeps the path checks it was made
        // with.
        if self.services.has_routes() {
            router.merge(self.services.clone())
        } else {
            router
        }
    }
}

/// A bound, configured server waiting for its shutdown signal.
struct Prepared {
    bound: Bound,
    app: Router,
    ready: Arc<AtomicBool>,
    shutdown_timeout: Duration,
    #[cfg(feature = "health")]
    health: crate::health::HealthRegistration,
}

impl Prepared {
    /// Serve until `shutdown`, then drain for at most `shutdown_timeout`, so
    /// Kubernetes' `terminationGracePeriodSeconds` is not blown.
    ///
    /// Ready flips to false before the drain starts, so /readyz answers 503 and
    /// the endpoint controller stops routing while requests finish.
    async fn run<F>(self, shutdown: F) -> Result<()>
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        #[cfg(feature = "health")]
        let _health = self.health;
        #[cfg(feature = "logger")]
        if let Ok(address) = self.bound.listener.local_addr() {
            #[cfg(feature = "tls")]
            let tls = self.bound.tls.is_some();
            #[cfg(not(feature = "tls"))]
            let tls = false;
            tracing::info!(%address, tls, "HTTP server listening");
        }
        let ready = self.ready;
        let signal = async move {
            shutdown.await;
            ready.store(false, Ordering::SeqCst);
        };
        let draining = self.bound.accept(self.app, signal).await;
        let drained = tokio::time::timeout(self.shutdown_timeout, draining.finished()).await;
        if drained.is_err() {
            #[cfg(feature = "logger")]
            tracing::warn!(
                timeout_ms = u64::try_from(self.shutdown_timeout.as_millis()).unwrap_or(u64::MAX),
                "HTTP server drain timed out, so the connections left are cut"
            );
        }
        #[cfg(feature = "logger")]
        tracing::info!("HTTP server shut down");
        Ok(())
    }
}

/// Handle for triggering server shutdown.
#[derive(Clone)]
pub struct ShutdownHandle {
    sender: watch::Sender<()>,
}

impl ShutdownHandle {
    /// Trigger graceful shutdown.
    pub fn shutdown(self) {
        let _ = self.sender.send(());
    }
}

/// Future representing the running server.
pub struct ServerFuture {
    inner: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>,
}

impl std::future::Future for ServerFuture {
    type Output = Result<()>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.inner.as_mut().poll(cx)
    }
}

/// Liveness endpoint handler.
async fn health_live() -> impl IntoResponse {
    (StatusCode::OK, [JSON], crate::probe::ALIVE)
}

/// The content type of every probe body.
const JSON: (axum::http::HeaderName, &str) = (axum::http::header::CONTENT_TYPE, "application/json");

/// Readiness endpoint handler.
///
/// Checks the local ready flag AND (when the `health` feature is enabled)
/// the global [`HealthRegistry`](crate::health::HealthRegistry). Both must
/// be true for a 200 response. Otherwise 503.
async fn health_ready(ready: Arc<AtomicBool>) -> impl IntoResponse {
    let locally_ready = ready.load(Ordering::SeqCst);

    #[cfg(feature = "health")]
    let registry_ready = crate::health::HealthRegistry::is_ready();
    #[cfg(not(feature = "health"))]
    let registry_ready = true;

    if locally_ready && registry_ready {
        (StatusCode::OK, [JSON], crate::probe::READY)
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [JSON],
            crate::probe::NOT_READY,
        )
    }
}

/// Detailed health endpoint returning per-component status as JSON.
///
/// Returns the output of [`HealthRegistry::to_json()`](crate::health::HealthRegistry::to_json),
/// which includes overall status and each registered component's state.
#[cfg(all(feature = "health", feature = "serde_json"))]
async fn health_detailed() -> impl IntoResponse {
    let json = crate::health::HealthRegistry::to_json();
    axum::Json(json)
}

/// Config registry dump endpoint handler (redacted).
#[cfg(feature = "config")]
async fn config_dump() -> impl IntoResponse {
    let effective = crate::config::registry::dump_effective();
    let defaults = crate::config::registry::dump_defaults();

    let body = serde_json::json!({
        "effective": effective,
        "defaults": defaults,
        "sections": crate::config::registry::sections()
            .iter()
            .map(|s| serde_json::json!({
                "key": s.key,
                "type": s.type_name,
            }))
            .collect::<Vec<_>>(),
    });

    (
        StatusCode::OK,
        [("content-type", "application/json")],
        serde_json::to_string_pretty(&body).unwrap_or_default(),
    )
}

/// Wait for a shutdown signal (SIGTERM or SIGINT).
///
/// Used as fallback when the `shutdown` feature is not enabled.
#[cfg(not(feature = "shutdown"))]
async fn shutdown_signal() {
    let ctrl_c = async {
        signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };

    #[cfg(unix)]
    let terminate = async {
        signal::unix::signal(signal::unix::SignalKind::terminate())
            .expect("failed to install signal handler")
            .recv()
            .await;
    };

    // A console close or a system shutdown, which Windows gives the process
    // only a few seconds to act on.
    #[cfg(windows)]
    let terminate = async {
        match (
            signal::windows::ctrl_close(),
            signal::windows::ctrl_shutdown(),
        ) {
            (Ok(mut close), Ok(mut shutdown)) => {
                tokio::select! {
                    _ = close.recv() => {},
                    _ = shutdown.recv() => {},
                }
            }
            _ => std::future::pending::<()>().await,
        }
    };

    #[cfg(not(any(unix, windows)))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }

    #[cfg(feature = "logger")]
    tracing::info!("Shutdown signal received, starting graceful shutdown");
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tokio::sync::Notify;
    use tower::ServiceExt;

    #[cfg(feature = "tls")]
    #[test]
    fn tls_offers_h2_only_when_it_is_served() {
        let (h1, h2) = (b"http/1.1".to_vec(), b"h2".to_vec());
        for (enable_http2, change, want) in [
            (true, (true, true), vec![h2.clone(), h1.clone()]),
            (false, (true, false), vec![h1.clone()]),
            (true, (true, false), vec![h1]),
            (true, (false, true), vec![h2]),
        ] {
            let config = HttpServerConfig {
                enable_http2,
                ..HttpServerConfig::default()
            };
            let server = HttpServer::new(config);
            let server = server.connections(|c| (c.http1, c.http2) = change);
            let offered = server.tls_options().alpn_protocols;
            assert_eq!(offered, want, "{enable_http2} {change:?}");
        }
    }

    /// A server that could answer nothing doesn't start.
    #[tokio::test]
    async fn a_server_that_takes_no_request_does_not_start() {
        for (max_connections, http1, want) in [(0, true, "max_connections"), (1, false, "HTTP/1")] {
            let server = HttpServer::new(HttpServerConfig {
                bind_address: "127.0.0.1:0".to_string(),
                enable_http2: false,
                max_connections,
                ..HttpServerConfig::default()
            });
            let server = server.connections(|c| c.http1 = http1);
            let error = server.serve_with_handle(Router::new()).await.err();
            let error = error.expect("an error").to_string();
            assert!(error.contains(want), "{error}");
        }
    }

    /// A route that records whether it ran, behind a server with this body cap.
    fn capped_ingest(max_body_bytes: usize) -> (Router, Arc<AtomicBool>) {
        let ran = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&ran);
        let handler = move |body: axum::body::Bytes| {
            seen.store(true, Ordering::SeqCst);
            async move { body.len().to_string() }
        };
        let server = HttpServer::new(HttpServerConfig {
            max_body_bytes,
            ..HttpServerConfig::default()
        });
        let app = server.build_router(Router::new().route("/ingest", axum::routing::post(handler)));
        (app, ran)
    }

    fn post_ingest(len: usize) -> Request<Body> {
        Request::builder()
            .method("POST")
            .uri("/ingest")
            .header("content-length", len)
            .body(Body::from(vec![b'x'; len]))
            .unwrap()
    }

    #[tokio::test]
    async fn a_body_over_the_limit_is_refused_before_the_handler_runs() {
        let (app, ran) = capped_ingest(16);

        let over = app.clone().oneshot(post_ingest(32)).await.unwrap();
        assert_eq!(over.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert!(
            !ran.load(Ordering::SeqCst),
            "the handler ran for a refused body"
        );

        let under = app.oneshot(post_ingest(16)).await.unwrap();
        assert_eq!(under.status(), StatusCode::OK);
        assert!(ran.load(Ordering::SeqCst));
    }

    /// `max_connections` requests at once over all the routes, not over each. A
    /// probe never waits for one.
    #[tokio::test]
    async fn the_routes_share_one_limit_on_requests_at_once() {
        let (entered, leave) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let (inside, let_go) = (Arc::clone(&entered), Arc::clone(&leave));
        let held = move || async move {
            inside.notify_one();
            let_go.notified().await;
        };
        let server = HttpServer::new(HttpServerConfig {
            max_connections: 1,
            ..HttpServerConfig::default()
        });
        let routes = Router::new()
            .route("/held", get(held))
            .route("/other", get(|| async {}));
        let app = server.build_router(routes);
        let ask = |path| {
            let request = Request::get(path).body(Body::empty()).unwrap();
            tokio::spawn(app.clone().oneshot(request))
        };
        let held = ask("/held");
        entered.notified().await;
        let mut other = ask("/other");
        let early = tokio::time::timeout(Duration::from_millis(100), &mut other).await;
        assert!(early.is_err(), "a second request ran beside the first");
        let probe = tokio::time::timeout(Duration::from_secs(5), ask("/livez")).await;
        assert!(probe.is_ok(), "a probe waited for a request");
        leave.notify_one();
        for answer in [held, other] {
            assert_eq!(answer.await.unwrap().unwrap().status(), StatusCode::OK);
        }
    }

    /// The wait for a place isn't taken from a request's time.
    #[tokio::test(start_paused = true)]
    async fn a_request_that_waited_has_its_whole_time() {
        let answers = |max_connections, takes_ms| async move {
            let server = HttpServer::new(HttpServerConfig {
                max_connections,
                request_timeout_ms: 300,
                ..HttpServerConfig::default()
            });
            let takes = move || tokio::time::sleep(Duration::from_millis(takes_ms));
            let app = server.build_router(Router::new().route("/", get(takes)));
            let ask = || app.clone().oneshot(Request::new(Body::empty()));
            let (one, two) = tokio::join!(ask(), ask());
            [one, two].map(|answer| answer.unwrap().status().as_u16())
        };
        assert_eq!(answers(1, 200).await, [200, 200]);
        assert_eq!(answers(usize::MAX, 400).await, [408, 408]);
    }

    #[tokio::test]
    async fn a_zero_limit_turns_the_cap_off() {
        let (app, ran) = capped_ingest(0);
        let response = app.oneshot(post_ingest(64 * 1024)).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(ran.load(Ordering::SeqCst));
    }

    #[cfg(feature = "health")]
    #[tokio::test]
    async fn the_health_check_lasts_as_long_as_the_server() {
        let server = HttpServer::bind("127.0.0.1:0");
        let id = server.health.id();
        let (handle, serving) = server
            .serve_with_handle(Router::new())
            .await
            .expect("bound");
        assert!(crate::health::HealthRegistry::is_registered(id));
        handle.shutdown();
        serving.await.expect("a clean shutdown");
        assert!(
            !crate::health::HealthRegistry::is_registered(id),
            "a stopped server still counts against readiness"
        );

        let dropped = HttpServer::bind("127.0.0.1:0");
        let id = dropped.health.id();
        drop(dropped);
        assert!(!crate::health::HealthRegistry::is_registered(id));
    }

    #[tokio::test]
    async fn test_health_live() {
        let config = HttpServerConfig::default();
        let server = HttpServer::new(config);
        let app = server.build_router(Router::new());

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/livez")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_health_ready_when_ready() {
        #[cfg(feature = "health")]
        crate::health::HealthRegistry::reset();

        let config = HttpServerConfig::default();
        let server = HttpServer::new(config);
        server.set_ready(true);
        let app = server.build_router(Router::new());

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_health_ready_when_not_ready() {
        let config = HttpServerConfig::default();
        let server = HttpServer::new(config);
        server.set_ready(false);
        let app = server.build_router(Router::new());

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/readyz")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn test_server_with_handle() {
        // Test the handle API works with an actual server
        let config = HttpServerConfig::new("127.0.0.1:0");
        let server = HttpServer::new(config);

        let app = Router::new().route("/", get(|| async { "Hello" }));

        // Test the handle API compiles and works
        let (handle, future) = server.serve_with_handle(app).await.unwrap();

        // Shutdown immediately
        handle.shutdown();

        // Wait for server to finish
        future.await.unwrap();
    }

    /// Kaz #38: the K8s-standard `/livez` and `/readyz` paths must be mounted.
    #[tokio::test]
    async fn k8s_standard_health_paths_are_mounted() {
        let config = HttpServerConfig::default();
        let server = HttpServer::new(config);
        let app = server.build_router(Router::new());

        for path in &["/livez", "/readyz"] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(*path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "path={path}");
        }
    }

    /// Retired paths are GONE, not quietly still answering.
    ///
    /// An alias that keeps returning 200 hides a probe still aimed at the old
    /// name, which is how a chart and an app drift apart unnoticed.
    #[tokio::test]
    async fn retired_health_paths_are_not_mounted() {
        let config = HttpServerConfig::default();
        let server = HttpServer::new(config);
        let app = server.build_router(Router::new());

        for path in &[
            "/healthz",
            "/health/live",
            "/health/ready",
            "/health/startup",
            "/startupz",
        ] {
            let response = app
                .clone()
                .oneshot(Request::builder().uri(*path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "path={path}");
        }
    }

    /// Regression: shutdown signal flips the readiness
    /// flag so /readyz returns 503 before the drain window
    /// completes. K8s endpoint controller stops routing on the 503.
    #[tokio::test]
    async fn shutdown_signal_flips_ready_before_drain() {
        let config = HttpServerConfig::new("127.0.0.1:0");
        let server = HttpServer::new(config);
        let ready = server.ready_flag();
        assert!(ready.load(Ordering::SeqCst), "ready starts true");

        let app = Router::new().route(
            "/slow",
            get(|| async {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                "done"
            }),
        );

        let (handle, future) = server.serve_with_handle(app).await.unwrap();
        let server_task = tokio::spawn(future);

        // Trigger shutdown -- handle.shutdown() drops the watch sender.
        handle.shutdown();

        // Allow the signal future to observe + flip readiness.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !ready.load(Ordering::SeqCst),
            "ready must flip to false post-shutdown",
        );

        let _ = server_task.await;
    }

    #[test]
    fn test_ready_flag() {
        let config = HttpServerConfig::default();
        let server = HttpServer::new(config);

        assert!(server.is_ready());
        server.set_ready(false);
        assert!(!server.is_ready());
        server.set_ready(true);
        assert!(server.is_ready());
    }

    #[cfg(feature = "tls")]
    mod tls {
        use super::*;
        use crate::tls::ServerTlsConfig;
        use crate::tls::test_pki::{TestCa, connect, connector, write};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        /// A config serving `ca`'s certificate from files in `dir`.
        fn tls_config(dir: &tempfile::TempDir, ca: &TestCa) -> HttpServerConfig {
            let leaf = ca.server("http");
            let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
            write(&cert, &leaf.cert_pem);
            write(&key, &leaf.key_pem);
            HttpServerConfig {
                tls: Some(ServerTlsConfig {
                    reload_interval_secs: 0,
                    ..ServerTlsConfig::from_files(cert, key)
                }),
                ..HttpServerConfig::new("127.0.0.1:0")
            }
        }

        /// The section's profile reaches the handshake: a cnsa2 client meets a
        /// cnsa2 server on ML-KEM-1024.
        #[tokio::test]
        async fn the_tls_section_profile_reaches_the_handshake() {
            let ca = TestCa::new("http profile ca");
            let dir = tempfile::TempDir::new().unwrap();
            let mut config = tls_config(&dir, &ca);
            if let Some(tls) = config.tls.as_mut() {
                tls.profile = crate::crypto::CryptoProfile::Cnsa2;
            }
            let server = HttpServer::new(config);
            let listener = server.bind_listener().await.unwrap();
            let addr = listener.local_addr().unwrap();
            let prepared = server.prepare(listener, Router::new()).await.unwrap();
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            let running = tokio::spawn(prepared.run(async move {
                let _ = stopped.await;
            }));
            let stream = connect(&connector(&ca.pem(), None, &[b"http/1.1"]), addr)
                .await
                .unwrap();
            assert_eq!(
                stream
                    .get_ref()
                    .1
                    .negotiated_key_exchange_group()
                    .map(|g| g.name()),
                Some(rustls::NamedGroup::MLKEM1024)
            );
            drop(stream);
            stop.send(()).unwrap();
            running.await.unwrap().unwrap();
        }

        #[tokio::test]
        async fn serves_https_from_the_config_paths() {
            let ca = TestCa::new("http ca");
            let dir = tempfile::TempDir::new().unwrap();
            let server = HttpServer::new(tls_config(&dir, &ca));
            let listener = server.bind_listener().await.unwrap();
            let addr = listener.local_addr().unwrap();
            let prepared = server.prepare(listener, Router::new()).await.unwrap();
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            let running = tokio::spawn(prepared.run(async move {
                let _ = stopped.await;
            }));

            let offers: [(&[&[u8]], &[u8]); 2] = [
                (&[b"h2", b"http/1.1"], b"h2"),
                (&[b"http/1.1"], b"http/1.1"),
            ];
            for (offered, chosen) in offers {
                let stream = connect(&connector(&ca.pem(), None, offered), addr)
                    .await
                    .unwrap();
                assert_eq!(stream.get_ref().1.alpn_protocol(), Some(chosen));
            }

            let mut stream = connect(&connector(&ca.pem(), None, &[b"http/1.1"]), addr)
                .await
                .unwrap();
            stream
                .write_all(b"GET /livez HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            let mut response = Vec::new();
            while !response.windows(4).any(|w| w == b"\r\n\r\n") {
                let mut chunk = [0u8; 512];
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0, "closed before the response headers");
                response.extend_from_slice(&chunk[..read]);
            }
            let response = String::from_utf8_lossy(&response);
            assert!(response.starts_with("HTTP/1.1 200"), "{response}");

            stop.send(()).unwrap();
            running.await.unwrap().unwrap();
        }

        #[tokio::test]
        async fn tls_from_both_with_tls_and_the_config_paths_is_refused() {
            let ca = TestCa::new("both ca");
            let dir = tempfile::TempDir::new().unwrap();
            let config = tls_config(&dir, &ca);
            let section = config.tls.clone().unwrap();
            let tls = ServerTls::load(&section).await.unwrap();
            let result = HttpServer::new(config)
                .with_tls(tls)
                .serve_with_handle(Router::new())
                .await;
            assert!(
                matches!(result, Err(HttpServerError::TlsConfig(_))),
                "TLS set twice was accepted"
            );
        }
    }
}
