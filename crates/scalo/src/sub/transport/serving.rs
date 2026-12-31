// Project:   scalo
// File:      crates/scalo/src/sub/transport/serving.rs
// Purpose:   Start and stop the server under the HTTP, OTLP and gRPC receivers
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One listener with its TLS, from bind to stop.

use std::io;
use std::net::SocketAddr;

use axum::Router;
use tokio_util::sync::CancellationToken;

use super::listener::bind_tcp;
use crate::http_server::Connections;
use crate::http_server::listen::Bound;
use crate::tls::{ServerTls, ServerTlsConfig, ServerTlsOptions, TlsError};

/// What a receiver listens with.
pub(super) struct Listen<'a> {
    /// Names the listener in the TLS log lines, before its address.
    pub(super) name: &'static str,
    pub(super) address: SocketAddr,
    pub(super) recv_buffer: Option<u32>,
    pub(super) tls: Option<&'a ServerTlsConfig>,
    pub(super) connections: Connections,
    /// Labels the closed-connection counter.
    pub(super) server: &'static str,
}

/// Why a receiver can't listen.
pub(super) enum ListenError {
    Tls(TlsError),
    Bind(io::Error),
}

impl Listen<'_> {
    /// Load the TLS files and bind the address.
    pub(super) async fn bind(self) -> Result<Listening, ListenError> {
        let tls = match self.tls {
            None => None,
            Some(config) => {
                let mut options = ServerTlsOptions::http()
                    .with_connection(format!("{} {}", self.name, self.address));
                if !self.connections.http1 {
                    options.alpn_protocols = vec![b"h2".to_vec()];
                }
                let loaded = Box::pin(ServerTls::load_with(config, options)).await;
                Some(loaded.map_err(ListenError::Tls)?)
            }
        };
        let listener = bind_tcp(self.address, self.recv_buffer)
            .await
            .map_err(ListenError::Bind)?;
        let address = listener.local_addr().map_err(ListenError::Bind)?;
        let bound = Bound {
            listener,
            tls,
            connections: self.connections,
            server: self.server,
        };
        Ok(Listening { address, bound })
    }
}

/// A receiver's address, bound and not yet served.
pub(super) struct Listening {
    address: SocketAddr,
    bound: Bound,
}

impl Listening {
    /// Serve `router`.
    pub(super) fn serve(self, router: Router) -> Serving {
        let Self { address, bound } = self;
        let (stop, gone) = (CancellationToken::new(), CancellationToken::new());
        let (stopped, freed) = (stop.clone(), gone.clone().drop_guard());
        tokio::spawn(async move {
            let left = bound.accept(router, stopped.cancelled_owned()).await;
            drop(freed);
            // Each connection ends with its requests.
            left.finished().await;
        });
        Serving {
            address,
            stop,
            gone,
        }
    }
}

/// A receiver's server, which stops when this is dropped.
pub(super) struct Serving {
    address: SocketAddr,
    stop: CancellationToken,
    /// Cancelled once the address is free.
    gone: CancellationToken,
}

impl Serving {
    /// The address bound, with any port 0 resolved.
    pub(super) const fn address(&self) -> SocketAddr {
        self.address
    }

    /// Free the address. Open connections finish their requests on their own,
    /// so a client that never completes one can't hold this up. Idempotent.
    pub(super) async fn stop(&self) {
        self.stop.cancel();
        self.gone.cancelled().await;
    }

    /// Cancelled once it takes no more connections.
    #[cfg(feature = "transport-otlp")]
    pub(super) fn gone(&self) -> CancellationToken {
        self.gone.clone()
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
