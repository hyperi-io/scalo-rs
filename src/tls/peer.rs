// Project:   scalo
// File:      src/tls/peer.rs
// Purpose:   The certificate a TLS client proved it holds
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use rustls_pki_types::CertificateDer;
use x509_parser::extensions::GeneralName;

/// The leaf certificate a client presented and a [`ServerTls`](super::ServerTls)
/// verified against its client CAs.
///
/// Decide who the client is from the names here. The subject is left out
/// because a CA that signs for several issuers doesn't have to keep it unique.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PeerCertificate {
    /// The certificate as it was sent.
    pub der: CertificateDer<'static>,
    /// Its DNS subject alternative names, in order.
    pub dns_names: Vec<String>,
    /// Its URI subject alternative names, such as a SPIFFE id, in order.
    pub uris: Vec<String>,
}

impl PeerCertificate {
    /// The client's certificate on `connection` once its handshake is done.
    /// `None` when the client presented none.
    #[must_use]
    pub fn of(connection: &rustls::ServerConnection) -> Option<Self> {
        let leaf = connection.peer_certificates()?.first()?;
        Some(Self::read(leaf))
    }

    /// `leaf` with its names. One whose names can't be read has none, so it
    /// matches nobody.
    pub(crate) fn read(leaf: &CertificateDer<'_>) -> Self {
        let mut peer = Self {
            der: leaf.clone().into_owned(),
            dns_names: Vec::new(),
            uris: Vec::new(),
        };
        let names = x509_parser::parse_x509_certificate(leaf)
            .map_err(|e| e.to_string())
            .and_then(|(_, parsed)| match parsed.subject_alternative_name() {
                Ok(names) => Ok(names.map(|names| names.value.clone())),
                Err(e) => Err(e.to_string()),
            });
        let names = match names {
            Ok(Some(names)) => names,
            Ok(None) => return peer,
            Err(error) => {
                tracing::debug!(error, "the client certificate's names can't be read");
                return peer;
            }
        };
        for name in &names.general_names {
            match name {
                GeneralName::DNSName(dns) => peer.dns_names.push((*dns).to_string()),
                GeneralName::URI(uri) => peer.uris.push((*uri).to_string()),
                _ => {}
            }
        }
        peer
    }
}

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, KeyPair, SanType};

    use super::*;

    #[test]
    fn a_leaf_gives_its_names_and_junk_gives_none() {
        let mut params = CertificateParams::new(vec!["a.test".to_string()]).unwrap();
        for uri in ["spiffe://mesh/a", "urn:b"] {
            let uri = SanType::URI(uri.try_into().unwrap());
            params.subject_alt_names.push(uri);
        }
        let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        let leaf = params.self_signed(&key).unwrap();
        let peer = PeerCertificate::read(leaf.der());
        assert_eq!(&peer.der, leaf.der());
        assert_eq!(peer.dns_names, ["a.test"]);
        assert_eq!(peer.uris, ["spiffe://mesh/a", "urn:b"]);

        let junk = PeerCertificate::read(&CertificateDer::from(b"not a certificate".to_vec()));
        assert_eq!((junk.dns_names.len(), junk.uris.len()), (0, 0));
    }
}
