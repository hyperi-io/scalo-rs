// Project:   scalo
// File:      crates/scalo/src/sub/tls/hybrid.rs
// Purpose:   The SecP384r1MLKEM1024 hybrid key exchange, built from rustls's own groups
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! SecP384r1MLKEM1024 (RFC 10024), the ECDHE P-384 and ML-KEM-1024 hybrid,
//! composed of rustls's aws-lc-rs `SECP384R1` and `MLKEM1024` groups in the
//! shape rustls gives its own `SECP256R1MLKEM768`.
//!
//! RFC 10024 puts the classical half first everywhere: the client share is
//! the uncompressed P-384 point then the ML-KEM-1024 encapsulation key
//! (section 4.1), the server share the P-384 point then the ML-KEM ciphertext
//! (section 4.2), and the shared secret the ECDHE x-coordinate then the
//! ML-KEM secret (section 4.3). Each half validates its own input.

use rustls::crypto::aws_lc_rs::kx_group as kx;
use rustls::crypto::{ActiveKeyExchange, CompletedKeyExchange, SharedSecret, SupportedKxGroup};
use rustls::ffdhe_groups::FfdheGroup;
use rustls::{Error, NamedGroup, PeerMisbehaved, ProtocolVersion};

/// The IANA codepoint, RFC 10024 section 7.3.
const CODEPOINT: u16 = 0x11ED;

/// An uncompressed P-384 point: 0x04, then x and y of 48 bytes each.
const SECP384R1_SHARE_LEN: usize = 97;

/// An ML-KEM-1024 encapsulation key and an ML-KEM-1024 ciphertext are both
/// 1,568 bytes, so the client and server shares split at the same place.
const MLKEM1024_SHARE_LEN: usize = 1568;

/// The SecP384r1MLKEM1024 key exchange.
pub(crate) static SECP384R1MLKEM1024: &dyn SupportedKxGroup = &Secp384r1MlKem1024;

/// The group's name, as rustls reads the codepoint from the wire.
#[must_use]
pub(crate) fn name() -> NamedGroup {
    NamedGroup::from(CODEPOINT)
}

/// Whether `group` is SecP384r1MLKEM1024.
#[must_use]
pub(crate) fn is_secp384r1mlkem1024(group: NamedGroup) -> bool {
    u16::from(group) == CODEPOINT
}

/// The classical and post-quantum halves of a share, or `None` when the
/// share is not one of this group's length.
fn split(share: &[u8]) -> Option<(&[u8], &[u8])> {
    if share.len() == SECP384R1_SHARE_LEN + MLKEM1024_SHARE_LEN {
        Some(share.split_at(SECP384R1_SHARE_LEN))
    } else {
        None
    }
}

const INVALID_KEY_SHARE: Error = Error::PeerMisbehaved(PeerMisbehaved::InvalidKeyShare);

#[derive(Debug)]
struct Secp384r1MlKem1024;

impl SupportedKxGroup for Secp384r1MlKem1024 {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        let classical = kx::SECP384R1.start()?;
        let post_quantum = kx::MLKEM1024.start()?;
        let pub_key = [classical.pub_key(), post_quantum.pub_key()].concat();
        Ok(Box::new(Active {
            classical,
            post_quantum,
            pub_key,
        }))
    }

    fn start_and_complete(&self, client_share: &[u8]) -> Result<CompletedKeyExchange, Error> {
        let (classical_share, post_quantum_share) = split(client_share).ok_or(INVALID_KEY_SHARE)?;
        let classical = kx::SECP384R1.start_and_complete(classical_share)?;
        let post_quantum = kx::MLKEM1024.start_and_complete(post_quantum_share)?;
        Ok(CompletedKeyExchange {
            group: name(),
            pub_key: [classical.pub_key, post_quantum.pub_key].concat(),
            secret: SharedSecret::from(
                [
                    classical.secret.secret_bytes(),
                    post_quantum.secret.secret_bytes(),
                ]
                .concat(),
            ),
        })
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        None
    }

    fn name(&self) -> NamedGroup {
        name()
    }

    /// SP 800-56C approves a concatenated secret on its first part, which is
    /// the ECDHE secret here.
    fn fips(&self) -> bool {
        kx::SECP384R1.fips()
    }

    fn usable_for_version(&self, version: ProtocolVersion) -> bool {
        version == ProtocolVersion::TLSv1_3
    }
}

/// A client's key exchange in progress.
struct Active {
    classical: Box<dyn ActiveKeyExchange>,
    post_quantum: Box<dyn ActiveKeyExchange>,
    pub_key: Vec<u8>,
}

impl ActiveKeyExchange for Active {
    fn complete(self: Box<Self>, server_share: &[u8]) -> Result<SharedSecret, Error> {
        let (classical_share, post_quantum_share) = split(server_share).ok_or(INVALID_KEY_SHARE)?;
        let classical = self.classical.complete(classical_share)?;
        let post_quantum = self.post_quantum.complete(post_quantum_share)?;
        Ok(SharedSecret::from(
            [classical.secret_bytes(), post_quantum.secret_bytes()].concat(),
        ))
    }

    /// Lets rustls offer the P-384 half as its own key share, so a P-384 peer
    /// needs no second round trip.
    fn hybrid_component(&self) -> Option<(NamedGroup, &[u8])> {
        Some((self.classical.group(), self.classical.pub_key()))
    }

    fn complete_hybrid_component(
        self: Box<Self>,
        peer_pub_key: &[u8],
    ) -> Result<SharedSecret, Error> {
        self.classical.complete(peer_pub_key)
    }

    fn pub_key(&self) -> &[u8] {
        &self.pub_key
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        None
    }

    fn group(&self) -> NamedGroup {
        name()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The shares and the secret follow RFC 10024: P-384 first, then
    /// ML-KEM-1024, 1,665 bytes each way and an 80-byte secret. A client built
    /// from rustls's two groups by hand agrees the same secret, which pins the
    /// order of both halves.
    #[test]
    fn shares_and_secret_follow_rfc_10024() {
        let client = SECP384R1MLKEM1024.start().unwrap();
        assert_eq!(u16::from(client.group()), 0x11ED);
        assert_eq!(client.pub_key().len(), 1665);
        assert_eq!(
            client.pub_key()[0],
            0x04,
            "an uncompressed P-384 point leads"
        );
        let (component, share) = client.hybrid_component().unwrap();
        assert_eq!(component, NamedGroup::secp384r1);
        assert_eq!(share, &client.pub_key()[..97]);

        let server = SECP384R1MLKEM1024
            .start_and_complete(client.pub_key())
            .unwrap();
        assert!(is_secp384r1mlkem1024(server.group));
        assert_eq!(server.pub_key.len(), 1665);
        assert_eq!(server.pub_key[0], 0x04);
        let client_secret = client.complete(&server.pub_key).unwrap();
        assert_eq!(client_secret.secret_bytes().len(), 80);
        assert_eq!(client_secret.secret_bytes(), server.secret.secret_bytes());

        let classical = kx::SECP384R1.start().unwrap();
        let post_quantum = kx::MLKEM1024.start().unwrap();
        let by_hand = [classical.pub_key(), post_quantum.pub_key()].concat();
        let server = SECP384R1MLKEM1024.start_and_complete(&by_hand).unwrap();
        let (ecdhe, ciphertext) = server.pub_key.split_at(97);
        let ecdhe = classical.complete(ecdhe).unwrap();
        let mlkem = post_quantum.complete(ciphertext).unwrap();
        assert_eq!(ecdhe.secret_bytes().len(), 48);
        assert_eq!(mlkem.secret_bytes().len(), 32);
        assert_eq!(
            server.secret.secret_bytes(),
            [ecdhe.secret_bytes(), mlkem.secret_bytes()].concat(),
            "the ECDHE secret, then the ML-KEM secret"
        );
    }

    /// A share of the wrong length, or with a half that fails its own check,
    /// is refused on both sides.
    #[test]
    fn malformed_shares_are_refused() {
        let client = SECP384R1MLKEM1024.start().unwrap();
        let mut not_a_point = client.pub_key().to_vec();
        not_a_point[0] = 0x05;
        let long = [client.pub_key(), &[0_u8][..]].concat();
        for (name, share) in [
            ("short", &client.pub_key()[..1664]),
            ("long", &long[..]),
            ("not a point", &not_a_point[..]),
        ] {
            assert!(
                SECP384R1MLKEM1024.start_and_complete(share).is_err(),
                "server, {name}"
            );
        }
        let short = vec![0x04; 1664];
        assert_eq!(client.complete(&short).err(), Some(INVALID_KEY_SHARE));
    }
}
