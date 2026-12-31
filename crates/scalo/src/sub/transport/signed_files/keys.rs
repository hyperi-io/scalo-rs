// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/keys.rs
// Purpose:   ML-DSA-87 signatures over the manifests and lists of signed files
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A manifest and a list are each a [DSSE](https://github.com/secure-systems-lab/dsse)
//! v1 envelope, which signs the type with the payload, so one can't pass for the other.

use std::collections::HashMap;

use aws_lc_rs::encoding::AsDer as _;
use aws_lc_rs::signature::{
    KeyPair as _, ML_DSA_87, ML_DSA_87_SIGNING, ParsedPublicKey, PqdsaKeyPair,
};
use base64::Engine as _;
use base64::prelude::{BASE64_STANDARD, BASE64_URL_SAFE};
use rustls_pki_types::pem::PemObject as _;
use rustls_pki_types::{PrivatePkcs8KeyDer, SubjectPublicKeyInfoDer};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha384};
use zeroize::Zeroize as _;

use super::format::Flaw;
use crate::transport::error::{TransportError, TransportResult};

/// Signatures read from one envelope: room for an old key beside a new one, and
/// a bound on the checks an envelope from nobody can cost.
const MOST_SIGNATURES: usize = 4;

/// What an envelope holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Manifest,
    List,
}

impl Kind {
    const fn payload_type(self) -> &'static str {
        match self {
            Self::Manifest => "application/vnd.scalo.signed-files.manifest.v1+json",
            Self::List => "application/vnd.scalo.signed-files.list.v1+json",
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Envelope {
    payload_type: String,
    payload: String,
    signatures: Vec<Signature>,
}

#[derive(Serialize, Deserialize)]
struct Signature {
    /// Which key signed, for a person to read. Nothing signs it, so nothing here reads it.
    #[serde(default)]
    keyid: String,
    sig: String,
}

/// The bytes a signature covers, DSSE's pre-authentication encoding.
fn covered(payload_type: &str, payload: &[u8]) -> Vec<u8> {
    let type_len = payload_type.len();
    let mut all = format!("DSSEv1 {type_len} {payload_type} {} ", payload.len()).into_bytes();
    all.extend_from_slice(payload);
    all
}

/// DSSE has a reader take either alphabet.
fn from_base64(text: &str) -> Option<Vec<u8>> {
    let decoded = BASE64_STANDARD.decode(text);
    decoded.or_else(|_| BASE64_URL_SAFE.decode(text)).ok()
}

/// The key a site signs with.
pub(super) struct SigningKey {
    pair: PqdsaKeyPair,
    id: String,
}

impl SigningKey {
    /// Read an ML-DSA-87 key from PKCS#8 in PEM. The error never quotes it.
    pub(super) fn from_pem(pem: &[u8]) -> TransportResult<Self> {
        let bad = || TransportError::Config("signed files: not an ML-DSA-87 private key".into());
        let mut der = PrivatePkcs8KeyDer::from_pem_slice(pem).map_err(|_| bad())?;
        let pair = PqdsaKeyPair::from_pkcs8(&ML_DSA_87_SIGNING, der.secret_pkcs8_der());
        der.zeroize();
        let pair = pair.map_err(|_| bad())?;
        let public = pair.public_key().as_der().map_err(|_| bad())?;
        let id = crate::hex::encode(&Sha384::digest(public.as_ref())[..8]);
        Ok(Self { pair, id })
    }

    /// The signed envelope of `payload`.
    pub(super) fn seal(&self, kind: Kind, payload: &[u8]) -> TransportResult<Vec<u8>> {
        let failed = |why: &str| TransportError::Internal(format!("signed files: {why}"));
        let payload_type = kind.payload_type();
        let mut sig = vec![0; ML_DSA_87_SIGNING.signature_len()];
        self.pair
            .sign(&covered(payload_type, payload), &mut sig)
            .map_err(|_| failed("the signature could not be made"))?;
        let envelope = Envelope {
            payload_type: payload_type.to_owned(),
            payload: BASE64_STANDARD.encode(payload),
            signatures: vec![Signature {
                keyid: self.id.clone(),
                sig: BASE64_STANDARD.encode(sig),
            }],
        };
        serde_json::to_vec(&envelope).map_err(|e| failed(&e.to_string()))
    }
}

/// The public keys of each site, several while one is being replaced.
pub(super) struct SiteKeys(HashMap<String, Vec<ParsedPublicKey>>);

impl SiteKeys {
    /// Read each site's public keys, one or more in a PEM text.
    pub(super) fn from_pem<'a>(
        sites: impl IntoIterator<Item = (&'a str, &'a [u8])>,
    ) -> TransportResult<Self> {
        let mut keys: HashMap<String, Vec<ParsedPublicKey>> = HashMap::new();
        for (site, pem) in sites {
            let bad = || {
                let what = "signed files: not ML-DSA-87 public keys for site";
                TransportError::Config(format!("{what} `{site}`"))
            };
            let mut read = Vec::new();
            for der in SubjectPublicKeyInfoDer::pem_slice_iter(pem) {
                let der = der.map_err(|_| bad())?;
                read.push(ParsedPublicKey::new(&ML_DSA_87, der).map_err(|_| bad())?);
            }
            if read.is_empty() {
                return Err(bad());
            }
            keys.entry(site.to_owned()).or_default().append(&mut read);
        }
        Ok(Self(keys))
    }

    /// One site with a new key.
    #[cfg(fuzzing)]
    pub(super) fn generated(site: &str) -> Self {
        let pair = PqdsaKeyPair::generate(&ML_DSA_87_SIGNING).expect("a key pair");
        let public = ParsedPublicKey::new(&ML_DSA_87, pair.public_key()).expect("its public key");
        Self(HashMap::from([(site.to_owned(), vec![public])]))
    }

    pub(super) fn has(&self, site: &str) -> bool {
        self.0.contains_key(site)
    }

    pub(super) fn sites(&self) -> impl Iterator<Item = &str> {
        self.0.keys().map(String::as_str)
    }

    /// The payload of `envelope`, when one of its signatures is by a key of `site`.
    pub(super) fn open(&self, site: &str, kind: Kind, envelope: &[u8]) -> Result<Vec<u8>, Flaw> {
        let keys = self.0.get(site).ok_or(Flaw::Unsigned)?;
        let envelope: Envelope = serde_json::from_slice(envelope).map_err(|_| Flaw::Malformed)?;
        let payload_type = kind.payload_type();
        if envelope.payload_type != payload_type || envelope.signatures.len() > MOST_SIGNATURES {
            return Err(Flaw::Malformed);
        }
        let payload = from_base64(&envelope.payload).ok_or(Flaw::Malformed)?;
        let covered = covered(payload_type, &payload);
        let is_ours = |signature: &Signature| {
            from_base64(&signature.sig)
                .is_some_and(|sig| keys.iter().any(|k| k.verify_sig(&covered, &sig).is_ok()))
        };
        if envelope.signatures.iter().any(is_ours) {
            Ok(payload)
        } else {
            Err(Flaw::Unsigned)
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// A new key pair in PEM, private then public.
    pub(crate) fn pair() -> (String, String) {
        let pair = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).unwrap();
        (pair.serialize_pem(), pair.public_key_pem())
    }

    /// The protocol's own test vector.
    #[test]
    fn what_is_signed_is_as_the_protocol_says() {
        assert_eq!(
            covered("http://example.com/HelloWorld", b"hello world"),
            b"DSSEv1 29 http://example.com/HelloWorld 11 hello world"
        );
    }

    #[test]
    fn only_the_keys_of_the_site_open_an_envelope() {
        let [(old, old_pub), (new, new_pub), (other, other_pub)] = [pair(), pair(), pair()];
        let both = format!("{old_pub}{new_pub}");
        let keys = [("a", both.as_bytes()), ("b", other_pub.as_bytes())];
        let keys = SiteKeys::from_pem(keys).unwrap();
        assert!(keys.has("a") && keys.has("b") && !keys.has("c"));
        let [old, new, other] = [old, new, other].map(|key| {
            let key = SigningKey::from_pem(key.as_bytes()).unwrap();
            key.seal(Kind::Manifest, b"{}").unwrap()
        });
        for (site, kind, envelope, want) in [
            ("a", Kind::Manifest, &old, Ok(b"{}".to_vec())),
            ("a", Kind::Manifest, &new, Ok(b"{}".to_vec())),
            ("b", Kind::Manifest, &other, Ok(b"{}".to_vec())),
            ("a", Kind::Manifest, &other, Err(Flaw::Unsigned)),
            ("b", Kind::Manifest, &old, Err(Flaw::Unsigned)),
            ("c", Kind::Manifest, &old, Err(Flaw::Unsigned)),
            ("a", Kind::List, &old, Err(Flaw::Malformed)),
        ] {
            assert_eq!(keys.open(site, kind, envelope), want, "{site} {kind:?}");
        }
    }

    #[test]
    fn a_changed_envelope_does_not_open() {
        type Change = fn(&mut Envelope);
        let (private, public) = pair();
        let keys = SiteKeys::from_pem([("a", public.as_bytes())]).unwrap();
        let key = SigningKey::from_pem(private.as_bytes()).unwrap();
        let sealed = key.seal(Kind::List, br#"{"last":7}"#).unwrap();
        let open = |change: Change| {
            let mut envelope: Envelope = serde_json::from_slice(&sealed).unwrap();
            change(&mut envelope);
            keys.open("a", Kind::List, &serde_json::to_vec(&envelope).unwrap())
        };
        let changes: [(Change, Flaw); 8] = [
            (
                |e| e.payload = BASE64_STANDARD.encode(r#"{"last":8}"#),
                Flaw::Unsigned,
            ),
            (|e| e.payload.push('!'), Flaw::Malformed),
            (
                |e| e.payload_type = Kind::Manifest.payload_type().into(),
                Flaw::Malformed,
            ),
            (|e| e.signatures.clear(), Flaw::Unsigned),
            (|e| e.signatures[0].sig.clear(), Flaw::Unsigned),
            (|e| e.signatures[0].sig.truncate(400), Flaw::Unsigned),
            (
                |e| {
                    let sig = &mut e.signatures[0].sig;
                    let first = if sig.starts_with('A') { "B" } else { "A" };
                    sig.replace_range(..1, first);
                },
                Flaw::Unsigned,
            ),
            (
                |e| {
                    while e.signatures.len() <= MOST_SIGNATURES {
                        let sig = e.signatures[0].sig.clone();
                        let keyid = String::new();
                        e.signatures.push(Signature { keyid, sig });
                    }
                },
                Flaw::Malformed,
            ),
        ];
        for (nth, (change, want)) in changes.into_iter().enumerate() {
            assert_eq!(open(change), Err(want), "{nth}");
        }
        for cut in [0, 1, sealed.len() / 2, sealed.len() - 1] {
            let opened = keys.open("a", Kind::List, &sealed[..cut]);
            assert_eq!(opened, Err(Flaw::Malformed), "{cut}");
        }
        // Neither the hint nor the alphabet is part of what is signed.
        assert!(open(|e| e.signatures[0].keyid = "someone".into()).is_ok());
        let other_alphabet: Change = |e| {
            let sig = &mut e.signatures[0].sig;
            *sig = sig.replace('+', "-").replace('/', "_");
        };
        assert!(open(other_alphabet).is_ok());
    }

    #[test]
    fn a_key_of_another_kind_is_named_and_never_quoted() {
        let p384 = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
        let (private, public) = pair();
        for pem in [p384.serialize_pem(), public.clone(), String::new()] {
            let error = SigningKey::from_pem(pem.as_bytes()).err().unwrap();
            let error = error.to_string();
            assert!(error.ends_with("not an ML-DSA-87 private key"), "{error}");
        }
        let mixed = format!("{public}{}", p384.public_key_pem());
        for pem in [p384.public_key_pem(), mixed, private, String::new()] {
            let error = SiteKeys::from_pem([("a", pem.as_bytes())]).err().unwrap();
            assert!(error.to_string().ends_with("for site `a`"), "{error}");
        }
    }
}
