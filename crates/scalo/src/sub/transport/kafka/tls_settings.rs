// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/tls_settings.rs
// Purpose:   librdkafka's TLS settings and OpenSSL floor file for a profile
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The librdkafka TLS properties and the OpenSSL floor file scalo's Kafka
//! clients run on, for an app that runs librdkafka in a child process scalo
//! never builds.
//!
//! The child takes [`librdkafka_tls_settings`] as its librdkafka properties
//! and the path [`write_openssl_floor`] returns as its `OPENSSL_CONF`, and so
//! runs on the lists and floor a scalo Kafka client on the same profile runs
//! on.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::crypto::{CryptoProfile, ExceptionAxis, OpenSslLists, TlsException};

/// The first line of every floor file scalo writes, which marks it as scalo's.
pub(crate) const FIRST_LINE: &str =
    "# scalo: the TLS floor and TLS 1.3 suites for Kafka clients, rewritten at start";

/// The librdkafka properties scalo's Kafka clients set for `profile` widened
/// by `exception`: the cipher list, groups and signature algorithms. The
/// version floor and the TLS 1.3 suites have no librdkafka property: they
/// reach OpenSSL through [`write_openssl_floor`], which a child whose
/// exception enables TLS 1.2 runs without.
///
/// # Errors
///
/// A client-only profile, the exception's own refusals, a TLS 1.3 suite, a
/// TLS 1.2 suite OpenSSL has no name for, or any exception in a build without
/// the `tls` feature.
///
/// # Examples
///
/// ```
/// use scalo::crypto::CryptoProfile;
/// use scalo::transport::kafka::librdkafka_tls_settings;
///
/// let settings = librdkafka_tls_settings(CryptoProfile::Cnsa2Strict, None)?;
/// assert!(settings.contains(&("ssl.curves.list", "MLKEM1024".to_string())));
/// assert!(settings.contains(&("ssl.sigalgs.list", "mldsa87".to_string())));
/// # Ok::<(), String>(())
/// ```
pub fn librdkafka_tls_settings(
    profile: CryptoProfile,
    exception: Option<&TlsException>,
) -> Result<Vec<(&'static str, String)>, String> {
    let lists = KafkaLists::resolve(profile, exception)?;
    Ok(lists
        .settings()
        .into_iter()
        .map(|(key, value)| (key, value.to_string()))
        .collect())
}

/// The TLS 1.2 suites librdkafka's cipher list holds a TLS 1.2 peer to while
/// no floor file keeps TLS 1.2 off: ECDHE with AES-256-GCM.
const TLS12_BOUND: &str = "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384";

/// librdkafka's `ssl.cipher.suites` for `lists`: their TLS 1.2 suites, or
/// [`TLS12_BOUND`] where they have none, as the list can't be empty.
fn cipher_suites(lists: OpenSslLists) -> &'static str {
    if lists.tls12_ciphers.is_empty() {
        TLS12_BOUND
    } else {
        lists.tls12_ciphers
    }
}

/// The librdkafka keys that set a TLS list, and the exception axis that
/// widens each instead.
pub(crate) const TLS_LIST_KEYS: [(&str, ExceptionAxis); 3] = [
    ("ssl.cipher.suites", ExceptionAxis::Ciphers),
    ("ssl.curves.list", ExceptionAxis::Groups),
    ("ssl.sigalgs.list", ExceptionAxis::Signatures),
];

/// One Kafka client's three TLS lists: the profile's, then its exception's
/// additions.
#[cfg_attr(
    not(feature = "transport-kafka"),
    allow(dead_code, reason = "unused in some builds with no Kafka transport")
)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct KafkaLists {
    cipher_suites: String,
    curves: String,
    sigalgs: String,
    /// The exception's name when it enables TLS 1.2.
    pub(crate) tls12: Option<String>,
}

impl KafkaLists {
    /// The lists for `profile` widened by `exception`. librdkafka sets no
    /// TLS 1.3 suite or version per client, so an exception widens its groups,
    /// signatures and TLS 1.2 suites, and TLS 1.2 itself only where no floor
    /// file of scalo's holds the process to TLS 1.3.
    ///
    /// # Errors
    ///
    /// A client-only profile, the exception's own refusals, a TLS 1.3 suite, a
    /// TLS 1.2 suite OpenSSL has no name for, or any exception in a build
    /// without the `tls` feature.
    pub(crate) fn resolve(
        profile: CryptoProfile,
        exception: Option<&TlsException>,
    ) -> Result<Self, String> {
        let lists = profile
            .for_server()
            .map_err(|e| e.to_string())?
            .openssl_lists();
        let mut kafka = Self {
            cipher_suites: cipher_suites(lists).to_string(),
            curves: lists.groups.to_string(),
            sigalgs: lists.sigalgs.to_string(),
            tls12: None,
        };
        let Some(exception) = exception else {
            return Ok(kafka);
        };
        kafka.widen(profile, exception)?;
        Ok(kafka)
    }

    /// Lists as given, for a test of what OpenSSL refuses.
    #[cfg(all(test, feature = "transport-kafka", feature = "tls"))]
    pub(crate) fn given(cipher_suites: &str, curves: &str, sigalgs: &str) -> Self {
        Self {
            cipher_suites: cipher_suites.to_string(),
            curves: curves.to_string(),
            sigalgs: sigalgs.to_string(),
            tls12: None,
        }
    }

    /// Append the groups and signatures `exception` adds to `profile`, and
    /// replace the TLS 1.2 suites with its own when it enables TLS 1.2.
    #[cfg(feature = "tls")]
    fn widen(&mut self, profile: CryptoProfile, exception: &TlsException) -> Result<(), String> {
        let added = crate::tls::ProfileSettings::new(profile, crate::crypto::KeyShare::Profile)
            .with_exception(exception)
            .and_then(|settings| settings.openssl_additions())
            .map_err(|e| e.to_string())?;
        if let Some(suite) = added.tls13_ciphers.first() {
            return Err(format!(
                "TLS exception `{}` ciphers: `{suite}` is a TLS 1.3 suite, which a Kafka \
                 connection takes only from the OPENSSL_CONF floor file, since librdkafka sets \
                 none per client",
                exception.name()
            ));
        }
        if added.tls12 {
            self.cipher_suites = added.tls12_ciphers.join(":");
            self.tls12 = Some(exception.name().to_string());
        }
        for (list, more) in [
            (&mut self.curves, &added.groups),
            (&mut self.sigalgs, &added.sigalgs),
        ] {
            for name in more {
                list.push(':');
                list.push_str(name);
            }
        }
        Ok(())
    }

    /// Without the `tls` feature no exception resolves.
    #[cfg(not(feature = "tls"))]
    #[allow(
        clippy::unused_self,
        reason = "the same signature as with the `tls` feature on"
    )]
    fn widen(&mut self, _: CryptoProfile, exception: &TlsException) -> Result<(), String> {
        Err(format!(
            "TLS exception `{}`: a Kafka connection takes an exception only in a build with \
             scalo's `tls` feature",
            exception.name()
        ))
    }

    /// The librdkafka properties these lists set.
    pub(crate) fn settings(&self) -> [(&'static str, &str); 3] {
        [
            (TLS_LIST_KEYS[0].0, &self.cipher_suites),
            (TLS_LIST_KEYS[1].0, &self.curves),
            (TLS_LIST_KEYS[2].0, &self.sigalgs),
        ]
    }
}

/// Write the OpenSSL floor file scalo's Kafka clients run on for `profile`,
/// and return its path for a child process's `OPENSSL_CONF`.
///
/// With `path`, the file is written there in one rename, unless a file there
/// is not one scalo wrote. With none, scalo creates a new file in the temp
/// directory, never one that exists. scalo removes neither: the child's
/// OpenSSL reads it when it starts, so the app removes it once the child exits.
///
/// The file sets OpenSSL's system default, so it reaches every OpenSSL user
/// in the child, not librdkafka alone.
///
/// # Errors
///
/// A client-only profile, the file cannot be read or written, or a file at
/// `path` is not one scalo wrote.
pub fn write_openssl_floor(
    profile: CryptoProfile,
    path: Option<&Path>,
) -> std::io::Result<PathBuf> {
    let profile = profile
        .for_server()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string()))?;
    let text = config_text(profile);
    match path {
        Some(path) if !is_ours(path)? => Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            format!(
                "{}: not a TLS floor file scalo wrote, so it is left alone",
                path.display()
            ),
        )),
        Some(path) => write_whole(path, &text).map(|()| path.to_path_buf()),
        None => write_new(&text),
    }
}

/// The count mixed into each file name this process makes, so no two match.
static NEXT_FILE: AtomicU64 = AtomicU64::new(0);

/// A file name no other process can guess: `stem`, the pid and 64 bits from
/// std's randomly seeded hasher, then `extension`.
fn unguessable_name(stem: &str, extension: &str) -> String {
    use std::hash::{BuildHasher as _, Hasher as _};

    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(NEXT_FILE.fetch_add(1, Ordering::Relaxed));
    format!(
        "{stem}-{}-{:016x}.{extension}",
        std::process::id(),
        hasher.finish()
    )
}

/// Write `text` to a new file in the temp directory under a name no other
/// process can guess, and return its path.
pub(crate) fn write_new(text: &str) -> std::io::Result<PathBuf> {
    let dir = std::env::temp_dir();
    create_new_at(
        std::iter::repeat_with(|| dir.join(unguessable_name("scalo-openssl-floor", "cnf"))),
        text,
    )
}

/// Write `text` to the first of `names` that does not exist yet, and return
/// it, readable and writable by this user alone whatever the umask.
/// `create_new` is `O_CREAT | O_EXCL`, which fails on any file or link at the
/// name, so a planted link is never followed.
///
/// # Errors
///
/// The write fails, or every name is taken.
fn create_new_at(names: impl Iterator<Item = PathBuf>, text: &str) -> std::io::Result<PathBuf> {
    for path in names {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        match options.open(&path) {
            Ok(mut file) => {
                file.write_all(text.as_bytes())?;
                return Ok(path);
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "every candidate name for the TLS floor file is taken",
    ))
}

/// An OpenSSL config setting the floor, the TLS 1.3 suites, the groups and
/// the signature algorithms, which OpenSSL applies to every context it
/// creates.
pub(crate) fn config_text(profile: CryptoProfile) -> String {
    let lists = profile.openssl_lists();
    format!(
        "{FIRST_LINE}\n\
         openssl_conf = scalo_openssl\n\n\
         [scalo_openssl]\n\
         ssl_conf = scalo_ssl\n\n\
         [scalo_ssl]\n\
         system_default = scalo_tls\n\n\
         [scalo_tls]\n\
         MinProtocol = {}\n\
         Ciphersuites = {}\n\
         Groups = {}\n\
         SignatureAlgorithms = {}\n",
        lists.min_protocol, lists.tls13_ciphersuites, lists.groups, lists.sigalgs,
    )
}

/// Write `text` to `path` in one rename, so OpenSSL never reads half of it.
/// The staged file is new under a name no other process can guess, and the
/// rename replaces a link at `path` rather than writing through it.
pub(crate) fn write_whole(path: &Path, text: &str) -> std::io::Result<()> {
    let stem = path
        .file_name()
        .map_or_else(|| "floor".into(), |name| name.to_string_lossy());
    let staged = create_new_at(
        std::iter::repeat_with(|| path.with_file_name(unguessable_name(&stem, "staged"))),
        text,
    )?;
    std::fs::rename(&staged, path).inspect_err(|_| {
        let _ = std::fs::remove_file(&staged);
    })
}

/// Whether `path` is free for scalo to write: missing, or scalo's.
///
/// # Errors
///
/// The file exists but can't be read.
pub(crate) fn is_ours(path: &Path) -> std::io::Result<bool> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(text.lines().next() == Some(FIRST_LINE)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(e) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An exception appends its groups and signatures after the profile's,
    /// replaces the TLS 1.2 bound with its own suites when it enables TLS 1.2,
    /// and is refused a TLS 1.3 suite or a profile that takes none.
    #[cfg(feature = "tls")]
    #[test]
    fn an_exception_widens_the_kafka_lists() {
        type Want =
            Result<(&'static str, String, &'static str, Option<&'static str>), &'static str>;
        const CURVES: &str = "MLKEM1024:SecP384r1MLKEM1024:secp384r1";
        const SIGALGS: &str = "ecdsa_secp384r1_sha384:mldsa87";
        const PUBLIC_PKI: &str = "ecdsa_secp384r1_sha384:mldsa87:ecdsa_secp256r1_sha256:\
                                  ecdsa_secp521r1_sha512:rsa_pss_rsae_sha512:\
                                  rsa_pss_rsae_sha384:rsa_pss_rsae_sha256:rsa_pkcs1_sha512:\
                                  rsa_pkcs1_sha384:rsa_pkcs1_sha256";
        let base = || TlsException::new("edge", "a reason");
        let lists = |profile, exception: Option<TlsException>| {
            let public = librdkafka_tls_settings(profile, exception.as_ref());
            let resolved = KafkaLists::resolve(profile, exception.as_ref());
            // A child process gets the lists and refusals a scalo client gets.
            assert_eq!(
                public,
                resolved
                    .as_ref()
                    .map(|lists| lists
                        .settings()
                        .map(|(key, value)| (key, value.to_string()))
                        .to_vec())
                    .map_err(Clone::clone),
            );
            resolved.map(|lists| {
                let [ciphers, curves, sigalgs] = lists.settings().map(|(_, v)| v.to_string());
                (ciphers, curves, sigalgs, lists.tls12)
            })
        };
        let cnsa2 = CryptoProfile::Cnsa2;
        // (case, profile, exception, the lists and TLS 1.2 exception, or what the refusal names)
        let cases: Vec<(&str, CryptoProfile, Option<TlsException>, Want)> = vec![
            (
                "none",
                cnsa2,
                None,
                Ok((TLS12_BOUND, CURVES.to_string(), SIGALGS, None)),
            ),
            (
                "groups",
                cnsa2,
                Some(base().groups(["x25519", "X25519MLKEM768"])),
                Ok((
                    TLS12_BOUND,
                    format!("{CURVES}:x25519:X25519MLKEM768"),
                    SIGALGS,
                    None,
                )),
            ),
            (
                "public-rest",
                cnsa2,
                Some(TlsException::built_in("public-rest").unwrap()),
                Ok((TLS12_BOUND, format!("{CURVES}:x25519"), PUBLIC_PKI, None)),
            ),
            (
                "tls12",
                cnsa2,
                Some(base().versions(["tls12"])),
                Ok((TLS12_BOUND, CURVES.to_string(), SIGALGS, Some("edge"))),
            ),
            (
                "tls12 with an AES-128 suite",
                cnsa2,
                Some(
                    base()
                        .versions(["tls12"])
                        .ciphers(["TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"]),
                ),
                Ok((
                    "ECDHE-RSA-AES128-GCM-SHA256",
                    CURVES.to_string(),
                    SIGALGS,
                    Some("edge"),
                )),
            ),
            (
                "a TLS 1.3 suite",
                cnsa2,
                Some(base().ciphers(["TLS_CHACHA20_POLY1305_SHA256"])),
                Err(
                    "`TLS_CHACHA20_POLY1305_SHA256` is a TLS 1.3 suite, which a Kafka \
                     connection takes only from the OPENSSL_CONF floor file",
                ),
            ),
            (
                "cnsa2-strict",
                CryptoProfile::Cnsa2Strict,
                Some(base().groups(["x25519"])),
                Err("profile cnsa2-strict takes no exception"),
            ),
        ];
        for (case, profile, exception, want) in cases {
            match (lists(profile, exception), want) {
                (Ok((ciphers, curves, sigalgs, tls12)), Ok(want)) => {
                    assert_eq!(ciphers, want.0, "{case}");
                    assert_eq!(curves, want.1, "{case}");
                    assert_eq!(sigalgs, want.2, "{case}");
                    assert_eq!(tls12.as_deref(), want.3, "{case}");
                }
                (Err(why), Err(want)) => assert!(why.contains(want), "{case}: {why}"),
                (got, want) => panic!("{case}: wanted {want:?}, got {got:?}"),
            }
        }
    }

    /// The file written at a chosen path or a new temp file holds the text
    /// scalo's own floor file holds, and a file scalo did not write is left
    /// alone.
    #[test]
    fn the_written_floor_file_holds_the_clients_floor() {
        let dir = tempfile::tempdir().unwrap();
        for (n, profile) in CryptoProfile::ALL.into_iter().enumerate() {
            let chosen = dir.path().join(format!("floor-{n}.cnf"));
            if profile.client_only() {
                let refused = write_openssl_floor(profile, Some(&chosen)).unwrap_err();
                assert!(
                    refused.to_string().contains("for clients only"),
                    "{refused}"
                );
                assert!(!chosen.exists(), "{profile}");
                let refused = librdkafka_tls_settings(profile, None).unwrap_err();
                assert!(refused.contains("for clients only"), "{refused}");
                continue;
            }
            let written = write_openssl_floor(profile, Some(&chosen)).unwrap();
            assert_eq!(written, chosen);
            let temp = write_openssl_floor(profile, None).unwrap();
            for path in [&written, &temp] {
                assert_eq!(
                    std::fs::read_to_string(path).unwrap(),
                    config_text(profile),
                    "{profile}: {}",
                    path.display()
                );
            }
            let again = write_openssl_floor(profile, None).unwrap();
            assert_ne!(again, temp, "each temp file is new");
            std::fs::remove_file(&temp).unwrap();
            std::fs::remove_file(&again).unwrap();
        }

        let theirs = dir.path().join("theirs.cnf");
        std::fs::write(&theirs, "openssl_conf = site\n").unwrap();
        let refused = write_openssl_floor(CryptoProfile::default(), Some(&theirs)).unwrap_err();
        assert!(refused.to_string().contains("left alone"), "{refused}");
        assert_eq!(
            std::fs::read_to_string(&theirs).unwrap(),
            "openssl_conf = site\n"
        );
    }

    /// A file or a link planted at a candidate name is skipped, never written
    /// through, and with every name taken nothing is written.
    #[cfg(unix)]
    #[test]
    fn a_new_file_never_writes_through_a_planted_name() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim");
        std::fs::write(&victim, "victim\n").unwrap();
        let (file, link, free) = ("file.cnf", "link.cnf", "free.cnf");
        std::fs::write(dir.path().join(file), "planted\n").unwrap();
        std::os::unix::fs::symlink(&victim, dir.path().join(link)).unwrap();
        // (case, candidate names, the name written)
        let cases: [(&str, &[&str], Option<&str>); 4] = [
            ("a free name", &[free], Some(free)),
            (
                "a planted file, then a free name",
                &[file, "free-2.cnf"],
                Some("free-2.cnf"),
            ),
            (
                "a planted link, then a free name",
                &[link, "free-3.cnf"],
                Some("free-3.cnf"),
            ),
            ("every name taken", &[file, link], None),
        ];
        for (case, names, want) in cases {
            let written = create_new_at(names.iter().map(|name| dir.path().join(name)), "floor\n");
            match (written, want) {
                (Ok(path), Some(want)) => {
                    assert_eq!(path, dir.path().join(want), "{case}");
                    assert_eq!(std::fs::read_to_string(&path).unwrap(), "floor\n", "{case}");
                }
                (Err(e), None) => assert_eq!(e.kind(), std::io::ErrorKind::AlreadyExists),
                (got, want) => panic!("{case}: wanted {want:?}, got {got:?}"),
            }
            assert_eq!(
                std::fs::read_to_string(&victim).unwrap(),
                "victim\n",
                "{case}"
            );
            assert_eq!(
                std::fs::read_to_string(dir.path().join(file)).unwrap(),
                "planted\n",
                "{case}"
            );
        }

        // Rewriting through write_whole replaces a link at the path, never its target.
        let floor = dir.path().join("floor.cnf");
        std::os::unix::fs::symlink(&victim, &floor).unwrap();
        write_whole(&floor, "floor\n").unwrap();
        assert!(std::fs::symlink_metadata(&floor).unwrap().is_file());
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "victim\n");

        let first = unguessable_name("scalo-openssl-floor", "cnf");
        assert_ne!(first, unguessable_name("scalo-openssl-floor", "cnf"));
        assert!(first.starts_with(&format!("scalo-openssl-floor-{}-", std::process::id())));
    }
}
