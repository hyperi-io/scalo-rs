// Project:   scalo
// File:      src/transport/kafka/tls_settings.rs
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
//! and the path [`write_openssl_floor`] returns as its `OPENSSL_CONF`, with
//! `allow_tls12` from [`allow_tls12`], and so runs on the lists and floor a
//! scalo Kafka client on the same profile runs on.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::crypto::{CryptoProfile, OpenSslLists, TlsProfiles};

/// The first line of every floor file scalo writes, which marks it as scalo's.
pub(crate) const FIRST_LINE: &str =
    "# scalo: the TLS floor and TLS 1.3 suites for Kafka clients, rewritten at start";

/// The librdkafka properties scalo's Kafka clients set for `profile` with
/// TLS 1.2 on where `allow_tls12` asks and the profile has it.
///
/// `ssl.cipher.suites` is always set. `ssl.curves.list` and `ssl.sigalgs.list`
/// are set for the cnsa2 profiles only, as `standard` takes OpenSSL's groups
/// and signature algorithms. The version floor and the TLS 1.3 suites have no
/// librdkafka property: they reach OpenSSL through [`write_openssl_floor`].
///
/// # Examples
///
/// ```
/// use scalo::crypto::CryptoProfile;
/// use scalo::transport::kafka::librdkafka_tls_settings;
///
/// let settings = librdkafka_tls_settings(CryptoProfile::Cnsa2Strict, false);
/// assert!(settings.contains(&("ssl.curves.list", "MLKEM1024")));
/// assert!(settings.contains(&("ssl.sigalgs.list", "mldsa87")));
/// ```
#[must_use]
pub fn librdkafka_tls_settings(
    profile: CryptoProfile,
    allow_tls12: bool,
) -> Vec<(&'static str, &'static str)> {
    let lists = profile.openssl_lists(allow_tls12);
    let mut settings = vec![("ssl.cipher.suites", cipher_suites(lists))];
    if lists.apply_groups_and_sigalgs {
        settings.push(("ssl.curves.list", lists.groups));
        settings.push(("ssl.sigalgs.list", lists.sigalgs));
    }
    settings
}

/// librdkafka's `ssl.cipher.suites` for `lists`. With TLS 1.2 off the floor
/// file refuses it, and standard's TLS 1.2 suites bound what a peer gets
/// while the file is not written.
fn cipher_suites(lists: OpenSslLists) -> &'static str {
    if lists.tls12_ciphers.is_empty() {
        CryptoProfile::Standard.openssl_lists(true).tls12_ciphers
    } else {
        lists.tls12_ciphers
    }
}

/// Whether scalo's Kafka clients on `profile` allow TLS 1.2: the profile has
/// it and the `tls.profiles` cascade section, over the app default, turns it
/// on.
///
/// # Errors
///
/// The `tls` section does not parse, or sets `allow_tls12` on `cnsa2`.
pub fn allow_tls12(profile: CryptoProfile) -> Result<bool, String> {
    TlsProfiles::from_cascade().map(|profiles| tls12_on(profile, profiles))
}

/// Whether `profiles` turns TLS 1.2 on for `profile`, which must have it.
pub(crate) fn tls12_on(profile: CryptoProfile, profiles: TlsProfiles) -> bool {
    profile.has_tls12() && profiles.options(profile).allow_tls12
}

/// Write the OpenSSL floor file scalo's Kafka clients run on for `profile`
/// and `allow_tls12`, and return its path for a child process's
/// `OPENSSL_CONF`.
///
/// With `path`, the file is written there in one rename, unless a file there
/// is not one scalo wrote. With none, scalo creates a new file in the temp
/// directory, never one that exists. scalo removes neither: the child reads
/// it at its first TLS context, so the app removes it once the child exits.
///
/// The file sets OpenSSL's system default, so it reaches every OpenSSL user
/// in the child, not librdkafka alone.
///
/// # Errors
///
/// The file cannot be written, or a file at `path` is not one scalo wrote.
pub fn write_openssl_floor(
    profile: CryptoProfile,
    allow_tls12: bool,
    path: Option<&Path>,
) -> std::io::Result<PathBuf> {
    let text = config_text(profile, allow_tls12);
    match path {
        Some(path) if !is_ours(path) => Err(std::io::Error::new(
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
/// it. `create_new` is `O_CREAT | O_EXCL`, which fails on any file or link at
/// the name, so a planted link is never followed.
///
/// # Errors
///
/// The write fails, or every name is taken.
fn create_new_at(names: impl Iterator<Item = PathBuf>, text: &str) -> std::io::Result<PathBuf> {
    for path in names {
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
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

/// An OpenSSL config setting the floor and the TLS 1.3 suites, and for the
/// cnsa2 profiles the groups and signature algorithms, which OpenSSL applies
/// to every context it creates.
pub(crate) fn config_text(profile: CryptoProfile, tls12: bool) -> String {
    let lists = profile.openssl_lists(tls12);
    let groups = if lists.apply_groups_and_sigalgs {
        format!(
            "Groups = {}\nSignatureAlgorithms = {}\n",
            lists.groups, lists.sigalgs
        )
    } else {
        String::new()
    };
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
         {groups}",
        lists.min_protocol, lists.tls13_ciphersuites,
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
pub(crate) fn is_ours(path: &Path) -> bool {
    match std::fs::read_to_string(path) {
        Ok(text) => text.lines().next() == Some(FIRST_LINE),
        Err(e) => e.kind() == std::io::ErrorKind::NotFound,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each floor a Kafka client can ask, in config's names.
    const FLOORS: [(CryptoProfile, bool); 4] = [
        (CryptoProfile::Standard, true),
        (CryptoProfile::Standard, false),
        (CryptoProfile::Cnsa2, false),
        (CryptoProfile::Cnsa2Strict, false),
    ];

    /// The file written at a chosen path or a new temp file holds the text
    /// scalo's own floor file holds, and a file scalo did not write is left
    /// alone.
    #[test]
    fn the_written_floor_file_holds_the_clients_floor() {
        let dir = tempfile::tempdir().unwrap();
        for (n, (profile, tls12)) in FLOORS.into_iter().enumerate() {
            let chosen = dir.path().join(format!("floor-{n}.cnf"));
            let written = write_openssl_floor(profile, tls12, Some(&chosen)).unwrap();
            assert_eq!(written, chosen);
            let temp = write_openssl_floor(profile, tls12, None).unwrap();
            for path in [&written, &temp] {
                assert_eq!(
                    std::fs::read_to_string(path).unwrap(),
                    config_text(profile, tls12),
                    "{profile} allow_tls12={tls12}: {}",
                    path.display()
                );
            }
            let again = write_openssl_floor(profile, tls12, None).unwrap();
            assert_ne!(again, temp, "each temp file is new");
            std::fs::remove_file(&temp).unwrap();
            std::fs::remove_file(&again).unwrap();
        }

        let theirs = dir.path().join("theirs.cnf");
        std::fs::write(&theirs, "openssl_conf = site\n").unwrap();
        let refused =
            write_openssl_floor(CryptoProfile::Standard, false, Some(&theirs)).unwrap_err();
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
