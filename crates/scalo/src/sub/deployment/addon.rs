// Project:   scalo
// File:      crates/scalo/src/sub/deployment/addon.rs
// Purpose:   A binary the image downloads at build time, with a pinned checksum per architecture
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The contract's slot for a downloaded add-on binary.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The architectures an add-on can pin a checksum for, as Docker's
/// `TARGETARCH` spells them.
pub const ADDON_ARCHES: [&str; 2] = ["amd64", "arm64"];

/// The placeholders an [`AddonBinary::url_template`] takes.
const PLACEHOLDERS: [&str; 3] = ["{arch}", "{machine}", "{version}"];

/// A binary the image downloads at build time and installs beside the app's.
///
/// The generated Dockerfile fetches it with `ADD --checksum=sha256:<digest>` in
/// a stage of its own, so BuildKit refuses a file whose digest differs and the
/// image carries no download tool. A build for an architecture with no pinned
/// digest fails, and a contract that pins none at all is refused by
/// [`DeploymentContract::validate`](super::DeploymentContract::validate).
/// `ADD --checksum` needs BuildKit (Dockerfile syntax 1.6 or later), and a
/// builder without it rejects the flag instead of skipping the check.
///
/// The chart reads none of it. The add-on is part of the image, so the pods
/// and every object rendered for them are the same with or without one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct AddonBinary {
    /// The file name under `/usr/local/bin`: 1 to 63 lowercase letters, digits,
    /// `-` and `_`, starting with a letter. It differs from the app's binary
    /// and from every other add-on.
    pub name: String,

    /// The version `{version}` stands for in the URL: letters, digits, `.`,
    /// `_`, `+` and `-`. Empty when the URL has no `{version}`.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub version: String,

    /// An `https://` URL with no space, quote, backslash, `$` or backtick.
    /// `{arch}` is `amd64` or `arm64`, `{machine}` is `x86_64` or `aarch64`,
    /// and `{version}` is [`version`](Self::version). The host holds no
    /// placeholder, so the build reaches only the host written here.
    pub url_template: String,

    /// The SHA-256 of the download, 64 lowercase hex digits, keyed by
    /// architecture (`amd64` or `arm64`). At least one is required.
    pub sha256: BTreeMap<String, String>,

    /// The path of the binary inside a gzip tarball. Empty when the download is
    /// the binary itself. A relative path of letters, digits, `.`, `_`, `+`, `-`
    /// and `/`, with no empty, `.` or `..` segment.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub binary_path: String,

    /// Licence files inside the tarball, installed under
    /// `/usr/share/licenses/<name>/` with their paths kept. They need a
    /// `binary_path`, and follow its path rules.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub licence_paths: Vec<String>,
}

impl AddonBinary {
    /// The URL for `arch` (`amd64` or `arm64`), or `None` for any other.
    #[must_use]
    pub fn url_for(&self, arch: &str) -> Option<String> {
        let machine = match arch {
            "amd64" => "x86_64",
            "arm64" => "aarch64",
            _ => return None,
        };
        Some(
            self.url_template
                .replace("{arch}", arch)
                .replace("{machine}", machine)
                .replace("{version}", &self.version),
        )
    }

    /// The first field of this add-on at fault, as the path after
    /// `addons[<name>].` and why. `None` when it is sound.
    pub(crate) fn fault(&self) -> Option<(String, String)> {
        if let Some(reason) = name_fault(&self.name) {
            return Some(("name".into(), reason));
        }
        if let Some(reason) = self.url_fault() {
            return Some(("url_template".into(), reason));
        }
        if !self.version.is_empty() && !self.version.bytes().all(is_version_byte) {
            return Some((
                "version".into(),
                format!(
                    "{:?} holds a character other than a letter, a digit, '.', '_', '+' or '-'",
                    self.version
                ),
            ));
        }
        if let Some(fault) = self.sha256_fault() {
            return Some(fault);
        }
        if !self.binary_path.is_empty()
            && let Some(reason) = path_fault(&self.binary_path)
        {
            return Some(("binary_path".into(), reason));
        }
        if !self.licence_paths.is_empty() && self.binary_path.is_empty() {
            return Some((
                "licence_paths".into(),
                "names files inside a tarball, but binary_path is empty, so the download is \
                 the binary itself"
                    .into(),
            ));
        }
        self.licence_paths
            .iter()
            .enumerate()
            .find_map(|(index, path)| {
                path_fault(path).map(|reason| (format!("licence_paths[{index}]"), reason))
            })
    }

    fn url_fault(&self) -> Option<String> {
        let url = &self.url_template;
        let Some(rest) = url.strip_prefix("https://") else {
            return Some(format!(
                "{url:?} does not start with https://, and a download is only as authentic \
                 as the connection to it"
            ));
        };
        if !url.bytes().all(is_url_byte) {
            return Some(format!(
                "{url:?} holds a space, quote, backslash, '$', backtick or control character, \
                 which a Dockerfile line reads as syntax"
            ));
        }
        let host = rest.split('/').next().unwrap_or_default();
        if host.is_empty() || host.contains('{') {
            return Some(format!(
                "{url:?} has no host or a placeholder in it, and the host is what the build trusts"
            ));
        }
        let mut open = url.as_str();
        while let Some(at) = open.find('{') {
            let tail = &open[at..];
            let Some(known) = PLACEHOLDERS.iter().find(|p| tail.starts_with(**p)) else {
                return Some(format!(
                    "{url:?} has a '{{' that starts none of {{arch}}, {{machine}} or {{version}}"
                ));
            };
            open = &tail[known.len()..];
        }
        if url.contains("{version}") && self.version.is_empty() {
            return Some(format!("{url:?} uses {{version}}, and version is empty"));
        }
        None
    }

    fn sha256_fault(&self) -> Option<(String, String)> {
        if self.sha256.is_empty() {
            return Some((
                "sha256".into(),
                "pins no checksum, so the download would not be verified. Pin a SHA-256 for \
                 each architecture the image builds"
                    .into(),
            ));
        }
        for (arch, digest) in &self.sha256 {
            if !ADDON_ARCHES.contains(&arch.as_str()) {
                return Some((
                    format!("sha256.{arch}"),
                    format!("{arch:?} is not amd64 or arm64"),
                ));
            }
            let hex = digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
            if !hex {
                return Some((
                    format!("sha256.{arch}"),
                    format!("{digest:?} is not 64 lowercase hex digits"),
                ));
            }
        }
        None
    }
}

fn name_fault(name: &str) -> Option<String> {
    let ok = !name.is_empty()
        && name.len() <= 63
        && name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    (!ok).then(|| {
        format!(
            "{name:?} is not 1 to 63 lowercase letters, digits, '-' or '_', starting with a letter"
        )
    })
}

fn path_fault(path: &str) -> Option<String> {
    let ok = path
        .split('/')
        .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
        && path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-' | b'/'));
    (!ok).then(|| {
        format!(
            "{path:?} is not a relative path of letters, digits, '.', '_', '+', '-' and '/' \
             with no empty, '.' or '..' segment"
        )
    })
}

fn is_version_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'+' | b'-')
}

/// Printable ASCII without the characters a Dockerfile line would read as syntax.
fn is_url_byte(b: u8) -> bool {
    b.is_ascii_graphic() && !matches!(b, b'\'' | b'"' | b'\\' | b'`' | b'$')
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) const DIGEST: &str =
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    pub(crate) fn addon() -> AddonBinary {
        AddonBinary {
            name: "tool".into(),
            version: "1.2.3".into(),
            url_template: "https://dl.example.com/{version}/tool-{machine}.tar.gz".into(),
            sha256: [("amd64".to_string(), DIGEST.to_string())].into(),
            binary_path: "tool-1.2.3/bin/tool".into(),
            licence_paths: vec!["tool-1.2.3/LICENSE".into()],
        }
    }

    #[test]
    fn a_sound_add_on_has_no_fault() {
        assert_eq!(addon().fault(), None);
    }

    #[test]
    fn the_url_names_the_machine_and_version_for_each_arch() {
        let tool = addon();
        assert_eq!(
            tool.url_for("arm64").as_deref(),
            Some("https://dl.example.com/1.2.3/tool-aarch64.tar.gz")
        );
        assert_eq!(
            tool.url_for("amd64").as_deref(),
            Some("https://dl.example.com/1.2.3/tool-x86_64.tar.gz")
        );
        assert_eq!(tool.url_for("riscv64"), None);
    }

    /// Each row breaks one rule and names the field the error points at.
    #[test]
    fn every_unsound_add_on_is_named() {
        type Break = fn(&mut AddonBinary);
        let rows: Vec<(&str, Break, &str)> = vec![
            ("empty name", |a| a.name.clear(), "name"),
            ("upper case name", |a| a.name = "Tool".into(), "name"),
            ("path as a name", |a| a.name = "../tool".into(), "name"),
            (
                "http",
                |a| a.url_template = "http://dl.example.com/t".into(),
                "url_template",
            ),
            (
                "no scheme",
                |a| a.url_template = "dl.example.com/t".into(),
                "url_template",
            ),
            (
                "quote",
                |a| a.url_template = "https://dl.example.com/'t".into(),
                "url_template",
            ),
            (
                "space",
                |a| a.url_template = "https://dl.example.com/a b".into(),
                "url_template",
            ),
            (
                "dollar",
                |a| a.url_template = "https://dl.example.com/${X}".into(),
                "url_template",
            ),
            (
                "placeholder host",
                |a| a.url_template = "https://{arch}.example.com/t".into(),
                "url_template",
            ),
            (
                "unknown placeholder",
                |a| a.url_template = "https://dl.example.com/{os}".into(),
                "url_template",
            ),
            ("version unset", |a| a.version.clear(), "url_template"),
            (
                "version with a space",
                |a| a.version = "1 2".into(),
                "version",
            ),
            ("no checksum", |a| a.sha256.clear(), "sha256"),
            (
                "odd arch",
                |a| {
                    a.sha256.insert("riscv64".into(), DIGEST.into());
                },
                "sha256.riscv64",
            ),
            (
                "upper case digest",
                |a| {
                    a.sha256.insert("arm64".into(), DIGEST.to_uppercase());
                },
                "sha256.arm64",
            ),
            (
                "short digest",
                |a| {
                    a.sha256.insert("arm64".into(), "abc".into());
                },
                "sha256.arm64",
            ),
            (
                "absolute binary path",
                |a| a.binary_path = "/bin/tool".into(),
                "binary_path",
            ),
            (
                "parent in a licence path",
                |a| a.licence_paths = vec!["a/../../LICENSE".into()],
                "licence_paths[0]",
            ),
            (
                "licences without a tarball",
                |a| a.binary_path.clear(),
                "licence_paths",
            ),
        ];
        for (name, break_it, field) in rows {
            let mut tool = addon();
            break_it(&mut tool);
            assert_eq!(
                tool.fault().map(|(f, _)| f),
                Some(field.to_string()),
                "{name}"
            );
        }
    }
}
