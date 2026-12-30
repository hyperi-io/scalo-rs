// Project:   scalo
// File:      crates/scalo/src/sub/yaml/error.rs
// Purpose:   Located YAML error with a secret-masking snippet renderer
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! [`YamlError`]: where a parse or emit failed, and why.

use std::fmt::Write as _;

/// Placeholder written over a masked value in [`YamlError::render_snippet`].
const MASK: &str = "***REDACTED***";

/// A YAML parse or emit failure, located when the parser could say where.
///
/// `Display` is `<origin>: <message>`, and the message carries the line and
/// column. It quotes no line and no value of the input, so it is safe to log.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
#[error("{origin}: {message}")]
pub struct YamlError {
    /// The file path or label the YAML came from.
    pub origin: String,
    /// 1-based line of the failure, when known.
    pub line: Option<u64>,
    /// 1-based column of the failure, when known.
    pub column: Option<u64>,
    message: String,
}

/// How serde names what it found, before the value it quotes.
const KINDS: [&str; 16] = [
    "boolean",
    "integer",
    "floating point",
    "character",
    "string",
    "byte array",
    "unit value",
    "Option value",
    "newtype struct",
    "sequence",
    "map",
    "enum",
    "unit variant",
    "newtype variant",
    "tuple variant",
    "struct variant",
];

/// The kind `unexpected` opens with, and never the value after it.
fn kind_of(unexpected: &str) -> &'static str {
    KINDS
        .into_iter()
        .find(|kind| unexpected.starts_with(kind))
        .unwrap_or("value")
}

/// serde-saphyr's message, less the value or tag it quotes.
fn without_value(error: &serde_saphyr::Error) -> String {
    use serde_saphyr::Error;
    let mut error = error.without_snippet();
    while let Error::AliasError { error: inner, .. } = error {
        error = inner.without_snippet();
    }
    let (what, location) = match error {
        Error::SerdeUnknownVariant {
            expected, location, ..
        } => (
            format!("unknown variant, expected one of {}", expected.join(", ")),
            location,
        ),
        Error::TaggedEnumMismatch {
            target, location, ..
        } => (format!("the tag does not match enum `{target}`"), location),
        Error::SerdeInvalidType {
            unexpected,
            expected,
            location,
        } => (
            format!("invalid type: {}, expected {expected}", kind_of(unexpected)),
            location,
        ),
        Error::SerdeInvalidValue {
            unexpected,
            expected,
            location,
        } => (
            format!(
                "invalid value: {}, expected {expected}",
                kind_of(unexpected)
            ),
            location,
        ),
        Error::NonFiniteFloat { location, .. } => {
            ("a number that is not finite".to_owned(), location)
        }
        Error::QuotingRequired { location, .. } => {
            ("a value that needs quotes".to_owned(), location)
        }
        _ => return error.to_string(),
    };
    if location.line() == 0 {
        return what;
    }
    format!(
        "{what} at line {}, column {}",
        location.line(),
        location.column()
    )
}

impl YamlError {
    /// A parse or deserialise failure from serde-saphyr.
    pub(super) fn parse(origin: &str, error: serde_saphyr::Error) -> Self {
        let location = error.location().filter(|at| at.line() > 0);
        Self {
            origin: origin.to_string(),
            line: location.map(|at| at.line()),
            column: location.map(|at| at.column()).filter(|&column| column > 0),
            message: without_value(&error),
        }
    }

    /// The input could not be read.
    pub(super) fn io(origin: &str, error: std::io::Error) -> Self {
        Self {
            origin: origin.to_string(),
            line: None,
            column: None,
            message: error.to_string(),
        }
    }

    /// The input is over the profile's byte limit.
    pub(super) fn too_large(origin: &str, len: usize, max: usize) -> Self {
        Self {
            origin: origin.to_string(),
            line: None,
            column: None,
            message: format!("{len} bytes is over the {max}-byte limit for this input"),
        }
    }

    /// The value could not be serialised.
    pub(super) fn emit(origin: &str, error: impl std::fmt::Display) -> Self {
        Self {
            origin: origin.to_string(),
            line: None,
            column: None,
            message: format!("cannot serialise the value: {error}"),
        }
    }

    /// The emitted text did not read back to the value it was emitted from.
    pub(super) fn round_trip(origin: &str) -> Self {
        Self {
            origin: origin.to_string(),
            line: None,
            column: None,
            message: "the YAML emitted for this value reads back as a different value".to_string(),
        }
    }

    /// The failure, without the origin.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The failing line of `source`, with a caret under the column.
    ///
    /// The line is shown when it reads `key: value` and neither its key nor one
    /// it sits under looks secret (`password`, `token`, `key`, `auth` and the
    /// rest of scalo's sensitive-name list). Otherwise its value, or the whole
    /// line, is `***REDACTED***`. That covers a quoted key, a `{..}` or `[..]`, a
    /// list item with no key, a comment, and PEM text or a line break where a
    /// path belongs. Only the one line is shown. Empty when the error has no line.
    ///
    /// Meant for a person at a terminal. Logs take the `Display` form, which
    /// quotes nothing.
    #[must_use]
    pub fn render_snippet(&self, source: &str) -> String {
        let Some(line_no) = self.line else {
            return String::new();
        };
        // The parser ends a line at a lone `\r` too.
        let source = source.replace("\r\n", "\n").replace('\r', "\n");
        let lines: Vec<&str> = source.lines().collect();
        let Some(index) = usize::try_from(line_no - 1)
            .ok()
            .filter(|&i| i < lines.len())
        else {
            return String::new();
        };
        let is_pasted = self.message.contains(crate::sensitive::PASTED);
        let shown = shown(&lines, index, is_pasted);

        let gutter = line_no.to_string();
        let pad = " ".repeat(gutter.len());
        let mut out = format!("{pad}--> {}:{line_no}", self.origin);
        if let Some(column) = self.column {
            let _ = write!(out, ":{column}");
        }
        let _ = write!(out, "\n{pad} |\n{gutter} | {shown}");
        if let Some(column) = self.column {
            let indent = " ".repeat(usize::try_from(column - 1).unwrap_or(0));
            let _ = write!(out, "\n{pad} | {indent}^");
        }
        out
    }
}

/// The line at `index`, with what could be secret masked.
///
/// It is shown when it and every line it sits under read `key: value` with a
/// plain key that names no secret. A quoted key, a `{..}` or a `? key` can spell
/// a secret's name in ways that take a parser to read, so those are masked.
fn shown(lines: &[&str], index: usize, is_pasted: bool) -> String {
    let line = lines[index];
    let lead = &line[..indentation(line)];
    let is_loose = is_inside_a_value(&lines[..index]) || under_unshown_key(lines, index);
    let Some((key, value)) = plain_key(&line[lead.len()..]).filter(|_| !is_loose) else {
        return format!("{lead}{MASK}");
    };
    let quoted = value.trim_start_matches(BLANK);
    let is_unclear = value.contains(['{', '[', '#'])
        || has_key(value)
        || (quoted.starts_with(['"', '\'']) && !past_quoted(quoted).is_some_and(ends));
    if is_pasted || is_unclear || crate::sensitive::is_sensitive_name(key) {
        return format!("{} {MASK}", &line[..line.len() - value.len()]);
    }
    printable(line)
}

/// The key of a `key: value` line, past any `- `, and the text after its colon.
/// `None` unless the key is letters, digits, `_`, `-`, `.` and `/`.
fn plain_key(trimmed: &str) -> Option<(&str, &str)> {
    let mut item = trimmed;
    while let Some(rest) = item.strip_prefix("- ") {
        item = rest.trim_start();
    }
    let (key, value) = item.split_once(':')?;
    let is_plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '/');
    let is_key = !key.is_empty() && key.chars().all(is_plain);
    (is_key && (value.is_empty() || value.starts_with(' '))).then_some((key, value))
}

/// Whether `lines` may leave a `{`, a `[` or a quoted value open, inside which
/// indentation says nothing. One left open is taken to stay so, and a line this
/// can't read counts as leaving one.
fn is_inside_a_value(lines: &[&str]) -> bool {
    !lines.iter().all(|line| is_whole(line))
}

/// What YAML takes for a blank. Any other space, such as a no-break one, is text.
const BLANK: [char; 2] = [' ', '\t'];

/// Whether `text` has a colon that ends a key.
fn has_key(text: &str) -> bool {
    text.split(':')
        .skip(1)
        .any(|after| after.is_empty() || after.starts_with(BLANK))
}

/// Whether what `line` opens, it closes.
fn is_whole(line: &str) -> bool {
    let trimmed = line.trim_matches(BLANK);
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return true;
    }
    let key = plain_key(trimmed);
    let mut value = key.map_or(trimmed, |(_, value)| value.trim_start_matches(BLANK));
    while let Some(item) = value.strip_prefix("- ") {
        value = item.trim_start_matches(BLANK);
    }
    let brackets = |of: [char; 2]| value.matches(of).count();
    match value.chars().next() {
        Some('"' | '\'') => past_quoted(value).is_some_and(ends),
        Some('{' | '[') => past_flow(value).is_some_and(ends),
        // A quote or a bracket inside plain text is only text.
        Some(first) if key.is_some() && !"!&*?%@`".contains(first) => {
            brackets(['{', '[']) <= brackets(['}', ']'])
        }
        _ => !value.contains(['{', '[', '}', ']', '"', '\'']),
    }
}

/// Whether only a comment can follow a value.
fn ends(rest: &str) -> bool {
    let after = rest.trim_start_matches(BLANK);
    after.is_empty() || (after.len() < rest.len() && after.starts_with('#'))
}

/// What follows the quoted text `text` starts with, `None` when it stays open.
fn past_quoted(text: &str) -> Option<&str> {
    let mut chars = text.char_indices();
    let (_, quote) = chars.next()?;
    while let Some((at, c)) = chars.next() {
        if c == '\\' && quote == '"' {
            chars.next();
        } else if c == quote {
            let rest = &text[at + 1..];
            // `''` is a quote inside single-quoted text.
            if quote != '\'' || !rest.starts_with('\'') {
                return Some(rest);
            }
            chars.next();
        }
    }
    None
}

/// What follows the `{..}` or `[..]` that `text` starts with, `None` when it
/// stays open or holds a quote or a `#` where it could be read two ways.
fn past_flow(text: &str) -> Option<&str> {
    let (mut rest, mut depth, mut before) = (text, 0_usize, ' ');
    // Whether a quote here opens a value. `a:"b"` is all plain text, unless the
    // key is quoted too.
    let mut can_open = false;
    while let Some(c) = rest.chars().next() {
        if matches!(c, '"' | '\'') {
            if !can_open {
                return None;
            }
            rest = past_quoted(rest)?;
            (before, can_open) = (c, false);
            continue;
        }
        rest = &rest[c.len_utf8()..];
        match c {
            '#' => return None,
            '{' | '[' => depth += 1,
            '}' | ']' => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(rest);
                }
            }
            _ => {}
        }
        can_open = match c {
            '{' | '[' | ',' => true,
            ':' => matches!(before, '"' | '\''),
            ' ' => can_open || before == ':',
            _ => false,
        };
        if c != ' ' {
            before = c;
        }
    }
    None
}

/// Whether a line `index` sits under names a secret, or has no plain key.
fn under_unshown_key(lines: &[&str], index: usize) -> bool {
    let mut indent = indentation(lines[index]);
    let mut is_item = lines[index].trim_start().starts_with('-');
    for line in lines[..index].iter().rev() {
        let trimmed = line.trim_start_matches(BLANK);
        if indent == 0 && !is_item {
            break;
        }
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let parent_indent = indentation(line);
        // A list may sit at the same indent as the key that owns it.
        let owns_list = is_item && parent_indent == indent && !trimmed.starts_with('-');
        if parent_indent < indent || owns_list {
            let is_shown = trimmed == "-"
                || plain_key(trimmed)
                    .is_some_and(|(key, _)| !crate::sensitive::is_sensitive_name(key));
            if !is_shown {
                return true;
            }
            indent = parent_indent;
            is_item = trimmed.starts_with('-');
        }
    }
    false
}

/// Leading spaces on a line.
fn indentation(line: &str) -> usize {
    line.len() - line.trim_start_matches(' ').len()
}

/// The line with control characters escaped, so it cannot drive a terminal.
fn printable(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    for c in line.chars() {
        if c.is_control() && c != '\t' {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A line is whole when nothing it opens is left open.
    #[test]
    fn a_line_is_whole_when_it_closes_what_it_opens() {
        for whole in [
            "",
            "# don't {",
            "port: 1 # don't",
            "note: it's fine",
            "path: ${ROOT}/x",
            "hosts: [\"a\", 'b']",
            "hosts: [\"a]\", {k: 'it''s'}] # both",
            "name: \"a \\\" b\"",
            "- 'it''s'",
            "- - plain",
            "a: {\"b\":\"c\", d: 'e'}",
            "text: |",
        ] {
            assert!(is_whole(whole), "{whole}");
        }
        for open in [
            "db: {password:",
            "db}: {password:",
            "db: { # }",
            "password: 'it''s",
            "password: \"a\\\"",
            "\"password\": \"abc",
            "db: !!str \"abc",
            "hosts: [\"a]\"",
            "hosts: [it's]",
            "a: x{y",
            "db: {url: h:\"x, password: \"abc}",
            "args: [a:\"b, \"]",
            "\u{a0}# db: {password: \"abc",
        ] {
            assert!(!is_whole(open), "{open}");
        }
    }
}
