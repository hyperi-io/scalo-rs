// Project:   scalo
// File:      src/logger/masking.rs
// Purpose:   Sensitive data masking for log output
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Sensitive data masking for tracing log output.
//!
//! Provides a [`MaskingWriter`] that intercepts formatted log output and
//! redacts sensitive field values before writing to the underlying
//! destination, through a grippo [`Scrubber`].

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::io;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use grippo::json::{Edit, KeyIndex, Park, Spliced, Text};
use grippo::scrub::field::{CredentialMatcher, SENSITIVE_FIELDS, mask_text};
use grippo::scrub::{
    GITLEAKS, HashKey, Layers, MIN_HASH_KEY, Redaction, Report, RuleConfig, ScrubRules,
    ScrubScratch, Scrubber,
};

/// The variable [`hash_key`] reads, as scalo-py does.
const HASH_KEY_VAR: &str = "LOG_SCRUB_HASH_KEY";

/// The token a credential field or a credential pair in text becomes. A
/// gitleaks rule writes its own, such as `[AWS_ACCESS_TOKEN_REDACTED]`.
pub const REDACTED: &str = "[CREDENTIAL_FIELD_REDACTED]";

/// The root key of a JSON line that holds the event's module path.
const TARGET_KEY: &str = "target";

/// gitleaks' secret rules, credential field names, PII by value (emails,
/// cards, IBANs, and phones with `logger-phone`) and credential pairs
/// in text.
const LOG_LAYERS: Layers = Layers::ALL;

/// Default list of sensitive field names to mask.
///
/// A field name whose last words spell one of these, in any case and with any
/// separators, is masked. See [`is_credential_name`](super::is_credential_name).
#[must_use]
pub fn default_sensitive_fields() -> Vec<String> {
    SENSITIVE_FIELDS.iter().map(ToString::to_string).collect()
}

/// Whether grippo can match `term`: it holds a letter or digit, so a field name
/// can spell it.
pub(crate) fn spells_a_name(term: &str) -> bool {
    CredentialMatcher::new([term]).is_ok()
}

/// A matcher over `terms`, skipping each term no field name can spell. A
/// skipped term is logged once per process, as a warning.
fn credential_matcher<'t>(terms: impl IntoIterator<Item = &'t str>) -> CredentialMatcher {
    static WARNED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);

    let mut kept: Vec<&str> = terms.into_iter().collect();
    if let Ok(matcher) = CredentialMatcher::new(&kept) {
        return matcher;
    }
    let mut warned = WARNED.lock().unwrap_or_else(PoisonError::into_inner);
    kept.retain(|term| {
        let spells = spells_a_name(term);
        if !spells && warned.insert((*term).to_owned()) {
            tracing::warn!(
                field = term,
                "sensitive field has no letter or digit, so no field name matches it: skipped"
            );
        }
        spells
    });
    // Each kept term built a matcher alone, so the set builds one too.
    CredentialMatcher::new(&kept).unwrap_or_else(|_| CredentialMatcher::default_terms().clone())
}

/// The key `logger.hash_redaction` hashes with: `LOG_SCRUB_HASH_KEY`'s bytes,
/// or 32 random bytes drawn once per process when it is unset or empty.
///
/// # Errors
///
/// [`LoggerError::HashKey`](super::LoggerError::HashKey) when the variable
/// holds fewer than [`MIN_HASH_KEY`] bytes, or no random key could be drawn.
pub(crate) fn hash_key() -> Result<HashKey, super::LoggerError> {
    static RANDOM: LazyLock<Option<HashKey>> = LazyLock::new(|| {
        let mut key = vec![0; 32];
        getrandom::fill(&mut key).ok()?;
        HashKey::new(key)
    });
    match std::env::var_os(HASH_KEY_VAR).map(std::ffi::OsString::into_encoded_bytes) {
        Some(key) if !key.is_empty() => {
            let len = key.len();
            HashKey::new(key).ok_or_else(|| {
                super::LoggerError::HashKey(format!(
                    "{HASH_KEY_VAR} is {len} bytes, and hash redaction needs at least {MIN_HASH_KEY}"
                ))
            })
        }
        _ => RANDOM.clone().ok_or_else(|| {
            super::LoggerError::HashKey("the OS gave no random bytes for a hash key".into())
        }),
    }
}

/// The log scrubber for `fields`. `None` when `fields` is empty, which turns
/// masking off. A masking scrubber is built once per distinct set.
fn log_scrubber<'f>(
    fields: impl IntoIterator<Item = &'f String>,
    redaction: &Redaction,
) -> Option<Arc<Scrubber>> {
    static BUILT: LazyLock<Mutex<HashMap<Vec<String>, Arc<Scrubber>>>> =
        LazyLock::new(Mutex::default);

    let mut key: Vec<String> = fields.into_iter().cloned().collect();
    if key.is_empty() {
        return None;
    }
    key.sort_unstable();
    key.dedup();
    if !matches!(redaction, Redaction::Mask) {
        return build_log_scrubber(&key, redaction).map(Arc::new);
    }
    let mut built = BUILT.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(scrubber) = built.get(&key) {
        return Some(Arc::clone(scrubber));
    }
    let scrubber = Arc::new(build_log_scrubber(&key, redaction)?);
    built.insert(key, Arc::clone(&scrubber));
    Some(scrubber)
}

fn build_log_scrubber(fields: &[String], redaction: &Redaction) -> Option<Scrubber> {
    static RULES: LazyLock<Option<RuleConfig>> =
        LazyLock::new(|| RuleConfig::from_toml(GITLEAKS).ok());

    let make = |layers: Layers, rules: &RuleConfig| {
        ScrubRules::builder()
            .layers(layers)
            .build(rules)
            .ok()?
            .policy()
            .credential_terms(credential_matcher(fields.iter().map(String::as_str)))
            .except_fields([TARGET_KEY])
            .redaction(redaction.clone())
            .build()
            .ok()
    };
    // Without gitleaks' rules a log line still gets the field and text layers.
    RULES
        .as_ref()
        .and_then(|rules| make(LOG_LAYERS, rules))
        .or_else(|| make(LOG_LAYERS.without(Layers::SECRET), &RuleConfig::default()))
}

/// Configuration for sensitive field detection.
///
/// Holds the set of field name patterns considered sensitive. Used both as a
/// standalone detector and as configuration for the masking writer factory.
#[derive(Debug, Clone)]
pub struct MaskingLayer {
    sensitive_fields: HashSet<String>,
    matcher: CredentialMatcher,
}

impl MaskingLayer {
    /// Create a new masking layer with default sensitive fields.
    #[must_use]
    pub fn new() -> Self {
        Self::with_fields(default_sensitive_fields())
    }

    /// Create a masking layer with custom sensitive fields. A field with no
    /// letter or digit matches no name, so it is skipped with a warning.
    #[must_use]
    pub fn with_fields(fields: Vec<String>) -> Self {
        let sensitive_fields: HashSet<String> = fields.into_iter().collect();
        let matcher = credential_matcher(sensitive_fields.iter().map(String::as_str));
        Self {
            sensitive_fields,
            matcher,
        }
    }

    /// Add additional sensitive fields, skipping as [`MaskingLayer::with_fields`] does.
    #[must_use]
    pub fn add_fields(mut self, fields: Vec<String>) -> Self {
        self.sensitive_fields.extend(fields);
        self.matcher = credential_matcher(self.sensitive_fields.iter().map(String::as_str));
        self
    }

    /// Check if a field name should be masked.
    ///
    /// A name is masked when its last words spell one of this layer's fields,
    /// read word by word, so `secretAccessKey` matches `secret_access_key`.
    #[must_use]
    pub fn should_mask(&self, field_name: &str) -> bool {
        self.matcher.matches(field_name, "")
    }
}

impl Default for MaskingLayer {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Writer-based masking
// ---------------------------------------------------------------------------

/// Create a masking writer factory for use with tracing-subscriber's `with_writer`.
///
/// Returns a closure that produces [`MaskingWriter`] instances wrapping what
/// `inner` makes. When the sensitive fields set is empty and no service fields
/// are set, the writer passes through without buffering or redaction.
pub(crate) fn make_masking_writer<W, F>(
    inner: F,
    sensitive_fields: HashSet<String>,
    redaction: &Redaction,
    is_json: bool,
    service_name: Option<String>,
    service_version: Option<String>,
) -> impl Fn() -> MaskingWriter<W> + Send + Sync + use<W, F>
where
    W: io::Write,
    F: Fn() -> W + Send + Sync,
{
    let scrubber = log_scrubber(&sensitive_fields, redaction);
    let name = service_name.map(Arc::from);
    let version = service_version.map(Arc::from);
    move || MaskingWriter {
        inner: inner(),
        buffer: Vec::with_capacity(512),
        scrubber: scrubber.clone(),
        is_json,
        service_name: name.clone(),
        service_version: version.clone(),
    }
}

/// A writer that redacts sensitive field values from formatted log output.
///
/// Buffers each log line (tracing-subscriber writes complete lines via
/// `write_all`), applies field-level redaction, then flushes to the inner
/// writer. When the sensitive fields set is empty and no service fields are
/// set, writes pass through directly with no buffering overhead.
///
/// JSON mode masks the value of every key that names a credential at any
/// depth, and every string with gitleaks' rules and the text rules, except the
/// root `target`, the module path tracing writes. Text mode masks the line
/// with gitleaks' rules and the text rules: URL passwords, signed URL query
/// parameters, bearer tokens, `key: value` and `key=value`.
pub struct MaskingWriter<W: io::Write> {
    inner: W,
    buffer: Vec<u8>,
    /// `None` when masking is off.
    scrubber: Option<Arc<Scrubber>>,
    is_json: bool,
    /// Service name injected into JSON log output (JSON mode only).
    service_name: Option<Arc<str>>,
    /// Service version injected into JSON log output (JSON mode only).
    service_version: Option<Arc<str>>,
}

impl<W: io::Write> MaskingWriter<W> {
    /// Create a new masking writer wrapping the given writer.
    ///
    /// When `sensitive_fields` is empty, writes pass through with no overhead.
    /// Set `is_json` to `true` for JSON-format redaction, `false` for text.
    #[must_use]
    pub fn new(inner: W, sensitive_fields: Arc<HashSet<String>>, is_json: bool) -> Self {
        Self {
            inner,
            buffer: Vec::with_capacity(512),
            scrubber: log_scrubber(sensitive_fields.iter(), &Redaction::Mask),
            is_json,
            service_name: None,
            service_version: None,
        }
    }

    fn flush_buffer(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        {
            let line = String::from_utf8_lossy(&self.buffer);
            let redacted: Cow<'_, str> = if self.is_json {
                escape_line_breaks(inject_and_redact_json_line(
                    &line,
                    self.scrubber.as_deref(),
                    self.service_name.as_deref(),
                    self.service_version.as_deref(),
                ))
            } else {
                // A coloured `name=value` only reads as a pair with its escapes gone, so a line holding a credential is written without colour.
                let masked = self
                    .scrubber
                    .as_deref()
                    .and_then(|scrubber| scrub_text(scrubber, &strip_ansi(&line)));
                masked.map_or(Cow::Borrowed(&*line), Cow::Owned)
            };
            self.inner.write_all(redacted.as_bytes())?;
        }
        self.buffer.clear();
        Ok(())
    }

    /// Returns `true` if this writer must buffer output (masking or injection active).
    fn needs_buffering(&self) -> bool {
        self.is_json
            || self.scrubber.is_some()
            || self.service_name.is_some()
            || self.service_version.is_some()
    }
}

impl<W: io::Write> io::Write for MaskingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if !self.needs_buffering() {
            return self.inner.write(buf);
        }
        self.buffer.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.needs_buffering() {
            self.flush_buffer()?;
        }
        self.inner.flush()
    }
}

impl<W: io::Write> Drop for MaskingWriter<W> {
    fn drop(&mut self) {
        if self.needs_buffering() {
            let _ = self.flush_buffer();
        }
    }
}

// ---------------------------------------------------------------------------
// Redaction functions
// ---------------------------------------------------------------------------

/// `line` without its ANSI control sequences (`ESC [` ... final byte).
/// Whether `c` is a C1 control or a line or paragraph separator, which some
/// readers split a line on.
fn breaks_lines(c: char) -> bool {
    matches!(c, '\u{80}'..='\u{9f}' | '\u{2028}' | '\u{2029}')
}

/// `line` with each [`breaks_lines`] char written as a `\uXXXX` escape. In a
/// JSON line they sit only inside strings, where the escape is the same char.
fn escape_line_breaks(line: Cow<'_, str>) -> Cow<'_, str> {
    // Their UTF-8 encodings open with 0xC2 or 0xE2.
    if !line.bytes().any(|b| b == 0xc2 || b == 0xe2) || !line.chars().any(breaks_lines) {
        return line;
    }
    let mut out = String::with_capacity(line.len() + 12);
    for c in line.chars() {
        if breaks_lines(c) {
            let _ = write!(out, "\\u{:04x}", u32::from(c));
        } else {
            out.push(c);
        }
    }
    Cow::Owned(out)
}

fn strip_ansi(line: &str) -> Cow<'_, str> {
    if !line.contains('\x1b') {
        return Cow::Borrowed(line);
    }
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for c in chars.by_ref() {
                if ('\u{40}'..='\u{7e}').contains(&c) {
                    break;
                }
            }
            continue;
        }
        out.push(c);
    }
    Cow::Owned(out)
}

thread_local! {
    /// Each scrubber's buffers on this thread, which take a capture set per
    /// gitleaks rule to build. Scrubbers live for the process, so the
    /// address names one.
    static SCRATCH: std::cell::RefCell<Vec<(usize, ScrubScratch, Report)>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Run `f` with this thread's buffers for `scrubber`.
fn with_scratch<R>(scrubber: &Scrubber, f: impl FnOnce(&mut ScrubScratch, &mut Report) -> R) -> R {
    let key = std::ptr::from_ref(scrubber) as usize;
    SCRATCH.with_borrow_mut(|held| {
        let at = held
            .iter()
            .position(|(k, _, _)| *k == key)
            .unwrap_or_else(|| {
                held.push((key, scrubber.scratch(), scrubber.report()));
                held.len() - 1
            });
        let (_, scratch, report) = &mut held[at];
        report.clear();
        f(scratch, report)
    })
}

/// `text` scrubbed, or `None` when nothing in it is masked.
fn scrub_text(scrubber: &Scrubber, text: &str) -> Option<String> {
    let masked = with_scratch(scrubber, |scratch, report| {
        scrubber.scrub_text_with(text.as_bytes(), scratch, report)
    })?;
    Some(String::from_utf8_lossy(&masked).into_owned())
}

thread_local! {
    /// This thread's key index and splice buffer for JSON lines.
    static KEYS: std::cell::RefCell<(KeyIndex, Vec<u8>)> =
        const { std::cell::RefCell::new((KeyIndex::new(), Vec::new())) };
}

/// Inject service fields and redact sensitive fields in a JSON log line.
///
/// Sets `service`, `version` and the pod's fields as root members on the
/// line's bytes, then scrubs every value but the root `target` in place, so
/// every other byte keeps its spelling and a line with nothing to change comes
/// back as it was. A line that isn't a JSON object is scrubbed as text.
fn inject_and_redact_json_line<'l>(
    line: &'l str,
    scrubber: Option<&Scrubber>,
    service_name: Option<&str>,
    service_version: Option<&str>,
) -> Cow<'l, str> {
    let body = line.trim_end_matches('\n');
    let ctx = crate::env::runtime_context();
    let edits: Vec<Edit<'_>> = [
        ("service", service_name),
        ("version", service_version),
        ("pod_name", ctx.pod_name.as_deref()),
        ("namespace", ctx.namespace.as_deref()),
        ("node_name", ctx.node_name.as_deref()),
    ]
    .into_iter()
    .filter_map(|(key, value)| Some(Edit::set(key, Text::string(value?), Park::Never)))
    .collect();
    let as_text = || {
        scrubber
            .and_then(|scrubber| scrub_text(scrubber, line))
            .map_or(Cow::Borrowed(line), Cow::Owned)
    };
    KEYS.with_borrow_mut(|(index, spliced)| {
        spliced.clear();
        let Ok(mut members) = index.read(body.as_bytes()) else {
            return as_text();
        };
        // Two edits never name one key and the read is whole, so a splice can't fail.
        let record: Option<&[u8]> = match members.splice(&edits, spliced) {
            Ok(Spliced::Written(bytes)) => Some(bytes),
            Ok(Spliced::Unchanged(_)) | Err(_) => None,
        };
        let masked: Option<Vec<u8>> = match scrubber {
            Some(scrubber) => {
                let read = record.unwrap_or(body.as_bytes());
                with_scratch(scrubber, |scratch, report| {
                    scrubber.scrub_json_with(read, scratch, report)
                })
            }
            None => None,
        };
        let out: Vec<u8> = match (masked, record) {
            (Some(bytes), _) => bytes,
            (None, Some(bytes)) => bytes.to_vec(),
            (None, None) => return Cow::Borrowed(line),
        };
        let mut out = String::from_utf8(out)
            .unwrap_or_else(|bad| String::from_utf8_lossy(bad.as_bytes()).into_owned());
        out.push_str(&line[body.len()..]);
        Cow::Owned(out)
    })
}

/// Mask sensitive values in a string.
///
/// Masks the value after every `key: value` and `key=value` whose key holds one
/// of `patterns`, every URL password and every bearer token, writing
/// `[CREDENTIAL_FIELD_REDACTED]` in place. A key is judged as [`MaskingLayer::should_mask`]
/// judges a field name, so `secretAccessKey` matches `secret_access_key`. A
/// value runs to its closing quote, past escaped quotes, or to its next quote
/// when no unescaped one closes it, and a `Name(...)` value such as
/// `Some("...")` goes whole, so a `{:#?}` dump of a config is safe to print. A
/// quoted or `Name(...)` value that never closes is masked to the end of its
/// line, or to the end of the text when its reading may cross lines. After a
/// key naming an authorization header, an unquoted value is the scheme and the
/// credentials after it, so `Authorization: Basic ...` masks whole, and so is
/// one opening with an authentication scheme after any credential key, as in
/// `x-api-key: Token ...`.
///
/// # Examples
///
/// ```
/// use scalo::logger::{default_sensitive_fields, mask_sensitive_string};
///
/// let fields = default_sensitive_fields();
/// let patterns: Vec<&str> = fields.iter().map(String::as_str).collect();
/// let dump = "Config { host: \"db\", db_password: Some(\"hunter2\") }";
/// assert_eq!(
///     mask_sensitive_string(dump, &patterns),
///     "Config { host: \"db\", db_password: [CREDENTIAL_FIELD_REDACTED] }"
/// );
/// ```
#[must_use]
pub fn mask_sensitive_string(input: &str, patterns: &[&str]) -> String {
    mask_text(
        input,
        &credential_matcher(patterns.iter().copied()),
        REDACTED,
    )
    .into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use grippo::scrub::field::{is_credential_name, mask_url_userinfo};
    use std::sync::Mutex;

    // Shared buffer for testing MaskingWriter (survives writer drop)
    struct TestWriter(Arc<Mutex<Vec<u8>>>);

    impl io::Write for TestWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn matcher(fields: &[&str]) -> CredentialMatcher {
        credential_matcher(fields.iter().copied())
    }

    fn scrubber(fields: &[&str]) -> Option<Arc<Scrubber>> {
        let fields: Vec<String> = fields.iter().map(|f| (*f).to_owned()).collect();
        log_scrubber(&fields, &Redaction::Mask)
    }

    fn defaults() -> Option<Arc<Scrubber>> {
        log_scrubber(&default_sensitive_fields(), &Redaction::Mask)
    }

    fn writer(
        buf: &Arc<Mutex<Vec<u8>>>,
        fields: &[&str],
        is_json: bool,
    ) -> MaskingWriter<TestWriter> {
        MaskingWriter {
            inner: TestWriter(Arc::clone(buf)),
            buffer: Vec::new(),
            scrubber: scrubber(fields),
            is_json,
            service_name: None,
            service_version: None,
        }
    }

    /// The token is grippo's for a credential field, and a gitleaks rule
    /// masks a secret under a name no term spells.
    #[test]
    fn the_token_is_grippos_and_gitleaks_rules_run() {
        assert_eq!(
            REDACTED,
            format!(
                "[{}_REDACTED]",
                grippo::scrub::rule_token(grippo::scrub::FIELD_RULE)
            )
        );
        let key = format!("AKIA{}", "Z7Q2XW4RT6YP3MNB");
        let line = format!("{{\"fields\":{{\"note\":\"rotated {key} today\"}}}}");
        let result = inject_and_redact_json_line(&line, defaults().as_deref(), None, None);
        assert!(!result.contains(&key), "{result}");
    }

    /// An email in a log line is masked by value.
    #[test]
    fn pii_in_a_log_line_is_masked() {
        let input = r#"{"fields":{"message":"sent to ops@example.com"}}"#;
        let result = inject_and_redact_json_line(input, defaults().as_deref(), None, None);
        assert!(!result.contains("ops@example.com"), "{result}");
        assert!(result.contains("[EMAIL_REDACTED]"), "{result}");
    }

    #[test]
    fn test_default_sensitive_fields() {
        let fields = default_sensitive_fields();
        assert!(fields.contains(&"password".to_string()));
        assert!(fields.contains(&"token".to_string()));
        assert!(fields.contains(&"api_key".to_string()));
        assert!(fields.contains(&"secret".to_string()));
    }

    #[test]
    fn test_masking_layer_should_mask() {
        let layer = MaskingLayer::new();

        assert!(layer.should_mask("password"));
        assert!(layer.should_mask("PASSWORD"));
        assert!(layer.should_mask("user_password"));
        assert!(layer.should_mask("api_key"));
        assert!(layer.should_mask("secret_token"));

        assert!(!layer.should_mask("username"));
        assert!(!layer.should_mask("host"));
        assert!(!layer.should_mask("port"));
    }

    #[test]
    fn test_masking_layer_custom_fields() {
        let layer = MaskingLayer::with_fields(vec!["custom_secret".to_string()]);

        assert!(layer.should_mask("custom_secret"));
        assert!(!layer.should_mask("password")); // Not in custom list
    }

    #[test]
    fn test_masking_layer_add_fields() {
        let layer = MaskingLayer::new().add_fields(vec!["my_custom_field".to_string()]);

        assert!(layer.should_mask("my_custom_field"));
        assert!(layer.should_mask("password")); // Still has defaults
    }

    #[test]
    fn an_added_field_is_matched_in_any_spelling() {
        let layer = MaskingLayer::new().add_fields(vec!["employee_ref".to_string()]);

        assert!(layer.should_mask("EmployeeRef"));
        assert!(!MaskingLayer::new().should_mask("EmployeeRef"));
    }

    /// A field in another script matches in any case, and one with no letter
    /// or digit is skipped by every entry point while the rest still match.
    #[test]
    fn a_field_no_name_can_spell_is_skipped() {
        let fields = |extra: &str| vec!["password".to_owned(), "Пароль".to_owned(), extra.into()];
        assert!(spells_a_name("пароль"));
        for unspellable in ["＿＿", "--", "_", ""] {
            assert!(!spells_a_name(unspellable), "{unspellable:?}");
            assert!(
                log_scrubber(&fields(unspellable), &Redaction::Mask).is_some(),
                "{unspellable:?}"
            );
            let layer = MaskingLayer::with_fields(fields(unspellable));
            assert!(layer.should_mask("user_password"), "{unspellable:?}");
            assert!(layer.should_mask("ПАРОЛЬ"), "{unspellable:?}");
            assert!(layer.should_mask("db_p\u{430}ssword"), "{unspellable:?}");
            assert!(!layer.should_mask("host"), "{unspellable:?}");
            let added = MaskingLayer::with_fields(vec!["token".into()])
                .add_fields(vec![unspellable.into()]);
            assert!(added.should_mask("token"), "{unspellable:?}");
            assert_eq!(
                mask_sensitive_string("пароль=hunter2 host=db", &["пароль", unspellable]),
                "пароль=[CREDENTIAL_FIELD_REDACTED] host=db",
                "{unspellable:?}"
            );
        }
    }

    #[test]
    fn test_mask_sensitive_string() {
        let input = "password=secret123 username=john";
        let result = mask_sensitive_string(input, &["password"]);
        assert!(result.contains("[CREDENTIAL_FIELD_REDACTED]"));
        assert!(result.contains("username=john"));
    }

    // --- JSON redaction tests ---

    #[test]
    fn test_redact_json_line_sensitive_field() {
        let input =
            "{\"level\":\"INFO\",\"fields\":{\"message\":\"hello\",\"password\":\"secret123\"}}\n";
        let result =
            inject_and_redact_json_line(input, scrubber(&["password"]).as_deref(), None, None);
        assert!(result.contains("[CREDENTIAL_FIELD_REDACTED]"));
        assert!(!result.contains("secret123"));
        assert!(result.contains("hello"));
        assert!(result.ends_with('\n'));
    }

    #[test]
    fn test_redact_json_line_nested() {
        let input = r#"{"fields":{"config":{"token":"abc123","host":"localhost"}}}"#;
        let result =
            inject_and_redact_json_line(input, scrubber(&["token"]).as_deref(), None, None);
        assert!(!result.contains("abc123"));
        assert!(result.contains("localhost"));
    }

    #[test]
    fn test_redact_json_line_preserves_non_sensitive() {
        let input = r#"{"level":"INFO","fields":{"username":"john","host":"db.example.com"}}"#;
        let result =
            inject_and_redact_json_line(input, scrubber(&["password"]).as_deref(), None, None);
        assert!(result.contains("john"));
        assert!(result.contains("db.example.com"));
    }

    #[test]
    fn test_redact_json_line_invalid_json_passthrough() {
        let input = "this is not json\n";
        let result =
            inject_and_redact_json_line(input, scrubber(&["password"]).as_deref(), None, None);
        assert_eq!(result, input);
    }

    #[test]
    fn a_line_that_is_not_json_is_masked_as_text() {
        let input = "half a line password=secret123 {\n";
        let result =
            inject_and_redact_json_line(input, scrubber(&["password"]).as_deref(), None, None);
        assert_eq!(
            result,
            "half a line password=[CREDENTIAL_FIELD_REDACTED] {\n"
        );
    }

    #[test]
    fn a_json_message_is_masked_as_text() {
        let input =
            r#"{"fields":{"message":"connecting to postgres://svc:p@ss/w@db/app as apiKey=abc"}}"#;
        let result = inject_and_redact_json_line(input, defaults().as_deref(), None, None);
        // Read the message alone: in a pod the line also gains pod_name and namespace.
        let line: serde_json::Value = serde_json::from_str(&result).expect("still JSON");
        assert_eq!(
            line["fields"]["message"],
            "connecting to postgres://svc:[CREDENTIAL_FIELD_REDACTED]@db/app as apiKey=[CREDENTIAL_FIELD_REDACTED]"
        );
    }

    #[test]
    fn only_the_root_target_keeps_its_value() {
        let input = r#"{"target":"password::x","fields":{"target":"password::x"}}"#;
        let result = inject_and_redact_json_line(input, defaults().as_deref(), None, None);
        let line: serde_json::Value = serde_json::from_str(&result).expect("still JSON");
        assert_eq!(line["target"], "password::x");
        assert_eq!(
            line["fields"]["target"],
            "password::[CREDENTIAL_FIELD_REDACTED]"
        );
    }

    #[test]
    fn a_json_line_with_masking_off_keeps_its_strings() {
        let input = r#"{"fields":{"message":"postgres://svc:pw@db/app"}}"#;
        let result =
            inject_and_redact_json_line(input, scrubber(&[]).as_deref(), Some("svc"), None);
        assert!(result.contains("postgres://svc:pw@db/app"), "{result}");
    }

    /// Root fields are set on the line's bytes: other members keep their order
    /// and spelling, a held `service` takes the new value, and a line with
    /// nothing to change comes back borrowed. In a pod, the pod's fields follow.
    #[test]
    fn service_fields_are_set_on_the_lines_bytes() {
        let pod = crate::env::runtime_context().pod_name.is_some();
        let masked = defaults();
        let cases: [(&str, Option<&Scrubber>, Option<&str>, Option<&str>, &str); 5] = [
            (
                r#"{"z":1.50,"a":"x"}"#,
                None,
                Some("svc"),
                None,
                r#"{"z":1.50,"a":"x","service":"svc"}"#,
            ),
            (
                r#"{"service":"old","n":1}"#,
                None,
                Some("svc"),
                Some("1.2"),
                r#"{"service":"svc","n":1,"version":"1.2"}"#,
            ),
            (
                r#"{"m":"say \"hi\""}"#,
                None,
                Some("a\"b"),
                None,
                r#"{"m":"say \"hi\"","service":"a\"b"}"#,
            ),
            (
                r#"{"level":"INFO","fields":{"message":"started","n":1.50}}"#,
                masked.as_deref(),
                None,
                None,
                r#"{"level":"INFO","fields":{"message":"started","n":1.50}}"#,
            ),
            (
                r#"{"fields":{"password":"hunter2"}}"#,
                masked.as_deref(),
                Some("svc"),
                None,
                r#"{"fields":{"password":"[CREDENTIAL_FIELD_REDACTED]"},"service":"svc"}"#,
            ),
        ];
        for (input, scrubber, name, version, expected) in cases {
            let line = format!("{input}\n");
            let result = inject_and_redact_json_line(&line, scrubber, name, version);
            let open = &expected[..expected.len() - 1];
            assert!(result.starts_with(open), "{input}: {result}");
            assert!(result.ends_with("}\n"), "{input}: {result}");
            if !pod {
                assert_eq!(result, format!("{expected}\n"), "{input}");
                assert_eq!(matches!(result, Cow::Borrowed(_)), input == expected);
            }
        }
        let array = "[1, 2]\n";
        assert_eq!(
            inject_and_redact_json_line(array, None, Some("svc"), None),
            array
        );
    }

    /// The structured cases of the shared corpus, walked as a record's fields.
    #[test]
    fn structured_cases_match_the_shared_corpus() {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/credential_masking_parity.json"
        ))
        .expect("corpus parses");
        let secret = format!("FAKE-{}-{}", "credname", "X".repeat(12));
        let fill = |value: &serde_json::Value| -> serde_json::Value {
            let text = value.to_string().replace("{secret}", &secret);
            serde_json::from_str(&text.replace("{mask}", REDACTED)).expect("filled case parses")
        };
        let cases = corpus["structured_cases"]
            .as_array()
            .expect("structured_cases");
        assert!(cases.len() >= 10, "corpus lost its structured cases");
        let scrubber = defaults().expect("default fields build a scrubber");
        for case in cases {
            let mut fields = fill(&case["input"]);
            scrubber.scrub_value_with(&mut fields, &mut scrubber.scratch(), &mut scrubber.report());
            assert_eq!(fields, fill(&case["expected"]), "case {}", case["id"]);
        }
    }

    /// `text` through a log scrubber over the default fields with `redaction`.
    fn scrub_with(redaction: Redaction, text: &str) -> String {
        let scrubber = build_log_scrubber(&default_sensitive_fields(), &redaction)
            .expect("default fields build a scrubber");
        scrub_text(&scrubber, text).unwrap_or_else(|| text.to_owned())
    }

    /// The hash cases of the shared corpus, keyed as scalo-py keys them.
    #[test]
    fn hash_cases_match_the_shared_corpus() {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/credential_masking_parity.json"
        ))
        .expect("corpus parses");
        let secret = format!("FAKE-{}-{}", "credname", "X".repeat(12));
        let fill = |case: &serde_json::Value, key: &str| -> String {
            case[key]
                .as_str()
                .unwrap_or_else(|| panic!("{key} in {case}"))
                .replace("{secret}", &secret)
                .replace("{mask}", REDACTED)
        };
        let cases = corpus["hash_cases"].as_array().expect("hash_cases");
        assert!(!cases.is_empty(), "corpus lost its hash cases");
        for case in cases {
            let key =
                HashKey::new(fill(case, "key").into_bytes()).expect("key of 16 bytes or more");
            let masked = scrub_with(Redaction::Hash(key), &fill(case, "input"));
            assert_eq!(masked, fill(case, "expected"), "hash {}", case["id"]);
        }
    }

    /// A short `LOG_SCRUB_HASH_KEY` is refused. Unset or empty, every call
    /// gets the one random key, so a value hashes alike all process long.
    #[test]
    fn the_hash_key_comes_from_the_environment_or_one_random_draw() {
        temp_env::with_var(HASH_KEY_VAR, Some("five5"), || {
            let refused = hash_key().expect_err("5 bytes is under the minimum");
            assert!(refused.to_string().contains("is 5 bytes"), "{refused}");
        });
        let email = "alice@example.com";
        let keyed = temp_env::with_var(HASH_KEY_VAR, Some("scalo-parity-hash-key-0001"), || {
            scrub_with(Redaction::Hash(hash_key().expect("26 bytes")), email)
        });
        assert_eq!(keyed, "[EMAIL_46033b78dffd0866f3f52ed15b7a0e43]");
        for unset in [None, Some("")] {
            temp_env::with_var(HASH_KEY_VAR, unset, || {
                let first = scrub_with(Redaction::Hash(hash_key().expect("random")), email);
                let again = scrub_with(Redaction::Hash(hash_key().expect("random")), email);
                assert_eq!(first, again, "{unset:?}");
                assert_ne!(first, keyed, "{unset:?}");
                assert!(first.starts_with("[EMAIL_"), "{first}");
            });
        }
    }

    /// The text, URL, coarse and parent cases of the shared corpus, which
    /// scalo-py runs too.
    #[test]
    fn every_other_section_matches_the_shared_corpus() {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/credential_masking_parity.json"
        ))
        .expect("corpus parses");
        let secret = format!("FAKE-{}-{}", "credname", "X".repeat(12));
        let fill = |text: &str| {
            text.replace("{pw}", &format!("p@{secret}"))
                .replace("{secret}", &secret)
                .replace("{window}", &"x".repeat(4096))
                .replace("{mask}", REDACTED)
        };
        let text_of = |case: &serde_json::Value, key: &str| -> String {
            fill(
                case[key]
                    .as_str()
                    .unwrap_or_else(|| panic!("{key} in {case}")),
            )
        };
        let section = |name: &str| corpus[name].as_array().cloned().expect(name);
        let fields = default_sensitive_fields();
        let fields: Vec<&str> = fields.iter().map(String::as_str).collect();
        let credentials = matcher(&fields);

        for case in section("text_cases") {
            let input = text_of(&case, "input");
            let masked = mask_text(&input, &credentials, REDACTED);
            assert_eq!(masked, text_of(&case, "expected"), "text {}", case["id"]);
        }
        for case in section("url_cases") {
            let keep_user = case["keep_user"].as_bool().unwrap_or(false);
            let input = text_of(&case, "input");
            let masked = mask_url_userinfo(&input, &text_of(&case, "mask"), keep_user);
            assert_eq!(masked, text_of(&case, "expected"), "url {}", case["id"]);
        }
        for case in section("coarse_cases") {
            let input = text_of(&case, "input");
            let changed = mask_text(&input, &credentials, REDACTED) != input;
            assert_eq!(
                changed,
                case["should_mask"] == true,
                "coarse {}",
                case["id"]
            );
        }
        for case in section("parent_cases") {
            let name = case["name"].as_str().expect("name");
            let parent = case["parent"].as_str().expect("parent");
            let credential = case["credential"] == true;
            assert_eq!(
                is_credential_name(name, parent),
                credential,
                "parent {}",
                case["id"]
            );
        }
    }

    // --- Text redaction tests ---

    #[test]
    fn test_redact_text_line_quoted_value() {
        let input = r#"2026-01-01T00:00:00Z  INFO target: hello password="secret123" user="john""#;
        let result = mask_text(input, &matcher(&["password"]), REDACTED);
        assert!(!result.contains("secret123"));
        assert!(result.contains(r#"password="[CREDENTIAL_FIELD_REDACTED]""#));
        assert!(result.contains(r#"user="john""#));
    }

    #[test]
    fn test_redact_text_line_unquoted_value() {
        let input = "2026-01-01T00:00:00Z  INFO target: msg token=abc123 count=42";
        let result = mask_text(input, &matcher(&["token"]), REDACTED);
        assert!(!result.contains("abc123"));
        assert!(result.contains("token=[CREDENTIAL_FIELD_REDACTED]"));
        assert!(result.contains("count=42"));
    }

    #[test]
    fn test_redact_text_line_no_sensitive_fields() {
        let input = "2026-01-01T00:00:00Z  INFO target: hello username=john count=42";
        let result = mask_text(input, &matcher(&["password"]), REDACTED);
        assert_eq!(result, input);
    }

    #[test]
    fn test_redact_text_line_case_insensitive() {
        let input = r#"2026-01-01T00:00:00Z  INFO target: msg PASSWORD="secret""#;
        let result = mask_text(input, &matcher(&["password"]), REDACTED);
        assert!(!result.contains("secret"));
        assert!(result.contains("[CREDENTIAL_FIELD_REDACTED]"));
    }

    #[test]
    fn test_redact_text_line_multiple_sensitive() {
        let input = r#"password="pass1" host=localhost token=tok123"#;
        let result = mask_text(input, &matcher(&["password", "token"]), REDACTED);
        assert!(!result.contains("pass1"));
        assert!(!result.contains("tok123"));
        assert!(result.contains("host=localhost"));
        assert_eq!(result.matches("[CREDENTIAL_FIELD_REDACTED]").count(), 2);
    }

    #[test]
    fn a_log_target_path_is_not_a_key() {
        let input = "2026-01-01T00:00:00Z  INFO scalo::auth::source: refreshed in 3ms token=abc";
        let result = mask_text(input, CredentialMatcher::default_terms(), REDACTED);
        assert_eq!(
            result,
            "2026-01-01T00:00:00Z  INFO scalo::auth::source: refreshed in 3ms token=[CREDENTIAL_FIELD_REDACTED]"
        );
        let input = "WARN app::secrets: loaded 3 keys";
        assert_eq!(
            mask_text(input, CredentialMatcher::default_terms(), REDACTED),
            input
        );
    }

    #[test]
    fn an_escaped_quote_does_not_end_a_value() {
        let defaults = CredentialMatcher::default_terms();
        let field = r#"msg password="a\"b c" user="john""#;
        assert_eq!(
            mask_text(field, defaults, REDACTED),
            r#"msg password="[CREDENTIAL_FIELD_REDACTED]" user="john""#
        );
        let json = r#"{"password": "a\"b"}"#;
        assert_eq!(
            mask_text(json, defaults, REDACTED),
            r#"{"password": "[CREDENTIAL_FIELD_REDACTED]"}"#
        );
    }

    #[test]
    fn a_debug_dump_masks_wrapped_and_multi_line_values() {
        #[derive(Debug)]
        #[allow(dead_code)]
        struct Sasl {
            username: String,
            password: Option<String>,
        }
        #[derive(Debug)]
        #[allow(dead_code)]
        struct Config {
            host: String,
            db_password: String,
            sasl: Sasl,
            api_token: Option<String>,
        }
        let secret = format!("FAKE-{}-{}", "dump", "X".repeat(12));
        let config = Config {
            host: "db.internal".into(),
            db_password: secret.clone(),
            sasl: Sasl {
                username: "svc".into(),
                password: Some(format!("{secret} with spaces")),
            },
            api_token: Some(secret.clone()),
        };
        let fields = default_sensitive_fields();
        let patterns: Vec<&str> = fields.iter().map(String::as_str).collect();
        for dump in [format!("{config:?}"), format!("{config:#?}")] {
            let masked = mask_sensitive_string(&dump, &patterns);
            assert!(!masked.contains("FAKE-dump"), "{masked}");
            assert!(masked.contains("db.internal"), "{masked}");
            assert!(masked.contains("\"svc\""), "{masked}");
        }
    }

    // --- MaskingWriter tests ---

    #[test]
    fn test_masking_writer_passthrough_when_empty() {
        let buf = Arc::new(Mutex::new(Vec::new()));
        {
            let mut writer = writer(&buf, &[], false);
            io::Write::write_all(&mut writer, b"password=secret\n").unwrap();
        }
        let guard = buf.lock().unwrap();
        let output = String::from_utf8_lossy(&guard);
        assert_eq!(output, "password=secret\n");
    }

    #[test]
    fn test_masking_writer_redacts_text_on_drop() {
        let buf = Arc::new(Mutex::new(Vec::new()));
        {
            let mut writer = writer(&buf, &["password"], false);
            io::Write::write_all(&mut writer, b"password=secret123 user=john\n").unwrap();
        }
        let guard = buf.lock().unwrap();
        let output = String::from_utf8_lossy(&guard);
        assert!(output.contains("[CREDENTIAL_FIELD_REDACTED]"));
        assert!(!output.contains("secret123"));
        assert!(output.contains("user=john"));
    }

    #[test]
    fn test_masking_writer_redacts_json_on_drop() {
        let buf = Arc::new(Mutex::new(Vec::new()));
        {
            let mut writer = writer(&buf, &["password"], true);
            let json = b"{\"message\":\"hello\",\"password\":\"secret123\"}\n";
            io::Write::write_all(&mut writer, json).unwrap();
        }
        let guard = buf.lock().unwrap();
        let output = String::from_utf8_lossy(&guard);
        assert!(output.contains("[CREDENTIAL_FIELD_REDACTED]"));
        assert!(!output.contains("secret123"));
        assert!(output.contains("hello"));
    }

    #[test]
    fn a_coloured_text_line_is_masked_and_a_clean_one_keeps_its_colour() {
        let coloured =
            "\x1b[33m WARN\x1b[0m login \x1b[3mpassword\x1b[0m\x1b[2m=\x1b[0m\"hunter2\"\n";
        let clean = "\x1b[33m WARN\x1b[0m login \x1b[3muser\x1b[0m\x1b[2m=\x1b[0m\"svc\"\n";
        for (line, expected) in [
            (
                coloured,
                " WARN login password=\"[CREDENTIAL_FIELD_REDACTED]\"\n",
            ),
            (clean, clean),
        ] {
            let buf = Arc::new(Mutex::new(Vec::new()));
            {
                let mut writer = writer(&buf, &["password"], false);
                io::Write::write_all(&mut writer, line.as_bytes()).unwrap();
            }
            assert_eq!(String::from_utf8_lossy(&buf.lock().unwrap()), expected);
        }
    }

    /// A value next to an invalid UTF-8 byte is still masked: the line is
    /// read with U+FFFD in its place.
    #[test]
    fn a_value_beside_invalid_utf8_is_masked() {
        let cases: [(&[u8], bool); 6] = [
            (b"login password=\xffhunter2\n", false),
            (b"login password=hunter2\xff tail\n", false),
            (b"login password: \xfe\xffhunter2\n", false),
            (b"login \xffpassword=hunter2\n", false),
            (b"{\"password\":\"\xffhunter2\",\"m\":\"x\"}\n", true),
            (b"{\"m\":\"\xff\",\"password\":\"hunter2\"}\n", true),
        ];
        for (line, json) in cases {
            let buf = Arc::new(Mutex::new(Vec::new()));
            {
                let mut writer = writer(&buf, &["password"], json);
                io::Write::write_all(&mut writer, line).unwrap();
            }
            let out = String::from_utf8_lossy(&buf.lock().unwrap()).into_owned();
            assert!(
                !out.contains("hunter2"),
                "{:?} wrote {out:?}",
                String::from_utf8_lossy(line)
            );
        }
    }

    #[test]
    fn ansi_sequences_are_stripped_whole() {
        assert_eq!(strip_ansi("a\x1b[36;2mb\x1b[0mc"), "abc");
        assert_eq!(strip_ansi("no escapes"), "no escapes");
        assert_eq!(strip_ansi("lone \x1b escape"), "lone \x1b escape");
    }

    #[test]
    fn a_text_writer_masks_key_colon_value() {
        let buf = Arc::new(Mutex::new(Vec::new()));
        {
            let mut writer = writer(&buf, &["password", "auth"], false);
            io::Write::write_all(&mut writer, b"INFO app: retry password: hunter2 later\n")
                .unwrap();
        }
        let guard = buf.lock().unwrap();
        assert_eq!(
            String::from_utf8_lossy(&guard),
            "INFO app: retry password: [CREDENTIAL_FIELD_REDACTED] later\n"
        );
    }
}
