// Project:   scalo
// File:      crates/scalo/src/sub/logger/masking.rs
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
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::io;
use std::ops::Range;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use grippo::json::{Edit, KeyIndex, Kind, Park, Spliced, Text, read_keys};
#[cfg(feature = "metrics")]
use grippo::scrub::FindKind;
use grippo::scrub::field::{CredentialMatcher, SENSITIVE_FIELDS, mask_text};
use grippo::scrub::{
    AllowMarker, HashKey, JsonBytes, Layers, LogFp, MIN_HASH_KEY, Redaction, Report, RuleConfig,
    Scrub, ScrubRules, Scrubber, TextBytes, UnknownLogFp,
};
use tracing::Metadata;
use tracing_subscriber::fmt::MakeWriter;

use super::line_cap::{self, TRUNCATED_JSON, cut_at, object_span};
use super::queue::{QueueWriter, QueuedLine, Writing};
use super::{LoggerError, ScrubAllowMarker, ScrubSettings};
use crate::spare::{self, Spare};

/// The variable [`hash_key`] reads, as scalo-py does.
const HASH_KEY_VAR: &str = "LOG_SCRUB_HASH_KEY";

/// The token a credential field or a credential pair in text becomes. A
/// secret rule writes its own, such as `[AWS_ACCESS_TOKEN_REDACTED]`.
pub const REDACTED: &str = "[CREDENTIAL_FIELD_REDACTED]";

/// The root key of a JSON line that holds the event's module path.
const TARGET_KEY: &str = "target";

/// grippo's bundled secret rules (gitleaks' and grippo's own), credential
/// field names, PII by value (emails, cards, IBANs, and phones with
/// `logger-phone`) and credential pairs in text.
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
/// [`LoggerError::HashKey`](LoggerError::HashKey) when the variable
/// holds fewer than [`MIN_HASH_KEY`] bytes, or no random key could be drawn.
pub(crate) fn hash_key() -> Result<HashKey, LoggerError> {
    static RANDOM: LazyLock<Option<HashKey>> = LazyLock::new(|| {
        let mut key = vec![0; 32];
        getrandom::fill(&mut key).ok()?;
        HashKey::new(key)
    });
    match std::env::var_os(HASH_KEY_VAR).map(std::ffi::OsString::into_encoded_bytes) {
        Some(key) if !key.is_empty() => {
            let len = key.len();
            HashKey::new(key).ok_or_else(|| {
                LoggerError::HashKey(format!(
                    "{HASH_KEY_VAR} is {len} bytes, and hash redaction needs at least {MIN_HASH_KEY}"
                ))
            })
        }
        _ => RANDOM.clone().ok_or_else(|| {
            LoggerError::HashKey("the OS gave no random bytes for a hash key".into())
        }),
    }
}

/// The log scrubber for `fields` with `settings`. `None` when `fields` is
/// empty, which turns masking off. A masking scrubber with default settings
/// is built once per distinct set.
pub(crate) fn log_scrubber<'f>(
    fields: impl IntoIterator<Item = &'f String>,
    redaction: &Redaction,
    settings: &ScrubSettings,
) -> Result<Option<Arc<Scrubber>>, LoggerError> {
    static BUILT: LazyLock<Mutex<HashMap<Vec<String>, Arc<Scrubber>>>> =
        LazyLock::new(Mutex::default);

    let mut key: Vec<String> = fields.into_iter().cloned().collect();
    if key.is_empty() {
        return Ok(None);
    }
    key.sort_unstable();
    key.dedup();
    if !matches!(redaction, Redaction::Mask) || *settings != ScrubSettings::default() {
        return build_log_scrubber(&key, redaction, settings).map(|built| Some(Arc::new(built)));
    }
    let mut built = BUILT.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(scrubber) = built.get(&key) {
        return Ok(Some(Arc::clone(scrubber)));
    }
    let scrubber = Arc::new(build_log_scrubber(&key, redaction, settings)?);
    built.insert(key, Arc::clone(&scrubber));
    Ok(Some(scrubber))
}

fn build_log_scrubber(
    fields: &[String],
    redaction: &Redaction,
    settings: &ScrubSettings,
) -> Result<Scrubber, LoggerError> {
    static BUNDLED: LazyLock<Option<RuleConfig>> = LazyLock::new(|| RuleConfig::bundled().ok());
    let failed = |e: &dyn std::fmt::Display| LoggerError::Scrub(e.to_string());

    // Without the bundled secret rules a log line still gets the other layers.
    let mut config: RuleConfig = BUNDLED.clone().unwrap_or_default();
    let mut allow = None;
    if let Some(path) = &settings.secrets.config_file {
        let in_file =
            |e: &dyn std::fmt::Display| LoggerError::Scrub(format!("{}: {e}", path.display()));
        let text = std::fs::read_to_string(path).map_err(|e| in_file(&e))?;
        let extra = RuleConfig::from_toml(&text).map_err(|e| in_file(&e))?;
        config.rules.extend(extra.rules);
        config.pii.regions.extend(extra.pii.regions);
        allow = extra.allowlist;
    }
    let layers = if config.rules.is_empty() {
        LOG_LAYERS.without(Layers::SECRET)
    } else {
        LOG_LAYERS
    };
    let marker = match settings.allow_marker {
        ScrubAllowMarker::Ignore => AllowMarker::Ignore,
        ScrubAllowMarker::Honour => AllowMarker::Honour,
    };
    let mut policy = ScrubRules::builder()
        .layers(layers)
        .regions(&settings.pii.regions)
        .build(&config)
        .map_err(|e| failed(&e))?
        .policy()
        .credential_terms(credential_matcher(fields.iter().map(String::as_str)))
        .except_fields(
            std::iter::once(TARGET_KEY).chain(settings.except_fields.iter().map(String::as_str)),
        )
        .log_fp(log_fp_members(&settings.log_fp)?)
        .skip_log_fp(log_fp_members(&settings.skip_log_fp)?)
        .observe_rules(&settings.observe_rules)
        .allow_marker(marker)
        .redaction(redaction.clone());
    for allowlist in allow.into_iter().chain(settings.allow.iter().cloned()) {
        policy = policy.allow(allowlist);
    }
    for scoped in &settings.allow_rules {
        policy = policy.allow_rules(&scoped.rules, scoped.allowlist.clone());
    }
    policy.build().map_err(|e| failed(&e))
}

/// The [`LogFp`] members `names` spell, `all` for every one.
fn log_fp_members(names: &[String]) -> Result<Vec<LogFp>, LoggerError> {
    let mut members: Vec<LogFp> = Vec::with_capacity(names.len());
    for name in names {
        if name == "all" {
            members.extend(LogFp::ALL);
        } else {
            let member: LogFp = name
                .parse()
                .map_err(|e: UnknownLogFp| LoggerError::Scrub(e.to_string()))?;
            members.push(member);
        }
    }
    Ok(members)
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
/// Makes [`MaskingWriter`] instances wrapping what `inner` makes for the same
/// event. With no `scrubber` and no service fields, the writer passes through
/// without buffering or redaction.
pub(crate) fn make_masking_writer<M>(
    inner: M,
    scrubber: Option<Arc<Scrubber>>,
    is_json: bool,
    service_name: Option<String>,
    service_version: Option<String>,
) -> MakeMaskingWriter<M>
where
    M: for<'a> MakeWriter<'a>,
{
    MakeMaskingWriter {
        inner,
        scrubber,
        is_json,
        service_name: service_name.map(Arc::from),
        service_version: service_version.map(Arc::from),
        max_line_bytes: 0,
    }
}

/// Makes a [`MaskingWriter`] around the writer `inner` makes for each event.
#[derive(Clone)]
pub(crate) struct MakeMaskingWriter<M> {
    inner: M,
    scrubber: Option<Arc<Scrubber>>,
    is_json: bool,
    service_name: Option<Arc<str>>,
    service_version: Option<Arc<str>>,
    max_line_bytes: usize,
}

impl<M> MakeMaskingWriter<M> {
    /// Cut a line longer than `max` bytes. 0 is off.
    pub(crate) fn with_max_line_bytes(mut self, max: usize) -> Self {
        self.max_line_bytes = max;
        self
    }

    fn wrap<W: io::Write>(&self, inner: W) -> MaskingWriter<W> {
        MaskingWriter {
            inner,
            line: spare::take(&SPARE_LINE),
            scrubber: self.scrubber.clone(),
            is_json: self.is_json,
            service_name: self.service_name.clone(),
            service_version: self.service_version.clone(),
            max_line_bytes: self.max_line_bytes,
        }
    }
}

impl MakeMaskingWriter<QueueWriter> {
    /// A masked writer for one ERROR line.
    pub(super) fn make_error(&self) -> MaskingWriter<QueuedLine<'static>> {
        self.wrap(self.inner.make_error())
    }
}

impl<'a, M: MakeWriter<'a>> MakeWriter<'a> for MakeMaskingWriter<M> {
    type Writer = MaskingWriter<M::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        self.wrap(self.inner.make_writer())
    }

    fn make_writer_for(&'a self, meta: &Metadata<'_>) -> Self::Writer {
        self.wrap(self.inner.make_writer_for(meta))
    }
}

/// A writer that redacts sensitive field values from formatted log output.
///
/// Buffers each log line (tracing-subscriber writes complete lines via
/// `write_all`), scrubs it in place, then writes it to the inner writer. The
/// buffer is the last line's on this thread, so a line allocates nothing once
/// a longer one has been written. When the sensitive fields set is empty and
/// no service fields are set, writes pass through directly.
///
/// JSON mode masks the value of every key that names a credential at any
/// depth, and every string with the secret rules and the text rules, except the
/// root `target`, the module path tracing writes. Text mode masks the line
/// with the secret rules and the text rules: URL passwords, signed URL query
/// parameters, bearer tokens, `key: value` and `key=value`.
pub struct MaskingWriter<W: io::Write> {
    inner: W,
    line: Vec<u8>,
    /// `None` when masking is off.
    scrubber: Option<Arc<Scrubber>>,
    is_json: bool,
    /// Service name injected into JSON log output (JSON mode only).
    service_name: Option<Arc<str>>,
    /// Service version injected into JSON log output (JSON mode only).
    service_version: Option<Arc<str>>,
    /// A longer line is cut with [`line_cap::cap`] before the scrub and
    /// [`truncate_line`] after it. 0 is off.
    max_line_bytes: usize,
}

impl<W: io::Write> MaskingWriter<W> {
    /// Create a new masking writer wrapping the given writer.
    ///
    /// When `sensitive_fields` is empty, writes pass through with no overhead.
    /// Set `is_json` to `true` for JSON-format redaction, `false` for text.
    #[must_use]
    pub fn new(inner: W, sensitive_fields: Arc<HashSet<String>>, is_json: bool) -> Self {
        let scrubber = log_scrubber(
            sensitive_fields.iter(),
            &Redaction::Mask,
            &ScrubSettings::default(),
        );
        Self {
            inner,
            line: spare::take(&SPARE_LINE),
            scrubber: scrubber.ok().flatten(),
            is_json,
            service_name: None,
            service_version: None,
            max_line_bytes: 0,
        }
    }

    fn flush_buffer(&mut self) -> io::Result<()> {
        if self.line.is_empty() {
            return Ok(());
        }
        let _writing = Writing::start();
        let max = self.max_line_bytes;
        let mut cut = None;
        if self.is_json {
            (_, cut) = redact_json_line(
                &mut self.line,
                self.scrubber.as_deref(),
                self.service_name.as_deref(),
                self.service_version.as_deref(),
                max,
            );
        } else if let Some(scrubber) = self.scrubber.as_deref() {
            if max > 0 && self.line.len() > max {
                cut = line_cap::cap(&mut self.line, max, false);
            }
            scrub_line(scrubber, &mut self.line, TextBytes, |text| text.0);
            if let Some(cut) = &mut cut {
                scrub_with(scrubber, &mut cut.short, TextBytes, |text| text.0, |_| {});
                cut.close(&mut self.line);
            }
        }
        if self.is_json
            && let Cow::Owned(escaped) = grippo::text::escape_line_breaks(&self.line)
        {
            self.line = escaped;
        }
        // A mask can be longer than what it replaced, so the limit holds twice.
        if cut.is_some() || (max > 0 && self.line.len() > max) {
            let cut = truncate_line(&String::from_utf8_lossy(&self.line), max, self.is_json);
            if let Some(cut) = cut {
                self.line.clear();
                self.line.extend_from_slice(cut.as_bytes());
            }
        }
        self.inner.write_all(&self.line)?;
        self.line.clear();
        Ok(())
    }

    /// Returns `true` if this writer must buffer output (masking or injection active).
    fn needs_buffering(&self) -> bool {
        self.is_json
            || self.scrubber.is_some()
            || self.service_name.is_some()
            || self.service_version.is_some()
            || self.max_line_bytes > 0
    }
}

impl<W: io::Write> io::Write for MaskingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if !self.needs_buffering() {
            return self.inner.write(buf);
        }
        self.line.extend_from_slice(buf);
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
        spare::give_back(&SPARE_LINE, std::mem::take(&mut self.line));
    }
}

/// The shortest a field's string is cut to, in bytes as written.
const SHORTEST_CUT: usize = 64;

/// `line` cut to at most `max` bytes where it can be, marked `truncated`.
///
/// A JSON line stays whole JSON. The strings of `fields` are cut from the
/// longest down, the earlier first on a tie, each by what the line still needs
/// but to no less than [`SHORTEST_CUT`]. `"truncated":true` then ends `fields`,
/// on a line still over the limit too. A text line loses its colour, is cut at
/// a character and ends ` truncated=true`. `None` when a JSON line has no
/// `fields` object.
fn truncate_line(line: &str, max: usize, is_json: bool) -> Option<String> {
    const TEXT_MARK: &str = " truncated=true";
    let body = line.trim_end_matches('\n');
    let end = &line[body.len()..];
    if !is_json {
        let mut stripped = Vec::with_capacity(body.len());
        strip_ansi(body.as_bytes(), &mut stripped);
        let plain = String::from_utf8_lossy(&stripped);
        let keep = plain.floor_char_boundary(max.saturating_sub(TEXT_MARK.len() + end.len()));
        return Some(format!("{}{TEXT_MARK}{end}", &plain[..keep]));
    }
    let fields = object_span(body.as_bytes(), "fields")?;
    let (mut strings, mark) = read_keys(&body.as_bytes()[fields.clone()], |members| {
        // Each string's contents, without its quotes.
        let strings: Vec<Range<usize>> = members
            .iter()
            .filter(|member| member.kind() == Kind::Str)
            .map(|member| member.value_span())
            .map(|at| fields.start + at.start + 1..fields.start + at.end - 1)
            .collect();
        let mark = if members.is_empty() {
            &TRUNCATED_JSON[1..]
        } else {
            TRUNCATED_JSON
        };
        (strings, mark)
    })
    .ok()?;
    strings.sort_by_key(|at| std::cmp::Reverse(at.len()));

    let mut over = (body.len() + mark.len() + end.len()).saturating_sub(max);
    let mut removed: Vec<Range<usize>> = Vec::new();
    for at in strings {
        if over == 0 || at.len() <= SHORTEST_CUT {
            break;
        }
        let target = at.len().saturating_sub(over).max(SHORTEST_CUT);
        let keep = cut_at(&body.as_bytes()[at.clone()], target, true);
        over = over.saturating_sub(at.len() - keep);
        removed.push(at.start + keep..at.end);
    }
    removed.sort_by_key(|at| at.start);

    let mut out = String::with_capacity(body.len() + mark.len() + end.len());
    let mut from = 0;
    for at in removed {
        out.push_str(&body[from..at.start]);
        from = at.end;
    }
    let close = fields.end - 1;
    out.push_str(&body[from..close]);
    out.push_str(mark);
    out.push_str(&body[close..]);
    out.push_str(end);
    Some(out)
}

/// Rename an event's own `message` field, which tracing writes after the log
/// text under the same key, so a reader that takes the last one keeps the text.
///
/// It becomes `message_field`, or the first free of `message_field_2` and on.
fn rename_message_field(line: &mut Vec<u8>) {
    const KEY: &str = "message";
    // The text is the first field, so a second `message` follows a comma.
    if memchr::memmem::find(line, b",\"message\":").is_none() {
        return;
    }
    let Some(fields) = object_span(line, "fields") else {
        return;
    };
    let renamed = read_keys(&line[fields.clone()], |members| {
        let own = members.iter().filter(|m| m.name() == KEY).nth(1)?;
        let name = std::iter::once("message_field".to_owned())
            .chain((2..=members.len() + 1).map(|n| format!("message_field_{n}")))
            .find(|name| members.count(name) == 0)?;
        Some((fields.start + own.span().start + 1, name))
    });
    if let Ok(Some((at, name))) = renamed {
        line.splice(at..at + KEY.len(), name.into_bytes());
    }
}

// ---------------------------------------------------------------------------
// Redaction functions
// ---------------------------------------------------------------------------

thread_local! {
    /// This thread's spare log line buffer.
    static SPARE_LINE: Spare<u8> = const { Cell::new(Vec::new()) };
    /// This thread's key index and splice buffer for JSON lines.
    static KEYS: std::cell::RefCell<(KeyIndex, Vec<u8>)> =
        const { std::cell::RefCell::new((KeyIndex::new(), Vec::new())) };
}

/// Append `line` to `out` without its ANSI control sequences (`ESC [` ...
/// final byte).
pub(super) fn strip_ansi(line: &[u8], out: &mut Vec<u8>) {
    let mut bytes = line.iter().copied().peekable();
    while let Some(b) = bytes.next() {
        if b == 0x1b && bytes.peek() == Some(&b'[') {
            bytes.next();
            let _ = bytes.by_ref().find(|b| (0x40..=0x7e).contains(b));
            continue;
        }
        out.push(b);
    }
}

/// Scrub `line` in place, read as the record `wrap` makes of it, and count
/// each redaction. Returns whether the line changed.
fn scrub_line<T: Scrub<Error = Infallible>>(
    scrubber: &Scrubber,
    line: &mut Vec<u8>,
    wrap: fn(Vec<u8>) -> T,
    unwrap: fn(T) -> Vec<u8>,
) -> bool {
    scrub_with(scrubber, line, wrap, unwrap, count_redactions)
}

/// [`scrub_line`] with `count` in place of its counters.
fn scrub_with<T: Scrub<Error = Infallible>>(
    scrubber: &Scrubber,
    line: &mut Vec<u8>,
    wrap: fn(Vec<u8>) -> T,
    unwrap: fn(T) -> Vec<u8>,
    count: fn(&Report),
) -> bool {
    let mut record = wrap(std::mem::take(line));
    let changed = scrubber.with_buffers(|scratch, report| {
        let changed = scrubber.scrub_in_place_with(&mut record, scratch, report);
        count(report);
        changed
    });
    *line = unwrap(record);
    changed
}

/// Add each redaction in `report` to `log_redactions_total`, by rule.
fn count_redactions(report: &Report) {
    #[cfg(feature = "metrics")]
    for entry in report
        .entries()
        .filter(|entry| entry.kind == FindKind::Redacted)
    {
        ::metrics::counter!("log_redactions_total", "rule" => entry.rule.to_owned())
            .increment(u64::from(entry.count));
    }
    #[cfg(not(feature = "metrics"))]
    let _ = report;
}

/// Inject service fields and redact sensitive fields in a JSON log line, in
/// place.
///
/// Sets `service`, `version` and the pod's fields as root members on the
/// line's bytes, then scrubs every value but the root `target`, so every
/// other byte keeps its spelling. A line that isn't a JSON object is scrubbed
/// as text. One still over `max` bytes is cut before the scrub reads it, 0
/// being no limit. Returns whether the line changed, and what was cut.
fn redact_json_line(
    line: &mut Vec<u8>,
    scrubber: Option<&Scrubber>,
    service_name: Option<&str>,
    service_version: Option<&str>,
    max: usize,
) -> (bool, Option<line_cap::Cut>) {
    let newlines = line.iter().rev().take_while(|&&b| b == b'\n').count();
    line.truncate(line.len() - newlines);
    rename_message_field(line);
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
    let (object, mut changed) = KEYS.with_borrow_mut(|(index, spliced)| {
        spliced.clear();
        // `Spliced::Written` is the tail of `spliced`, so its length places it.
        let written: Option<usize> = {
            let Ok(mut members) = index.read(line) else {
                return (false, false);
            };
            // Two edits never name one key and the read is whole, so a splice can't fail.
            match members.splice(&edits, spliced) {
                Ok(Spliced::Written(bytes)) => Some(bytes.len()),
                Ok(Spliced::Unchanged(_)) | Err(_) => None,
            }
        };
        if let Some(len) = written {
            line.clear();
            line.extend_from_slice(&spliced[spliced.len() - len..]);
        }
        (true, written.is_some())
    });
    let mut cut = None;
    if let Some(scrubber) = scrubber {
        if max > 0 && line.len() + newlines > max {
            cut = line_cap::cap(line, max.saturating_sub(newlines), object);
            changed = true;
        }
        changed |= if object {
            scrub_line(scrubber, line, JsonBytes, |json| json.0)
        } else {
            scrub_line(scrubber, line, TextBytes, |text| text.0)
        };
        if let Some(cut) = &mut cut {
            if object {
                scrub_with(scrubber, &mut cut.short, JsonBytes, |json| json.0, |_| {});
            } else {
                scrub_with(scrubber, &mut cut.short, TextBytes, |text| text.0, |_| {});
            }
            cut.close(line);
        }
    }
    line.extend(std::iter::repeat_n(b'\n', newlines));
    (changed, cut)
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
    use grippo::scrub::AllowlistConfig;
    use std::fmt::Write as _;

    use super::super::{MAX_LINE_BYTES, ScrubAllowRules, ScrubPii, ScrubSecrets};
    use grippo::scrub::field::{Spellings, is_credential_name, mask_url_userinfo};
    use std::borrow::Cow;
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

    /// The scrubber over `fields` with default settings.
    fn scrubber(fields: &[&str]) -> Option<Arc<Scrubber>> {
        let fields: Vec<String> = fields.iter().map(|f| (*f).to_owned()).collect();
        log_scrubber(&fields, &Redaction::Mask, &ScrubSettings::default()).unwrap()
    }

    fn defaults() -> Option<Arc<Scrubber>> {
        scrubber_with(&ScrubSettings::default())
    }

    fn scrubber_with(settings: &ScrubSettings) -> Option<Arc<Scrubber>> {
        log_scrubber(&default_sensitive_fields(), &Redaction::Mask, settings).unwrap()
    }

    /// `line` through [`redact_json_line`], borrowed when it didn't change.
    fn inject_and_redact_json_line<'l>(
        line: &'l str,
        scrubber: Option<&Scrubber>,
        service_name: Option<&str>,
        service_version: Option<&str>,
    ) -> Cow<'l, str> {
        let mut bytes = line.as_bytes().to_vec();
        if redact_json_line(&mut bytes, scrubber, service_name, service_version, 0).0 {
            Cow::Owned(String::from_utf8(bytes).unwrap())
        } else {
            Cow::Borrowed(line)
        }
    }

    /// `text` scrubbed as one text line, or `None` when nothing in it is masked.
    fn scrub_text(scrubber: &Scrubber, text: &str) -> Option<String> {
        let mut line = text.as_bytes().to_vec();
        scrub_line(scrubber, &mut line, TextBytes, |text| text.0)
            .then(|| String::from_utf8(line).unwrap())
    }

    fn strip(line: &str) -> String {
        let mut out = Vec::new();
        strip_ansi(line.as_bytes(), &mut out);
        String::from_utf8(out).unwrap()
    }

    fn writer(
        buf: &Arc<Mutex<Vec<u8>>>,
        fields: &[&str],
        is_json: bool,
    ) -> MaskingWriter<TestWriter> {
        MaskingWriter {
            inner: TestWriter(Arc::clone(buf)),
            line: Vec::new(),
            scrubber: scrubber(fields),
            is_json,
            service_name: None,
            service_version: None,
            max_line_bytes: 0,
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
                log_scrubber(
                    &fields(unspellable),
                    &Redaction::Mask,
                    &ScrubSettings::default()
                )
                .unwrap()
                .is_some(),
                "{unspellable:?}"
            );
            let layer = MaskingLayer::with_fields(fields(unspellable));
            assert!(layer.should_mask("user_password"), "{unspellable:?}");
            assert!(layer.should_mask("ПАРОЛЬ"), "{unspellable:?}");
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

    /// A name matches in the letters it is written in, so one spelled with a
    /// lookalike (a Cyrillic a here) is masked only when it's listed.
    #[test]
    fn a_lookalike_name_is_masked_only_when_listed() {
        let name = "p\u{430}ssword";
        assert!(!MaskingLayer::new().should_mask(name));
        let layer = MaskingLayer::new().add_fields(vec![name.into()]);
        assert!(layer.should_mask(name) && layer.should_mask("password"));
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
            "../../../tests/fixtures/credential_masking_parity.json"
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
        let scrubber = build_log_scrubber(
            &default_sensitive_fields(),
            &redaction,
            &ScrubSettings::default(),
        )
        .expect("default fields build a scrubber");
        scrub_text(&scrubber, text).unwrap_or_else(|| text.to_owned())
    }

    /// The hash cases of the shared corpus, keyed as scalo-py keys them.
    #[test]
    fn hash_cases_match_the_shared_corpus() {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/credential_masking_parity.json"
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
            "../../../tests/fixtures/credential_masking_parity.json"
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
        #[allow(dead_code, reason = "the test reads some fields or none")]
        struct Sasl {
            username: String,
            password: Option<String>,
        }
        #[derive(Debug)]
        #[allow(dead_code, reason = "the test reads some fields or none")]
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
    fn a_coloured_text_line_is_masked_and_keeps_its_colour() {
        let split = "\x1b[33m WARN\x1b[0m login \x1b[3mpassword\x1b[0m\x1b[2m=\x1b[0m\"hunter2\"\n";
        let wrapped = "\x1b[31mpassword=hunter2\x1b[0m\n";
        let clean = "\x1b[33m WARN\x1b[0m login \x1b[3muser\x1b[0m\x1b[2m=\x1b[0m\"svc\"\n";
        for (line, expected) in [
            (
                split,
                "\x1b[33m WARN\x1b[0m login \x1b[3mpassword\x1b[0m\x1b[2m=\x1b[0m\"[CREDENTIAL_FIELD_REDACTED]\"\n",
            ),
            (
                wrapped,
                "\x1b[31mpassword=[CREDENTIAL_FIELD_REDACTED]\x1b[0m\n",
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

    /// A secret in a coloured pair, past an escaped line break or split by a
    /// colour code is masked in a text line.
    #[test]
    fn a_text_line_masks_a_secret_however_it_is_dressed() {
        let key = "Z7Q2XW4RT6YP3MNB";
        let pair = |name: &str, value: &str| format!("\x1b[3m{name}\x1b[0m\x1b[2m=\x1b[0m{value}");
        // Built from parts so secret scanners do not read the made-up token as a leak.
        let bearer_token = [
            "Bearer eyJhbGciOiJIUzI1NiJ9",
            "eyJzdWIiOiJ1c2VyIn0",
            "c2lnbmF0dXJlYnl0ZXMxMjM0NTY",
        ]
        .join(".");
        let bearer = bearer_token.as_str();
        let cases = [
            (
                "a coloured card",
                format!("{} ok\n", pair("card", "4111111111111111")),
                "4111111111111111",
            ),
            (
                "a coloured AKIA key",
                format!("{} ok\n", pair("key", &format!("AKIA{key}"))),
                key,
            ),
            (
                "a coloured bearer token",
                format!("{} ok\n", pair("authorization", bearer)),
                "c2lnbmF0dXJlYnl0ZXMxMjM0NTY",
            ),
            (
                "a password after an escaped CRLF",
                "login ok\\r\\npassword=hunter2\n".to_owned(),
                "hunter2",
            ),
            (
                "an AKIA key split by a colour code",
                format!("rotated AKIA\x1b[1m{key} today\n"),
                key,
            ),
        ];
        let scrubber = defaults().unwrap();
        for (what, line, secret) in cases {
            let mut bytes = line.into_bytes();
            scrub_line(&scrubber, &mut bytes, TextBytes, |text| text.0);
            let out = String::from_utf8_lossy(&bytes);
            assert!(
                !out.contains(secret),
                "{what}: the secret survived the scrub"
            );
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
        assert_eq!(strip("a\x1b[36;2mb\x1b[0mc"), "abc");
        assert_eq!(strip("no escapes"), "no escapes");
        assert_eq!(strip("lone \x1b escape"), "lone \x1b escape");
    }

    /// A key after `::` ends a path when one colon follows it, and is a key when
    /// `=` does.
    #[test]
    fn a_text_writer_masks_a_key_with_colons() {
        for (line, want) in [
            (
                "INFO app: retry password: hunter2 later\n",
                "INFO app: retry password: [CREDENTIAL_FIELD_REDACTED] later\n",
            ),
            (
                "retry password::hunter2\n",
                "retry password::[CREDENTIAL_FIELD_REDACTED]\n",
            ),
            (
                "profile::db::password: hunter2\n",
                "profile::db::password: hunter2\n",
            ),
            (
                "profile::db::password=hunter2\n",
                "profile::db::password=[CREDENTIAL_FIELD_REDACTED]\n",
            ),
        ] {
            let buf = Arc::new(Mutex::new(Vec::new()));
            {
                let mut writer = writer(&buf, &["password", "auth"], false);
                io::Write::write_all(&mut writer, line.as_bytes()).unwrap();
            }
            let guard = buf.lock().unwrap();
            assert_eq!(String::from_utf8_lossy(&guard), want);
        }
    }

    /// Each `logger.scrub` option against a line it changes the result of:
    /// the text that must go, the text that must stay.
    #[test]
    fn scrub_settings_change_what_a_line_masks() {
        let rules = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(
            rules.path(),
            "[[rules]]\nid = \"acme-key\"\nregex = '''acme_[a-z0-9]{12}'''\nkeywords = [\"acme_\"]\n",
        )
        .unwrap();
        let tfn = r#"{"fields":{"message":"tfn 123 456 782 on file"}}"#;
        let email = r#"{"fields":{"note":"ops@example.com"}}"#;
        let acme = r#"{"fields":{"message":"key acme_k3x9q2m7z8w4 set"}}"#;
        let marked = r#"{"fields":{"message":"key acme_k3x9q2m7z8w4 gitleaks:allow"}}"#;
        let spare = |word: &str| {
            let mut allowlist = AllowlistConfig::default();
            allowlist.stopwords = vec![word.into()];
            allowlist
        };
        let extra = ScrubSettings {
            secrets: ScrubSecrets {
                config_file: Some(rules.path().to_path_buf()),
            },
            ..ScrubSettings::default()
        };
        let au = ScrubSettings {
            pii: ScrubPii {
                regions: vec!["au".into()],
            },
            ..ScrubSettings::default()
        };
        let excepted = ScrubSettings {
            except_fields: vec!["fields.note".into()],
            ..ScrubSettings::default()
        };
        let allowed = ScrubSettings {
            allow: vec![spare("example.com")],
            ..ScrubSettings::default()
        };
        let scoped = ScrubSettings {
            allow_rules: vec![ScrubAllowRules {
                rules: vec!["acme-key".into()],
                allowlist: spare("k3x9"),
            }],
            ..extra.clone()
        };
        let observed = ScrubSettings {
            observe_rules: vec!["acme-key".into()],
            ..extra.clone()
        };
        let honoured = ScrubSettings {
            allow_marker: ScrubAllowMarker::Honour,
            ..extra.clone()
        };
        let cases: [(&str, &ScrubSettings, &str, Option<&str>); 11] = [
            (tfn, &ScrubSettings::default(), "", Some("123 456 782")),
            (tfn, &au, "123 456 782", Some("tfn")),
            (email, &ScrubSettings::default(), "ops@example.com", None),
            (email, &excepted, "", Some("ops@example.com")),
            (email, &allowed, "", Some("ops@example.com")),
            (
                acme,
                &ScrubSettings::default(),
                "",
                Some("acme_k3x9q2m7z8w4"),
            ),
            (acme, &extra, "acme_k3x9q2m7z8w4", Some("key ")),
            (acme, &scoped, "", Some("acme_k3x9q2m7z8w4")),
            (acme, &observed, "", Some("acme_k3x9q2m7z8w4")),
            (marked, &extra, "acme_k3x9q2m7z8w4", None),
            (marked, &honoured, "", Some("acme_k3x9q2m7z8w4")),
        ];
        for (line, settings, gone, kept) in cases {
            let result =
                inject_and_redact_json_line(line, scrubber_with(settings).as_deref(), None, None);
            assert!(
                gone.is_empty() || !result.contains(gone),
                "{settings:?}: {result}"
            );
            if let Some(kept) = kept {
                assert!(result.contains(kept), "{settings:?}: {result}");
            }
        }
    }

    /// `logger.scrub` reads with scalo-py's key names: a scoped allowlist's
    /// keys sit beside its `rules`, and `log_fp` takes `all` alone.
    #[test]
    fn scrub_settings_read_scalo_pys_keys() {
        let text = r#"{"pii":{"regions":["au"]},"secrets":{"config_file":"extra.toml"},
            "allow_rules":[{"rules":["acme-key"],"stopwords":["k3x9"]}],
            "allow_marker":"honour","observe_rules":["acme-key"],"log_fp":"all"}"#;
        let settings: ScrubSettings = serde_json::from_str(text).unwrap();
        assert_eq!(settings.pii.regions, ["au"]);
        assert_eq!(
            settings.secrets.config_file.as_deref(),
            Some(std::path::Path::new("extra.toml"))
        );
        assert_eq!(settings.allow_rules[0].rules, ["acme-key"]);
        assert_eq!(settings.allow_rules[0].allowlist.stopwords, ["k3x9"]);
        assert_eq!(settings.allow_marker, ScrubAllowMarker::Honour);
        assert_eq!(settings.log_fp, ["all"]);
        let typo = r#"{"allow_rules":[{"rules":["a"],"stopword":["b"]}]}"#;
        assert!(serde_json::from_str::<ScrubSettings>(typo).is_err());
    }

    /// A scrub option that names nothing fails the build, so setup fails
    /// rather than logging with less masking than configured.
    #[test]
    fn an_invalid_scrub_setting_fails_the_build() {
        let missing = std::env::temp_dir().join("scalo-no-such-rules.toml");
        let cases = [
            ScrubSettings {
                pii: ScrubPii {
                    regions: vec!["zz".into()],
                },
                ..ScrubSettings::default()
            },
            ScrubSettings {
                log_fp: vec!["not_a_member".into()],
                ..ScrubSettings::default()
            },
            ScrubSettings {
                skip_log_fp: vec!["also_not".into()],
                ..ScrubSettings::default()
            },
            ScrubSettings {
                secrets: ScrubSecrets {
                    config_file: Some(missing),
                },
                ..ScrubSettings::default()
            },
            ScrubSettings {
                observe_rules: vec!["no-such-rule".into()],
                ..ScrubSettings::default()
            },
            ScrubSettings {
                allow_rules: vec![ScrubAllowRules {
                    rules: vec!["no-such-rule".into()],
                    allowlist: AllowlistConfig::default(),
                }],
                ..ScrubSettings::default()
            },
        ];
        for settings in cases {
            let built = log_scrubber(&default_sensitive_fields(), &Redaction::Mask, &settings);
            assert!(matches!(built, Err(LoggerError::Scrub(_))), "{settings:?}");
        }
        let all = ScrubSettings {
            log_fp: vec!["all".into()],
            ..ScrubSettings::default()
        };
        assert!(scrubber_with(&all).is_some());
    }

    /// The line buffer goes back to the thread and the next writer takes it.
    #[test]
    fn a_writer_reuses_the_last_lines_buffer() {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let capacity = {
            let mut writer = writer(&buf, &["password"], true);
            writer.line = spare::take(&SPARE_LINE);
            io::Write::write_all(&mut writer, &[b'x'; 300]).unwrap();
            writer.line.capacity()
        };
        let next = MaskingWriter::new(io::sink(), Arc::new(HashSet::new()), true);
        assert!(next.line.capacity() >= capacity.min(300));
    }

    /// A line past the limit is cut to it and marked, a JSON line stays whole
    /// JSON with its other fields, and no cut lands inside a character or an
    /// escape. One whose strings can't cover the excess is cut as far as it can.
    #[test]
    fn long_lines_are_cut_and_marked() {
        let message = format!("{}é\\u00e9\\n", "a".repeat(200));
        let json = format!(
            "{{\"timestamp\":\"t\",\"level\":\"INFO\",\"fields\":{{\"message\":\"{message}\",\"n\":1}},\"target\":\"app\"}}\n"
        );
        // (line, json, limit, the cut fits the limit)
        let cases: [(&str, bool, usize, bool); 5] = [
            (&json, true, 200, true),
            (&json, true, 170, true),
            (&json, true, 20, false),
            (
                "{\"timestamp\":\"t\",\"fields\":{\"n\":1},\"target\":\"app\"}\n",
                true,
                10,
                false,
            ),
            (
                "\u{1b}[32mINFO\u{1b}[0m app: hello ééé world\n",
                false,
                30,
                true,
            ),
        ];
        for (line, is_json, max, fits) in cases {
            let cut = truncate_line(line, max, is_json).expect("a line with fields");
            assert!(cut.ends_with('\n'), "{cut}");
            assert_eq!(cut.len() <= max, fits, "{max}: {} bytes: {cut}", cut.len());
            if is_json {
                let value: serde_json::Value =
                    serde_json::from_str(cut.trim_end()).expect("whole JSON");
                assert_eq!(value["fields"]["truncated"], true, "{cut}");
                assert_eq!(value["fields"]["n"], 1, "{cut}");
                assert_eq!(value["target"], "app", "{cut}");
            } else {
                assert!(cut.trim_end().ends_with(" truncated=true"), "{cut}");
                assert!(!cut.contains('\u{1b}'), "{cut}");
            }
        }
    }

    /// `pairs` as the `fields` object of a JSON line, in order, repeats kept.
    fn line_with(pairs: &serde_json::Value) -> String {
        let fields: Vec<String> = pairs
            .as_array()
            .expect("pairs")
            .iter()
            .map(|pair| format!("{}:{}", pair[0], pair[1]))
            .collect();
        format!(
            "{{\"level\":\"INFO\",\"fields\":{{{}}},\"target\":\"app\"}}",
            fields.join(",")
        )
    }

    /// The message name and line cut cases scalo-py runs too.
    #[test]
    fn field_cases_match_the_shared_corpus() {
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/json_log_fields_parity.json"
        ))
        .expect("corpus parses");
        for row in corpus["message_field"].as_array().expect("rows") {
            let mut line = line_with(&row["fields"]).into_bytes();
            rename_message_field(&mut line);
            let got = String::from_utf8(line).unwrap();
            assert_eq!(got, line_with(&row["want"]), "{}", row["name"]);
        }
        for row in corpus["line_limit"].as_array().expect("rows") {
            let line = format!("{}\n", line_with(&row["fields"]));
            let marked = line.len() + ",\"truncated\":true".len();
            let over = usize::try_from(row["over"].as_u64().expect("over")).unwrap();
            let max = marked - over;
            assert!(
                line.len() > max,
                "{}: a line that fits isn't cut",
                row["name"]
            );
            let got = truncate_line(&line, max, true).expect("a line with fields");
            assert_eq!(got.trim_end(), line_with(&row["want"]), "{}", row["name"]);
            assert!(got.ends_with('\n'), "{}", row["name"]);
        }
    }

    /// `line` as the writer leaves it, cut at `max`.
    fn written(line: &str, max: usize, is_json: bool) -> String {
        static SCRUBBER: LazyLock<Option<Arc<Scrubber>>> = LazyLock::new(defaults);
        let buf = Arc::new(Mutex::new(Vec::new()));
        let mut writer = writer(&buf, &[], is_json);
        writer.scrubber = SCRUBBER.clone();
        writer.service_name = Some("a-service".into());
        writer.max_line_bytes = max;
        io::Write::write_all(&mut writer, line.as_bytes()).unwrap();
        drop(writer);
        let out = buf.lock().unwrap().clone();
        String::from_utf8(out).unwrap()
    }

    fn json_message(message: &str) -> String {
        let message = serde_json::to_string(message).unwrap();
        format!("{{\"level\":\"INFO\",\"fields\":{{\"message\":{message}}},\"target\":\"app\"}}\n")
    }

    /// Whether `out` holds `run` characters in a row of `secret`.
    fn shows(out: &str, secret: &str, run: usize) -> bool {
        let secret: Vec<char> = secret.chars().collect();
        secret
            .windows(run)
            .any(|part| out.contains(&part.iter().collect::<String>()))
    }

    /// A value the scrub masks by something beside it: JSON text that parses, or
    /// a name in the same object.
    #[test]
    fn a_cut_line_keeps_no_value_its_name_or_braces_masked() {
        let pad = "word ".repeat(4_000);
        let pair = r#"{"name": "DB_PASSWORD", "value": "hunter2xyz"}"#;
        let body = |pad: &str| format!(r#"{{"env": [{pair}], "pad": "{pad}"}}"#);
        let list = |pad: &str| format!(" [{pair}, \"{pad}\"]\n");
        let spaced = |pad: &str| format!(r#"{{ "env": [{pair}], "pad": "{pad}" }}"#);
        let line = |fields: serde_json::Value| {
            serde_json::json!({ "level": "INFO", "fields": fields }).to_string()
        };
        let many = (0..200).fold(String::new(), |mut many, i| {
            let _ = write!(many, r#""f{i}":"{}","#, "word ".repeat(40));
            many
        });
        let cases = [
            (
                "a map as text",
                line(serde_json::json!({ "message": "m", "body": body(&pad) })),
            ),
            (
                "a map as text with a space inside its braces",
                line(serde_json::json!({ "message": "m", "body": spaced(&pad) })),
            ),
            (
                "a list as text",
                line(serde_json::json!({ "message": "m", "body": list(&pad) })),
            ),
            (
                "a map as the message",
                line(serde_json::json!({ "message": body(&pad) })),
            ),
            (
                "a map as the message, opened by escapes",
                line(serde_json::json!({ "message": body(&pad) })).replacen(
                    r#":"{"#,
                    r#":"\u0020\u007b"#,
                    1,
                ),
            ),
            (
                "a map as the message, its name past the cut",
                line(serde_json::json!({
                    "message": format!(r#"{{"value": "hunter2xyz", "pad": "{pad}", "name": "DB_PASSWORD"}}"#)
                })),
            ),
            (
                "a name left out",
                format!(
                    r#"{{"fields":{{"message":"m","value":"hunter2xyz",{many}"name":"{pad} DB_PASSWORD"}}}}"#
                ),
            ),
            (
                "a name cut",
                line(
                    serde_json::json!({ "message": "m", "name": format!("{pad} DB_PASSWORD"), "value": "hunter2xyz" }),
                ),
            ),
        ];
        for (case, text) in cases {
            let out = written(&text, 16_000, true);
            assert!(!out.contains("hunter2xyz"), "{case}: {out}");
            assert!(out.contains("<elided>"), "{case}: {out}");
            assert!(out.len() <= 16_000, "{case}: {} bytes", out.len());
            let read: serde_json::Value = serde_json::from_str(&out).expect(case);
            let message = if case.contains("message") {
                "<elided>"
            } else {
                "m"
            };
            assert_eq!(read["fields"]["message"], message, "{case}");
            assert_eq!(read["fields"]["truncated"], true, "{case}");
        }
        // A `type` left out, which marks the bare number in the message as a card's.
        let card = format!("4111{}", "1".repeat(12));
        let text = format!(
            r#"{{"fields":{{"message":"charged {card}",{many}"type":"{pad} debit card"}}}}"#
        );
        let out = written(&text, 16_000, true);
        assert!(!out.contains(&card) && !out.contains("debit"), "{out}");
        // JSON text under a name that ends in `type` goes, and an address stays.
        for (value, want) in [
            ("login failed for 203.0.113.77", None),
            (
                "order 4111 1111 for 203.0.113.77",
                Some("order <elided> for 203.0.113.77"),
            ),
            ("[203, 0, 113, 77, 1]", Some("<elided>")),
        ] {
            let out = written(
                &line(serde_json::json!({
                    "message": value, "client": value, "content_type": format!("{{{}}}", "a".repeat(17_000))
                })),
                16_000,
                true,
            );
            let read: serde_json::Value = serde_json::from_str(&out).expect(value);
            assert_eq!(read["fields"]["content_type"], "<elided>", "{value}");
            for name in ["message", "client"] {
                assert_eq!(read["fields"][name], want.unwrap_or(value), "{name}");
            }
        }
        // A list is kept or goes whole, so a pair in it keeps its name.
        let pair = serde_json::json!([[format!("{pad} Authorization"), "hunter2xyz"]]);
        for name in ["headers", "body"] {
            let mut fields = serde_json::json!({ "message": "m" });
            fields[name] = pair.clone();
            let out = written(&line(fields), 16_000, true);
            assert!(!out.contains("hunter2xyz"), "{name}: {out}");
        }
        // A label that goes for its digits, once the `type` has gone.
        let text = format!(
            r#"{{"fields":{{"message":"m","cs1":"hunter2xyz","cs1_label":"123456_DB_PASSWORD",{many}"type":"{pad} debit card"}}}}"#
        );
        let out = written(&text, 16_000, true);
        assert!(!out.contains("hunter2xyz"), "{out}");
        // Each spelling of a name the scrub pairs with a value, left out.
        for (name, value) in [
            ("cs1_label", "cs1"),
            ("cs1-Label", "cs1"),
            ("cs1.label", "cs1"),
            ("kind", "value"),
            ("auth_scheme", "auth_value"),
            ("category", "val"),
        ] {
            let text = format!(
                r#"{{"fields":{{"message":"m","{value}":"hunter2xyz",{many}"{name}":"{pad} DB_PASSWORD"}}}}"#
            );
            let out = written(&text, 16_000, true);
            assert!(!out.contains("hunter2xyz"), "{name}: {out}");
            assert!(!out.contains("DB_PASSWORD"), "{name} stayed: {out}");
        }
        // Whole, the same body is masked and kept.
        let short = line(serde_json::json!({ "message": "m", "body": body("word") }));
        let out = written(&short, 16_000, true);
        assert!(!out.contains("hunter2xyz") && out.contains("word"), "{out}");
    }

    /// A value the scrub masks by the name after it goes when the cut lands in
    /// that name, however long it is.
    #[test]
    fn a_cut_inside_a_name_shows_no_value_before_it() {
        const MAX: usize = 600;
        let name = format!("{}_PASSWORD", "a".repeat(120));
        for pair in [
            format!("value=\"hunter2xyz\"; name=\"{name}\""),
            format!("value=hunter2xyz name={name}"),
        ] {
            for at in 0..=pair.len() {
                for is_json in [false, true] {
                    let filler = "word ".repeat((MAX - 60 - at) / 5);
                    let text = format!("{filler}{pair}{}", " w".repeat(400));
                    let line = if is_json {
                        json_message(&text)
                    } else {
                        format!("INFO app: {text}\n")
                    };
                    let whole = written(&line, 0, is_json);
                    let out = written(&line, MAX, is_json);
                    assert!(!whole.contains("hunter2xyz"), "whole: {whole}");
                    assert!(!shows(&out, "hunter2xyz", 6), "{at} {is_json}: {out}");
                }
            }
        }
    }

    /// Masks shorter than what they hide before a cut, and longer ones after it,
    /// move the text the cut falls in, and no item of the list shows.
    #[test]
    fn a_cut_after_masks_of_other_lengths_shows_no_item() {
        let key = format!(
            "-----BEGIN {0} KEY-----\n{1}-----END {0} KEY-----\n",
            "PRIVATE",
            "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7Vx2Qm9ZrT4eN\n".repeat(27)
        );
        let mut items: Vec<String> = ["a", "b", "c"]
            .map(|i| format!("\"corvid{i}lantern\""))
            .into();
        items.extend((0..320).map(|i| format!("\"a{i}@b.co\"")));
        let mut list = format!("secrets: [{}", items.join(",\n "));
        list.truncate(list[..4_000].rfind(',').unwrap());
        let before = format!("{key}{key}{}", "word ".repeat(240));
        let text = format!("{before}{list}] {}", "end ".repeat(3_000));
        let shows = |out: &str| out.contains("corvid") || out.contains("@b.co");
        for is_json in [false, true] {
            let line = if is_json {
                json_message(&text)
            } else {
                format!("INFO app: {text}\n")
            };
            assert!(!shows(&written(&line, 0, is_json)), "json {is_json}: whole");
            for max in (before.len()..before.len() + list.len() + 200).step_by(37) {
                let out = written(&line, max, is_json);
                assert!(!shows(&out), "json {is_json}, {max}: {out}");
            }
        }
    }

    /// A private key with other text before each line, as a traceback or a quoted
    /// mail writes one, shows no line wherever the cut lands.
    #[test]
    fn a_cut_inside_a_prefixed_key_shows_no_line_of_it() {
        let faults: Vec<String> = ["    | ", "> ", "app: ", "2026-01-02T03:04:05Z "]
            .into_iter()
            .flat_map(|prefix| {
                let body = (0..110).fold(String::new(), |mut body, i| {
                    let _ = writeln!(
                        body,
                        "{prefix}MIIEvQ{i:03}ANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7Vx2Qm9ZrT"
                    );
                    body
                });
                let key = format!(
                    "{prefix}-----BEGIN {0} KEY-----\n{body}{prefix}-----END {0} KEY-----\n",
                    "PRIVATE"
                );
                let before = "word ".repeat(200);
                let text = format!("{before}\n{key}{}", "end ".repeat(3_000));
                [false, true].into_iter().flat_map(move |is_json| {
                    let line = if is_json {
                        json_message(&text)
                    } else {
                        format!("INFO app: {text}\n")
                    };
                    assert!(!written(&line, 0, is_json).contains("MIIEvQ"), "whole");
                    (1_000..1_200 + key.len())
                        .step_by(293)
                        .filter(|&max| written(&line, max, is_json).contains("MIIEvQ"))
                        .map(|max| format!("{prefix:?} json {is_json} at {max}"))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        assert!(faults.is_empty(), "{}: {faults:?}", faults.len());
    }

    /// Values elided for a name that was cut keep the line within its limit.
    #[test]
    fn eliding_many_values_keeps_the_limit() {
        let mut fields = serde_json::json!({ "message": "m", "name": "word ".repeat(4_000) });
        for i in 0..950 {
            fields[format!("a{i:03}val")] = 1.into();
        }
        let line = serde_json::json!({ "level": "INFO", "fields": fields }).to_string();
        let out = written(&line, MAX_LINE_BYTES, true);
        assert!(out.len() <= MAX_LINE_BYTES, "{} bytes", out.len());
        assert!(serde_json::from_str::<serde_json::Value>(&out).is_ok());
    }

    /// A list the scrub masks whole shows no item when the cut lands inside it.
    /// A bracket that opens no value leaves the cut where it was.
    #[test]
    fn a_cut_inside_a_list_shows_no_item() {
        let items: Vec<String> = (0..60).map(|i| format!("\"hunter{i:02}xyz\"")).collect();
        let list = format!("secrets: [{}]", items.join(",\n  "));
        let lists = [
            list.clone(),
            list.replacen("hunter00xyz", "a)b]c", 1),
            list.replacen(": [", " => [", 1),
            list.replacen(": [", ":\n[", 1),
        ];
        let at = [15_000, 15_500]
            .into_iter()
            .flat_map(|fill| [(fill, false), (fill, true)]);
        for ((fill, is_json), list) in at.flat_map(|at| lists.iter().map(move |list| (at, list))) {
            let text = format!(
                "{} {list} {}",
                "word ".repeat(fill / 5),
                "end ".repeat(4_000)
            );
            let line = if is_json {
                json_message(&text)
            } else {
                format!("INFO app: {text}\n")
            };
            let out = written(&line, MAX_LINE_BYTES, is_json);
            assert!(
                !shows(&out, "hunter", 6),
                "{fill} {is_json}: {}",
                &out[out.len() - 400..]
            );
            assert!(out.len() > 14_000, "{fill} {is_json}: {} bytes", out.len());
        }
        let text = format!("saw (one\n{}", "word ".repeat(4_000));
        let out = written(&format!("INFO app: {text}\n"), MAX_LINE_BYTES, false);
        assert!(out.len() > 15_000, "{} bytes", out.len());
    }

    /// Wherever the limit cuts a line, no six characters in a row of a secret the
    /// whole line hides are left in it.
    #[test]
    fn a_cut_line_shows_no_half_secret() {
        const MAX: usize = 600;
        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/credential_masking_parity.json"
        ))
        .expect("corpus parses");
        let value = "Qz7-Kv9xJ2mWqT4z";
        let mut cases: Vec<(String, String)> = corpus["text_cases"]
            .as_array()
            .expect("text_cases")
            .iter()
            .filter_map(|case| {
                let input = case["input"].as_str()?;
                input
                    .contains("{secret}")
                    .then(|| (input.replace("{secret}", value), value.to_owned()))
            })
            .collect();
        // Built here, so no secret scanner reads one on disk.
        let secrets = [
            format!("AKIA{}", "Z7QX2MNB4WERT5YU"),
            format!("ghp_{}", "aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5"),
            format!("eyJ{0}.eyJ{0}.{0}", "hbGciOiJIUzI1NiIsInR5cCI6"),
            "4111 1111 1111 1111".to_owned(),
            "GB82 WEST 1234 5698 7654 32".to_owned(),
            "alice.smithson@example.com".to_owned(),
            // Longer than the tail a cut drops, so the scrub alone hides the rest.
            format!(
                "-----BEGIN {0} KEY-----\n{1}qL8\n-----END {0} KEY-----",
                "PRIVATE",
                "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7Vx2Qm9ZrT4eN\n".repeat(7)
            ),
        ];
        cases.extend(secrets.map(|secret| (format!("saw {secret} here"), secret)));

        let mut faults = Vec::new();
        let mut cut = 0;
        for (text, secret) in &cases {
            for is_json in [false, true] {
                let line = |message: &str| {
                    if is_json {
                        json_message(message)
                    } else {
                        format!("INFO app: {message}\n")
                    }
                };
                // As it reads in the lines cut below, with words around it.
                let whole = line(&format!("word word {text} w w"));
                if shows(&written(&whole, 0, is_json), secret, 6) {
                    continue;
                }
                cut += 1;
                let frame = line("").len();
                for at in 0..=text.len() {
                    let before = MAX - frame - at;
                    let filler = "word ".repeat(before / 5) + &" ".repeat(before % 5);
                    let out = written(
                        // Past the scrub's window, and inside it.
                        &line(&format!(
                            "{filler}{text}{}",
                            " w".repeat(if at % 4 == 0 { 4_000 } else { 400 })
                        )),
                        MAX,
                        is_json,
                    );
                    if out.len() > MAX || !out.contains("truncated") || shows(&out, secret, 6) {
                        faults.push(format!("json {is_json}, {at} of {text:?}: {out}"));
                    }
                }
            }
        }
        assert!(cut > 300, "{cut} of {} lines", cases.len() * 2);
        assert!(
            faults.is_empty(),
            "{}: {:#?}",
            faults.len(),
            &faults[..faults.len().min(5)]
        );
    }

    /// The current span's fields are in the line twice, under `span` and
    /// `spans`, and an escape takes more bytes than its character.
    #[test]
    fn spans_and_escapes_stay_inside_the_limit() {
        let text = |unit: &str, bytes: usize| {
            serde_json::to_string(&unit.repeat(bytes / unit.len())).unwrap()
        };
        let mut lines = Vec::new();
        for bytes in [9_000, 20_000, 200_000] {
            let span = format!("{{\"body\":{},\"name\":\"work\"}}", text("word ", bytes));
            lines.push(format!(
                "{{\"fields\":{{\"message\":\"m\"}},\"span\":{span},\"spans\":[{span}]}}\n"
            ));
            // `otel.name` can set a span's name at run time.
            let span = format!("{{\"name\":{0},\"otel.name\":{0}}}", text("word ", bytes));
            lines.push(format!(
                "{{\"fields\":{{\"message\":\"m\"}},\"span\":{span},\"spans\":[{span}]}}\n"
            ));
            let nested = format!("{{\"deep\":{}}}", text("\u{1}", bytes));
            lines.push(format!(
                "{{\"fields\":{{\"message\":{},\"nested\":{nested}}}}}\n",
                text("\n", bytes)
            ));
        }
        for line in lines {
            let out = written(&line, MAX_LINE_BYTES, true);
            assert!(out.len() <= MAX_LINE_BYTES, "{} bytes", out.len());
            let out: serde_json::Value = serde_json::from_str(&out).expect("whole JSON");
            assert_eq!(out["fields"]["truncated"], true);
        }
    }

    /// Outer spans over the limit go first. A short message then stays whole, and
    /// a longer one is cut.
    #[test]
    fn huge_outer_spans_go_before_the_message() {
        let span = serde_json::json!({ "body": "word ".repeat(20_000), "name": "outer" });
        for (text, whole) in [("short ".repeat(10), true), ("word ".repeat(1_000), false)] {
            let line = serde_json::json!({
                "fields": { "message": text },
                "span": { "name": "inner" },
                "spans": [span, { "name": "inner" }],
            });
            let out = written(&format!("{line}\n"), MAX_LINE_BYTES, true);
            let out: serde_json::Value = serde_json::from_str(&out).expect("whole JSON");
            let message = out["fields"]["message"].as_str().expect("a message");
            assert_eq!(out["spans"], serde_json::json!([]));
            assert_eq!(out["span"]["name"], "inner");
            assert_eq!(message == text, whole, "{message}");
        }
    }

    /// A list too long for the limit goes before the short values logged after it.
    #[test]
    fn the_largest_value_goes_before_a_later_short_one() {
        let ints: Vec<u32> = (0..6_000).collect();
        let user = "user-of-more-than-ten-bytes";
        for (event, span) in [(true, false), (false, true), (true, true)] {
            let fields = |list: bool| {
                let mut fields = serde_json::json!({ "message": "login failed" });
                if list {
                    fields["payload"] = ints.clone().into();
                }
                fields["user"] = user.into();
                fields["source_ip"] = "192.0.2.17".into();
                fields
            };
            let line = serde_json::json!({ "fields": fields(event), "span": fields(span) });
            let out = written(&format!("{line}\n"), MAX_LINE_BYTES, true);
            let out: serde_json::Value = serde_json::from_str(&out).expect("whole JSON");
            for (object, list) in [("fields", event), ("span", span)] {
                let object = &out[object];
                assert_eq!(object["user"], user);
                assert_eq!(object["source_ip"], "192.0.2.17");
                assert!(!list || object["payload"] == "<elided>", "{object}");
            }
        }
    }

    /// A member dropped from before others takes one comma with it, and a string
    /// cut after it is still held to its limit.
    #[test]
    fn a_member_dropped_before_others_leaves_whole_json() {
        let list = |len: usize| serde_json::json!(vec![0; len]);
        let note = "word ".repeat(200);
        let rows = [
            serde_json::json!({ "body": list(500), "name": "handle_request" }),
            serde_json::json!({ "body": list(500), "note": note }),
            serde_json::json!({ "id": 7, "body": list(500), "note": note }),
            serde_json::json!({ "a": list(500), "b": list(500), "note": note, "name": "x" }),
        ];
        for span in rows {
            // Losing `header` elides each `interval`, which makes the line longer.
            let mut fields = serde_json::json!({ "message": "m", "header": list(500) });
            for n in 0..20 {
                fields[format!("a{n}_interval")] = 5.into();
            }
            for n in 0..130 {
                fields[format!("f{n}")] = list(75);
            }
            let line = serde_json::json!({ "fields": fields, "span": span });
            let out = written(&format!("{line}\n"), MAX_LINE_BYTES, true);
            assert!(out.len() <= MAX_LINE_BYTES, "{}", out.len());
            let out: serde_json::Value = serde_json::from_str(&out).expect("whole JSON");
            let left = out["span"].as_object().expect("a span");
            assert!(!left.contains_key("body"), "{left:?}");
            for key in ["id", "name"] {
                assert_eq!(left.get(key), span.get(key), "{left:?}");
            }
            if span.get("note").is_some() {
                let cut = left["note"].as_str().expect("a note");
                assert!(!cut.is_empty() && cut.len() <= 128, "{cut}");
                assert!(note.starts_with(cut), "{cut}");
            }
        }
    }

    /// The numbers beside a lost `type` that go, and what looks like one and stays.
    #[test]
    fn long_numbers_go_and_addresses_and_hashes_stay() {
        let hash = "ab123456cdef7890ab123456cdef7890";
        let token = format!("sent to [EMAIL_{hash}] ok");
        // (text, what is left, or `None` when it stays whole)
        let cases = [
            ("5432 203.0.113.77 1234567", None),
            ("order 12345678 sent", Some("order <elided> sent")),
            ("5432 1733 3333-33 up", Some("<elided> up")),
            ("6304  0000\t0000 up", None),
            ("6304  0000\t0000  0000 up", Some("<elided> up")),
            ("203.0.113.77 - 198.51.100.7", None),
            ("22:43:10 192.168.100.200 up", None),
            ("1.2.3.4.5", None),
            ("acct 12.34.56.01234567 ok", Some("acct <elided> ok")),
            ("acct 1.2.3.45678901 ok", Some("acct 1.2.3.<elided> ok")),
            ("0255.0255.0255.0255", Some("<elided>")),
            ("X_12345678901234567890123456789012]", Some("X_<elided>]")),
            ("\u{FF14}\u{FF11}\u{FF11}\u{FF11}1111", Some("<elided>")),
            ("tax 123\u{A0}456\u{A0}782 paid", Some("tax <elided> paid")),
            (
                "6304\u{FF0D}0000\u{FF0D}0000\u{FF0D}0000\u{FF0D}000",
                Some("<elided>"),
            ),
            ("12345 and 67890", None),
            ("n\u{e9}e 1234-5678", Some("n\u{e9}e <elided>")),
            (token.as_str(), None),
        ];
        for (text, want) in cases {
            assert_eq!(line_cap::without_numbers(text).as_deref(), want, "{text}");
        }
        let started = std::time::Instant::now();
        assert_eq!(line_cap::without_numbers(&"_".repeat(400_000)), None);
        assert!(started.elapsed().as_secs() < 10, "{:?}", started.elapsed());
    }

    /// The record cap cases scalo-py runs too.
    #[test]
    fn cap_cases_match_the_shared_corpus() {
        fn filled(value: &serde_json::Value) -> serde_json::Value {
            if let Some(parts) = value["parts"].as_array() {
                let parts = parts.iter().map(filled);
                let text: String = parts
                    .map(|part| part.as_str().unwrap().to_owned())
                    .collect();
                return text.into();
            }
            let Some(times) = value["times"].as_u64() else {
                return value.clone();
            };
            let text = value["text"].as_str().unwrap();
            text.repeat(usize::try_from(times).unwrap()).into()
        }

        let corpus: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/json_log_line_cap.json"
        ))
        .expect("corpus parses");
        let rows = corpus["rows"].as_array().expect("rows");
        assert!(rows.len() >= 25, "corpus lost its cap cases");
        for row in rows {
            let mut fields = Vec::new();
            for field in row["fields"].as_array().expect("fields") {
                let (name, value) = (field[0].as_str().expect("a name"), filled(&field[1]));
                if let Some(count) = field[2].as_u64() {
                    fields.extend((0..count).map(|n| (format!("{name}{n}"), value.clone())));
                } else {
                    fields.push((name.to_owned(), value));
                }
            }
            let pairs = fields
                .iter()
                .map(|(name, value)| serde_json::json!([name, value]));
            let line = format!("{}\n", line_with(&pairs.collect()));
            let out = written(&line, MAX_LINE_BYTES, true);
            assert!(
                out.len() <= MAX_LINE_BYTES,
                "{}: {}",
                row["name"],
                out.len()
            );
            for never in row["never"].as_array().into_iter().flatten() {
                let never = never.as_str().expect("a text");
                assert!(!out.contains(never), "{}: {never} shows", row["name"]);
            }
            let out: serde_json::Value = serde_json::from_str(&out).expect("whole JSON");
            assert_eq!(out["fields"]["truncated"], true, "{}", row["name"]);
            for (name, want) in row["want"].as_object().expect("want") {
                let was = &fields
                    .iter()
                    .find(|(field, _)| field == name)
                    .expect("a field")
                    .1;
                let got = &out["fields"][name];
                let holds = match want.as_str().expect("a verdict") {
                    "whole" => got == was,
                    "gone" => got.is_null(),
                    "cut" => got.as_str().zip(was.as_str()).is_some_and(|(got, was)| {
                        let rest = was.strip_prefix(got).unwrap_or_default();
                        !got.is_empty() && rest.starts_with([' ', '\n'])
                    }),
                    // The scrub may have read the value's name before it went.
                    line_cap::ELIDED => {
                        got == line_cap::ELIDED
                            || got.as_str().is_some_and(|got| got.ends_with("_REDACTED]"))
                    }
                    text => got == text,
                };
                assert!(holds, "{}: {name} should be {want}: {got}", row["name"]);
            }
        }
    }

    /// A log line of scalo's own has no field the scrubber would mask. A plural
    /// such as `certs` is a count here, which the scrubber leaves alone.
    #[test]
    fn no_log_field_of_our_own_is_masked() {
        fn sources(dir: &std::path::Path, found: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("src").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    sources(&path, found);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    found.push(path);
                }
            }
        }

        let mut files = Vec::new();
        sources(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut files,
        );
        let (mut calls, mut masked) = (0, Vec::new());
        let (terms, mut spelled) = (CredentialMatcher::default_terms(), Spellings::default());
        for path in files {
            let text = std::fs::read_to_string(&path).expect("a source file");
            let code = text
                .split("#[cfg(test)]\nmod tests")
                .next()
                .unwrap_or_default();
            let levels = ["trace!(", "debug!(", "info!(", "warn!(", "error!("];
            for rest in levels.iter().flat_map(|level| code.split(level).skip(1)) {
                calls += 1;
                let fields = rest.split_once(");").map_or(rest, |(fields, _)| fields);
                for field in fields.split([',', '\n']) {
                    let name = field.split(" = ").next().unwrap_or_default().trim();
                    let name = name.trim_start_matches(['%', '?']);
                    let is_name = name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_');
                    if is_name && terms.matches_value(name, "", b"1", &mut spelled) {
                        masked.push(format!("{}: {name}", path.display()));
                    }
                }
            }
        }
        assert!(calls > 300, "{calls} log calls found");
        assert_eq!(masked, Vec::<String>::new());
    }
}
