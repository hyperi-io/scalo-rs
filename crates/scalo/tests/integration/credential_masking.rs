// Project:   scalo
// File:      crates/scalo/tests/integration/credential_masking.rs
// Purpose:   Log masking through a real tracing subscriber
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The logger's masking writer, driven through a real `tracing` subscriber.
//! grippo checks the matcher and the text masker against the shared corpus.

use std::collections::HashSet;
use std::io;
use std::sync::{Arc, Mutex};

use serde_json::Value;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;

use scalo::logger::{MaskingWriter, default_sensitive_fields};

const MASK: &str = "[CREDENTIAL_FIELD_REDACTED]";

/// A secret built here so no credential sits in source.
fn secret() -> String {
    format!("FAKE-{}-{}", "credname", "X".repeat(12))
}

// ---------------------------------------------------------------------------
// Through a real subscriber
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Captured(Arc<Mutex<Vec<u8>>>);

struct CapturedWriter(Arc<Mutex<Vec<u8>>>);

impl io::Write for CapturedWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Captured {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Vec::new())))
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    /// Emit `log` through a subscriber whose writer masks with the default fields.
    fn run(&self, json: bool, log: impl FnOnce()) {
        let fields = Arc::new(
            default_sensitive_fields()
                .into_iter()
                .collect::<HashSet<_>>(),
        );
        let shared = Arc::clone(&self.0);
        let make_writer = move || {
            MaskingWriter::new(
                CapturedWriter(Arc::clone(&shared)),
                Arc::clone(&fields),
                json,
            )
        };
        let layer = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .with_file(false)
            .with_line_number(false)
            .with_writer(make_writer);
        if json {
            let subscriber = tracing_subscriber::registry()
                .with(EnvFilter::new("info"))
                .with(layer.json());
            tracing::subscriber::with_default(subscriber, log);
        } else {
            let subscriber = tracing_subscriber::registry()
                .with(EnvFilter::new("info"))
                .with(layer);
            tracing::subscriber::with_default(subscriber, log);
        }
    }
}

#[test]
fn a_json_line_masks_fields_in_any_spelling_and_url_passwords_in_text() {
    let secret = secret();
    let captured = Captured::new();
    captured.run(true, || {
        tracing::warn!(
            secretAccessKey = %secret,
            sasl_password = %secret,
            username = "svc",
            "connecting to postgres://svc:ab@{secret}/ef@db:5432/app"
        );
    });
    let output = captured.text();
    assert!(!output.contains(&secret), "{output}");
    let line: Value = serde_json::from_str(output.trim()).expect("one JSON line");
    let fields = &line["fields"];
    assert_eq!(fields["secretAccessKey"], MASK);
    assert_eq!(fields["sasl_password"], MASK);
    assert_eq!(fields["username"], "svc");
    assert_eq!(
        fields["message"],
        format!("connecting to postgres://svc:{MASK}@db:5432/app")
    );
}

#[test]
fn a_json_line_keeps_its_target_and_masks_its_message() {
    let secret = secret();
    let captured = Captured::new();
    captured.run(true, || {
        tracing::warn!(target: "aws_credential_types::provider", "retrying, x-api-key: Token {secret}");
    });
    let output = captured.text();
    assert!(!output.contains(&secret), "{output}");
    let line: Value = serde_json::from_str(output.trim()).expect("one JSON line");
    assert_eq!(line["target"], "aws_credential_types::provider");
    assert_eq!(
        line["fields"]["message"],
        format!("retrying, x-api-key: {MASK}")
    );
}

#[test]
fn a_text_line_masks_key_colon_value_and_keeps_its_target() {
    let secret = secret();
    let captured = Captured::new();
    captured.run(false, || {
        tracing::warn!(target: "app::auth", apiKey = %secret, "retrying, x-auth-token: {secret}");
    });
    let output = captured.text();
    assert!(!output.contains(&secret), "{output}");
    assert!(
        output.contains(&format!("app::auth: retrying, x-auth-token: {MASK}")),
        "{output}"
    );
    assert!(output.contains(&format!("apiKey={MASK}")), "{output}");
}
