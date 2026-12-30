// Project:   scalo
// File:      crates/scalo/src/sub/expression/diagnostic.rs
// Purpose:   Located problems found in an expression's text
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A problem in an expression, with the byte range it covers.
//!
//! [`diagnose`](super::diagnose) returns these where [`validate`](super::validate)
//! returns bare strings, so an editor can underline the call or token at fault.

use serde::Serialize;

/// A byte range in an expression's text, `end` exclusive: `&expr[start..end]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub struct Span {
    /// First byte of the range.
    pub start: usize,
    /// One past the last byte of the range.
    pub end: usize,
}

impl Span {
    /// The range `start..end`.
    #[must_use]
    pub const fn new(start: usize, end: usize) -> Self {
        Self { start, end }
    }
}

impl std::fmt::Display for Span {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}..{}", self.start, self.end)
    }
}

/// One problem found in an expression.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub struct Diagnostic {
    /// What is wrong, without the position.
    pub message: String,
    /// Where it is, when the scanner or parser knows.
    pub span: Option<Span>,
}

impl Diagnostic {
    pub(crate) fn new(message: impl Into<String>, span: Option<Span>) -> Self {
        Self {
            message: message.into(),
            span,
        }
    }
}

impl std::fmt::Display for Diagnostic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.span {
            Some(span) => write!(f, "{} (at {span})", self.message),
            None => f.write_str(&self.message),
        }
    }
}

/// A parse error of grippo's [`check`](grippo::expr::check), at the character
/// the parser stopped on.
impl From<grippo::expr::Diag> for Diagnostic {
    fn from(diag: grippo::expr::Diag) -> Self {
        let span = diag.span.map(|range| Span::new(range.start, range.end));
        Self::new(diag.msg, span)
    }
}

/// A parse error on one line, as `at <line>:<column>: <message>`.
pub(crate) fn one_line(diag: &grippo::expr::Diag) -> String {
    let message = diag.msg.strip_prefix("Syntax error: ").unwrap_or(&diag.msg);
    let message = message.replace("'<EOF>'", "end of input");
    format!("at {}:{}: {message}", diag.line, diag.col)
}
