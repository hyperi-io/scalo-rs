// Project:   scalo
// File:      crates/scalo/src/sub/wasm/parser.rs
// Purpose:   A wasm component run as a grippo parser
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A wasm component as a grippo [`Parser`]. Its world implements
//! [`ParserWorld`], which reads the guest's answer into [`GuestParse`], and
//! [`WasmParser`] runs it with an instance checked out of a per-parser pool,
//! since a call needs `&mut` and a parser is shared.

use std::ops::Range;
use std::sync::{Arc, Mutex, PoisonError};

use wasmtime::Store;

use super::host::{HostCtx, LimitHit};
use super::plugin::{CallError, Instance, Plugin, World};
use crate::parse::{FieldSink, FieldValue, Hint, ParseError, Parsed, Parser};
use crate::strmatch::Signature;
use grippo::{ErrorClass, Tier};

/// A world whose guest parses one span.
pub trait ParserWorld: World {
    /// Run the guest over `input`.
    ///
    /// # Errors
    ///
    /// What the guest call returns.
    fn parse(
        bindings: &Self::Bindings,
        store: &mut Store<HostCtx<Self::Data>>,
        input: &[u8],
    ) -> wasmtime::Result<GuestParse>;
}

/// What the guest made of its input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuestParse {
    /// Not the guest's format.
    NoMatch,
    /// The fields it read.
    Fields(Vec<GuestField>),
}

/// One field the guest read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GuestField {
    /// The field's name.
    pub name: String,
    /// Its value.
    pub value: GuestValue,
    /// How the guest saw it.
    pub hint: Hint,
}

/// A field's value: a range of the input, lent with no copy, or bytes the
/// guest wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuestValue {
    /// Bytes of the input.
    Span(Range<u32>),
    /// Bytes the guest wrote.
    Bytes(Vec<u8>),
}

/// A wasm component run as a grippo [`Parser`]. Its tier is
/// [`Tier::Backtracking`]: the call deadline is its one bound.
pub struct WasmParser<W: ParserWorld> {
    name: String,
    signature: Signature,
    plugin: Arc<Plugin<W>>,
    data: Box<dyn Fn() -> W::Data + Send + Sync>,
    idle: Mutex<Vec<Instance<W>>>,
}

impl<W: ParserWorld> std::fmt::Debug for WasmParser<W> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmParser")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl<W: ParserWorld> WasmParser<W> {
    /// A parser named `name`, detected by `signature`, whose instances start
    /// with the host data `data` makes.
    pub fn new(
        name: impl Into<String>,
        signature: Signature,
        plugin: Arc<Plugin<W>>,
        data: impl Fn() -> W::Data + Send + Sync + 'static,
    ) -> Self {
        Self {
            name: name.into(),
            signature,
            plugin,
            data: Box::new(data),
            idle: Mutex::new(Vec::new()),
        }
    }

    fn checkout(&self) -> Result<Instance<W>, ParseError> {
        let idle = self
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        match idle {
            Some(instance) => Ok(instance),
            None => self.plugin.instance((self.data)()).map_err(call_error),
        }
    }

    fn give_back(&self, instance: Instance<W>) {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(instance);
    }
}

impl<W: ParserWorld> Parser for WasmParser<W>
where
    Instance<W>: Send,
{
    fn name(&self) -> &str {
        &self.name
    }

    fn tier(&self) -> Tier {
        Tier::Backtracking
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn parse<'a>(
        &self,
        input: &'a [u8],
        out: &mut dyn FieldSink<'a>,
    ) -> Result<Parsed, ParseError> {
        let mut instance = self.checkout()?;
        let answer = instance.call(|bindings, store| W::parse(bindings, store, input));
        self.give_back(instance);
        let fields = match answer.map_err(call_error)? {
            GuestParse::NoMatch => return Ok(Parsed::NoMatch),
            GuestParse::Fields(fields) => fields,
        };
        // Every span is checked before any field is written.
        let mut values = Vec::with_capacity(fields.len());
        for field in fields {
            let value = match field.value {
                GuestValue::Span(span) => {
                    let range = span.start as usize..span.end as usize;
                    let bytes = input.get(range).ok_or(ParseError::Malformed {
                        offset: span.start as usize,
                        reason: "the guest returned a span outside its input",
                    })?;
                    FieldValue::borrowed(bytes, field.hint)
                }
                GuestValue::Bytes(bytes) => FieldValue::owned(bytes, field.hint),
            };
            values.push((field.name, value));
        }
        for (name, value) in values {
            out.field(&name, value);
        }
        Ok(Parsed::Done)
    }
}

/// A call's failure as a parse error: a deadline or a cap is a limit, a full
/// pool is a limit, a dead instance is state, and a trap or anything else
/// came from the guest.
fn call_error(error: CallError) -> ParseError {
    let other = |class: ErrorClass, error: CallError| ParseError::Other {
        class,
        source: Box::new(error),
    };
    match error {
        CallError::Timeout => ParseError::Limit {
            what: "wasm call deadline",
        },
        CallError::Limit(LimitHit::Memory) => ParseError::Limit {
            what: "wasm linear memory cap",
        },
        CallError::Limit(LimitHit::Table) => ParseError::Limit {
            what: "wasm table cap",
        },
        CallError::Limit(LimitHit::Budget) => ParseError::Limit {
            what: "wasm host import budget",
        },
        e @ CallError::Capacity => other(ErrorClass::Limit, e),
        e @ (CallError::Unhealthy(_) | CallError::Poisoned) => other(ErrorClass::State, e),
        e @ (CallError::Trap(_) | CallError::Other(_)) => other(ErrorClass::External, e),
    }
}
