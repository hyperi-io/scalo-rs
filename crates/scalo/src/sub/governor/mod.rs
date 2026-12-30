// Project:   scalo
// File:      crates/scalo/src/sub/governor/mod.rs
// Purpose:   Unified self-regulation pressure governor
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Unified self-regulation governor.
//!
//! Combines a set of [`PressureSource`]s into a single normalised
//! [`level`](UnifiedPressure::level) and a hysteretic
//! [`should_hold`](UnifiedPressure::should_hold) latch that downstream
//! stages consult to decide whether to pause inbound work. Feature-gated
//! (`governor`) and **ON by default** (opt-out `self_regulation.enabled =
//! false`).
//!
//! The pieces: [`UnifiedPressure`] (the latch over the sources),
//! [`InboundGate`] (turns the latch into pause/resume EDGES on the inbound
//! source -- never the sink), [`ByteBudgetController`] (the AIMD lever sizing
//! the streaming sub-block budget), [`SelfRegulationConfig`] (the cascade
//! `self_regulation` section), and [`SelfRegulationGovernor`] (the built
//! bundle the runtime threads into transports + driver).
//!
//! Full picture in the docs: `docs/self-regulation.md` (the three brains --
//! memory is the HARD source of truth, CPU deliberately dropped),
//! `docs/backpressure.md` (gate the source, never the sink), and
//! `docs/kafka-path.md` (the three batch sizes + how the byte budget moves).
//!
//! # Design invariants
//!
//! - **HARD signals are never masked.** A HARD source (e.g. the memory
//!   guard) contributes its raw reading to the level with no weight applied.
//!   A saturated SOFT signal can never lower the level below what the HARD
//!   signal demands, nor can a missing HARD signal be hidden by a busy SOFT
//!   one: the memory signal always reaches the latch. The latch stops new
//!   intake. It cannot stop an allocation already under way, so it does not
//!   by itself prevent an OOM kill.
//! - **SOFT signals are weighted.** Each SOFT source's reading is scaled by
//!   its [`weight`](PressureSource::weight) before competing for the level.
//!   A low-weight SOFT source at full saturation cannot force a hold the
//!   HARD signal would not.
//! - **Hysteresis prevents flapping.** The latch arms at `pause_above` and
//!   releases at `resume_below`. Between the two it holds its current state,
//!   so a reading oscillating around a single threshold cannot rapidly
//!   toggle pause/resume.
//! - **A hold is bounded in time.** Memory already resident can keep the
//!   level above `resume_below` with nothing coming in. After `max_hold`
//!   (default 30 s, `self_regulation.max_hold_secs`, or the ladder rung of
//!   `self_regulation.hop_depth` when that is set) the latch admits one
//!   window and re-arms if the level is still at `pause_above`, so a source
//!   is never paused for good. Each [`InboundGate`] on the latch resumes once
//!   per expired hold and stays open until a receive returns records or 2 s
//!   pass. The byte budget never takes that window. A source whose
//!   [`hold_expires`](PressureSource::hold_expires) is `false` keeps the hold
//!   until it reads `resume_below`.
//!
//! New source kinds (e.g. a future CPU source) plug in via
//! [`UnifiedPressure::add_source`] with zero change to the gate API.

mod budget;
mod config;
mod gate;
mod rate_limit;
mod runtime;
mod source;

pub use budget::{ByteBudgetConfig, ByteBudgetController};
pub use config::{SelfRegulationConfig, SelfRegulationProfile};
pub use gate::{Admit, GateActuator, InboundGate, NoopActuator, ObservingActuator};
pub use rate_limit::{RateLimitConfig, RateLimiter};
pub use runtime::SelfRegulationGovernor;
pub use source::{
    AckHeldSource, Hysteresis, MemoryPressureSource, Pressure, PressureSource, UnifiedPressure,
    UnifiedPressureSnapshot,
};
