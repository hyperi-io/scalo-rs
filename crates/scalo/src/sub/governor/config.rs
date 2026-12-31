// Project:   scalo
// File:      crates/scalo/src/sub/governor/config.rs
// Purpose:   SelfRegulationConfig -- cascade-overridable governor settings
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Cascade-overridable configuration for the self-regulation governor.
//!
//! [`SelfRegulationConfig`] is the single config section that turns the
//! data-plane governor ON (the default) or OFF. It is a sibling to
//! [`MemoryGuardConfig`](crate::memory::MemoryGuardConfig) /
//! [`ScalingPressureConfig`](crate::ScalingPressureConfig): loaded from the
//! 7-layer cascade under the `self_regulation` key and registered in the
//! config registry so the `/config` admin endpoint and hot-reload see it.
//!
//! # Default-ON, opt-out
//!
//! `enabled` defaults to `true`. When the `governor` feature is compiled in,
//! the runtime builds the pressure governor and threads it into the
//! transports + driver. To turn it OFF, set:
//!
//! ```yaml
//! self_regulation:
//!   enabled: false
//! ```
//!
//! When `enabled = false` the runtime constructs NOTHING -- no pressure, no
//! gate, no byte-budget controller -- so every `Option` stays `None` and the
//! data path is the original whole-batch loop.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::source::DEFAULT_MAX_HOLD_SECS;
use super::{ByteBudgetConfig, Hysteresis};

/// Sizing profile for the self-regulation byte budget.
///
/// Mirrors the three Kafka `SelfRegulationProfile` names so a single
/// `self_regulation.profile` config value reads the same regardless of
/// transport. It tunes the AIMD byte-budget envelope (start / ceiling /
/// step), not the Kafka client knobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SelfRegulationProfile {
    /// Maximum throughput: large start budget + high ceiling, coarse steps.
    #[default]
    Throughput,
    /// Balanced: moderate budget envelope.
    Balanced,
    /// Low latency: small budget envelope so blocks stay small + bursty.
    LowLatency,
}

impl SelfRegulationProfile {
    /// The byte-budget envelope for this profile. The hysteresis band is
    /// profile-independent (set in [`SelfRegulationConfig`]). This only sizes
    /// the AIMD lever.
    #[must_use]
    fn byte_budget_envelope(self) -> (u64, u64, u64, usize) {
        // (start_bytes, max_bytes, ai_step, record_cap)
        match self {
            Self::Throughput => (16 * 1024 * 1024, 128 * 1024 * 1024, 512 * 1024, 2000),
            Self::Balanced => (8 * 1024 * 1024, 64 * 1024 * 1024, 256 * 1024, 1000),
            Self::LowLatency => (1024 * 1024, 16 * 1024 * 1024, 128 * 1024, 500),
        }
    }
}

/// Default for [`SelfRegulationConfig::enabled`] -- the governor is ON by
/// default (opt-out via `self_regulation.enabled = false`).
const fn default_enabled() -> bool {
    true
}

fn default_pause_above() -> f64 {
    0.80
}

fn default_resume_below() -> f64 {
    0.65
}

fn default_target_rho() -> f64 {
    0.7
}

fn default_md_factor() -> f64 {
    0.5
}

const fn default_max_hold_secs() -> u64 {
    DEFAULT_MAX_HOLD_SECS
}

/// Cascade-overridable settings for the self-regulation governor.
///
/// Loaded under the `self_regulation` key. All fields have sensible defaults
/// so an app that sets nothing gets a fully working, default-ON governor.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct SelfRegulationConfig {
    /// Master switch. `true` (default) -> the runtime builds the governor and
    /// threads it into the transports + driver. `false` -> nothing is built.
    pub enabled: bool,

    /// Sizing profile for the AIMD byte budget.
    pub profile: SelfRegulationProfile,

    /// Hysteresis: arm the inbound hold when combined pressure reaches this.
    pub pause_above: f64,

    /// Hysteresis: release the inbound hold when pressure drops to this.
    /// Must be strictly less than `pause_above` (validated -- an invalid band
    /// falls back to the defaults).
    pub resume_below: f64,

    /// Has no effect: the byte budget shrinks only under memory pressure.
    /// Accepted so a config that sets `self_regulation.target_rho` still loads.
    pub target_rho: f64,

    /// Multiplicative-decrease factor for the byte budget, applied per block
    /// while memory pressure holds, in `(0, 1)`.
    pub md_factor: f64,

    /// Longest the inbound hold lasts, in seconds, while pressure stays above
    /// `resume_below`. At the bound one window of work is admitted and the
    /// hold re-arms if pressure is still at `pause_above`, unless a source
    /// that [doesn't expire](super::PressureSource::hold_expires) keeps it.
    /// Default `30`. `0` holds until pressure falls to `resume_below`, however
    /// long.
    pub max_hold_secs: u64,

    /// This hop's depth in a chain of hops that each hold their sender's
    /// answer until the next hop has the records, `0` facing the original
    /// sender. Set, the hold is that depth's rung of `HoldLadder::DEFAULT`
    /// (`transport::hold`) and replaces `max_hold_secs`, and
    /// [`SelfRegulationGovernor::next_hop_deadline`](super::SelfRegulationGovernor::next_hop_deadline)
    /// gives the deadline for the next hop. A depth past the ladder fails
    /// `from_cascade`. Default unset.
    pub hop_depth: Option<u8>,
}

impl Default for SelfRegulationConfig {
    fn default() -> Self {
        Self {
            enabled: default_enabled(),
            profile: SelfRegulationProfile::default(),
            pause_above: default_pause_above(),
            resume_below: default_resume_below(),
            target_rho: default_target_rho(),
            md_factor: default_md_factor(),
            max_hold_secs: default_max_hold_secs(),
            hop_depth: None,
        }
    }
}

/// A hop's hold and the deadline it gives the next hop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Hop {
    pub(super) hold: Duration,
    pub(super) next_hop_deadline: Duration,
}

/// The rung of the default ladder at `depth`.
#[cfg(feature = "transport")]
fn hop_at(depth: u8) -> Result<Hop, String> {
    use crate::transport::hold::HoldLadder;

    let ladder = HoldLadder::DEFAULT;
    ladder
        .rung(usize::from(depth))
        .map(|rung| Hop {
            hold: rung.hold,
            next_hop_deadline: rung.next_hop_deadline,
        })
        .ok_or_else(|| {
            let deepest = ladder.rungs().count().saturating_sub(1);
            format!(
                "self_regulation.hop_depth {depth} is past the hold ladder: \
                 the deepest rung is depth {deepest}"
            )
        })
}

/// The hold ladder is in the `transport` feature.
#[cfg(not(feature = "transport"))]
fn hop_at(depth: u8) -> Result<Hop, String> {
    Err(format!(
        "self_regulation.hop_depth {depth} needs the `transport` feature, which holds the ladder"
    ))
}

impl SelfRegulationConfig {
    /// Load from the config cascade under the `self_regulation` key, registering
    /// the section so the `/config` admin endpoint + hot-reload see it.
    ///
    /// Falls back to [`SelfRegulationConfig::default()`] (default-ON) when the
    /// cascade is not initialised or the key is absent.
    ///
    /// # Errors
    ///
    /// [`CascadeError`](crate::cascade::CascadeError) when the `self_regulation` section
    /// is present but does not parse, or its `hop_depth` is past the hold
    /// ladder.
    pub fn from_cascade() -> Result<Self, crate::cascade::CascadeError> {
        let config: Self = crate::cascade::section("self_regulation")?;
        config
            .hop()
            .map_err(|reason| crate::cascade::CascadeError {
                key: "self_regulation".to_string(),
                reason,
            })?;
        Ok(config)
    }

    /// The rung `hop_depth` puts this hop on, or `None` while it is unset.
    pub(super) fn hop(&self) -> Result<Option<Hop>, String> {
        self.hop_depth.map(hop_at).transpose()
    }

    /// Build the [`Hysteresis`] band from the config.
    ///
    /// An inverted / non-finite band falls back to the defaults
    /// (`0.80 / 0.65`) rather than failing -- a bad knob must not leave the
    /// governor latched.
    #[must_use]
    pub fn hysteresis(&self) -> Hysteresis {
        Hysteresis::new(self.pause_above, self.resume_below).unwrap_or_else(|e| {
            tracing::warn!(
                error = %e,
                "invalid self_regulation hysteresis band; using defaults 0.80/0.65"
            );
            Hysteresis::new(default_pause_above(), default_resume_below())
                .expect("default band is valid")
        })
    }

    /// Build the [`ByteBudgetConfig`] from the profile envelope + overridable
    /// `md_factor`, carrying `target_rho` through unused. The controller
    /// sanitises ranges itself.
    #[must_use]
    pub fn byte_budget_config(&self) -> ByteBudgetConfig {
        let (start_bytes, max_bytes, ai_step, record_cap) = self.profile.byte_budget_envelope();
        ByteBudgetConfig {
            start_bytes,
            max_bytes,
            ai_step,
            record_cap,
            target_rho: self.target_rho,
            md_factor: self.md_factor,
            ..ByteBudgetConfig::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_enabled() {
        let cfg = SelfRegulationConfig::default();
        assert!(cfg.enabled, "governor is ON by default (opt-out)");
        assert_eq!(cfg.profile, SelfRegulationProfile::Throughput);
        assert_eq!(cfg.max_hold_secs, 30, "a hold is bounded by default");
        assert_eq!(cfg.hop_depth, None, "no hop depth by default");
    }

    /// `max_hold_secs` reads from the section like its siblings, and `0` is
    /// accepted as the unbounded hold.
    #[cfg(feature = "config")]
    #[test]
    fn max_hold_secs_parses_and_zero_is_accepted() {
        let cfg: SelfRegulationConfig =
            crate::yaml::from_str("max_hold_secs: 5\n", "test", crate::yaml::Profile::Config)
                .unwrap();
        assert_eq!(cfg.max_hold_secs, 5);
        let cfg: SelfRegulationConfig =
            crate::yaml::from_str("max_hold_secs: 0\n", "test", crate::yaml::Profile::Config)
                .unwrap();
        assert_eq!(cfg.max_hold_secs, 0);
        let cfg: SelfRegulationConfig =
            crate::yaml::from_str("enabled: true\n", "test", crate::yaml::Profile::Config).unwrap();
        assert_eq!(cfg.max_hold_secs, 30, "absent -> default");
    }

    /// A `hop_depth` past the ladder fails the load, naming the deepest rung.
    #[cfg(all(feature = "config", feature = "transport"))]
    #[test]
    fn from_cascade_refuses_a_hop_depth_past_the_ladder() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "self_regulation:\n  hop_depth: 4\n",
        )
        .unwrap();
        crate::config::setup(crate::config::ConfigOptions {
            config_paths: vec![dir.path().to_path_buf()],
            ..crate::config::ConfigOptions::default()
        })
        .unwrap();

        let refused = SelfRegulationConfig::from_cascade().expect_err("depth 4 is past the ladder");
        assert_eq!(refused.key, "self_regulation");
        assert!(
            refused.reason.contains("the deepest rung is depth 3"),
            "{}",
            refused.reason
        );
    }

    /// The schema an app's config schema embeds names every key a config file can set.
    #[cfg(feature = "config-schema")]
    #[test]
    fn the_schema_names_the_keys_and_profiles() {
        let schema = serde_json::to_value(schemars::schema_for!(SelfRegulationConfig)).unwrap();
        let keys = schema["properties"].as_object().unwrap();
        for key in [
            "enabled",
            "profile",
            "pause_above",
            "resume_below",
            "target_rho",
            "md_factor",
            "max_hold_secs",
            "hop_depth",
        ] {
            assert!(keys.contains_key(key), "{key} is missing from the schema");
        }
        let profiles = serde_json::to_string(&schema["$defs"]["SelfRegulationProfile"]).unwrap();
        for profile in ["throughput", "balanced", "low_latency"] {
            assert!(profiles.contains(profile), "{profile}: {profiles}");
        }
    }

    #[test]
    fn from_cascade_falls_back_to_default_on() {
        // No cascade initialised in this unit test -> default (enabled).
        let cfg = SelfRegulationConfig::from_cascade().unwrap();
        assert!(cfg.enabled);
    }

    #[test]
    fn hysteresis_uses_config_band() {
        let cfg = SelfRegulationConfig {
            pause_above: 0.9,
            resume_below: 0.5,
            ..Default::default()
        };
        let h = cfg.hysteresis();
        assert!((h.pause_above - 0.9).abs() < 1e-9);
        assert!((h.resume_below - 0.5).abs() < 1e-9);
    }

    #[test]
    fn inverted_band_falls_back_to_defaults() {
        let cfg = SelfRegulationConfig {
            pause_above: 0.3,
            resume_below: 0.8, // inverted
            ..Default::default()
        };
        let h = cfg.hysteresis();
        assert!((h.pause_above - 0.80).abs() < 1e-9);
        assert!((h.resume_below - 0.65).abs() < 1e-9);
    }

    /// An out-of-`[0,1]` band (here a negative resume that could never release
    /// the latch) must fall back to the safe defaults, not leave the governor latched.
    #[test]
    fn out_of_range_band_falls_back_to_defaults() {
        let cfg = SelfRegulationConfig {
            pause_above: 0.9,
            resume_below: -0.2, // below the pressure clamp floor
            ..Default::default()
        };
        let h = cfg.hysteresis();
        assert!((h.pause_above - 0.80).abs() < 1e-9);
        assert!((h.resume_below - 0.65).abs() < 1e-9);
    }

    #[test]
    fn profile_sizes_the_byte_budget() {
        let tp = SelfRegulationConfig {
            profile: SelfRegulationProfile::Throughput,
            ..Default::default()
        }
        .byte_budget_config();
        let ll = SelfRegulationConfig {
            profile: SelfRegulationProfile::LowLatency,
            ..Default::default()
        }
        .byte_budget_config();
        assert!(
            tp.start_bytes > ll.start_bytes,
            "throughput starts bigger than low-latency"
        );
        assert!(tp.max_bytes > ll.max_bytes);
    }

    #[cfg(feature = "config")]
    #[test]
    fn serde_roundtrip_and_disabled_parse() {
        let yaml = "enabled: false\nprofile: low_latency\n";
        let cfg: SelfRegulationConfig =
            crate::yaml::from_str(yaml, "test", crate::yaml::Profile::Config).unwrap();
        assert!(!cfg.enabled);
        assert_eq!(cfg.profile, SelfRegulationProfile::LowLatency);
        // Defaults fill the rest.
        assert!((cfg.pause_above - 0.80).abs() < 1e-9);
    }

    /// The governor profile must serialise as snake_case so the
    /// `self_regulation.profile` cascade key reads identically to the Kafka
    /// sizing profile (scalo-rs<->scalo-py config-consistency rule).
    #[cfg(feature = "config")]
    #[test]
    fn profile_serialises_snake_case() {
        let j = serde_json::to_string(&SelfRegulationProfile::LowLatency).unwrap();
        assert_eq!(j, "\"low_latency\"");
        let j = serde_json::to_string(&SelfRegulationProfile::Throughput).unwrap();
        assert_eq!(j, "\"throughput\"");
        let j = serde_json::to_string(&SelfRegulationProfile::Balanced).unwrap();
        assert_eq!(j, "\"balanced\"");
    }
}
