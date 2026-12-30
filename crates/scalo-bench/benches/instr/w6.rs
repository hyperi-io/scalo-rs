// Project:   scalo
// File:      crates/scalo-bench/benches/instr/w6.rs
// Purpose:   W6, the outbound filter engine: a batch partitioned by tier-1 rules before send
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What a sender does to a batch before the wire when outbound filters are
//! configured, synchronously. The completion boundary is the kept records.
//!
//! - `copy_b64`: the batch cloned into an owned Vec, the control arm.
//! - `none_b64`: then `partition_outbound` with no rules.
//! - `miss_b64`: one rule no record matches, so every record is read.
//! - `drop_b64`: one `drop` rule matching the 5 debug records.
//! - `dlq_b64`: one `dlq` rule matching the 15 error records.
//!
//! The digest weighs each kept record at its place in the fixture, so a record
//! kept or removed wrongly changes it.

use bench_harness::{Arm, BatchIteration};
use scalo::transport::filter::{
    FilterAction, FilterRule, TransportFilterEngine, TransportFilterTierConfig,
};
use scalo::transport::{Record, SendResult};

use crate::digests::{UNKEYED, WITHOUT_DEBUG, WITHOUT_ERROR};
use crate::records::{B, N, fixture, records, weigh};

/// A rule, the fixture text its matches hold, and the action it takes.
#[derive(Clone, Copy)]
struct Rule {
    expression: &'static str,
    holds: &'static str,
    action: FilterAction,
}

/// How far each arm runs.
#[derive(Clone, Copy)]
enum Step {
    Copy,
    Filter(Option<Rule>),
}

fn engine(rule: Option<Rule>) -> TransportFilterEngine {
    let rules: Vec<FilterRule> = rule
        .map(|rule| FilterRule {
            expression: rule.expression.to_string(),
            action: rule.action,
        })
        .into_iter()
        .collect();
    TransportFilterEngine::new(&[], &rules, &TransportFilterTierConfig::default())
        .expect("tier-1 rule")
}

fn arm(name: &'static str, step: Step, expect: u64) -> Arm {
    let arm = Arm::batch(name, N, B, move || {
        let lines = fixture();
        let batch: Vec<Record> = records(&lines, |_| "");
        let rule = match step {
            Step::Filter(rule) => rule,
            Step::Copy => None,
        };
        let removed = lines
            .iter()
            .filter(|line| {
                rule.is_some_and(|rule| {
                    line.windows(rule.holds.len())
                        .any(|w| w == rule.holds.as_bytes())
                })
            })
            .count() as u64;
        let answer = match rule.map(|rule| rule.action) {
            Some(FilterAction::Dlq) => "FilteredDlq",
            Some(FilterAction::Drop) | None => "Ok",
        };
        let engine = engine(rule);
        let iteration: BatchIteration = Box::new(move |_: usize| {
            let copy: Vec<Record> = batch.clone();
            let (kept, result): (Vec<(usize, Record)>, SendResult) = match step {
                Step::Copy => (copy.into_iter().enumerate().collect(), SendResult::Ok),
                Step::Filter(_) => engine
                    .partition_outbound(copy.into_iter().enumerate(), |(_, record)| {
                        &record.payload[..]
                    }),
            };
            assert!(
                matches!(
                    (&result, answer),
                    (SendResult::Ok, "Ok") | (SendResult::FilteredDlq, "FilteredDlq")
                ),
                "{name}: answered {result:?}, not {answer}"
            );
            let sum = kept.iter().fold(0_u64, |sum, (place, record)| {
                sum.wrapping_add(weigh(*place, &record.payload, ""))
            });
            (sum, kept.len() as u64 + removed)
        });
        iteration
    })
    .expect(expect)
    .interference_sensitive(false);
    match step {
        Step::Copy => arm.path("copy").control(),
        Step::Filter(None) => arm.path("filter none"),
        Step::Filter(Some(_)) => arm.path("filter tier 1"),
    }
}

/// W6's arms.
pub fn arms() -> Vec<Arm> {
    let rule = |expression, holds, action| {
        Step::Filter(Some(Rule {
            expression,
            holds,
            action,
        }))
    };
    vec![
        arm("copy_b64", Step::Copy, UNKEYED),
        arm("none_b64", Step::Filter(None), UNKEYED),
        arm(
            "miss_b64",
            rule(
                r#"level == "fatal""#,
                r#""level":"fatal""#,
                FilterAction::Drop,
            ),
            UNKEYED,
        ),
        arm(
            "drop_b64",
            rule(
                r#"level == "debug""#,
                r#""level":"debug""#,
                FilterAction::Drop,
            ),
            WITHOUT_DEBUG,
        ),
        arm(
            "dlq_b64",
            rule(
                r#"level == "error""#,
                r#""level":"error""#,
                FilterAction::Dlq,
            ),
            WITHOUT_ERROR,
        ),
    ]
}
