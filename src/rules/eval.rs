// Project:   scalo
// File:      src/rules/eval.rs
// Purpose:   Evaluate a rule set against one record
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One pass per record: each target in order, its rows in declared order, the
//! first row that matches and resolves a value sets it. A row whose `from` or
//! `lookup` finds nothing does not match, and the next row is tried. A row for a
//! later target reads an earlier target's new value. The clamp runs last.

use std::borrow::Cow;
use std::collections::HashSet;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;

use cel::common::value::{CowVal, Val};
use grippo::Value;
use grippo::number::{Number, NumberReading};
use grippo::record::{Json, Kind, Miss, Record};

use super::MAX_TARGETS;
use super::compile::{Action, Condition, FieldId, Matcher, RuleSet, Test};
use super::field::{FieldSource, Lookup};

/// A target field of one rule set, from [`RuleSet::target`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TargetId(usize);

/// The row that set a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuleRef<'a> {
    index: usize,
    id: &'a str,
}

impl<'a> RuleRef<'a> {
    /// The row's id.
    #[must_use]
    pub fn id(&self) -> &'a str {
        self.id
    }
}

/// The value a target ends with, and the row that set it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assignment<'a> {
    value: Cow<'a, str>,
    rule: Option<RuleRef<'a>>,
}

impl<'a> Assignment<'a> {
    /// The value to write into the target field.
    #[must_use]
    pub fn value(&self) -> &str {
        &self.value
    }

    /// The value, owned where it was not borrowed.
    #[must_use]
    pub fn into_value(self) -> Cow<'a, str> {
        self.value
    }

    /// The row that set it, `None` when the clamp's default replaced the value.
    #[must_use]
    pub fn rule(&self) -> Option<RuleRef<'a>> {
        self.rule
    }
}

/// What the clamp did to its target.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClampOutcome<'a> {
    /// The final value was in the allowed set and stands.
    Kept,
    /// The final value was outside the allowed set and the default replaced it.
    Replaced {
        /// The value refused.
        was: Cow<'a, str>,
        /// The row that set it, `None` when the record carried it.
        rule: Option<RuleRef<'a>>,
    },
    /// No row set the target and the record had no value, so it took the default.
    Defaulted,
}

/// Per call: the values a target may end with, and the one it takes otherwise.
///
/// The caller keeps `default` inside `allowed`, as the clamp does not check it.
#[derive(Debug)]
pub struct Clamp<'a, S = RandomState> {
    target: TargetId,
    allowed: &'a HashSet<String, S>,
    default: &'a str,
}

impl<'a, S: BuildHasher> Clamp<'a, S> {
    /// Clamp `target` to `allowed`, replacing anything else with `default`.
    #[must_use]
    pub fn new(target: TargetId, allowed: &'a HashSet<String, S>, default: &'a str) -> Self {
        Self {
            target,
            allowed,
            default,
        }
    }
}

/// The values one record's targets end with.
#[derive(Clone)]
pub struct Outcome<'a> {
    set: &'a RuleSet,
    slots: [Option<Assignment<'a>>; MAX_TARGETS],
    clamp: Option<ClampOutcome<'a>>,
}

impl<'a> Outcome<'a> {
    /// The assignment to `target`, `None` when no row set it and the clamp left
    /// the record's own value.
    #[must_use]
    pub fn get(&self, target: TargetId) -> Option<&Assignment<'a>> {
        self.slots.get(target.0)?.as_ref()
    }

    /// The value assigned to `target`.
    #[must_use]
    pub fn value(&self, target: TargetId) -> Option<&str> {
        self.get(target).map(Assignment::value)
    }

    /// Each target field with its assignment, in evaluation order.
    pub fn iter(&self) -> impl Iterator<Item = (&'a str, &Assignment<'a>)> + '_ {
        let set = self.set;
        self.slots
            .iter()
            .zip(set.targets.iter())
            .filter_map(|(slot, target)| slot.as_ref().map(|a| (target.field.as_str(), a)))
    }

    /// What the clamp did, `None` when the call had no clamp.
    #[must_use]
    pub fn clamp(&self) -> Option<&ClampOutcome<'a>> {
        self.clamp.as_ref()
    }

    /// True when no target was assigned.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.iter().all(Option::is_none)
    }
}

impl std::fmt::Debug for Outcome<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Outcome")
            .field("assignments", &self.iter().collect::<Vec<_>>())
            .field("clamp", &self.clamp)
            .finish()
    }
}

/// Counts what one batch of evaluations fired and adds it to the set's counters
/// once, at [`flush`](Self::flush) or drop, so threads evaluating in parallel
/// share no counter per record.
#[must_use = "a batch adds its counts to the rule set when it is flushed or dropped"]
pub struct Batch<'s> {
    set: &'s RuleSet,
    hits: Vec<u64>,
    /// One per rule, then one for values the record carried.
    clamped: Vec<u64>,
}

impl<'s> Batch<'s> {
    /// [`RuleSet::evaluate`], counted into this batch.
    pub fn evaluate<'r, R: FieldSource + ?Sized>(&mut self, record: &'r R) -> Outcome<'r>
    where
        's: 'r,
    {
        let set: &'r RuleSet = self.set;
        let outcome = set.run::<R, RandomState>(record, None);
        self.tally(&outcome);
        outcome
    }

    /// [`RuleSet::evaluate_clamped`], counted into this batch.
    pub fn evaluate_clamped<'r, R: FieldSource + ?Sized, S: BuildHasher>(
        &mut self,
        record: &'r R,
        clamp: &Clamp<'r, S>,
    ) -> Outcome<'r>
    where
        's: 'r,
    {
        let set: &'r RuleSet = self.set;
        let outcome = set.run(record, Some(clamp));
        self.tally(&outcome);
        outcome
    }

    fn tally(&mut self, outcome: &Outcome<'_>) {
        visit_counts(outcome, |count| match count {
            Count::Hit(rule) => self.hits[rule] += 1,
            Count::Clamped(rule) => self.clamped[rule.unwrap_or(self.hits.len())] += 1,
        });
    }

    /// Add the counts so far to the set's counters and start again from zero.
    pub fn flush(&mut self) {
        let records = self.hits.len();
        for (rule, n) in self.hits.iter_mut().enumerate() {
            if *n > 0 {
                self.set.usage.add_hits(rule, *n);
                *n = 0;
            }
        }
        for (slot, n) in self.clamped.iter_mut().enumerate() {
            if *n > 0 {
                self.set
                    .usage
                    .add_clamped((slot < records).then_some(slot), *n);
                *n = 0;
            }
        }
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        self.flush();
    }
}

enum Count {
    Hit(usize),
    /// `None` for a value the record carried.
    Clamped(Option<usize>),
}

/// Each count one outcome adds: a hit per row that fired, the clamp's refusal.
fn visit_counts(outcome: &Outcome<'_>, mut count: impl FnMut(Count)) {
    for slot in outcome.slots.iter().flatten() {
        if let Some(rule) = slot.rule {
            count(Count::Hit(rule.index));
        }
    }
    if let Some(ClampOutcome::Replaced { rule, .. }) = &outcome.clamp {
        if let Some(rule) = rule {
            count(Count::Hit(rule.index));
        }
        count(Count::Clamped(rule.map(|r| r.index)));
    }
}

/// One usage snapshot row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RuleUsage<'a> {
    /// The row's id.
    pub rule: &'a str,
    /// The target field it sets.
    pub target: &'a str,
    /// Records it set the target on, since the set compiled.
    pub hits: u64,
    /// Of those, records whose value the clamp replaced.
    pub clamped: u64,
}

impl RuleSet {
    /// The target field `field`, `None` when the set does not assign it.
    #[must_use]
    pub fn target(&self, field: &str) -> Option<TargetId> {
        self.targets
            .iter()
            .position(|t| t.field.as_str() == field)
            .map(TargetId)
    }

    /// The field a target assigns.
    #[must_use]
    pub fn target_field(&self, target: TargetId) -> Option<&str> {
        self.targets.get(target.0).map(|t| t.field.as_str())
    }

    /// Evaluate `record`. Each fired row's counter takes one shared atomic add,
    /// so for many records in parallel prefer a [`batch`](Self::batch).
    pub fn evaluate<'a, R: FieldSource + ?Sized>(&'a self, record: &'a R) -> Outcome<'a> {
        let outcome = self.run::<R, RandomState>(record, None);
        self.count_now(&outcome);
        outcome
    }

    /// Evaluate `record`, then hold the clamp's target to `clamp`.
    pub fn evaluate_clamped<'a, R: FieldSource + ?Sized, S: BuildHasher>(
        &'a self,
        record: &'a R,
        clamp: &Clamp<'a, S>,
    ) -> Outcome<'a> {
        let outcome = self.run(record, Some(clamp));
        self.count_now(&outcome);
        outcome
    }

    /// A batch that counts locally and adds to the set's counters once.
    pub fn batch(&self) -> Batch<'_> {
        Batch {
            set: self,
            hits: vec![0; self.rules.len()],
            clamped: vec![0; self.rules.len() + 1],
        }
    }

    /// Per row, in evaluation order: hits and clamps since the set compiled.
    #[must_use]
    pub fn usage(&self) -> Vec<RuleUsage<'_>> {
        self.rules
            .iter()
            .enumerate()
            .map(|(index, rule)| RuleUsage {
                rule: &rule.id,
                target: self.targets[rule.target].field.as_str(),
                hits: self.usage.hits(index),
                clamped: self.usage.clamped(Some(index)),
            })
            .collect()
    }

    /// Records whose own value the clamp replaced, which no row set.
    #[must_use]
    pub fn record_clamped(&self) -> u64 {
        self.usage.clamped(None)
    }

    fn count_now(&self, outcome: &Outcome<'_>) {
        visit_counts(outcome, |count| match count {
            Count::Hit(rule) => self.usage.add_hits(rule, 1),
            Count::Clamped(rule) => self.usage.add_clamped(rule, 1),
        });
    }

    pub(crate) fn run<'a, R: FieldSource + ?Sized, S: BuildHasher>(
        &'a self,
        record: &'a R,
        clamp: Option<&Clamp<'a, S>>,
    ) -> Outcome<'a> {
        let mut slots: [Option<Assignment<'a>>; MAX_TARGETS] = [const { None }; MAX_TARGETS];
        let mut cache = Cache::default();
        for (t, target) in self.targets.iter().enumerate() {
            let pass = Pass {
                set: self,
                target: t,
                record,
            };
            let mut runs = target.runs.iter().peekable();
            let mut index = target.rules.start;
            while index < target.rules.end {
                // Candidate rows as offsets from `base`, then the next row to try.
                let (candidates, base, next): (&[usize], usize, usize) =
                    if let Some(run) = runs.next_if(|run| run.rules.start == index) {
                        let found = pass.read(run.field, &slots, &mut cache);
                        (run.rows(&found), run.rules.start, run.rules.end)
                    } else if pass.holds(&self.rules[index].condition, &slots, &mut cache) {
                        (&[0], index, index + 1)
                    } else {
                        (&[], index, index + 1)
                    };
                let assigned = candidates.iter().find_map(|&offset| {
                    let row = base + offset;
                    let rule = &self.rules[row];
                    pass.resolve(&rule.action, &slots, &mut cache)
                        .map(|value| Assignment {
                            value,
                            rule: Some(RuleRef {
                                index: row,
                                id: &rule.id,
                            }),
                        })
                });
                if assigned.is_some() {
                    slots[t] = assigned;
                    break;
                }
                index = next;
            }
        }
        let clamp = clamp.and_then(|clamp| self.clamp(record, clamp, &mut slots));
        Outcome {
            set: self,
            slots,
            clamp,
        }
    }

    fn clamp<'a, R: FieldSource + ?Sized, S: BuildHasher>(
        &'a self,
        record: &'a R,
        clamp: &Clamp<'a, S>,
        slots: &mut [Option<Assignment<'a>>; MAX_TARGETS],
    ) -> Option<ClampOutcome<'a>> {
        let target = self.targets.get(clamp.target.0)?;
        let slot = &mut slots[clamp.target.0];
        let current = match slot.as_ref() {
            Some(assigned) => Some((assigned.value.clone(), assigned.rule)),
            None => record
                .lookup(&target.field)
                .present_text()
                .map(|value| (value, None)),
        };
        let default = Some(Assignment {
            value: Cow::Borrowed(clamp.default),
            rule: None,
        });
        Some(match current {
            Some((value, _)) if clamp.allowed.contains(value.as_ref()) => ClampOutcome::Kept,
            Some((was, rule)) => {
                *slot = default;
                ClampOutcome::Replaced { was, rule }
            }
            None => {
                *slot = default;
                ClampOutcome::Defaulted
            }
        })
    }
}

/// Which [`FieldSource`] method a read went through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Via {
    /// [`FieldSource::lookup`].
    Record,
    /// [`FieldSource::unassigned_target`].
    UnassignedTarget,
}

/// Recent record reads, so rows testing the same field read it once.
///
/// Keyed by the method as well as the field, because a target's own rows and
/// other targets' rows read the same field through different methods.
#[derive(Default)]
struct Cache<'a> {
    entries: [Option<(FieldId, Via, Lookup<'a>)>; 4],
    next: usize,
}

impl<'a> Cache<'a> {
    fn get_or(
        &mut self,
        field: FieldId,
        via: Via,
        read: impl FnOnce() -> Lookup<'a>,
    ) -> Lookup<'a> {
        if let Some((_, _, found)) = self
            .entries
            .iter()
            .flatten()
            .find(|(id, by, _)| *id == field && *by == via)
        {
            return found.clone();
        }
        let found = read();
        self.entries[self.next] = Some((field, via, found.clone()));
        self.next = (self.next + 1) % self.entries.len();
        found
    }
}

/// One target's pass over its rows.
struct Pass<'a, R: ?Sized> {
    set: &'a RuleSet,
    target: usize,
    record: &'a R,
}

impl<'a, R: FieldSource + ?Sized> Pass<'a, R> {
    /// The value at `field`: another target's new value, else
    /// [`FieldSource::unassigned_target`] for another target no row has set,
    /// else the record's.
    fn read(
        &self,
        field: FieldId,
        slots: &[Option<Assignment<'a>>],
        cache: &mut Cache<'a>,
    ) -> Lookup<'a> {
        let slot = &self.set.fields[field];
        let record: &'a R = self.record;
        if let Some(other) = slot.target.filter(|&i| i != self.target) {
            if let Some(assigned) = &slots[other] {
                return Lookup::Text(assigned.value.clone());
            }
            return cache.get_or(field, Via::UnassignedTarget, || {
                record.unassigned_target(&slot.path)
            });
        }
        cache.get_or(field, Via::Record, || record.lookup(&slot.path))
    }

    fn holds(
        &self,
        condition: &'a Condition,
        slots: &[Option<Assignment<'a>>],
        cache: &mut Cache<'a>,
    ) -> bool {
        match condition {
            Condition::Always => true,
            Condition::Native(matcher) => self.matches(matcher, slots, cache),
            Condition::Lowered(program) => self.lowered_holds(program, slots),
            Condition::Cel(program) => self.cel_holds(program, slots),
        }
    }

    fn matches(
        &self,
        matcher: &'a Matcher,
        slots: &[Option<Assignment<'a>>],
        cache: &mut Cache<'a>,
    ) -> bool {
        match matcher {
            Matcher::Leaf {
                field,
                test,
                negate,
            } => test_holds(test, &self.read(*field, slots, cache)) != *negate,
            Matcher::All { parts, negate } => {
                parts.iter().all(|part| self.matches(part, slots, cache)) != *negate
            }
        }
    }

    /// Each other target whose field is one root key, with the value a
    /// condition reads for it: its new value, else what
    /// [`FieldSource::unassigned_target`] gives.
    fn other_targets<'s>(
        &self,
        slots: &'s [Option<Assignment<'a>>],
    ) -> [Option<(&'a str, Lookup<'s>)>; MAX_TARGETS]
    where
        'a: 's,
    {
        let mut found = [const { None }; MAX_TARGETS];
        for (i, target) in self.set.targets.iter().enumerate() {
            if i == self.target || target.field.segments().len() != 1 {
                continue;
            }
            let value = slots[i].as_ref().map_or_else(
                || self.record.unassigned_target(&target.field),
                |assigned| Lookup::Text(Cow::Borrowed(&assigned.value)),
            );
            found[i] = Some((target.field.as_str(), value));
        }
        found
    }

    fn lowered_holds(
        &self,
        program: &grippo::expr::Program,
        slots: &[Option<Assignment<'a>>],
    ) -> bool {
        let Some(json) = self.record.json() else {
            return false;
        };
        let targets = self.other_targets(slots);
        program.matches_record(Overlay {
            json: Json::new(&json),
            targets: &targets,
        })
    }

    fn cel_holds(&self, program: &cel::Program, slots: &[Option<Assignment<'a>>]) -> bool {
        let Some(env) = &self.set.cel_env else {
            return false;
        };
        let resolver = Resolver {
            pass: self,
            slots,
            json: self.record.json(),
        };
        let mut context = cel::Context::with_env(Arc::clone(env));
        context.set_variable_resolver(&resolver);
        matches!(program.execute(&context), Ok(cel::Value::Bool(true)))
    }

    fn resolve(
        &self,
        action: &'a Action,
        slots: &[Option<Assignment<'a>>],
        cache: &mut Cache<'a>,
    ) -> Option<Cow<'a, str>> {
        match action {
            Action::Value(value) => Some(Cow::Borrowed(value)),
            Action::From(field) => self.read(*field, slots, cache).present_text(),
            Action::Lookup { table, from } => {
                let key = self.read(*from, slots, cache).present_text()?;
                self.set.tables[*table]
                    .get(key.as_ref())
                    .map(|value| Cow::Borrowed(value.as_str()))
            }
        }
    }
}

/// Feeds a CEL condition the record's fields and other targets' values, read
/// as [`Pass::read`] reads them.
struct Resolver<'p, 'a, R: ?Sized> {
    pass: &'p Pass<'a, R>,
    slots: &'p [Option<Assignment<'a>>],
    json: Option<Cow<'a, [u8]>>,
}

impl<R: FieldSource + ?Sized> Resolver<'_, '_, R> {
    /// The record's top-level field `name` as a CEL value.
    fn root(&self, name: &str) -> Option<cel::Value> {
        let lazy = sonic_rs::get_from_slice(self.json.as_deref()?, [name]).ok()?;
        let value: serde_json::Value = sonic_rs::from_str(lazy.as_raw_str()).ok()?;
        Some(crate::expression::evaluator::json_to_cel(&value))
    }
}

impl<R: FieldSource + ?Sized> cel::context::VariableResolver for Resolver<'_, '_, R> {
    fn resolve<'b>(&'b self, name: &str) -> Option<CowVal<'b, 'b>> {
        let value: Box<dyn Val> = self.value(name)?.try_into().ok()?;
        Some(CowVal::Owned(value))
    }
}

impl<R: FieldSource + ?Sized> Resolver<'_, '_, R> {
    /// The value a CEL condition reads for `name`: another target's, else the
    /// record's top-level field.
    fn value(&self, name: &str) -> Option<cel::Value> {
        let other = self
            .pass
            .set
            .targets
            .iter()
            .position(|t| t.field.as_str() == name)
            .filter(|&i| i != self.pass.target);
        let Some(other) = other else {
            return self.root(name);
        };
        if let Some(assigned) = &self.slots[other] {
            return Some(cel::Value::String(Arc::new(assigned.value.to_string())));
        }
        let field = &self.pass.set.targets[other].field;
        match self.pass.record.unassigned_target(field) {
            Lookup::Text(text) => Some(cel::Value::String(Arc::new(text.into_owned()))),
            Lookup::Number(text) => Some(match NumberReading::Cel.read(&text) {
                Some(Number::Int(n)) => cel::Value::Int(n),
                Some(Number::UInt(n)) => cel::Value::UInt(n),
                Some(Number::Float(n)) => cel::Value::Float(n),
                _ => cel::Value::String(Arc::new(text.into_owned())),
            }),
            Lookup::Null => Some(cel::Value::Null),
            Lookup::Composite => self.root(name),
            Lookup::Missing => None,
        }
    }
}

/// The record's JSON as a lowered `when` reads it, with each other target's
/// field holding the value [`Pass::other_targets`] gives it.
#[derive(Clone, Copy)]
struct Overlay<'r> {
    json: Json<'r>,
    targets: &'r [Option<(&'r str, Lookup<'r>)>],
}

/// Where a value an [`Overlay`] found sits.
#[derive(Clone, Copy)]
enum At<'r> {
    Json(&'r str),
    Target(&'r Lookup<'r>),
}

impl<'r> Overlay<'r> {
    fn target(self, root: &str) -> Option<&'r Lookup<'r>> {
        self.targets
            .iter()
            .flatten()
            .find(|(field, _)| *field == root)
            .map(|(_, value)| value)
    }
}

impl<'r> Record<'r> for Overlay<'r> {
    type At = At<'r>;

    fn find<K: AsRef<str>>(self, path: &[K]) -> Result<At<'r>, Miss> {
        let target = path.first().and_then(|root| self.target(root.as_ref()));
        match target {
            None | Some(Lookup::Composite) => self.json.find(path).map(At::Json),
            Some(Lookup::Missing) => Err(Miss::MissingRoot),
            Some(value) if path.len() == 1 => Ok(At::Target(value)),
            Some(_) => Err(Miss::WrongParentType),
        }
    }

    fn find_below<K: AsRef<str>>(self, at: At<'r>, path: &[K]) -> Result<At<'r>, Miss> {
        match at {
            At::Json(raw) => self.json.find_below(raw, path).map(At::Json),
            At::Target(_) if path.is_empty() => Ok(at),
            At::Target(_) => Err(Miss::WrongParentType),
        }
    }

    fn kind(self, at: At<'r>) -> Result<Kind, Miss> {
        match at {
            At::Json(raw) => self.json.kind(raw),
            At::Target(Lookup::Number(_)) => Ok(Kind::Number),
            At::Target(Lookup::Text(_)) => Ok(Kind::Str),
            At::Target(_) => Ok(Kind::Null),
        }
    }

    /// A target's number reads as the record's JSON reads the same text.
    fn value(self, at: At<'r>) -> Result<Value<'r>, Miss> {
        match at {
            At::Json(raw) => self.json.value(raw),
            At::Target(Lookup::Number(text)) => self.json.value(text.as_ref()),
            At::Target(Lookup::Text(text)) => Ok(Value::Str(Cow::Borrowed(text))),
            At::Target(_) => Ok(Value::Null),
        }
    }

    fn value_exact(self, at: At<'r>) -> Result<Value<'r>, Miss> {
        match at {
            At::Json(raw) => self.json.value_exact(raw),
            At::Target(Lookup::Number(text)) => self.json.value_exact(text.as_ref()),
            At::Target(_) => self.value(at),
        }
    }

    fn text(self, at: At<'r>) -> Result<Cow<'r, str>, Miss> {
        match at {
            At::Json(raw) => self.json.text(raw),
            At::Target(value) => Ok(Cow::Borrowed(value.text().unwrap_or("null"))),
        }
    }
}

fn test_holds(check: &Test, found: &Lookup<'_>) -> bool {
    match (check, found) {
        (Test::Exists, Lookup::Composite) => return true,
        (Test::Equals { number, .. }, Lookup::Number(text)) => return **text == **number,
        _ => {}
    }
    let Some(text) = found.text() else {
        return false;
    };
    match check {
        Test::Exists => !text.is_empty(),
        Test::Equals { text: value, .. } => text == value.as_ref(),
        Test::StartsWith(value) => text.starts_with(value.as_ref()),
        Test::EndsWith(value) => text.ends_with(value.as_ref()),
        Test::Contains(finder) => finder.find(text.as_bytes()).is_some(),
        Test::PrefixAndSuffix { prefix, suffix } => {
            text.starts_with(prefix.as_ref()) && text.ends_with(suffix.as_ref())
        }
        Test::Length { min, max } => {
            let len = if text.is_ascii() {
                text.len()
            } else {
                text.chars().count()
            };
            (*min..=*max).contains(&len)
        }
        Test::Regex(matcher) => matcher.is_match(text.as_bytes()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A target's number types as the same text does in the record's JSON,
    /// which is how a lowered `when` reads it in scalo-py too.
    #[test]
    fn a_target_number_types_as_the_record_json_does() {
        // (number text, how both read it)
        let cases: [(&str, Result<Value<'_>, Miss>); 7] = [
            ("-7", Ok(Value::Int(-7))),
            ("18446744073709551615", Ok(Value::Uint(u64::MAX))),
            (
                "18446744073709551616",
                Ok(Value::Float(18_446_744_073_709_551_616.0)),
            ),
            ("1.5", Ok(Value::Float(1.5))),
            ("-0.0", Ok(Value::Float(-0.0))),
            ("-0", Ok(Value::Float(-0.0))),
            ("1e400", Err(Miss::Malformed)),
        ];
        for (text, want) in cases {
            let record = format!("{{\"t\":{text}}}");
            let json = Json::new(record.as_bytes());
            let from_record = json.find(&["t"]).and_then(|at| json.value(at));
            let targets = [Some(("t", Lookup::Number(Cow::Borrowed(text))))];
            let overlay = Overlay {
                json: Json::new(b"{}"),
                targets: &targets,
            };
            let from_target = overlay.find(&["t"]).and_then(|at| overlay.value(at));
            assert_eq!(from_target, from_record, "{text}");
            assert_eq!(from_target, want, "{text}");
        }
    }
}
