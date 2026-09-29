//! Partitions: how a DAG's runs, and the assets they write, are split into
//! pieces that are built and tracked independently.
//!
//! A [`PartitionsDef`] is what users write:
//!
//! ```yaml
//! partitions: { daily: { start: 2026-01-01 } }                      # keys "2026-09-23"
//! partitions: { hourly: { start: 2026-01-01T00 } }                  # keys "2026-09-23T14"
//! partitions: { cron: { schedule: "0 */6 * * *", start: 2026-01-01 } }  # keys "2026-09-23T06:00:00"
//! partitions: { static: [eu, us, apac] }
//! ```
//!
//! Time partitions are consecutive windows `[start, end)` in UTC, the first
//! one starting at `start`; a key names its window's start. Static
//! partitions are a fixed list of keys without windows.
//!
//! [`Partitions`] is the validated form, which does the key and window
//! arithmetic.

use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeDelta, Utc};
use croner::Cron;
use serde::{Deserialize, Serialize};

/// A partitions definition as written in YAML.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawDef", into = "RawDef")]
pub enum PartitionsDef {
    /// One partition per UTC day from `start` (a date).
    Daily { start: String },
    /// One partition per hour from `start` (on the hour).
    Hourly { start: String },
    /// Windows between consecutive times of a cron `schedule`, from its
    /// first time at or after `start`.
    Cron { schedule: String, start: String },
    /// A fixed list of keys.
    Static(Vec<String>),
}

impl schemars::JsonSchema for PartitionsDef {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "Partitions".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let string = serde_json::json!({ "type": "string" });
        // Titles name the variants in generated SDK types.
        let kind = |key: &str, title: &str, description: &str, value: serde_json::Value| {
            serde_json::json!({
                "type": "object",
                "title": title,
                "description": description,
                "properties": { key: value },
                "required": [key],
                "additionalProperties": false,
            })
        };
        let object = |title: &str, props: serde_json::Value, required: &[&str]| {
            serde_json::json!({
                "type": "object",
                "title": title,
                "properties": props,
                "required": required,
                "additionalProperties": false,
            })
        };
        let start = || {
            serde_json::json!({
                "type": "string",
                "description": "The first partition's start, e.g. `2026-01-01` (UTC).",
            })
        };
        schemars::json_schema!({
            "description": "How a DAG's runs (and the assets its tasks write) are split into partitions.",
            "oneOf": [
                kind("daily", "DailyPartitions", "One partition per UTC day from `start` (a date).",
                    object("Daily", serde_json::json!({ "start": start() }), &["start"])),
                kind("hourly", "HourlyPartitions", "One partition per hour from `start` (on the hour).",
                    object("Hourly", serde_json::json!({ "start": start() }), &["start"])),
                kind("cron", "CronPartitions", "Windows between consecutive times of a cron `schedule`, from its first time at or after `start`.",
                    object("Cron", serde_json::json!({ "schedule": string, "start": start() }), &["schedule", "start"])),
                kind("static", "StaticPartitions", "A fixed list of keys.",
                    serde_json::json!({ "type": "array", "items": { "type": "string" } })),
            ]
        })
    }
}

/// The serialised form: a map with exactly one key, the kind (YAML
/// libraries disagree on how to spell enums, but not on maps).
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    daily: Option<StartOnly>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    hourly: Option<StartOnly>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cron: Option<CronDef>,
    #[serde(default, rename = "static", skip_serializing_if = "Option::is_none")]
    fixed: Option<Vec<String>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StartOnly {
    start: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CronDef {
    schedule: String,
    start: String,
}

impl TryFrom<RawDef> for PartitionsDef {
    type Error = String;

    fn try_from(raw: RawDef) -> Result<Self, String> {
        let mut defs = Vec::new();
        defs.extend(raw.daily.map(|d| Self::Daily { start: d.start }));
        defs.extend(raw.hourly.map(|d| Self::Hourly { start: d.start }));
        defs.extend(raw.cron.map(|d| Self::Cron {
            schedule: d.schedule,
            start: d.start,
        }));
        defs.extend(raw.fixed.map(Self::Static));
        match <[_; 1]>::try_from(defs) {
            Ok([def]) => Ok(def),
            Err(_) => {
                Err("partitions need exactly one of `daily`, `hourly`, `cron` or `static`".into())
            }
        }
    }
}

impl From<PartitionsDef> for RawDef {
    fn from(def: PartitionsDef) -> Self {
        let mut raw = RawDef {
            daily: None,
            hourly: None,
            cron: None,
            fixed: None,
        };
        match def {
            PartitionsDef::Daily { start } => raw.daily = Some(StartOnly { start }),
            PartitionsDef::Hourly { start } => raw.hourly = Some(StartOnly { start }),
            PartitionsDef::Cron { schedule, start } => raw.cron = Some(CronDef { schedule, start }),
            PartitionsDef::Static(keys) => raw.fixed = Some(keys),
        }
        raw
    }
}

impl std::fmt::Display for PartitionsDef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Daily { start } => write!(f, "daily from {start}"),
            Self::Hourly { start } => write!(f, "hourly from {start}"),
            Self::Cron { schedule, start } => write!(f, "cron `{schedule}` from {start}"),
            Self::Static(keys) => write!(f, "{}", keys.join(", ")),
        }
    }
}

/// A window of time `[start, end)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Window {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

/// One partition: its key, and its window for time partitions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Partition {
    pub key: String,
    pub window: Option<Window>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PartitionError {
    #[error("invalid partitions: {0}")]
    InvalidDef(String),
    #[error("`{key}` is not a partition: {reason}")]
    UnknownKey { key: String, reason: String },
    #[error("time partitions need a range: give both the first and the last partition")]
    RangeNeeded,
    #[error("more than {max} partitions: ask for fewer at a time")]
    TooMany { max: usize },
}

/// The most partitions [`Partitions::range`] lists.
pub const MAX_RANGE: usize = 100_000;

/// A validated [`PartitionsDef`].
#[derive(Debug, Clone)]
pub struct Partitions {
    kind: Kind,
}

#[derive(Debug, Clone)]
enum Kind {
    /// Windows of a fixed length from `start`, keyed with `format`.
    Fixed {
        start: DateTime<Utc>,
        step: TimeDelta,
        format: &'static str,
    },
    Cron {
        cron: Box<Cron>,
        /// The first window's start: the first cron time at or after the
        /// configured start.
        first: DateTime<Utc>,
    },
    Static(Vec<String>),
}

const DAY_KEY: &str = "%Y-%m-%d";
const HOUR_KEY: &str = "%Y-%m-%dT%H";
const CRON_KEY: &str = "%Y-%m-%dT%H:%M:%S";

/// Parses a start time: a date, or a date and time to the hour, minute or
/// second, optionally ending in `Z`; always UTC.
fn parse_start(s: &str) -> Option<DateTime<Utc>> {
    let s = s.strip_suffix('Z').unwrap_or(s);
    if let Ok(d) = NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        return Some(d.and_time(chrono::NaiveTime::MIN).and_utc());
    }
    let full = match s.len() {
        13 => format!("{s}:00:00"),
        16 => format!("{s}:00"),
        _ => s.to_owned(),
    };
    NaiveDateTime::parse_from_str(&full, "%Y-%m-%dT%H:%M:%S")
        .ok()
        .map(|t| t.and_utc())
}

/// Parses a time partition key written with `format`, accepting only its
/// canonical spelling.
fn parse_key(key: &str, format: &str) -> Option<DateTime<Utc>> {
    let t = match format {
        DAY_KEY => NaiveDate::parse_from_str(key, DAY_KEY)
            .ok()?
            .and_time(chrono::NaiveTime::MIN),
        HOUR_KEY => NaiveDateTime::parse_from_str(&format!("{key}:00"), "%Y-%m-%dT%H:%M").ok()?,
        _ => NaiveDateTime::parse_from_str(key, format).ok()?,
    }
    .and_utc();
    (t.format(format).to_string() == key).then_some(t)
}

fn is_valid_static_key(key: &str) -> bool {
    !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

impl Partitions {
    pub fn new(def: &PartitionsDef) -> Result<Self, PartitionError> {
        let invalid = |msg: String| PartitionError::InvalidDef(msg);
        let start = |s: &str| {
            parse_start(s).ok_or_else(|| {
                invalid(format!(
                    "start `{s}` is not a date or date and time (e.g. 2026-01-01 or 2026-01-01T06)"
                ))
            })
        };
        let kind = match def {
            PartitionsDef::Daily { start: s } => {
                let start = start(s)?;
                if start.time() != chrono::NaiveTime::MIN {
                    return Err(invalid(format!(
                        "daily partitions start at midnight, not `{s}`"
                    )));
                }
                Kind::Fixed {
                    start,
                    step: TimeDelta::days(1),
                    format: DAY_KEY,
                }
            }
            PartitionsDef::Hourly { start: s } => {
                let start = start(s)?;
                if start.timestamp() % 3600 != 0 {
                    return Err(invalid(format!(
                        "hourly partitions start on the hour, not `{s}`"
                    )));
                }
                Kind::Fixed {
                    start,
                    step: TimeDelta::hours(1),
                    format: HOUR_KEY,
                }
            }
            PartitionsDef::Cron { schedule, start: s } => {
                let cron: Cron = schedule
                    .parse()
                    .map_err(|e| invalid(format!("invalid cron schedule `{schedule}`: {e}")))?;
                let begin = start(s)?;
                let first = cron.find_next_occurrence(&begin, true).map_err(|_| {
                    invalid(format!("cron schedule `{schedule}` never fires after {s}"))
                })?;
                // A window needs an end too.
                cron.find_next_occurrence(&first, false).map_err(|_| {
                    invalid(format!(
                        "cron schedule `{schedule}` fires only once after {s}"
                    ))
                })?;
                Kind::Cron {
                    cron: Box::new(cron),
                    first,
                }
            }
            PartitionsDef::Static(keys) => {
                if keys.is_empty() {
                    return Err(invalid("static partitions need at least one key".into()));
                }
                let mut seen = std::collections::HashSet::new();
                for key in keys {
                    if !is_valid_static_key(key) {
                        return Err(invalid(format!(
                            "invalid partition key `{key}`: use only ASCII letters, digits, `_`, `-` and `.`"
                        )));
                    }
                    if !seen.insert(key) {
                        return Err(invalid(format!("partition key `{key}` is listed twice")));
                    }
                }
                Kind::Static(keys.clone())
            }
        };
        Ok(Self { kind })
    }

    /// The time partition whose window contains `t`.
    pub fn containing(&self, t: DateTime<Utc>) -> Option<Partition> {
        if !self.is_time_based() {
            return None;
        }
        self.window_from(self.boundary_at_or_before(t)?)
    }

    /// The time partitions whose windows exactly fill `window`, in order;
    /// `None` if they don't line up with its ends (or would start before
    /// the first partition).
    pub fn within(&self, window: &Window) -> Option<Vec<Partition>> {
        // Bounds the work for absurd combinations (seconds within years).
        const MAX: usize = 100_000;
        let first = self.containing(window.start)?;
        if first.window?.start != window.start {
            return None;
        }
        let mut out = vec![first];
        loop {
            let last = out.last().expect("not empty");
            let end = last.window?.end;
            if end == window.end {
                return Some(out);
            }
            if end > window.end || out.len() >= MAX {
                return None;
            }
            let next = self.next(last)?;
            out.push(next);
        }
    }

    /// Every partition, for static partitions (time partitions are
    /// unbounded).
    pub fn all(&self) -> Option<Vec<Partition>> {
        match &self.kind {
            Kind::Static(keys) => Some(
                keys.iter()
                    .map(|key| Partition {
                        key: key.clone(),
                        window: None,
                    })
                    .collect(),
            ),
            _ => None,
        }
    }

    /// Whether partitions are windows of time (all kinds but `static`).
    pub fn is_time_based(&self) -> bool {
        !matches!(self.kind, Kind::Static(_))
    }

    /// The partition named `key`, or why there is none.
    pub fn partition(&self, key: &str) -> Result<Partition, PartitionError> {
        let unknown = |reason: &str| PartitionError::UnknownKey {
            key: key.to_owned(),
            reason: reason.to_owned(),
        };
        match &self.kind {
            Kind::Static(keys) => {
                if keys.iter().any(|k| k == key) {
                    Ok(Partition {
                        key: key.to_owned(),
                        window: None,
                    })
                } else {
                    Err(unknown(&format!("not one of {}", keys.join(", "))))
                }
            }
            Kind::Fixed { .. } | Kind::Cron { .. } => {
                let format = match &self.kind {
                    Kind::Fixed { format, .. } => *format,
                    _ => CRON_KEY,
                };
                let t = parse_key(key, format).ok_or_else(|| {
                    unknown(&format!("expected a time like `{}`", self.example()))
                })?;
                if t < self.first() {
                    return Err(unknown("before the first partition"));
                }
                if self.boundary_at_or_before(t) != Some(t) {
                    return Err(unknown("not the start of a partition window"));
                }
                self.window_from(t)
                    .ok_or_else(|| unknown("the schedule has no later time"))
            }
        }
    }

    /// The time partition whose window closes first after `t`: the one
    /// ending at the earliest boundary strictly after `t` (the first window
    /// if `t` is before it). `None` for static partitions.
    pub fn next_to_close_after(&self, t: DateTime<Utc>) -> Option<Partition> {
        if !self.is_time_based() {
            return None;
        }
        let start = self.boundary_at_or_before(t).unwrap_or(self.first());
        self.window_from(start)
    }

    /// The time partition that closed last at or before `t`, if any has.
    pub fn last_closed_at(&self, t: DateTime<Utc>) -> Option<Partition> {
        let end = self.boundary_at_or_before(t)?;
        self.window_from(self.boundary_before(end)?)
    }

    /// The partition before `p` (the previous window, or the previous
    /// static key), if there is one.
    pub fn previous(&self, p: &Partition) -> Option<Partition> {
        match (&self.kind, &p.window) {
            (Kind::Static(keys), _) => {
                let i = keys.iter().position(|k| *k == p.key)?;
                let key = keys.get(i.checked_sub(1)?)?;
                self.partition(key).ok()
            }
            (_, Some(w)) => self.window_from(self.boundary_before(w.start)?),
            (_, None) => None,
        }
    }

    /// The partition after `p` (whether or not its window has closed), if
    /// there is one.
    pub fn next(&self, p: &Partition) -> Option<Partition> {
        match (&self.kind, &p.window) {
            (Kind::Static(keys), _) => {
                let i = keys.iter().position(|k| *k == p.key)?;
                self.partition(keys.get(i + 1)?).ok()
            }
            (_, Some(w)) => self.window_from(w.end),
            (_, None) => None,
        }
    }

    /// Partitions from `from` to `to`, both included, in order: at most
    /// [`MAX_RANGE`]. Fails if either isn't a partition or `to` comes
    /// before `from`.
    pub fn range(&self, from: &str, to: &str) -> Result<Vec<Partition>, PartitionError> {
        self.range_at_most(from, to, MAX_RANGE)
    }

    /// [`Self::range`], failing with [`PartitionError::TooMany`] (before
    /// listing them) if there are more than `max`.
    pub fn range_at_most(
        &self,
        from: &str,
        to: &str,
        max: usize,
    ) -> Result<Vec<Partition>, PartitionError> {
        let first = self.partition(from)?;
        let last = self.partition(to)?;
        let backwards = match (&self.kind, first.window, last.window) {
            (Kind::Static(keys), _, _) => {
                let pos = |k: &str| keys.iter().position(|x| x == k);
                pos(to) < pos(from)
            }
            (_, Some(a), Some(b)) => b.start < a.start,
            _ => false,
        };
        if backwards {
            return Err(PartitionError::UnknownKey {
                key: to.to_owned(),
                reason: format!("comes before `{from}`"),
            });
        }
        let unreachable = || PartitionError::UnknownKey {
            key: to.to_owned(),
            reason: format!("doesn't follow `{from}`"),
        };
        let mut out = vec![first];
        while let Some(at) = out.last().filter(|p| p.key != last.key) {
            if out.len() >= max {
                return Err(PartitionError::TooMany { max });
            }
            let next = self.next(at).ok_or_else(unreachable)?;
            if let (Some(n), Some(l)) = (&next.window, &last.window)
                && n.start > l.start
            {
                return Err(unreachable());
            }
            out.push(next);
        }
        Ok(out)
    }

    fn example(&self) -> String {
        match &self.kind {
            Kind::Fixed { start, format, .. } => start.format(format).to_string(),
            Kind::Cron { first, .. } => first.format(CRON_KEY).to_string(),
            Kind::Static(keys) => keys[0].clone(),
        }
    }

    /// The first window's start (time partitions only).
    fn first(&self) -> DateTime<Utc> {
        match &self.kind {
            Kind::Fixed { start, .. } => *start,
            Kind::Cron { first, .. } => *first,
            Kind::Static(_) => DateTime::<Utc>::MIN_UTC,
        }
    }

    /// The window starting at boundary `start`.
    fn window_from(&self, start: DateTime<Utc>) -> Option<Partition> {
        let (end, format) = match &self.kind {
            Kind::Fixed { step, format, .. } => (start.checked_add_signed(*step)?, *format),
            Kind::Cron { cron, .. } => (cron.find_next_occurrence(&start, false).ok()?, CRON_KEY),
            Kind::Static(_) => return None,
        };
        Some(Partition {
            key: start.format(format).to_string(),
            window: Some(Window { start, end }),
        })
    }

    /// The greatest window boundary at or before `t`.
    fn boundary_at_or_before(&self, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if t < self.first() {
            return None;
        }
        match &self.kind {
            Kind::Fixed { start, step, .. } => {
                let n = (t - *start).num_seconds() / step.num_seconds();
                Some(*start + *step * i32::try_from(n).ok()?)
            }
            Kind::Cron { cron, .. } => cron.find_previous_occurrence(&t, true).ok(),
            Kind::Static(_) => None,
        }
    }

    /// The greatest window boundary strictly before `t`.
    fn boundary_before(&self, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if t <= self.first() {
            return None;
        }
        match &self.kind {
            Kind::Fixed { .. } => self.boundary_at_or_before(t - TimeDelta::nanoseconds(1)),
            Kind::Cron { cron, first } => cron
                .find_previous_occurrence(&t, false)
                .ok()
                .filter(|b| b >= first),
            Kind::Static(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        s.parse().unwrap()
    }

    fn daily(start: &str) -> Partitions {
        Partitions::new(&PartitionsDef::Daily {
            start: start.into(),
        })
        .unwrap()
    }

    fn hourly(start: &str) -> Partitions {
        Partitions::new(&PartitionsDef::Hourly {
            start: start.into(),
        })
        .unwrap()
    }

    fn cron(schedule: &str, start: &str) -> Partitions {
        Partitions::new(&PartitionsDef::Cron {
            schedule: schedule.into(),
            start: start.into(),
        })
        .unwrap()
    }

    fn statics(keys: &[&str]) -> Partitions {
        Partitions::new(&PartitionsDef::Static(
            keys.iter().map(|k| (*k).to_owned()).collect(),
        ))
        .unwrap()
    }

    fn window(key: &str, start: &str, end: &str) -> Partition {
        Partition {
            key: key.into(),
            window: Some(Window {
                start: utc(start),
                end: utc(end),
            }),
        }
    }

    fn keys(ps: &[Partition]) -> Vec<&str> {
        ps.iter().map(|p| p.key.as_str()).collect()
    }

    #[test]
    fn parses_from_yaml() {
        let parse = |y: &str| serde_yaml_ng::from_str::<PartitionsDef>(y).unwrap();
        assert_eq!(
            parse("{ daily: { start: 2026-01-01 } }"),
            PartitionsDef::Daily {
                start: "2026-01-01".into()
            }
        );
        assert_eq!(
            parse("{ hourly: { start: 2026-01-01T00 } }"),
            PartitionsDef::Hourly {
                start: "2026-01-01T00".into()
            }
        );
        assert_eq!(
            parse("{ cron: { schedule: '0 */6 * * *', start: 2026-01-01 } }"),
            PartitionsDef::Cron {
                schedule: "0 */6 * * *".into(),
                start: "2026-01-01".into()
            }
        );
        assert_eq!(
            parse("{ static: [eu, us] }"),
            PartitionsDef::Static(vec!["eu".into(), "us".into()])
        );
        assert!(serde_yaml_ng::from_str::<PartitionsDef>("{ weekly: { start: x } }").is_err());
        assert!(serde_yaml_ng::from_str::<PartitionsDef>("{}").is_err());
        assert!(
            serde_yaml_ng::from_str::<PartitionsDef>("{ static: [a], daily: { start: x } }")
                .is_err()
        );
        // JSON (stored snapshots) uses the same shape.
        let def = parse("{ cron: { schedule: '0 * * * *', start: 2026-01-01 } }");
        let json = serde_json::to_string(&def).unwrap();
        assert_eq!(
            json,
            r#"{"cron":{"schedule":"0 * * * *","start":"2026-01-01"}}"#
        );
        assert_eq!(serde_json::from_str::<PartitionsDef>(&json).unwrap(), def);
    }

    #[test]
    fn daily_keys_are_dates_and_windows_are_days() {
        let p = daily("2026-01-01");
        assert!(p.is_time_based());
        assert_eq!(
            p.partition("2026-09-23").unwrap(),
            window("2026-09-23", "2026-09-23T00:00:00Z", "2026-09-24T00:00:00Z")
        );
        assert_eq!(
            p.partition("2026-01-01").unwrap().window.unwrap().start,
            utc("2026-01-01T00:00:00Z")
        );
        for bad in ["2025-12-31", "2026-9-23", "2026-09-23T00", "yesterday", ""] {
            assert!(
                matches!(p.partition(bad), Err(PartitionError::UnknownKey { .. })),
                "{bad:?} was accepted"
            );
        }
    }

    #[test]
    fn hourly_keys_name_the_hour() {
        let p = hourly("2026-01-01T00");
        assert_eq!(
            p.partition("2026-09-23T14").unwrap(),
            window(
                "2026-09-23T14",
                "2026-09-23T14:00:00Z",
                "2026-09-23T15:00:00Z"
            )
        );
        assert!(p.partition("2026-09-23").is_err());
        assert!(p.partition("2026-09-23T24").is_err());
        assert!(p.partition("2025-12-31T23").is_err());
    }

    #[test]
    fn cron_windows_run_between_consecutive_times() {
        let p = cron("0 */6 * * *", "2026-01-01");
        assert_eq!(
            p.partition("2026-09-23T06:00:00").unwrap(),
            window(
                "2026-09-23T06:00:00",
                "2026-09-23T06:00:00Z",
                "2026-09-23T12:00:00Z"
            )
        );
        // Not a cron time.
        assert!(p.partition("2026-09-23T07:00:00").is_err());
        // Before the first window.
        assert!(p.partition("2025-12-31T18:00:00").is_err());
        // The first window starts at the first cron time at or after `start`.
        let p = cron("0 12 * * *", "2026-01-01T13");
        assert!(p.partition("2026-01-01T12:00:00").is_err());
        assert_eq!(
            p.partition("2026-01-02T12:00:00")
                .unwrap()
                .window
                .unwrap()
                .end,
            utc("2026-01-03T12:00:00Z")
        );
        // Seconds-level schedules work too (handy for tests and demos).
        let p = cron("*/2 * * * * *", "2026-01-01");
        assert_eq!(
            p.partition("2026-01-01T00:00:04")
                .unwrap()
                .window
                .unwrap()
                .end,
            utc("2026-01-01T00:00:06Z")
        );
    }

    #[test]
    fn static_partitions_have_no_windows() {
        let p = statics(&["eu", "us", "apac"]);
        assert!(!p.is_time_based());
        assert_eq!(
            p.partition("us").unwrap(),
            Partition {
                key: "us".into(),
                window: None
            }
        );
        assert!(p.partition("mars").is_err());
        assert_eq!(p.next_to_close_after(utc("2026-01-01T00:00:00Z")), None);
        assert_eq!(p.last_closed_at(utc("2026-01-01T00:00:00Z")), None);
        let us = p.partition("us").unwrap();
        assert_eq!(p.previous(&us).unwrap().key, "eu");
        assert_eq!(p.next(&us).unwrap().key, "apac");
        assert_eq!(p.previous(&p.partition("eu").unwrap()), None);
        assert_eq!(p.next(&p.partition("apac").unwrap()), None);
        assert_eq!(keys(&p.range("eu", "us").unwrap()), ["eu", "us"]);
        assert!(p.range("us", "eu").is_err());
    }

    #[test]
    fn rejects_invalid_definitions() {
        let bad = [
            PartitionsDef::Daily {
                start: "2026-13-01".into(),
            },
            // Daily windows start at midnight, hourly ones on the hour.
            PartitionsDef::Daily {
                start: "2026-01-01T05".into(),
            },
            PartitionsDef::Hourly {
                start: "2026-01-01T05:30".into(),
            },
            PartitionsDef::Cron {
                schedule: "every day".into(),
                start: "2026-01-01".into(),
            },
            PartitionsDef::Cron {
                schedule: "0 0 30 2 *".into(), // never fires
                start: "2026-01-01".into(),
            },
            PartitionsDef::Static(vec![]),
            PartitionsDef::Static(vec!["eu".into(), "eu".into()]),
            PartitionsDef::Static(vec!["e u".into()]),
            PartitionsDef::Static(vec!["".into()]),
        ];
        for def in bad {
            assert!(
                matches!(Partitions::new(&def), Err(PartitionError::InvalidDef(_))),
                "{def:?} was accepted"
            );
        }
    }

    #[test]
    fn accepts_the_usual_start_spellings() {
        for start in [
            "2026-01-01",
            "2026-01-01T00",
            "2026-01-01T00:00",
            "2026-01-01T00:00:00",
            "2026-01-01T00:00:00Z",
        ] {
            assert_eq!(
                daily(start).partition("2026-01-01").unwrap().key,
                "2026-01-01"
            );
        }
    }

    #[test]
    fn finds_the_window_closing_next() {
        let p = daily("2026-01-01");
        assert_eq!(
            p.next_to_close_after(utc("2026-09-23T10:00:00Z")).unwrap(),
            window("2026-09-23", "2026-09-23T00:00:00Z", "2026-09-24T00:00:00Z")
        );
        // Strictly after: at a boundary, the window that just closed is past.
        assert_eq!(
            p.next_to_close_after(utc("2026-09-24T00:00:00Z"))
                .unwrap()
                .key,
            "2026-09-24"
        );
        // Before the first window: the first window.
        assert_eq!(
            p.next_to_close_after(utc("2025-06-01T00:00:00Z"))
                .unwrap()
                .key,
            "2026-01-01"
        );
        let c = cron("0 */6 * * *", "2026-01-01");
        assert_eq!(
            c.next_to_close_after(utc("2026-09-23T13:00:00Z")).unwrap(),
            window(
                "2026-09-23T12:00:00",
                "2026-09-23T12:00:00Z",
                "2026-09-23T18:00:00Z"
            )
        );
    }

    #[test]
    fn finds_the_window_closed_last() {
        let p = hourly("2026-01-01T00");
        assert_eq!(
            p.last_closed_at(utc("2026-09-23T14:30:00Z")).unwrap().key,
            "2026-09-23T13"
        );
        // Inclusive: a window ending exactly now has closed.
        assert_eq!(
            p.last_closed_at(utc("2026-09-23T14:00:00Z")).unwrap().key,
            "2026-09-23T13"
        );
        assert_eq!(p.last_closed_at(utc("2026-01-01T00:59:59Z")), None);
        assert_eq!(p.last_closed_at(utc("2025-01-01T00:00:00Z")), None);
        let c = cron("0 */6 * * *", "2026-01-01");
        assert_eq!(
            c.last_closed_at(utc("2026-09-23T13:00:00Z")).unwrap().key,
            "2026-09-23T06:00:00"
        );
    }

    #[test]
    fn steps_between_neighbouring_windows() {
        for p in [daily("2026-01-01"), cron("0 0 * * *", "2026-01-01")] {
            let first = p.next_to_close_after(utc("2020-01-01T00:00:00Z")).unwrap();
            assert_eq!(p.previous(&first), None);
            let second = p.next(&first).unwrap();
            assert_eq!(second.window.unwrap().start, first.window.unwrap().end);
            assert_eq!(p.previous(&second).unwrap(), first);
        }
    }

    #[test]
    fn ranges_have_a_limit() {
        let p = daily("2026-01-01");
        // Thousands of years of days: refused before they are listed.
        let started = std::time::Instant::now();
        assert_eq!(
            p.range("2026-01-01", "9999-12-31"),
            Err(PartitionError::TooMany { max: MAX_RANGE })
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
        assert_eq!(
            p.range_at_most("2026-01-01", "2026-01-05", 3),
            Err(PartitionError::TooMany { max: 3 })
        );
        assert_eq!(
            p.range_at_most("2026-01-01", "2026-01-03", 3)
                .unwrap()
                .len(),
            3
        );
    }

    #[test]
    fn ranges_include_both_ends() {
        let p = daily("2026-01-01");
        assert_eq!(
            keys(&p.range("2026-02-27", "2026-03-02").unwrap()),
            ["2026-02-27", "2026-02-28", "2026-03-01", "2026-03-02"]
        );
        assert_eq!(
            keys(&p.range("2026-02-27", "2026-02-27").unwrap()),
            ["2026-02-27"]
        );
        assert!(p.range("2026-03-02", "2026-02-27").is_err());
        assert!(p.range("2025-12-30", "2026-01-02").is_err());
        let c = cron("0 */12 * * *", "2026-01-01");
        assert_eq!(
            keys(
                &c.range("2026-01-01T12:00:00", "2026-01-02T12:00:00")
                    .unwrap()
            ),
            [
                "2026-01-01T12:00:00",
                "2026-01-02T00:00:00",
                "2026-01-02T12:00:00"
            ]
        );
    }

    #[test]
    fn finds_the_window_containing_a_time() {
        let p = daily("2026-01-01");
        assert_eq!(
            p.containing(utc("2026-09-23T13:00:00Z")).unwrap().key,
            "2026-09-23"
        );
        assert_eq!(
            p.containing(utc("2026-09-23T00:00:00Z")).unwrap().key,
            "2026-09-23"
        );
        assert_eq!(p.containing(utc("2025-12-31T23:00:00Z")), None);
        assert_eq!(
            statics(&["eu"]).containing(utc("2026-01-01T00:00:00Z")),
            None
        );
    }

    #[test]
    fn finds_the_windows_that_fill_another() {
        let hours = hourly("2026-01-01T00");
        let day = daily("2026-01-01").partition("2026-09-23").unwrap();
        let within = hours.within(day.window.as_ref().unwrap()).unwrap();
        assert_eq!(within.len(), 24);
        assert_eq!(within[0].key, "2026-09-23T00");
        assert_eq!(within[23].key, "2026-09-23T23");
        // Six-hourly windows fill a day; daily ones don't fill an hour, and
        // windows that don't line up don't fill anything.
        let six = cron("0 */6 * * *", "2026-01-01");
        assert_eq!(six.within(day.window.as_ref().unwrap()).unwrap().len(), 4);
        let hour = hours.partition("2026-09-23T05").unwrap();
        assert_eq!(
            daily("2026-01-01").within(hour.window.as_ref().unwrap()),
            None
        );
        let odd = cron("0 5 * * *", "2026-01-01");
        assert_eq!(odd.within(day.window.as_ref().unwrap()), None);
        // Nor windows before the first partition.
        let early = daily("2026-01-01").partition("2026-01-01").unwrap();
        assert_eq!(
            hourly("2026-01-01T06").within(early.window.as_ref().unwrap()),
            None
        );
        assert_eq!(statics(&["eu"]).within(day.window.as_ref().unwrap()), None);
    }
}
