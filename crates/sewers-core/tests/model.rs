//! Differential tests: the Rust against the Lean models in `verify/`,
//! whose properties are proven there. Random cases go through both; any
//! difference fails, with the case that shows it.
//!
//! Runs when `SEWERS_LEAN_MODEL` names the model executable
//! (`scripts/check-proofs.sh` builds it and sets it); skipped otherwise.

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};
use sewers_core::breaker::Breaker;
use sewers_core::environment::{own_part, with_defaults};
use sewers_core::{BreakerSettings, BreakerState, FailureKind, RunConfig};

fn model() -> Option<PathBuf> {
    let Some(path) = std::env::var_os("SEWERS_LEAN_MODEL") else {
        eprintln!("skipped: set SEWERS_LEAN_MODEL (scripts/check-proofs.sh does)");
        return None;
    };
    let path = PathBuf::from(path);
    assert!(path.is_file(), "no model at {}", path.display());
    Some(path)
}

/// Runs the model on `input`, one output line per case.
fn run_model(model: &PathBuf, command: &str, input: &str) -> Vec<String> {
    let mut child = Command::new(model)
        .arg(command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "the model failed");
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

/// xorshift64*: reproducible cases without a dependency.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[self.below(xs.len() as u64) as usize]
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

// ---------------------------------------------------------------------------
// Environment merge

fn random_config(rng: &mut Rng) -> RunConfig {
    let mut c = Map::new();
    for key in ["a", "b", "c", "env", "labels"] {
        if !rng.chance(50) {
            continue;
        }
        let value = if rng.chance(50) {
            Value::String(rng.pick(&["1", "2", "x"]).into())
        } else {
            let mut m = Map::new();
            for ik in ["X", "Y", "Z"] {
                if rng.chance(50) {
                    m.insert(ik.into(), Value::String(rng.pick(&["1", "2", "x"]).into()));
                }
            }
            Value::Object(m)
        };
        c.insert(key.into(), value);
    }
    c
}

/// The model's text format, keys sorted.
fn show_config(c: &RunConfig) -> String {
    let mut keys: Vec<&String> = c.keys().collect();
    keys.sort();
    let entries: Vec<String> = keys
        .into_iter()
        .map(|k| match &c[k] {
            Value::String(s) => format!("{k}=s:{s}"),
            Value::Object(m) => {
                let mut inner: Vec<String> = m
                    .iter()
                    .map(|(ik, v)| format!("{ik}:{}", v.as_str().unwrap()))
                    .collect();
                inner.sort();
                format!("{k}=o:{}", inner.join(","))
            }
            other => panic!("unexpected value {other}"),
        })
        .collect();
    if entries.is_empty() {
        "-".into()
    } else {
        entries.join(";")
    }
}

#[test]
fn the_environment_merge_matches_its_model() {
    let Some(model) = model() else { return };
    let mut rng = Rng(0x5eed_0001);
    let mut input = String::new();
    let mut expected = Vec::new();
    for _ in 0..3000 {
        let (d, c, p) = (
            random_config(&mut rng),
            random_config(&mut rng),
            random_config(&mut rng),
        );
        input += &format!(
            "{}\n{}\n{}\n",
            show_config(&d),
            show_config(&c),
            show_config(&p)
        );
        expected.push(format!(
            "{}\t{}",
            show_config(&with_defaults(&d, c.clone())),
            show_config(&own_part(&p, &c))
        ));
    }
    let got = run_model(&model, "merge", &input);
    assert_eq!(got.len(), expected.len());
    let cases: Vec<&str> = input.lines().collect();
    for (i, (rust, lean)) in expected.iter().zip(&got).enumerate() {
        assert_eq!(
            rust,
            lean,
            "case {i}: defaults {}, task {}, prepared {}",
            cases[3 * i],
            cases[3 * i + 1],
            cases[3 * i + 2]
        );
    }
}

// ---------------------------------------------------------------------------
// Circuit breaker

const BASE: i64 = 1_000_000;

fn at(t: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(t, 0).unwrap()
}

fn show_state(b: &Breaker) -> String {
    let n = b.failures.len();
    match &b.state {
        BreakerState::Closed => format!("closed {n}"),
        BreakerState::Open {
            until,
            cooldown_secs,
        } => format!("open {} {cooldown_secs} {n}", until.timestamp()),
        BreakerState::HalfOpen {
            probe_run,
            probe_task,
            deadline,
            cooldown_secs,
        } => format!(
            "half {probe_run} {probe_task} {} {cooldown_secs} {n}",
            deadline.timestamp()
        ),
    }
}

fn kind(name: &str) -> FailureKind {
    match name {
        "user" => FailureKind::User,
        "external" => FailureKind::External,
        "timeout" => FailureKind::Timeout,
        "task" => FailureKind::Task,
        _ => FailureKind::Unknown,
    }
}

#[test]
fn the_breaker_matches_its_model() {
    let Some(model) = model() else { return };
    let mut rng = Rng(0x5eed_0002);
    let mut input = String::new();
    let mut expected = Vec::new();
    for _ in 0..500 {
        let s = BreakerSettings {
            failures: rng.below(4) as u32,
            window_secs: 1 + rng.below(10),
            cooldown_secs: [0, 1, 2, 5, 1800, 5000][rng.below(6) as usize],
            probe_timeout_secs: 1 + rng.below(5),
        };
        input += &format!(
            "reset {} {} {} {}\n",
            s.failures, s.window_secs, s.cooldown_secs, s.probe_timeout_secs
        );
        let mut b = Breaker::default();
        let mut now = BASE;
        for _ in 0..60 {
            now += rng.below(5) as i64;
            let (run, task) = (rng.pick(&["r1", "r2"]), rng.pick(&["a", "b"]));
            let (line, result) = match rng.below(20) {
                0..=7 => {
                    let dag = rng.pick(&["d1", "d2", "d3"]);
                    let k = rng.pick(&["user", "external", "timeout", "task", "unknown"]);
                    let r = b.on_failure(&s, run, task, dag, kind(k), at(now));
                    (format!("fail {run} {task} {dag} {k} {now}"), r.to_string())
                }
                8..=9 => {
                    b.start_probe(&s, run, task, at(now));
                    (format!("start {run} {task} {now}"), "-".into())
                }
                10..=12 => {
                    let r = b.on_success(&s, run, task, at(now));
                    (format!("success {run} {task} {now}"), r.to_string())
                }
                13 => {
                    let r = b.on_release(run, task, at(now));
                    (format!("release {run} {task} {now}"), r.to_string())
                }
                14..=15 => {
                    let r = b.tick(&s, at(now));
                    (format!("tick {now}"), r.to_string())
                }
                16..=17 => (
                    format!("admits {run} {task}"),
                    b.admits(run, task).to_string(),
                ),
                _ => (format!("wants {now}"), b.wants_probe(at(now)).to_string()),
            };
            input += &line;
            input.push('\n');
            expected.push((line, format!("{result} {}", show_state(&b))));
        }
    }
    let got = run_model(&model, "breaker", &input);
    assert_eq!(got.len(), expected.len());
    for (i, ((op, rust), lean)) in expected.iter().zip(&got).enumerate() {
        assert_eq!(rust, lean, "operation {i} (`{op}`)");
    }
}
