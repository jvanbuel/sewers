//! A pool's circuit breaker as a pure state machine. Every store keeps one
//! [`Breaker`] per pool with a breaker, next to the pool, and calls it
//! under the same lock (or row lock) as the slot bookkeeping, so the rules
//! live here once.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

use crate::runner::FailureKind;
use crate::store::{BreakerSettings, BreakerState};

/// However often probes fail, a breaker opens for at most this long (or
/// its configured cooldown, if longer).
pub const MAX_COOLDOWN_SECS: u64 = 3600;

/// A breaker's state and the recent failures that count towards tripping
/// it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Breaker {
    pub state: BreakerState,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failures: Vec<CountedFailure>,
}

/// A failure of a task holding a slot that points at what the pool guards.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountedFailure {
    pub at: DateTime<Utc>,
    pub dag: String,
    pub kind: FailureKind,
}

/// Whether a failure of `kind` says something about what a pool guards.
pub fn counts(kind: FailureKind) -> bool {
    matches!(kind, FailureKind::External | FailureKind::Timeout)
}

/// The order in which waiters are considered for probing: the one
/// expected to finish soonest (unknown durations last), then by priority
/// and place in line.
pub fn probe_order(expected_secs: Option<u64>, priority: i32, seq: u64) -> (u64, i64, u64) {
    (expected_secs.unwrap_or(u64::MAX), -(priority as i64), seq)
}

fn secs(s: u64) -> Duration {
    Duration::seconds(s.min(i64::MAX as u64 / 1000) as i64)
}

impl Breaker {
    fn open(&mut self, cooldown_secs: u64, now: DateTime<Utc>) {
        self.failures.clear();
        self.state = BreakerState::Open {
            until: now + secs(cooldown_secs),
            cooldown_secs,
        };
    }

    /// Opens again after a failed probe, for twice as long.
    fn reopen(&mut self, settings: &BreakerSettings, cooldown_secs: u64, now: DateTime<Utc>) {
        let cap = MAX_COOLDOWN_SECS.max(settings.cooldown_secs);
        self.open(cooldown_secs.saturating_mul(2).min(cap), now);
    }

    fn is_probe(&self, run_id: &str, task_id: &str) -> bool {
        matches!(&self.state, BreakerState::HalfOpen { probe_run, probe_task, .. }
            if probe_run == run_id && probe_task == task_id)
    }

    /// Applies what the passing of time does: a probe that hasn't
    /// succeeded by its deadline has failed. Returns whether the state
    /// changed.
    pub fn tick(&mut self, settings: &BreakerSettings, now: DateTime<Utc>) -> bool {
        if let BreakerState::HalfOpen {
            deadline,
            cooldown_secs,
            ..
        } = self.state
            && deadline <= now
        {
            self.reopen(settings, cooldown_secs, now);
            return true;
        }
        false
    }

    /// Whether the cooldown is over and a probe should be chosen.
    pub fn wants_probe(&self, now: DateTime<Utc>) -> bool {
        matches!(self.state, BreakerState::Open { until, .. } if until <= now)
    }

    /// Lets `task_id` of `run_id` through as the probe.
    pub fn start_probe(
        &mut self,
        settings: &BreakerSettings,
        run_id: &str,
        task_id: &str,
        now: DateTime<Utc>,
    ) {
        if let BreakerState::Open { cooldown_secs, .. } = self.state {
            self.state = BreakerState::HalfOpen {
                probe_run: run_id.to_owned(),
                probe_task: task_id.to_owned(),
                deadline: now + secs(settings.probe_timeout_secs),
                cooldown_secs,
            };
        }
    }

    /// Whether `task_id` of `run_id` may take a slot now.
    pub fn admits(&self, run_id: &str, task_id: &str) -> bool {
        match self.state {
            BreakerState::Closed => true,
            BreakerState::Open { .. } => false,
            BreakerState::HalfOpen { .. } => self.is_probe(run_id, task_id),
        }
    }

    /// A task holding a slot of the pool failed. Returns whether the state
    /// changed.
    pub fn on_failure(
        &mut self,
        settings: &BreakerSettings,
        run_id: &str,
        task_id: &str,
        dag: &str,
        kind: FailureKind,
        now: DateTime<Utc>,
    ) -> bool {
        match self.state.clone() {
            BreakerState::Closed => {
                if !counts(kind) {
                    return false;
                }
                let horizon = now - secs(settings.window_secs);
                self.failures.retain(|f| f.at > horizon);
                self.failures.push(CountedFailure {
                    at: now,
                    dag: dag.to_owned(),
                    kind,
                });
                let external = self
                    .failures
                    .iter()
                    .filter(|f| f.kind == FailureKind::External)
                    .count();
                let timed_out: std::collections::BTreeSet<&str> = self
                    .failures
                    .iter()
                    .filter(|f| f.kind == FailureKind::Timeout)
                    .map(|f| f.dag.as_str())
                    .collect();
                if (external + timed_out.len()) as u64 >= u64::from(settings.failures.max(1)) {
                    self.open(settings.cooldown_secs, now);
                    return true;
                }
                false
            }
            BreakerState::HalfOpen {
                deadline,
                cooldown_secs,
                ..
            } if self.is_probe(run_id, task_id) => {
                if counts(kind) || deadline <= now {
                    self.reopen(settings, cooldown_secs, now);
                } else {
                    // The probe's own fault proves nothing either way:
                    // choose another.
                    self.state = BreakerState::Open {
                        until: now,
                        cooldown_secs,
                    };
                }
                true
            }
            _ => false,
        }
    }

    /// A task holding a slot of the pool succeeded. Returns whether the
    /// state changed.
    pub fn on_success(
        &mut self,
        settings: &BreakerSettings,
        run_id: &str,
        task_id: &str,
        now: DateTime<Utc>,
    ) -> bool {
        if !self.is_probe(run_id, task_id) {
            return false;
        }
        if self.tick(settings, now) {
            return true;
        }
        self.failures.clear();
        self.state = BreakerState::Closed;
        true
    }

    /// The probe gave up its slot or place in line without succeeding or
    /// failing (it was cancelled, skipped, or its run ended): choose
    /// another. Returns whether the state changed.
    pub fn on_release(&mut self, run_id: &str, task_id: &str, now: DateTime<Utc>) -> bool {
        if let BreakerState::HalfOpen { cooldown_secs, .. } = self.state
            && self.is_probe(run_id, task_id)
        {
            self.state = BreakerState::Open {
                until: now,
                cooldown_secs,
            };
            return true;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings() -> BreakerSettings {
        BreakerSettings {
            failures: 2,
            window_secs: 60,
            cooldown_secs: 10,
            probe_timeout_secs: 5,
        }
    }

    #[test]
    fn cooldowns_double_up_to_a_cap() {
        let s = settings();
        let mut b = Breaker::default();
        let now = Utc::now();
        b.on_failure(&s, "r", "a", "d", FailureKind::External, now);
        assert!(b.on_failure(&s, "r", "b", "d", FailureKind::External, now));
        let mut expected = 10;
        for _ in 0..12 {
            assert!(b.wants_probe(now + Duration::hours(2)));
            b.start_probe(&s, "p", "t", now);
            assert!(b.admits("p", "t") && !b.admits("p", "u"));
            assert!(b.on_failure(&s, "p", "t", "d", FailureKind::External, now));
            expected = (expected * 2).min(MAX_COOLDOWN_SECS);
            assert!(
                matches!(b.state, BreakerState::Open { cooldown_secs, .. } if cooldown_secs == expected),
                "{:?}",
                b.state
            );
        }
    }

    #[test]
    fn a_probe_that_fails_by_its_own_fault_is_replaced() {
        let s = settings();
        let now = Utc::now();
        let mut b = Breaker {
            state: BreakerState::HalfOpen {
                probe_run: "p".into(),
                probe_task: "t".into(),
                deadline: now + Duration::seconds(5),
                cooldown_secs: 10,
            },
            failures: vec![],
        };
        assert!(b.on_failure(&s, "p", "t", "d", FailureKind::User, now));
        assert!(b.wants_probe(now));
        b.start_probe(&s, "p", "u", now);
        assert!(b.on_release("p", "u", now));
        assert!(b.wants_probe(now));
    }
}
