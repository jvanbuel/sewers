//! Trigger rules: when a task may run given the states of its upstreams.

use serde::{Deserialize, Serialize};

use crate::state::TaskState;

/// When a task may run, given how its upstreams ended.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum TriggerRule {
    /// Every upstream succeeded (the default).
    #[default]
    AllSuccess,
    /// Every upstream finished, whatever the outcome (e.g. cleanup).
    AllDone,
    /// At least one upstream succeeded; fires as soon as one does.
    OneSuccess,
    /// At least one upstream failed; fires as soon as one does (e.g. alerting).
    OneFailed,
    /// Every upstream finished and none failed (skips are fine).
    NoneFailed,
    /// Every upstream failed.
    AllFailed,
}

/// What the scheduler should do with a `pending` task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Readiness {
    /// Not decidable yet: some upstream is still unfinished.
    Wait,
    Run,
    /// The rule can no longer be met, but nothing it depends on failed.
    Skip,
    /// The rule can no longer be met because an upstream failed.
    UpstreamFailed,
}

/// Running tally of a task's upstream outcomes, updated as each upstream
/// reaches a terminal state so rules are evaluated in O(1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UpstreamCounts {
    pub succeeded: u32,
    pub failed: u32,
    pub skipped: u32,
    pub unfinished: u32,
}

impl UpstreamCounts {
    pub fn from_states(states: &[TaskState]) -> Self {
        let mut counts = Self {
            unfinished: states.len() as u32,
            ..Self::default()
        };
        for &state in states.iter().filter(|s| s.is_terminal()) {
            counts.finish(state);
        }
        counts
    }

    /// Records that one previously unfinished upstream ended in `state`.
    pub fn finish(&mut self, state: TaskState) {
        debug_assert!(state.is_terminal() && self.unfinished > 0);
        self.unfinished -= 1;
        match state {
            TaskState::Success => self.succeeded += 1,
            TaskState::Skipped => self.skipped += 1,
            _ => self.failed += 1,
        }
    }

    /// Undoes [`UpstreamCounts::finish`]: an upstream that ended in `state`
    /// was started over (cleared, or marked differently).
    pub fn unfinish(&mut self, state: TaskState) {
        debug_assert!(state.is_terminal());
        self.unfinished += 1;
        match state {
            TaskState::Success => self.succeeded -= 1,
            TaskState::Skipped => self.skipped -= 1,
            _ => self.failed -= 1,
        }
    }

    fn is_empty(&self) -> bool {
        self.succeeded + self.failed + self.skipped + self.unfinished == 0
    }
}

impl TriggerRule {
    /// Decides from the current states of a task's direct upstreams.
    /// Tasks without upstreams always run.
    pub fn evaluate(self, upstream: &[TaskState]) -> Readiness {
        self.decide(UpstreamCounts::from_states(upstream))
    }

    /// Same as [`TriggerRule::evaluate`], from precomputed counts.
    pub fn decide(self, counts: UpstreamCounts) -> Readiness {
        use Readiness::*;
        if counts.is_empty() {
            return Run;
        }
        let UpstreamCounts {
            succeeded,
            failed,
            skipped,
            unfinished,
        } = counts;
        let done = unfinished == 0;
        let otherwise = |ready: bool| if ready { Run } else { Wait };
        match self {
            Self::AllSuccess if failed > 0 => UpstreamFailed,
            Self::AllSuccess if skipped > 0 => Skip,
            Self::AllSuccess => otherwise(done),

            Self::AllDone => otherwise(done),

            Self::OneSuccess if succeeded > 0 => Run,
            Self::OneSuccess if !done => Wait,
            Self::OneSuccess if failed > 0 => UpstreamFailed,
            Self::OneSuccess => Skip,

            Self::OneFailed if failed > 0 => Run,
            Self::OneFailed if !done => Wait,
            Self::OneFailed => Skip,

            Self::NoneFailed if failed > 0 => UpstreamFailed,
            Self::NoneFailed => otherwise(done),

            Self::AllFailed if succeeded > 0 || skipped > 0 => Skip,
            Self::AllFailed => otherwise(done),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Readiness::*;
    use super::TriggerRule::*;
    use super::*;
    use crate::state::TaskState::{
        Failed as F, Pending as P, Running as R, Skipped as S, Success as OK, UpForRetry as RETRY,
        UpstreamFailed as UF,
    };

    #[track_caller]
    fn check(rule: TriggerRule, cases: &[(&[TaskState], Readiness)]) {
        for (ups, want) in cases {
            assert_eq!(rule.evaluate(ups), *want, "{rule:?} with {ups:?}");
        }
    }

    #[test]
    fn roots_always_run() {
        for rule in [
            AllSuccess, AllDone, OneSuccess, OneFailed, NoneFailed, AllFailed,
        ] {
            assert_eq!(rule.evaluate(&[]), Run, "{rule:?}");
        }
    }

    #[test]
    fn all_success() {
        check(
            AllSuccess,
            &[
                (&[OK, OK], Run),
                (&[OK, R], Wait),
                (&[OK, RETRY], Wait),
                // Failure is decisive even while siblings are still running.
                (&[F, R], UpstreamFailed),
                (&[UF, OK], UpstreamFailed),
                (&[S, R], Skip),
                (&[S, F], UpstreamFailed),
            ],
        );
    }

    #[test]
    fn all_done() {
        check(
            AllDone,
            &[(&[OK, F, S, UF], Run), (&[OK, R], Wait), (&[F, P], Wait)],
        );
    }

    #[test]
    fn one_success() {
        check(
            OneSuccess,
            &[
                (&[OK, R], Run),
                (&[F, R], Wait),
                (&[F, UF], UpstreamFailed),
                (&[S, S], Skip),
                (&[F, S], UpstreamFailed),
            ],
        );
    }

    #[test]
    fn one_failed() {
        check(
            OneFailed,
            &[
                (&[F, R], Run),
                (&[UF, OK], Run),
                (&[OK, R], Wait),
                (&[OK, S], Skip),
                (&[RETRY], Wait),
            ],
        );
    }

    #[test]
    fn none_failed() {
        check(
            NoneFailed,
            &[
                (&[OK, S], Run),
                (&[OK, R], Wait),
                (&[F, R], UpstreamFailed),
                (&[S, S], Run),
            ],
        );
    }

    #[test]
    fn all_failed() {
        check(
            AllFailed,
            &[
                (&[F, UF], Run),
                (&[F, R], Wait),
                (&[F, OK], Skip),
                (&[S, F], Skip),
            ],
        );
    }

    #[test]
    fn counts_agree_with_states_for_every_combination() {
        let all = [P, R, RETRY, OK, F, UF, S];
        let rules = [
            AllSuccess, AllDone, OneSuccess, OneFailed, NoneFailed, AllFailed,
        ];
        for a in all {
            for b in all {
                for c in all {
                    let states = [a, b, c];
                    // Build incrementally, as the scheduler does.
                    let mut counts = UpstreamCounts::from_states(&[P, P, P]);
                    for s in states.into_iter().filter(|s| s.is_terminal()) {
                        counts.finish(s);
                    }
                    assert_eq!(counts, UpstreamCounts::from_states(&states));
                    for rule in rules {
                        assert_eq!(
                            rule.decide(counts),
                            rule.evaluate(&states),
                            "{rule:?} {states:?}"
                        );
                    }
                }
            }
        }
    }
}
