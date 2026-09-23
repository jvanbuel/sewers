//! Trigger rules: when a task may run given the states of its upstreams.

use serde::{Deserialize, Serialize};

use crate::state::TaskState;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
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

impl TriggerRule {
    /// Decides from the current states of a task's direct upstreams.
    /// Tasks without upstreams always run.
    pub fn evaluate(self, upstream: &[TaskState]) -> Readiness {
        use Readiness::*;
        if upstream.is_empty() {
            return Run;
        }
        let (mut succeeded, mut failed, mut skipped, mut unfinished) = (0, 0, 0, 0);
        for state in upstream {
            match state {
                TaskState::Success => succeeded += 1,
                TaskState::Failed | TaskState::UpstreamFailed => failed += 1,
                TaskState::Skipped => skipped += 1,
                _ => unfinished += 1,
            }
        }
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
}
