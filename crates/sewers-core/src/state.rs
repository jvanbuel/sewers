//! Explicit task and run state machines.
//!
//! Every state change goes through [`TaskState::can_transition_to`], and the
//! store refuses to persist an illegal one, so a bug in the scheduler loop
//! surfaces as an error rather than as silently corrupted run history.

use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    /// Waiting for upstream tasks.
    Pending,
    /// All upstreams succeeded; waiting for a concurrency slot.
    Queued,
    /// Handed to a runner.
    Running,
    /// Failed, but has retries left; re-queued once its retry delay elapses.
    UpForRetry,
    Success,
    Failed,
    /// Never ran because an upstream task failed.
    UpstreamFailed,
    /// Never ran because its trigger rule could no longer be met.
    Skipped,
}

impl TaskState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Success | Self::Failed | Self::UpstreamFailed | Self::Skipped
        )
    }

    pub fn can_transition_to(self, next: Self) -> bool {
        use TaskState::*;
        matches!(
            (self, next),
            (Pending, Queued)
                | (Pending, UpstreamFailed)
                | (Pending, Skipped)
                | (Queued, Running)
                // Crash recovery: a task that was queued but never started.
                | (Queued, Pending)
                | (Running, Success)
                | (Running, Failed)
                | (Running, UpForRetry)
                | (UpForRetry, Queued)
                // Cancellation (a `CancelTasks` command) fails a task
                // wherever it is, without retries.
                | (Pending, Failed)
                | (Queued, Failed)
                | (UpForRetry, Failed)
        )
    }
}

impl fmt::Display for TaskState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Pending => "pending",
            Self::Queued => "queued",
            Self::Running => "running",
            Self::UpForRetry => "up_for_retry",
            Self::Success => "success",
            Self::Failed => "failed",
            Self::UpstreamFailed => "upstream_failed",
            Self::Skipped => "skipped",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    /// Created, waiting for a slot under the DAG's `max_active_runs` (see
    /// `MetadataStore::start_queued_runs`).
    Queued,
    Running,
    Success,
    Failed,
}

impl RunState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Success | Self::Failed)
    }

    /// The outcome of a run whose tasks all ended in `states`: failed if any
    /// task failed (or couldn't run because an upstream failed), even if
    /// cleanup tasks ran afterwards; skipped tasks don't fail it.
    pub fn of_tasks(states: impl IntoIterator<Item = TaskState>) -> Self {
        if states
            .into_iter()
            .any(|s| matches!(s, TaskState::Failed | TaskState::UpstreamFailed))
        {
            Self::Failed
        } else {
            Self::Success
        }
    }
}

impl fmt::Display for RunState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Success => "success",
            Self::Failed => "failed",
        })
    }
}

#[cfg(test)]
mod tests {
    use super::TaskState::*;
    use super::*;

    const ALL: [TaskState; 8] = [
        Pending,
        Queued,
        Running,
        UpForRetry,
        Success,
        Failed,
        UpstreamFailed,
        Skipped,
    ];

    #[test]
    fn terminal_states_have_no_exits() {
        for from in ALL.into_iter().filter(|s| s.is_terminal()) {
            for to in ALL {
                assert!(!from.can_transition_to(to), "{from} -> {to}");
            }
        }
    }

    #[test]
    fn happy_path_and_retry_path_are_legal() {
        for (a, b) in [
            (Pending, Queued),
            (Queued, Running),
            (Running, UpForRetry),
            (UpForRetry, Queued),
            (Running, Success),
        ] {
            assert!(a.can_transition_to(b), "{a} -> {b}");
        }
        assert!(!Pending.can_transition_to(Running));
        assert!(!Running.can_transition_to(Queued));
    }

    #[test]
    fn unfinished_tasks_can_be_cancelled() {
        for from in [Pending, Queued, Running, UpForRetry] {
            assert!(from.can_transition_to(Failed), "{from}");
        }
    }

    #[test]
    fn pending_tasks_can_be_skipped() {
        assert!(Pending.can_transition_to(Skipped));
        assert!(Skipped.is_terminal());
        for from in [Queued, Running, UpForRetry] {
            assert!(!from.can_transition_to(Skipped), "{from}");
        }
    }
}
