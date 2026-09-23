//! Task runners. A runner turns a [`RunnerSpec`] into a [`TaskOutcome`]; it
//! owns no scheduling state and reports back through the scheduler's channel.

use std::path::PathBuf;
use std::time::Duration;

use crate::dag::RunnerSpec;

mod process;
#[cfg(feature = "wasm")]
mod wasm;

pub use process::run_process;
#[cfg(feature = "wasm")]
pub use wasm::WasmRunner;

/// Per-attempt information handed to a runner.
#[derive(Debug, Clone)]
pub struct TaskContext {
    pub run_id: String,
    pub task_id: String,
    pub try_number: u32,
    pub timeout: Option<Duration>,
    /// File that receives the attempt's combined stdout and stderr.
    pub log_path: PathBuf,
}

impl TaskContext {
    /// Variables exposed to every task, native or Wasm.
    pub fn env(&self) -> [(&'static str, String); 3] {
        [
            ("SEWERS_RUN_ID", self.run_id.clone()),
            ("SEWERS_TASK_ID", self.task_id.clone()),
            ("SEWERS_TRY_NUMBER", self.try_number.to_string()),
        ]
    }

    fn open_log(&self) -> std::io::Result<std::fs::File> {
        if let Some(dir) = self.log_path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::File::create(&self.log_path)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TaskOutcome {
    Success,
    Failed(String),
}

/// Dispatches a task to the runner matching its spec.
pub struct Runners {
    #[cfg(feature = "wasm")]
    wasm: WasmRunner,
}

impl Runners {
    pub fn new() -> anyhow::Result<Self> {
        Self::with_wasm_cache(None)
    }

    /// Like [`Runners::new`], caching compiled Wasm under `dir` when given.
    /// Ignored when built without the `wasm` feature.
    pub fn with_wasm_cache(dir: Option<&std::path::Path>) -> anyhow::Result<Self> {
        #[cfg(not(feature = "wasm"))]
        let _ = dir;
        Ok(Self {
            #[cfg(feature = "wasm")]
            wasm: WasmRunner::with_cache_dir(dir)?,
        })
    }

    pub async fn execute(&self, spec: &RunnerSpec, ctx: &TaskContext) -> TaskOutcome {
        match spec {
            RunnerSpec::Empty => TaskOutcome::Success,
            RunnerSpec::Process(p) => run_process(p, ctx).await,
            #[cfg(feature = "wasm")]
            RunnerSpec::Wasm(w) => self.wasm.run(w, ctx).await,
            #[cfg(not(feature = "wasm"))]
            RunnerSpec::Wasm(_) => {
                TaskOutcome::Failed("sewers was built without the `wasm` feature".into())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn empty_tasks_succeed_without_side_effects() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = TaskContext {
            run_id: "r".into(),
            task_id: "t".into(),
            try_number: 1,
            timeout: None,
            log_path: dir.path().join("t.log"),
        };
        let runners = Runners::new().unwrap();
        assert_eq!(
            runners.execute(&RunnerSpec::Empty, &ctx).await,
            TaskOutcome::Success
        );
        assert!(
            !ctx.log_path.exists(),
            "no log file for a task that runs nothing"
        );
    }
}
