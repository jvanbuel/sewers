use std::process::Stdio;

use tokio::process::Command;

use super::{TaskContext, TaskOutcome};
use crate::dag::ProcessSpec;

/// Runs `spec.command` as a child process, killing it if the attempt times out.
pub async fn run_process(spec: &ProcessSpec, ctx: &TaskContext) -> TaskOutcome {
    let log = match ctx.open_log() {
        Ok(f) => f,
        Err(e) => return TaskOutcome::Failed(format!("cannot open log file: {e}")),
    };
    let stderr = match log.try_clone() {
        Ok(f) => f,
        Err(e) => return TaskOutcome::Failed(format!("cannot open log file: {e}")),
    };

    let (program, args) = spec
        .command
        .split_first()
        .expect("validated: command is non-empty");
    let mut cmd = Command::new(program);
    cmd.args(args)
        .envs(&spec.env)
        .envs(ctx.env())
        .stdin(Stdio::null())
        .stdout(log)
        .stderr(stderr)
        .kill_on_drop(true);
    if let Some(cwd) = &spec.cwd {
        cmd.current_dir(cwd);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => return TaskOutcome::Failed(format!("failed to spawn `{program}`: {e}")),
    };

    let status = match ctx.timeout {
        Some(limit) => match tokio::time::timeout(limit, child.wait()).await {
            Ok(status) => status,
            Err(_) => {
                let _ = child.kill().await;
                return TaskOutcome::Failed(format!("timed out after {}s", limit.as_secs_f64()));
            }
        },
        None => child.wait().await,
    };

    match status {
        Ok(s) if s.success() => TaskOutcome::Success,
        Ok(s) => TaskOutcome::Failed(format!("process exited with {s}")),
        Err(e) => TaskOutcome::Failed(format!("failed to wait for process: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    fn ctx(dir: &std::path::Path, timeout: Option<Duration>) -> TaskContext {
        TaskContext {
            run_id: "run-1".into(),
            task_id: "t".into(),
            try_number: 2,
            timeout,
            log_path: dir.join("t.log"),
        }
    }

    fn sh(script: &str) -> ProcessSpec {
        ProcessSpec {
            command: vec!["sh".into(), "-c".into(), script.into()],
            env: [("GREETING".to_string(), "hi".to_string())].into(),
            cwd: None,
        }
    }

    #[tokio::test]
    async fn captures_output_and_env() {
        let dir = tempfile::tempdir().unwrap();
        let c = ctx(dir.path(), None);
        let out = run_process(
            &sh("echo $GREETING $SEWERS_TASK_ID $SEWERS_TRY_NUMBER; echo oops >&2"),
            &c,
        )
        .await;
        assert_eq!(out, TaskOutcome::Success);
        let log = std::fs::read_to_string(&c.log_path).unwrap();
        assert!(log.contains("hi t 2"), "{log}");
        assert!(log.contains("oops"), "{log}");
    }

    #[tokio::test]
    async fn reports_nonzero_exit() {
        let dir = tempfile::tempdir().unwrap();
        let out = run_process(&sh("exit 3"), &ctx(dir.path(), None)).await;
        assert!(matches!(out, TaskOutcome::Failed(m) if m.contains('3')));
    }

    #[tokio::test]
    async fn enforces_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let start = Instant::now();
        let out = run_process(
            &ProcessSpec {
                command: vec!["sleep".into(), "30".into()],
                env: Default::default(),
                cwd: None,
            },
            &ctx(dir.path(), Some(Duration::from_millis(200))),
        )
        .await;
        assert!(matches!(out, TaskOutcome::Failed(m) if m.contains("timed out")));
        assert!(start.elapsed() < Duration::from_secs(5));
    }
}
