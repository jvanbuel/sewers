//! Where attempts' logs are kept, so that something other than the
//! scheduler that ran the task (the API on another host) can read them.
//!
//! Runners write each attempt's output to a local file
//! ([`crate::TaskContext::log_path`]); a scheduler configured with a remote
//! [`LogStore`] copies it there as it grows.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Mutex;

/// One attempt of one task of one run.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AttemptRef {
    pub run_id: String,
    pub task_id: String,
    /// 1-based.
    pub try_number: u32,
}

impl AttemptRef {
    pub fn new(run_id: impl Into<String>, task_id: impl Into<String>, try_number: u32) -> Self {
        Self {
            run_id: run_id.into(),
            task_id: task_id.into(),
            try_number,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LogError {
    #[error("log storage error: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
    #[error("invalid log request: {0}")]
    Invalid(String),
}

impl LogError {
    pub fn backend(e: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self::Backend(Box::new(e))
    }
}

pub type LogFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, LogError>> + Send + 'a>>;

/// Durable storage for attempt logs. Object-safe, so schedulers and the
/// API can hold any implementation as `Arc<dyn LogStore>`.
///
/// Each attempt has one writer, which writes its log front to back:
/// every write starts where the previous one ended, or repeats an earlier
/// write (after a crash) with the same bytes. `sewers_core::conformance::
/// logs` is the executable contract.
pub trait LogStore: Send + Sync + 'static {
    /// Stores `bytes` at `offset` of the attempt's log.
    fn write<'a>(
        &'a self,
        attempt: &'a AttemptRef,
        offset: u64,
        bytes: &'a [u8],
    ) -> LogFuture<'a, ()>;

    /// Up to `max` bytes starting at `offset`; empty at or past the end,
    /// and for attempts with no log.
    fn read<'a>(
        &'a self,
        attempt: &'a AttemptRef,
        offset: u64,
        max: usize,
    ) -> LogFuture<'a, Vec<u8>>;
}

/// Non-durable [`LogStore`], for tests and embedding.
#[derive(Default)]
pub struct MemoryLogs {
    logs: Mutex<HashMap<AttemptRef, Vec<u8>>>,
}

impl MemoryLogs {
    pub fn new() -> Self {
        Self::default()
    }
}

impl LogStore for MemoryLogs {
    fn write<'a>(
        &'a self,
        attempt: &'a AttemptRef,
        offset: u64,
        bytes: &'a [u8],
    ) -> LogFuture<'a, ()> {
        let result = (|| {
            let mut logs = self.logs.lock().unwrap_or_else(|e| e.into_inner());
            let log = logs.entry(attempt.clone()).or_default();
            let start = usize::try_from(offset)
                .ok()
                .filter(|&o| o <= log.len())
                .ok_or_else(|| {
                    LogError::Invalid(format!(
                        "write at {offset} would leave a gap after {} bytes",
                        log.len()
                    ))
                })?;
            let end = start + bytes.len();
            if end > log.len() {
                log.resize(end, 0);
            }
            log[start..end].copy_from_slice(bytes);
            Ok(())
        })();
        Box::pin(std::future::ready(result))
    }

    fn read<'a>(
        &'a self,
        attempt: &'a AttemptRef,
        offset: u64,
        max: usize,
    ) -> LogFuture<'a, Vec<u8>> {
        let logs = self.logs.lock().unwrap_or_else(|e| e.into_inner());
        let bytes = logs
            .get(attempt)
            .and_then(|log| {
                let start = usize::try_from(offset).ok().filter(|&o| o < log.len())?;
                let end = start.saturating_add(max).min(log.len());
                Some(log[start..end].to_vec())
            })
            .unwrap_or_default();
        Box::pin(std::future::ready(Ok(bytes)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn passes_the_log_store_conformance_suite() {
        crate::conformance::logs::run_all(|| async { MemoryLogs::new() }).await;
    }
}
