//! Copies an attempt's log file to a [`LogStore`] as it grows.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use sewers_core::{AttemptRef, LogStore};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::oneshot;

/// Largest single write to the store.
const MAX_CHUNK: usize = 1 << 20;
/// How long an attempt's end waits for its log to finish shipping.
const FINISH_TIMEOUT: Duration = Duration::from_secs(60);

/// A running shipper. [`Shipper::finish`] ships the rest and waits for it;
/// dropping the handle (the attempt was aborted) lets the shipper ship the
/// rest on its own.
pub(crate) struct Shipper {
    stop: Option<oneshot::Sender<()>>,
    done: tokio::task::JoinHandle<()>,
}

impl Shipper {
    pub fn spawn(
        logs: Arc<dyn LogStore>,
        attempt: AttemptRef,
        file: PathBuf,
        every: Duration,
    ) -> Self {
        let (stop, stopped) = oneshot::channel();
        let done = tokio::spawn(ship(logs, attempt, file, every, stopped));
        Self {
            stop: Some(stop),
            done,
        }
    }

    /// Ships whatever is left and waits until it has been stored.
    pub async fn finish(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if tokio::time::timeout(FINISH_TIMEOUT, &mut self.done)
            .await
            .is_err()
        {
            tracing::warn!("gave up waiting for an attempt's log to ship");
        }
    }
}

async fn ship(
    logs: Arc<dyn LogStore>,
    attempt: AttemptRef,
    file: PathBuf,
    every: Duration,
    mut stopped: oneshot::Receiver<()>,
) {
    let mut shipped = 0u64;
    loop {
        // A dropped sender (aborted attempt) also means: ship the rest, stop.
        let last = tokio::select! {
            _ = &mut stopped => true,
            () = tokio::time::sleep(every) => false,
        };
        if let Err(e) = ship_new(&*logs, &attempt, &file, &mut shipped).await {
            tracing::warn!(run = %attempt.run_id, task = %attempt.task_id,
                try_number = attempt.try_number, "could not ship log: {e}");
        }
        if last {
            return;
        }
    }
}

/// Ships bytes past `shipped`, advancing it past each stored chunk.
async fn ship_new(
    logs: &dyn LogStore,
    attempt: &AttemptRef,
    file: &PathBuf,
    shipped: &mut u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut f = match tokio::fs::File::open(file).await {
        Ok(f) => f,
        // The runner hasn't created it (yet, or at all).
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    f.seek(std::io::SeekFrom::Start(*shipped)).await?;
    let mut buf = vec![0; MAX_CHUNK];
    loop {
        let mut filled = 0;
        while filled < buf.len() {
            let n = f.read(&mut buf[filled..]).await?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        if filled == 0 {
            return Ok(());
        }
        logs.write(attempt, *shipped, &buf[..filled]).await?;
        *shipped += filled as u64;
        if filled < buf.len() {
            return Ok(());
        }
    }
}
