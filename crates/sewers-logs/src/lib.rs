//! Log storage for sewers: implementations of [`LogStore`].
//!
//! * [`LocalLogs`] reads (and writes) the attempt files runners write on
//!   the scheduler's host: `<dir>/<run>/<task>/attempt-<n>.log`. Nothing
//!   needs copying; only processes on that host can read them.
//! * [`ObjectStoreLogs`] keeps logs in an object store (S3, GCS, Azure
//!   Blob, or a shared filesystem via `file://`), which the scheduler
//!   ships attempt files to, so an API anywhere can read them.

use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;

use futures_util::TryStreamExt;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use sewers_core::{AttemptRef, LogError, LogFuture, LogStore};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

/// Attempt files on this host, where the scheduler has runners write them.
pub struct LocalLogs {
    base: PathBuf,
}

impl LocalLogs {
    pub fn new(base: impl Into<PathBuf>) -> Self {
        Self { base: base.into() }
    }

    /// Same layout as the scheduler's `logs_dir`.
    fn path(&self, a: &AttemptRef) -> PathBuf {
        self.base
            .join(&a.run_id)
            .join(&a.task_id)
            .join(format!("attempt-{}.log", a.try_number))
    }
}

impl LogStore for LocalLogs {
    fn write<'a>(
        &'a self,
        attempt: &'a AttemptRef,
        offset: u64,
        bytes: &'a [u8],
    ) -> LogFuture<'a, ()> {
        Box::pin(async move {
            let path = self.path(attempt);
            if let Some(dir) = path.parent() {
                tokio::fs::create_dir_all(dir)
                    .await
                    .map_err(LogError::backend)?;
            }
            let mut file = tokio::fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(&path)
                .await
                .map_err(LogError::backend)?;
            let len = file.metadata().await.map_err(LogError::backend)?.len();
            if offset > len {
                return Err(LogError::Invalid(format!(
                    "write at {offset} would leave a gap after {len} bytes"
                )));
            }
            file.seek(SeekFrom::Start(offset))
                .await
                .map_err(LogError::backend)?;
            file.write_all(bytes).await.map_err(LogError::backend)?;
            file.flush().await.map_err(LogError::backend)
        })
    }

    fn read<'a>(
        &'a self,
        attempt: &'a AttemptRef,
        offset: u64,
        max: usize,
    ) -> LogFuture<'a, Vec<u8>> {
        Box::pin(async move {
            let mut file = match tokio::fs::File::open(self.path(attempt)).await {
                Ok(file) => file,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
                Err(e) => return Err(LogError::backend(e)),
            };
            file.seek(SeekFrom::Start(offset))
                .await
                .map_err(LogError::backend)?;
            let mut out = Vec::new();
            file.take(max as u64)
                .read_to_end(&mut out)
                .await
                .map_err(LogError::backend)?;
            Ok(out)
        })
    }
}

/// Logs in an object store, as chunks named by the byte offset they end
/// at: `<prefix>/<run>/<task>/<try>/e<end, 20 digits>`. Object stores
/// can't append, and naming chunks by offset makes a repeated write (after
/// a crash) overwrite the same object with the same bytes; naming them by
/// their end lets a read from `offset` list only the chunks after it (the
/// first holds `offset`). Logs written before were named by their start
/// (`<start, 20 digits>`); those are listed whole.
pub struct ObjectStoreLogs {
    store: Arc<dyn ObjectStore>,
    prefix: ObjectPath,
}

struct Chunk {
    start: u64,
    len: u64,
    path: ObjectPath,
}

impl ObjectStoreLogs {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: ObjectPath) -> Self {
        Self { store, prefix }
    }

    /// `s3://bucket/prefix`, `gs://…`, `az://…`, `file:///path` or
    /// `memory:///`. Cloud credentials and settings come from the usual
    /// environment variables (`AWS_ACCESS_KEY_ID`, `AWS_REGION`, …).
    /// Cloud schemes need this crate's `aws`, `gcp` or `azure` feature.
    pub fn from_url(url: &str) -> Result<Self, LogError> {
        let parsed = url::Url::parse(url)
            .map_err(|e| LogError::Invalid(format!("invalid log store URL `{url}`: {e}")))?;
        let (store, prefix) = object_store::parse_url_opts(&parsed, std::env::vars())
            .map_err(|e| LogError::Invalid(format!("unsupported log store URL `{url}`: {e}")))?;
        Ok(Self::new(Arc::from(store), prefix))
    }

    fn dir(&self, a: &AttemptRef) -> ObjectPath {
        self.prefix
            .clone()
            .join(a.run_id.as_str())
            .join(a.task_id.as_str())
            .join(a.try_number.to_string().as_str())
    }

    /// The attempt's chunks that may hold bytes from `from` on, in order.
    async fn chunks(&self, a: &AttemptRef, from: u64) -> Result<Vec<Chunk>, LogError> {
        let dir = self.dir(a);
        let after = dir.clone().join(format!("e{from:020}").as_str());
        let listed = self.list(&dir, Some(&after)).await?;
        if listed.first().is_some_and(|c| c.start <= from) {
            return Ok(listed);
        }
        // Nothing holds `from` (the end so far, or a gap): unless the log
        // is an older one, whose first chunk is named `0…0`.
        let first = dir.clone().join(format!("{:020}", 0).as_str());
        match self.store.head(&first).await {
            Ok(_) => self.list(&dir, None).await,
            Err(object_store::Error::NotFound { .. }) => Ok(listed),
            Err(e) => Err(LogError::backend(e)),
        }
    }

    /// The chunks in `dir` (named after `after`, if given), in order.
    async fn list(
        &self,
        dir: &ObjectPath,
        after: Option<&ObjectPath>,
    ) -> Result<Vec<Chunk>, LogError> {
        let listing = match after {
            Some(after) => self.store.list_with_offset(Some(dir), after),
            None => self.store.list(Some(dir)),
        };
        let metas: Vec<_> = listing.try_collect().await.map_err(LogError::backend)?;
        let mut chunks: Vec<Chunk> = metas
            .into_iter()
            // Only direct children: `r1/t/1` must not see `r1/t/10/…`.
            .filter(|m| {
                m.location
                    .prefix_match(dir)
                    .is_some_and(|mut rest| rest.next().is_some() && rest.next().is_none())
            })
            .filter_map(|m| {
                let name = m.location.filename()?;
                let start = match name.strip_prefix('e') {
                    Some(end) => end.parse::<u64>().ok()?.checked_sub(m.size)?,
                    None => name.parse().ok()?,
                };
                Some(Chunk {
                    start,
                    len: m.size,
                    path: m.location,
                })
            })
            .collect();
        chunks.sort_by_key(|c| c.start);
        Ok(chunks)
    }
}

impl LogStore for ObjectStoreLogs {
    fn write<'a>(
        &'a self,
        attempt: &'a AttemptRef,
        offset: u64,
        bytes: &'a [u8],
    ) -> LogFuture<'a, ()> {
        Box::pin(async move {
            let end = offset.saturating_add(bytes.len() as u64);
            let path = self.dir(attempt).join(format!("e{end:020}").as_str());
            self.store
                .put(&path, PutPayload::from(bytes.to_vec()))
                .await
                .map_err(LogError::backend)?;
            Ok(())
        })
    }

    fn read<'a>(
        &'a self,
        attempt: &'a AttemptRef,
        offset: u64,
        max: usize,
    ) -> LogFuture<'a, Vec<u8>> {
        Box::pin(async move {
            let mut out = Vec::new();
            let mut at = offset;
            let mut left = max as u64;
            for chunk in self.chunks(attempt, offset).await? {
                let end = chunk.start + chunk.len;
                if left == 0 {
                    break;
                }
                if end <= at {
                    continue;
                }
                if chunk.start > at {
                    // A gap: the writer hasn't written that part yet.
                    break;
                }
                let from = at - chunk.start;
                let to = from.saturating_add(left).min(chunk.len);
                let bytes = self
                    .store
                    .get_range(&chunk.path, from..to)
                    .await
                    .map_err(LogError::backend)?;
                out.extend_from_slice(&bytes);
                at += to - from;
                left -= to - from;
            }
            Ok(out)
        })
    }
}

/// A [`LogStore`] for `url`: any object store URL (see
/// [`ObjectStoreLogs::from_url`]).
pub fn from_url(url: &str) -> Result<Arc<dyn LogStore>, LogError> {
    Ok(Arc::new(ObjectStoreLogs::from_url(url)?))
}
