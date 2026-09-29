use sewers_core::conformance::logs;
use sewers_core::{AttemptRef, LogStore};
use sewers_logs::{LocalLogs, ObjectStoreLogs, from_url};

#[tokio::test]
async fn local_logs_conform() {
    let dir = tempfile::tempdir().unwrap();
    let mut n = 0;
    logs::run_all(|| {
        n += 1;
        let store = LocalLogs::new(dir.path().join(n.to_string()));
        async { store }
    })
    .await;
}

#[tokio::test]
async fn local_logs_are_the_schedulers_attempt_files() {
    // Where the scheduler has runners write: <logs>/<run>/<task>/attempt-<n>.log
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("r1").join("t").join("attempt-2.log");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, "from the runner\n").unwrap();
    let logs = LocalLogs::new(dir.path());
    let read = logs
        .read(&AttemptRef::new("r1", "t", 2), 5, 100)
        .await
        .unwrap();
    assert_eq!(read, b"the runner\n");
}

#[tokio::test]
async fn object_store_logs_conform_in_memory() {
    logs::run_all(|| async { ObjectStoreLogs::from_url("memory:///logs").unwrap() }).await;
}

#[tokio::test]
async fn object_store_logs_conform_on_a_shared_filesystem() {
    let dir = tempfile::tempdir().unwrap();
    let mut n = 0;
    logs::run_all(|| {
        n += 1;
        let url = format!("file://{}/{n}", dir.path().display());
        std::fs::create_dir_all(dir.path().join(n.to_string())).unwrap();
        let store = ObjectStoreLogs::from_url(&url).unwrap();
        async { store }
    })
    .await;
}

#[test]
fn urls_pick_the_backend() {
    assert!(from_url("memory:///x").is_ok());
    assert!(from_url("file:///tmp/sewers-logs").is_ok());
    let err = from_url("nope://x").err().unwrap();
    assert!(err.to_string().contains("nope://x"), "{err}");
    assert!(from_url("not a url").is_err());
}

#[tokio::test]
async fn following_a_long_log_lists_only_its_last_chunks() {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::throttle::{ThrottleConfig, ThrottledStore};

    // Listing costs 2ms an object: listing all 300 chunks, 600ms.
    let store = ThrottledStore::new(
        InMemory::new(),
        ThrottleConfig {
            wait_list_per_entry: Duration::from_millis(2),
            ..Default::default()
        },
    );
    let logs = ObjectStoreLogs::new(Arc::new(store), ObjectPath::from("logs"));
    let a = AttemptRef::new("r1", "t", 1);
    let mut at = 0u64;
    for i in 0..300 {
        let line = format!("line {i:03}\n");
        logs.write(&a, at, line.as_bytes()).await.unwrap();
        at += line.len() as u64;
    }
    let started = Instant::now();
    assert_eq!(logs.read(&a, at, 1000).await.unwrap(), b"");
    assert_eq!(logs.read(&a, at - 9, 1000).await.unwrap(), b"line 299\n");
    assert_eq!(logs.read(&a, at - 4, 1000).await.unwrap(), b"299\n");
    assert!(
        started.elapsed() < Duration::from_millis(300),
        "{:?}",
        started.elapsed()
    );
    let all = logs.read(&a, 0, 1 << 20).await.unwrap();
    assert_eq!(String::from_utf8(all).unwrap().lines().count(), 300);
}

#[tokio::test]
async fn logs_written_before_chunks_were_named_by_their_end_still_read() {
    use std::sync::Arc;

    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStoreExt, PutPayload};

    let store = Arc::new(InMemory::new());
    // Chunks named by where they start, as older versions wrote them.
    for (start, text) in [(0u64, "hello "), (6, "from "), (11, "before\n")] {
        let path = ObjectPath::from(format!("logs/r1/t/1/{start:020}"));
        store.put(&path, PutPayload::from(text)).await.unwrap();
    }
    let logs = ObjectStoreLogs::new(store, ObjectPath::from("logs"));
    let a = AttemptRef::new("r1", "t", 1);
    assert_eq!(logs.read(&a, 0, 100).await.unwrap(), b"hello from before\n");
    assert_eq!(logs.read(&a, 8, 100).await.unwrap(), b"om before\n");
    assert_eq!(logs.read(&a, 18, 100).await.unwrap(), b"");
    // A scheduler of this version carries on where the log ends.
    logs.write(&a, 18, b"and after\n").await.unwrap();
    assert_eq!(
        logs.read(&a, 11, 100).await.unwrap(),
        b"before\nand after\n"
    );
    assert_eq!(logs.read(&a, 18, 100).await.unwrap(), b"and after\n");
}
