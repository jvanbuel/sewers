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
