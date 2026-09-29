//! The executable [`LogStore`] contract.

use std::future::Future;

use crate::logs::{AttemptRef, LogStore};

/// Runs every case, each against a fresh store from `fresh`.
pub async fn run_all<L, F, Fut>(mut fresh: F)
where
    L: LogStore,
    F: FnMut() -> Fut,
    Fut: Future<Output = L>,
{
    unknown_attempts_have_empty_logs(fresh().await).await;
    reads_back_what_was_written(fresh().await).await;
    reads_from_any_offset_up_to_max(fresh().await).await;
    repeating_a_write_is_harmless(fresh().await).await;
    keeps_attempts_apart(fresh().await).await;
    handles_large_writes(fresh().await).await;
}

fn attempt(run: &str, task: &str, try_number: u32) -> AttemptRef {
    AttemptRef::new(run, task, try_number)
}

async fn text(store: &impl LogStore, a: &AttemptRef, offset: u64, max: usize) -> String {
    String::from_utf8(store.read(a, offset, max).await.unwrap()).unwrap()
}

async fn unknown_attempts_have_empty_logs(store: impl LogStore) {
    let a = attempt("r1", "t", 1);
    assert!(store.read(&a, 0, 100).await.unwrap().is_empty());
    assert!(store.read(&a, 50, 100).await.unwrap().is_empty());
}

async fn reads_back_what_was_written(store: impl LogStore) {
    let a = attempt("r1", "t", 1);
    store.write(&a, 0, b"hello ").await.unwrap();
    assert_eq!(text(&store, &a, 0, 100).await, "hello ");
    store.write(&a, 6, b"world\n").await.unwrap();
    store.write(&a, 12, b"bye\n").await.unwrap();
    assert_eq!(text(&store, &a, 0, 100).await, "hello world\nbye\n");
}

async fn reads_from_any_offset_up_to_max(store: impl LogStore) {
    let a = attempt("r1", "t", 1);
    store.write(&a, 0, b"0123").await.unwrap();
    store.write(&a, 4, b"4567").await.unwrap();
    store.write(&a, 8, b"89").await.unwrap();
    assert_eq!(text(&store, &a, 2, 100).await, "23456789");
    // Across write boundaries, stopping at `max`.
    assert_eq!(text(&store, &a, 3, 4).await, "3456");
    assert_eq!(text(&store, &a, 8, 1).await, "8");
    assert_eq!(text(&store, &a, 10, 100).await, "");
    assert_eq!(text(&store, &a, 99, 100).await, "");
    assert_eq!(text(&store, &a, 0, 0).await, "");
    // No limit, from inside a write.
    assert_eq!(text(&store, &a, 5, usize::MAX).await, "56789");
}

async fn repeating_a_write_is_harmless(store: impl LogStore) {
    // A writer that crashed after writing, but before recording that it
    // had, writes the same bytes again.
    let a = attempt("r1", "t", 1);
    store.write(&a, 0, b"abc").await.unwrap();
    store.write(&a, 3, b"def").await.unwrap();
    store.write(&a, 3, b"def").await.unwrap();
    store.write(&a, 6, b"g").await.unwrap();
    assert_eq!(text(&store, &a, 0, 100).await, "abcdefg");
}

async fn keeps_attempts_apart(store: impl LogStore) {
    // Prefixes of each other, so prefix scans must not bleed across.
    let keys = [
        attempt("r1", "t", 1),
        attempt("r1", "t", 2),
        attempt("r1", "t", 10),
        attempt("r1", "t2", 1),
        attempt("r10", "t", 1),
    ];
    for (i, a) in keys.iter().enumerate() {
        store
            .write(a, 0, format!("log {i}").as_bytes())
            .await
            .unwrap();
    }
    for (i, a) in keys.iter().enumerate() {
        assert_eq!(text(&store, a, 0, 100).await, format!("log {i}"), "{a:?}");
    }
}

async fn handles_large_writes(store: impl LogStore) {
    let a = attempt("r1", "big", 1);
    let first: Vec<u8> = (0..3_000_000u32).map(|i| b'a' + (i % 26) as u8).collect();
    store.write(&a, 0, &first).await.unwrap();
    store.write(&a, first.len() as u64, b"END").await.unwrap();
    let tail = store.read(&a, first.len() as u64 - 2, 100).await.unwrap();
    assert_eq!(tail.len(), 5);
    assert_eq!(&tail[2..], b"END");
    let all = store.read(&a, 0, usize::MAX).await.unwrap();
    assert_eq!(all.len(), first.len() + 3);
    assert_eq!(&all[..first.len()], &first[..]);
}
