//! [`ChangeSignal`]: wake-ups for the change feed of an in-process store,
//! without depending on an async runtime.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use crate::store::ChangeCursor;

/// Tracks the newest change cursor of a store whose writes all go through
/// this process, and wakes waiters when it moves.
#[derive(Clone, Default)]
pub struct ChangeSignal {
    inner: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    head: Option<ChangeCursor>,
    waiters: Vec<Waker>,
}

impl ChangeSignal {
    pub fn new(head: Option<ChangeCursor>) -> Self {
        let signal = Self::default();
        signal.lock().head = head;
        signal
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Records that changes up to `head` are committed, waking waiters.
    pub fn advance(&self, head: ChangeCursor) {
        let waiters = {
            let mut state = self.lock();
            if state.head.is_some_and(|h| h >= head) {
                return;
            }
            state.head = Some(head);
            std::mem::take(&mut state.waiters)
        };
        for waker in waiters {
            waker.wake();
        }
    }

    /// Resolves once the head is past `after`.
    pub fn wait(&self, after: Option<ChangeCursor>) -> impl Future<Output = ()> + Send + 'static {
        Wait {
            signal: self.clone(),
            after,
        }
    }
}

struct Wait {
    signal: ChangeSignal,
    after: Option<ChangeCursor>,
}

impl Future for Wait {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.signal.lock();
        let ahead = match (state.head, self.after) {
            (Some(head), Some(after)) => head > after,
            (Some(_), None) => true,
            (None, _) => false,
        };
        if ahead {
            return Poll::Ready(());
        }
        if !state.waiters.iter().any(|w| w.will_wake(cx.waker())) {
            state.waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(seq: u64) -> ChangeCursor {
        ChangeCursor { seq }
    }

    #[tokio::test]
    async fn wakes_waiters_when_the_head_moves_past_them() {
        let signal = ChangeSignal::new(Some(at(3)));
        // Already past: immediate.
        signal.wait(Some(at(2))).await;
        signal.wait(None).await;

        let waiting = tokio::spawn(signal.wait(Some(at(3))));
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        signal.advance(at(3)); // not past
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        signal.advance(at(4));
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .expect("woken")
            .unwrap();
    }

    #[tokio::test]
    async fn an_empty_feed_waits_for_its_first_change() {
        let signal = ChangeSignal::new(None);
        let waiting = tokio::spawn(signal.wait(None));
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        signal.advance(at(1));
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .expect("woken")
            .unwrap();
    }
}
