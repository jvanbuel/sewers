//! `GET /api/v1/events`: the store's change feed as Server-Sent Events.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::response::sse::{Event, KeepAlive, Sse};
use futures_util::Stream;
use serde::Deserialize;
use sewers_core::ChangeCursor;
use utoipa::IntoParams;

use crate::auth::{Action, Principal};
use crate::dto::{ChangeData, ChangeEvent, Hello};
use crate::error::{ApiError, ApiResult, Problem};
use crate::routes::AppState;
use crate::store::DynStore;

/// Changes read per store query.
const BATCH: usize = 200;
/// Longest wait for a wake-up before re-reading anyway (wake-ups are hints).
const POLL: Duration = Duration::from_secs(15);
/// How often an open stream checks that its caller's session still holds.
pub(crate) const SESSION_CHECK: Duration = Duration::from_secs(1);

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct EventsParams {
    /// Resume after this cursor (an event id); `Last-Event-ID` wins.
    after: Option<String>,
}

fn parse_cursor(s: &str) -> ApiResult<ChangeCursor> {
    s.trim()
        .parse()
        .map_err(|_| ApiError::bad_request(format!("invalid cursor `{s}`")))
}

/// Changes as they happen. Without a cursor the stream starts now with a
/// `hello` event naming the current cursor; with one (`Last-Event-ID`, as
/// browsers send on reconnect, or `after`) it continues from there.
#[utoipa::path(get, path = "/api/v1/events", tag = "events", params(EventsParams),
    responses(
        (status = OK, content_type = "text/event-stream", body = ChangeEvent,
            description = "One event per change; the first is a `hello` (`Hello`) when no cursor was given"),
        (status = BAD_REQUEST, body = Problem)))]
pub(crate) async fn events(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    session: axum::Extension<crate::auth::Origin>,
    headers: HeaderMap,
    Query(params): Query<EventsParams>,
) -> ApiResult<Sse<impl Stream<Item = Result<Event, Infallible>>>> {
    let resume = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .or(params.after);
    let mut pending = VecDeque::new();
    let cursor = match resume {
        Some(c) => parse_cursor(&c)?,
        None => {
            let head = state
                .store
                .change_head()
                .await?
                .unwrap_or(ChangeCursor { seq: 0 });
            let hello = Hello {
                cursor: head.to_string(),
            };
            pending.push_back(
                Event::default()
                    .event("hello")
                    .id(head.to_string())
                    .json_data(hello)
                    .expect("serialisable"),
            );
            head
        }
    };
    let feed = Feed {
        state: state.clone(),
        principal: principal.0,
        session: session.0,
        store: state.store.clone(),
        cursor,
        pending,
    };
    let stream = futures_util::stream::unfold(feed, |mut feed| async move {
        let event = feed.next().await?;
        Some((Ok(event), feed))
    });
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

struct Feed {
    /// To check what the caller may read, as rules change.
    state: AppState,
    principal: Principal,
    /// The session the stream was opened with: it ends with it.
    session: crate::auth::Origin,
    store: Arc<dyn DynStore>,
    cursor: ChangeCursor,
    pending: VecDeque<Event>,
}

impl Feed {
    async fn still_valid(&self) -> bool {
        self.state
            .auth
            .still_valid(&self.principal, &self.session)
            .await
    }

    /// The next event, or `None` once the caller's session has ended
    /// (expired, signed out at the provider, or its user deleted).
    async fn next(&mut self) -> Option<Event> {
        loop {
            if !self.still_valid().await {
                return None;
            }
            if let Some(event) = self.pending.pop_front() {
                return Some(event);
            }
            match self.store.changes_since(Some(&self.cursor), BATCH).await {
                Ok(changes) if !changes.is_empty() => {
                    for change in changes {
                        self.cursor = change.cursor;
                        let Some(data) = ChangeData::of(change.kind) else {
                            continue;
                        };
                        let readable =
                            self.state
                                .auth
                                .allows(&self.principal, Action::Read, &data.resource());
                        if !readable {
                            continue;
                        }
                        let name = data.name();
                        let event = ChangeEvent {
                            cursor: change.cursor.to_string(),
                            at: change.at,
                            change: data,
                        };
                        self.pending.push_back(
                            Event::default()
                                .event(name)
                                .id(change.cursor.to_string())
                                .json_data(event)
                                .expect("serialisable"),
                        );
                    }
                }
                Ok(_) => {
                    // Wait for news, looking at the session every second.
                    let store = self.store.clone();
                    let cursor = self.cursor;
                    let news = store.wait_for_changes(Some(&cursor));
                    tokio::pin!(news);
                    let until = tokio::time::Instant::now() + POLL;
                    while tokio::time::Instant::now() < until {
                        tokio::select! {
                            _ = &mut news => break,
                            () = tokio::time::sleep(SESSION_CHECK) => {
                                if !self.still_valid().await {
                                    return None;
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!("event stream cannot read the change feed: {e}");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }
}
