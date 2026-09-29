//! `GET /api/v1/runs/{run}/tasks/{task}/attempts/{try}/log`: an attempt's
//! log, a piece at a time or followed as Server-Sent Events.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use sewers_core::{AttemptRef, LogStore, TaskState};
use utoipa::{IntoParams, ToSchema};

use crate::auth::{Action, Principal, Resource};
use crate::error::{ApiError, ApiResult, Problem};
use crate::routes::AppState;
use crate::store::DynStore;

const DEFAULT_MAX: usize = 1 << 20;
const MAX_MAX: usize = 4 << 20;
/// How often a followed log is re-read.
const FOLLOW_POLL: Duration = Duration::from_millis(500);

#[derive(Debug, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct LogParams {
    /// Byte offset to start at (from a previous `X-Log-Next-Offset`).
    offset: Option<u64>,
    /// Most bytes to return (default 1 MiB, at most 4 MiB).
    max: Option<usize>,
    /// Stream the log as Server-Sent Events until the attempt ends.
    follow: Option<bool>,
}

/// A piece of a followed log (`event: log`); the stream closes with
/// `event: end` once the attempt has ended and everything was sent.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct LogChunk {
    /// Byte offset of `text` in the log.
    pub offset: u64,
    pub text: String,
}

/// Whether attempt `try_number` of `task` in `run` has ended (so its log
/// is complete), or `None` if it never started.
async fn attempt_ended(
    store: &dyn DynStore,
    run: &str,
    task: &str,
    try_number: u32,
) -> ApiResult<Option<bool>> {
    let instances = store.task_instances(run).await?;
    let Some(ti) = instances.get(task) else {
        return Ok(None);
    };
    if try_number == 0 || try_number > ti.try_number {
        return Ok(None);
    }
    Ok(Some(
        try_number < ti.try_number || ti.state != TaskState::Running,
    ))
}

/// An attempt's log from `offset`, as plain text. `X-Log-Next-Offset` is
/// where to continue; `X-Log-Complete: true` means the attempt has ended
/// and everything up to the next offset is all there is.
#[utoipa::path(get, path = "/api/v1/runs/{run}/tasks/{task}/attempts/{try}/log", tag = "runs",
    params(
        ("run" = String, Path, description = "Run id"),
        ("task" = String, Path, description = "Task id"),
        ("try" = u32, Path, description = "Attempt number (1-based)"),
        LogParams),
    responses(
        (status = OK, content_type = "text/plain", body = String,
            headers(("X-Log-Next-Offset" = u64), ("X-Log-Complete" = bool))),
        (status = OK, content_type = "text/event-stream", body = LogChunk,
            description = "With `follow=true`"),
        (status = NOT_FOUND, body = Problem),
        (status = NOT_IMPLEMENTED, body = Problem, description = "No log store configured")))]
pub(crate) async fn attempt_log(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
    session: axum::Extension<crate::auth::Origin>,
    Path((run_id, task, try_number)): Path<(String, String, u32)>,
    Query(params): Query<LogParams>,
) -> ApiResult<Response> {
    let run = state
        .store
        .get_run(&run_id)
        .await?
        .ok_or_else(|| ApiError::not_found(format!("run `{run_id}` not found")))?;
    state.authorize(&principal, Action::Read, Resource::Dag(run.dag_name))?;
    let logs = state.logs.clone().ok_or_else(|| {
        ApiError::new(
            StatusCode::NOT_IMPLEMENTED,
            "this API has no log store; start it with --log-store",
        )
    })?;
    let not_found = || {
        ApiError::not_found(format!(
            "attempt {try_number} of task `{task}` in run `{run_id}` has not started"
        ))
    };
    let attempt = AttemptRef::new(&run_id, &task, try_number);
    let offset = params.offset.unwrap_or(0);

    if params.follow.unwrap_or(false) {
        attempt_ended(&*state.store, &run_id, &task, try_number)
            .await?
            .ok_or_else(not_found)?;
        let caller = (state.clone(), principal.0, session.0);
        return Ok(follow(caller, logs, attempt, offset).into_response());
    }

    // State first: if the attempt had ended by now, its log was complete
    // before the bytes below are read.
    let ended = attempt_ended(&*state.store, &run_id, &task, try_number)
        .await?
        .ok_or_else(not_found)?;
    let max = params.max.unwrap_or(DEFAULT_MAX).min(MAX_MAX);
    let bytes = logs.read(&attempt, offset, max).await.map_err(|e| {
        tracing::error!("reading a log: {e}");
        ApiError::new(StatusCode::BAD_GATEWAY, "log storage error")
    })?;
    let next = offset + bytes.len() as u64;
    let mut res = bytes.into_response();
    let headers = res.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert("x-log-next-offset", HeaderValue::from(next));
    headers.insert(
        "x-log-complete",
        HeaderValue::from_static(if ended && bytes_all_read(max, next - offset) {
            "true"
        } else {
            "false"
        }),
    );
    Ok(res)
}

/// A short read means the end of what's stored was reached.
fn bytes_all_read(max: usize, read: u64) -> bool {
    read < max as u64
}

struct Follow {
    /// Who follows, with the session they opened it with: it ends with it.
    caller: (AppState, Principal, crate::auth::Origin),
    store: Arc<dyn DynStore>,
    logs: Arc<dyn LogStore>,
    attempt: AttemptRef,
    offset: u64,
    /// Bytes of an incomplete UTF-8 character held back for the next read.
    partial: Vec<u8>,
    done: bool,
}

impl Follow {
    /// The next event, or `None` after `end`.
    async fn next(&mut self) -> Option<Event> {
        loop {
            let (state, principal, session) = &self.caller;
            if self.done || !state.auth.still_valid(principal, session).await {
                return None;
            }
            let a = &self.attempt;
            let ended = match attempt_ended(&*self.store, &a.run_id, &a.task_id, a.try_number).await
            {
                Ok(ended) => ended.unwrap_or(true),
                Err(_) => false,
            };
            let at = self.offset + self.partial.len() as u64;
            let bytes = match self.logs.read(a, at, DEFAULT_MAX).await {
                Ok(bytes) => bytes,
                Err(e) => {
                    tracing::warn!("following a log: {e}");
                    tokio::time::sleep(FOLLOW_POLL).await;
                    continue;
                }
            };
            if !bytes.is_empty() {
                self.partial.extend_from_slice(&bytes);
                let valid = match std::str::from_utf8(&self.partial) {
                    Ok(_) => self.partial.len(),
                    Err(e) if e.error_len().is_none() && !ended => e.valid_up_to(),
                    // Invalid bytes, or the log ended mid-character.
                    Err(_) => self.partial.len(),
                };
                if valid > 0 {
                    let rest = self.partial.split_off(valid);
                    let text = String::from_utf8_lossy(&self.partial).into_owned();
                    let chunk = LogChunk {
                        offset: self.offset,
                        text,
                    };
                    self.offset += valid as u64;
                    self.partial = rest;
                    return Some(
                        Event::default()
                            .event("log")
                            .id(self.offset.to_string())
                            .json_data(chunk)
                            .expect("serialisable"),
                    );
                }
            }
            if ended && bytes.len() < DEFAULT_MAX {
                self.done = true;
                return Some(Event::default().event("end").data(self.offset.to_string()));
            }
            tokio::time::sleep(FOLLOW_POLL).await;
        }
    }
}

fn follow(
    caller: (AppState, Principal, crate::auth::Origin),
    logs: Arc<dyn LogStore>,
    attempt: AttemptRef,
    offset: u64,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let state = Follow {
        store: caller.0.store.clone(),
        caller,
        logs,
        attempt,
        offset,
        partial: Vec::new(),
        done: false,
    };
    let stream = futures_util::stream::unfold(state, |mut f| async move {
        let event = f.next().await?;
        Some((Ok(event), f))
    });
    Sse::new(stream).keep_alive(KeepAlive::default())
}
