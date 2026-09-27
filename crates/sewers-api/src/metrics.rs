//! `GET /api/v1/metrics`: Prometheus metrics, read from the store at each
//! scrape, so every API process reports the same, whole-system picture.

use std::fmt::Write;

use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use sewers_core::{BreakerState, RunQuery, RunState};

use crate::auth::{Action, Principal, Resource};
use crate::error::{ApiResult, Problem};
use crate::routes::AppState;

/// Runs read per page when counting active ones.
const PAGE: usize = 500;

/// Metrics in the Prometheus text format: per DAG whether it's paused, its
/// active runs, whether its latest finished run failed and when it last
/// succeeded; per pool its slots, use, waiting line and breaker. Needs
/// `read` on everything (a viewer's token, say).
#[utoipa::path(get, path = "/api/v1/metrics", tag = "meta",
    responses(
        (status = OK, content_type = "text/plain; version=0.0.4", body = String),
        (status = FORBIDDEN, body = Problem),
    ))]
pub(crate) async fn metrics(
    State(state): State<AppState>,
    principal: axum::Extension<Principal>,
) -> ApiResult<impl IntoResponse> {
    state.authorize(&principal, Action::Read, Resource::All)?;
    let mut out = Metrics::default();

    let dags: Vec<_> = state
        .store
        .list_dags()
        .await?
        .into_iter()
        .filter(|d| !d.archived)
        .collect();
    // (DAG, running?) -> how many.
    let mut active: std::collections::BTreeMap<(String, bool), u64> = Default::default();
    let mut query = RunQuery {
        states: vec![RunState::Queued, RunState::Running],
        limit: PAGE,
        ..RunQuery::default()
    };
    loop {
        let page = state.store.query_runs(query.clone()).await?;
        for run in page.runs {
            let running = run.state == RunState::Running;
            *active.entry((run.dag_name, running)).or_default() += 1;
        }
        match page.next {
            Some(next) => query.after = Some(next),
            None => break,
        }
    }

    out.help("sewers_dag_paused", "1 if the DAG is paused.");
    for d in &dags {
        out.sample(
            "sewers_dag_paused",
            &[("dag", &d.name)],
            f64::from(u8::from(d.paused)),
        );
    }
    out.help(
        "sewers_runs_active",
        "Runs of the DAG waiting to start (queued) or running.",
    );
    for d in &dags {
        for (running, label) in [(false, "queued"), (true, "running")] {
            let n = active.get(&(d.name.clone(), running)).copied().unwrap_or(0);
            out.sample(
                "sewers_runs_active",
                &[("dag", &d.name), ("state", label)],
                n as f64,
            );
        }
    }
    let mut failed = Vec::new();
    let mut succeeded = Vec::new();
    for d in &dags {
        let latest = |states: Vec<RunState>| RunQuery {
            dag: Some(d.name.clone()),
            states,
            limit: 1,
            ..RunQuery::default()
        };
        let finished = state
            .store
            .query_runs(latest(vec![RunState::Success, RunState::Failed]))
            .await?;
        if let Some(run) = finished.runs.first() {
            failed.push((d.name.as_str(), run.state == RunState::Failed));
        }
        let success = state
            .store
            .query_runs(latest(vec![RunState::Success]))
            .await?;
        if let Some(ended) = success.runs.first().and_then(|r| r.ended_at) {
            succeeded.push((d.name.as_str(), ended.timestamp_millis() as f64 / 1000.0));
        }
    }
    out.help(
        "sewers_dag_last_run_failed",
        "1 if the DAG's latest finished run failed (no sample before one finishes).",
    );
    for (dag, f) in failed {
        out.sample(
            "sewers_dag_last_run_failed",
            &[("dag", dag)],
            f64::from(u8::from(f)),
        );
    }
    out.help(
        "sewers_dag_last_success_timestamp_seconds",
        "When the DAG's latest successful run ended (no sample before one succeeds).",
    );
    for (dag, at) in succeeded {
        out.sample(
            "sewers_dag_last_success_timestamp_seconds",
            &[("dag", dag)],
            at,
        );
    }

    let pools = state.store.pools().await?;
    for (name, help) in [
        ("sewers_pool_slots", "The pool's size."),
        ("sewers_pool_slots_used", "Slots held by running tasks."),
        ("sewers_pool_waiting", "Tasks waiting for a slot."),
        (
            "sewers_pool_breaker_open",
            "1 while the pool's breaker holds its tasks back (open or half-open).",
        ),
    ] {
        out.help(name, help);
        for p in &pools {
            let value = match name {
                "sewers_pool_slots" => f64::from(p.pool.slots),
                "sewers_pool_slots_used" => f64::from(p.running),
                "sewers_pool_waiting" => f64::from(p.waiting),
                _ => f64::from(u8::from(!matches!(p.breaker, BreakerState::Closed))),
            };
            out.sample(name, &[("pool", &p.pool.name)], value);
        }
    }

    Ok((
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out.text,
    ))
}

#[derive(Default)]
struct Metrics {
    text: String,
}

impl Metrics {
    /// Starts a gauge.
    fn help(&mut self, name: &str, help: &str) {
        writeln!(self.text, "# HELP {name} {help}").unwrap();
        writeln!(self.text, "# TYPE {name} gauge").unwrap();
    }

    fn sample(&mut self, name: &str, labels: &[(&str, &str)], value: f64) {
        let labels: Vec<String> = labels
            .iter()
            .map(|(k, v)| format!("{k}=\"{}\"", escape(v)))
            .collect();
        writeln!(self.text, "{name}{{{}}} {value}", labels.join(",")).unwrap();
    }
}

/// A label value, escaped as the text format wants.
fn escape(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
