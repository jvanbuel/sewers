//! `GET /api/v1/metrics`: Prometheus metrics from the store.

use std::path::Path;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use sewers_api::{ApiConfig, Auth};
use sewers_core::{
    BreakerSettings, Dag, DagSpec, MemoryStore, MetadataStore, PolicyRule, Pool, RunState,
    RunnerRegistry, User,
};
use tower::ServiceExt;

const ROOT: &str = "root-token";

fn dag(name: &str) -> DagSpec {
    Dag::from_yaml_str(
        &format!("name: {name}\ntasks:\n  - {{ id: t, run: {{ type: empty }} }}\n"),
        Path::new("/"),
        &RunnerRegistry::new(),
    )
    .unwrap()
    .spec()
    .clone()
}

async fn scrape(store: &MemoryStore, token: Option<&str>) -> (StatusCode, String, String) {
    let app = sewers_api::router(store.clone(), ApiConfig::new(Auth::Token(ROOT.into())));
    let mut req = Request::builder().uri("/api/v1/metrics");
    if let Some(token) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let res = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
    let status = res.status();
    let kind = res
        .headers()
        .get(header::CONTENT_TYPE)
        .map(|v| v.to_str().unwrap().to_owned())
        .unwrap_or_default();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, kind, String::from_utf8(body.to_vec()).unwrap())
}

/// The value of the sample `name{labels}`, if there is one.
fn sample(text: &str, series: &str) -> Option<f64> {
    text.lines()
        .find_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
        .map(|v| v.parse().unwrap())
}

#[tokio::test]
async fn metrics_describe_dags_runs_and_pools() {
    let store = MemoryStore::new();
    for name in ["a", "b"] {
        store.register_dag(&dag(name), "s").await.unwrap();
    }
    store.set_dag_paused("a", true).await.unwrap();
    store.create_run("a1", &dag("a")).await.unwrap();
    store.set_run_state("a1", RunState::Success).await.unwrap();
    let a1 = store.get_run("a1").await.unwrap().unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    store.create_run("a2", &dag("a")).await.unwrap();
    store.set_run_state("a2", RunState::Failed).await.unwrap();
    store.create_run("b1", &dag("b")).await.unwrap();
    store
        .set_pool(&Pool {
            name: "wh".into(),
            slots: 3,
            description: None,
            breaker: Some(BreakerSettings {
                failures: 2,
                window_secs: 60,
                cooldown_secs: 60,
                probe_timeout_secs: 60,
            }),
        })
        .await
        .unwrap();

    store.register_dag(&dag("gone"), "s").await.unwrap();
    store.set_dag_archived("gone", true).await.unwrap();
    let (status, kind, text) = scrape(&store, Some(ROOT)).await;
    assert!(
        !text.contains("\"gone\""),
        "archived DAGs have no metrics:\n{text}"
    );
    assert_eq!(status, StatusCode::OK, "{text}");
    assert!(kind.starts_with("text/plain; version=0.0.4"), "{kind}");
    for (series, value) in [
        (r#"sewers_dag_paused{dag="a"}"#, 1.0),
        (r#"sewers_dag_paused{dag="b"}"#, 0.0),
        (r#"sewers_dag_last_run_failed{dag="a"}"#, 1.0),
        (r#"sewers_runs_active{dag="b",state="running"}"#, 1.0),
        (r#"sewers_runs_active{dag="b",state="queued"}"#, 0.0),
        (r#"sewers_runs_active{dag="a",state="running"}"#, 0.0),
        (r#"sewers_pool_slots{pool="wh"}"#, 3.0),
        (r#"sewers_pool_slots_used{pool="wh"}"#, 0.0),
        (r#"sewers_pool_waiting{pool="wh"}"#, 0.0),
        (r#"sewers_pool_breaker_open{pool="wh"}"#, 0.0),
    ] {
        assert_eq!(sample(&text, series), Some(value), "{series} in\n{text}");
    }
    let ended = a1.ended_at.unwrap().timestamp_millis() as f64 / 1000.0;
    assert_eq!(
        sample(
            &text,
            r#"sewers_dag_last_success_timestamp_seconds{dag="a"}"#
        ),
        Some(ended)
    );
    // Nothing yet: no sample, rather than a misleading 0.
    assert_eq!(
        sample(
            &text,
            r#"sewers_dag_last_success_timestamp_seconds{dag="b"}"#
        ),
        None
    );
    assert_eq!(
        sample(&text, r#"sewers_dag_last_run_failed{dag="b"}"#),
        None
    );
    for name in [
        "sewers_dag_paused",
        "sewers_runs_active",
        "sewers_dag_last_success_timestamp_seconds",
        "sewers_pool_breaker_open",
    ] {
        assert!(text.contains(&format!("# TYPE {name} gauge\n")), "{name}");
        assert!(text.contains(&format!("# HELP {name} ")), "{name}");
    }
}

#[tokio::test]
async fn metrics_need_read_access_to_everything() {
    let store = MemoryStore::new();
    store.register_dag(&dag("team_a_x"), "s").await.unwrap();
    for (user, rules) in [
        ("vera", vec![("g", vec!["vera", "viewer"])]),
        ("team", vec![("p", vec!["team", "dag/team_a_*", "read"])]),
    ] {
        store
            .create_user(&User {
                name: user.into(),
                token_hash: sewers_core::token_hash(user),
                created_at: chrono::Utc::now(),
            })
            .await
            .unwrap();
        for (ptype, values) in rules {
            store
                .add_policy_rule(&PolicyRule {
                    ptype: ptype.into(),
                    values: values.into_iter().map(String::from).collect(),
                })
                .await
                .unwrap();
        }
    }
    assert_eq!(scrape(&store, None).await.0, StatusCode::UNAUTHORIZED);
    assert_eq!(scrape(&store, Some("vera")).await.0, StatusCode::OK);
    assert_eq!(scrape(&store, Some("team")).await.0, StatusCode::FORBIDDEN);
}
