//! Asset endpoints: listing assets, and external systems reporting
//! materializations.

use std::path::Path;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sewers_api::{ApiConfig, Auth};
use sewers_core::{
    AssetDef, ChangeKind, Dag, MemoryStore, MetadataStore, PartitionsDef, RunnerRegistry,
};
use tower::ServiceExt;

const TOKEN: &str = "t0ken";

struct Api {
    app: Router,
    store: MemoryStore,
}

impl Api {
    async fn new() -> Self {
        let store = MemoryStore::new();
        let orders = Dag::from_yaml_str(
            "name: orders\npartitions: { daily: { start: 2026-01-01 } }\ntasks:\n  - { id: t, outputs: [lake/orders], run: { type: empty } }\n",
            Path::new("/"),
            &RunnerRegistry::new(),
        )
        .unwrap();
        store.register_dag(orders.spec(), "s").await.unwrap();
        store
            .register_external_assets(&[
                AssetDef {
                    key: "lake/fx".into(),
                    partitions: Some(PartitionsDef::Daily {
                        start: "2026-01-01".into(),
                    }),
                    description: Some("Treasury rates".into()),
                    location: Some("s3://treasury/fx/{partition}/".into()),
                },
                AssetDef {
                    key: "ref/countries".into(),
                    partitions: None,
                    description: None,
                    location: None,
                },
            ])
            .await
            .unwrap();
        Self {
            app: sewers_api::router(store.clone(), ApiConfig::new(Auth::Token(TOKEN.into()))),
            store,
        }
    }

    async fn send(&self, req: Request<Body>) -> (StatusCode, Value) {
        let res = self.app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn post(&self, uri: &str, body: Value) -> (StatusCode, Value) {
        self.send(
            Request::post(uri)
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
    }
}

#[tokio::test]
async fn lists_assets_with_their_producers() {
    let api = Api::new().await;
    let (status, body) = api
        .send(
            Request::get("/api/v1/assets")
                .header(header::AUTHORIZATION, format!("Bearer {TOKEN}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        json!({ "assets": [
            { "key": "lake/fx", "producer": null, "partitions": "daily from 2026-01-01", "description": "Treasury rates", "location": "s3://treasury/fx/{partition}/" },
            { "key": "lake/orders", "producer": "orders", "partitions": "daily from 2026-01-01", "description": null, "location": null },
            { "key": "ref/countries", "producer": null, "partitions": null, "description": null, "location": null },
        ]})
    );
}

#[tokio::test]
async fn external_systems_report_materializations() {
    let api = Api::new().await;
    let head = api.store.change_head().await.unwrap();
    let (status, body) = api
        .post(
            "/api/v1/assets/lake%2Ffx/materializations",
            json!({ "partition": "2026-09-23", "by": "treasury-export" }),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["asset"], "lake/fx");
    assert_eq!(body["partition"], "2026-09-23");
    assert_eq!(body["by"], "treasury-export");
    let id = body["id"].as_u64().unwrap();
    let changes = api.store.changes_since(head.as_ref(), 10).await.unwrap();
    assert_eq!(
        changes[0].kind,
        ChangeKind::Materialized {
            asset: "lake/fx".into(),
            partition: Some("2026-09-23".into()),
            dag: None,
            id,
        }
    );
    // `by` defaults to "api"; unpartitioned assets take no partition.
    let (status, body) = api
        .post("/api/v1/assets/ref%2Fcountries/materializations", json!({}))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["by"], "api");
    assert_eq!(body["partition"], Value::Null);
}

#[tokio::test]
async fn rejects_bad_materialization_reports() {
    let api = Api::new().await;
    for (uri, body, want) in [
        (
            "/api/v1/assets/lake%2Fnope/materializations",
            json!({}),
            StatusCode::NOT_FOUND,
        ),
        // Written by a DAG: sewers records those itself.
        (
            "/api/v1/assets/lake%2Forders/materializations",
            json!({ "partition": "2026-09-23" }),
            StatusCode::CONFLICT,
        ),
        // Partitions must fit the asset.
        (
            "/api/v1/assets/lake%2Ffx/materializations",
            json!({}),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/api/v1/assets/lake%2Ffx/materializations",
            json!({ "partition": "yesterday" }),
            StatusCode::BAD_REQUEST,
        ),
        (
            "/api/v1/assets/ref%2Fcountries/materializations",
            json!({ "partition": "eu" }),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, problem) = api.post(uri, body.clone()).await;
        assert_eq!(status, want, "{uri} {body}: {problem}");
        assert_eq!(problem["status"], want.as_u16());
    }
    assert!(
        api.store
            .list_assets()
            .await
            .unwrap()
            .iter()
            .all(|a| a.key != "lake/nope")
    );
    // Anonymous callers can't report anything.
    let (status, _) = api
        .send(
            Request::post("/api/v1/assets/lake%2Ffx/materializations")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(r#"{"partition":"2026-09-23"}"#))
                .unwrap(),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}
