//! Who may do what: users, roles and policies (phase 8).

use std::path::Path;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sewers_api::{ApiConfig, Auth};
use sewers_core::{Dag, DagSpec, MemoryStore, MetadataStore, PolicyRule, RunnerRegistry, User};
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

fn rule(ptype: &str, values: &[&str]) -> PolicyRule {
    PolicyRule {
        ptype: ptype.into(),
        values: values.iter().map(|v| (*v).to_owned()).collect(),
    }
}

struct Api {
    app: Router,
    store: MemoryStore,
}

impl Api {
    /// Two DAGs, and users `alice` (viewer), `bob` (operator) and `carol`
    /// (team-a: read and trigger `team_a_*`), whose tokens are their names.
    async fn new() -> Self {
        let store = MemoryStore::new();
        for name in ["team_a_orders", "team_b_orders"] {
            store.register_dag(&dag(name), "s").await.unwrap();
            store
                .create_run(&format!("{name}__r1"), &dag(name))
                .await
                .unwrap();
        }
        for name in ["alice", "bob", "carol"] {
            store
                .create_user(&User {
                    name: name.into(),
                    token_hash: sewers_core::token_hash(name),
                    created_at: chrono::Utc::now(),
                })
                .await
                .unwrap();
        }
        for r in [
            rule("g", &["alice", "viewer"]),
            rule("g", &["bob", "operator"]),
            rule("g", &["carol", "team-a"]),
            rule("p", &["team-a", "dag/team_a_*", "read"]),
            rule("p", &["team-a", "dag/team_a_*", "trigger"]),
        ] {
            store.add_policy_rule(&r).await.unwrap();
        }
        Self {
            app: sewers_api::router(store.clone(), ApiConfig::new(Auth::Token(ROOT.into()))),
            store,
        }
    }

    async fn call(
        &self,
        token: &str,
        method: Method,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut req = Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {token}"));
        let body = match body {
            Some(b) => {
                req = req.header(header::CONTENT_TYPE, "application/json");
                Body::from(b.to_string())
            }
            None => Body::empty(),
        };
        let res = self
            .app
            .clone()
            .oneshot(req.body(body).unwrap())
            .await
            .unwrap();
        let status = res.status();
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    async fn get(&self, token: &str, uri: &str) -> (StatusCode, Value) {
        self.call(token, Method::GET, uri, None).await
    }

    async fn trigger(&self, token: &str, dag: &str) -> StatusCode {
        self.call(
            token,
            Method::POST,
            &format!("/api/v1/dags/{dag}/runs"),
            Some(json!({})),
        )
        .await
        .0
    }
}

fn names(list: &Value, field: &str, key: &str) -> Vec<String> {
    list[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x[key].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn unknown_tokens_are_refused() {
    let api = Api::new().await;
    let (status, _) = api.get("mallory", "/api/v1/dags").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn the_root_token_is_an_admin() {
    let api = Api::new().await;
    let (status, me) = api.get(ROOT, "/api/v1/me").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        me,
        json!({ "user": null, "kind": "root", "groups": [], "admin": true, "roles": [] })
    );
    let (status, _) = api.get(ROOT, "/api/v1/users").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        api.trigger(ROOT, "team_b_orders").await,
        StatusCode::ACCEPTED
    );
}

#[tokio::test]
async fn viewers_read_but_do_not_act() {
    let api = Api::new().await;
    let (_, me) = api.get("alice", "/api/v1/me").await;
    assert_eq!(
        me,
        json!({ "user": "alice", "kind": "service_account", "groups": [], "admin": false, "roles": ["viewer"] })
    );
    let (_, dags) = api.get("alice", "/api/v1/dags").await;
    assert_eq!(
        names(&dags, "dags", "name"),
        ["team_a_orders", "team_b_orders"]
    );
    let (_, detail) = api.get("alice", "/api/v1/dags/team_a_orders").await;
    assert_eq!(detail["allowed"], json!(["read"]));
    assert_eq!(
        api.trigger("alice", "team_a_orders").await,
        StatusCode::FORBIDDEN
    );
    let (status, _) = api
        .call(
            "alice",
            Method::PATCH,
            "/api/v1/dags/team_a_orders",
            Some(json!({ "paused": true })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = api.get("alice", "/api/v1/users").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn operators_act_but_do_not_manage_access() {
    let api = Api::new().await;
    assert_eq!(
        api.trigger("bob", "team_b_orders").await,
        StatusCode::ACCEPTED
    );
    let (_, detail) = api.get("bob", "/api/v1/dags/team_b_orders").await;
    assert_eq!(
        detail["allowed"],
        json!([
            "read",
            "materialize",
            "pause",
            "trigger",
            "backfill",
            "cancel",
            "clear",
            "mark"
        ])
    );
    let (status, _) = api.get("bob", "/api/v1/policies").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn custom_roles_see_and_act_on_their_dags_only() {
    let api = Api::new().await;
    let (_, dags) = api.get("carol", "/api/v1/dags").await;
    assert_eq!(names(&dags, "dags", "name"), ["team_a_orders"]);
    let (_, runs) = api.get("carol", "/api/v1/runs").await;
    assert_eq!(names(&runs, "runs", "run_id"), ["team_a_orders__r1"]);
    let (status, _) = api.get("carol", "/api/v1/dags/team_b_orders").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = api.get("carol", "/api/v1/runs/team_b_orders__r1").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(
        api.trigger("carol", "team_a_orders").await,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        api.trigger("carol", "team_b_orders").await,
        StatusCode::FORBIDDEN
    );
    let (_, detail) = api.get("carol", "/api/v1/dags/team_a_orders").await;
    assert_eq!(detail["allowed"], json!(["read", "trigger"]));
}

#[tokio::test]
async fn admins_manage_users_and_policies() {
    let api = Api::new().await;
    let (status, created) = api
        .call(
            ROOT,
            Method::POST,
            "/api/v1/users",
            Some(json!({ "name": "dave", "roles": ["viewer"] })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["name"], "dave");
    let token = created["token"].as_str().unwrap().to_owned();
    assert!(token.len() >= 32);
    // The token is never stored, only its hash.
    assert!(
        api.store
            .list_users()
            .await
            .unwrap()
            .iter()
            .all(|u| u.token_hash != token)
    );
    let (_, me) = api.get(&token, "/api/v1/me").await;
    assert_eq!(me["roles"], json!(["viewer"]));
    assert_eq!(
        api.trigger(&token, "team_a_orders").await,
        StatusCode::FORBIDDEN
    );

    let (status, _) = api
        .call(
            ROOT,
            Method::POST,
            "/api/v1/policies",
            Some(json!({ "ptype": "g", "values": ["dave", "operator"] })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    // Takes effect at once in this process.
    assert_eq!(
        api.trigger(&token, "team_a_orders").await,
        StatusCode::ACCEPTED
    );
    let (_, policies) = api.get(ROOT, "/api/v1/policies").await;
    assert!(
        policies["rules"]
            .as_array()
            .unwrap()
            .contains(&json!({ "ptype": "g", "values": ["dave", "operator"] }))
    );
    let (status, _) = api
        .call(
            ROOT,
            Method::DELETE,
            "/api/v1/policies",
            Some(json!({ "ptype": "g", "values": ["dave", "operator"] })),
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(
        api.trigger(&token, "team_a_orders").await,
        StatusCode::FORBIDDEN
    );

    let (_, users) = api.get(ROOT, "/api/v1/users").await;
    assert_eq!(
        names(&users, "users", "name"),
        ["alice", "bob", "carol", "dave"]
    );
    assert_eq!(users["users"][1]["roles"], json!(["operator"]));
    assert!(users["users"][0].get("token_hash").is_none());

    let (status, _) = api
        .call(ROOT, Method::DELETE, "/api/v1/users/dave", None)
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = api.get(&token, "/api/v1/me").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Bad requests.
    for (body, want) in [
        (
            json!({ "name": "alice", "roles": [] }),
            StatusCode::CONFLICT,
        ),
        (
            json!({ "name": "admin", "roles": [] }),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({ "name": "has space", "roles": [] }),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let (status, _) = api
            .call(ROOT, Method::POST, "/api/v1/users", Some(body.clone()))
            .await;
        assert_eq!(status, want, "{body}");
    }
    let (status, _) = api
        .call(
            ROOT,
            Method::POST,
            "/api/v1/policies",
            Some(json!({ "ptype": "p", "values": ["x"] })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn sessions_belong_to_a_user_and_end_with_them() {
    let api = Api::new().await;
    let res = api
        .app
        .clone()
        .oneshot(
            Request::post("/api/v1/auth/session")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "token": "carol" }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NO_CONTENT);
    let cookie = res.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned();
    let with_cookie = |uri: &str| {
        Request::get(uri)
            .header(header::COOKIE, cookie.clone())
            .body(Body::empty())
            .unwrap()
    };
    let res = api
        .app
        .clone()
        .oneshot(with_cookie("/api/v1/me"))
        .await
        .unwrap();
    let me: Value =
        serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(me["user"], "carol");

    let (status, _) = api
        .call(ROOT, Method::DELETE, "/api/v1/users/carol", None)
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let res = api
        .app
        .clone()
        .oneshot(with_cookie("/api/v1/me"))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn rules_changed_elsewhere_apply_within_a_second_or_so() {
    let api = Api::new().await;
    assert_eq!(
        api.trigger("alice", "team_a_orders").await,
        StatusCode::FORBIDDEN
    );
    // Another process (e.g. the CLI) grants alice more.
    api.store
        .add_policy_rule(&rule("g", &["alice", "operator"]))
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if api.trigger("alice", "team_a_orders").await == StatusCode::ACCEPTED {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the new rule never applied"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn users_see_only_the_assets_they_may_read() {
    let api = Api::new().await;
    let def = |key: &str| sewers_core::AssetDef {
        key: key.into(),
        partitions: None,
        description: None,
        location: None,
    };
    api.store
        .register_external_assets(&[def("lake/team_a/fx"), def("lake/team_b/fx")])
        .await
        .unwrap();
    api.store
        .add_policy_rule(&rule("p", &["team-a", "asset/lake/team_a/*", "read"]))
        .await
        .unwrap();
    let (_, assets) = api.get("alice", "/api/v1/assets").await;
    assert_eq!(
        names(&assets, "assets", "key"),
        ["lake/team_a/fx", "lake/team_b/fx"]
    );
    // Rules added straight to the store apply within a second or so.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let (_, assets) = api.get("carol", "/api/v1/assets").await;
    assert_eq!(names(&assets, "assets", "key"), ["lake/team_a/fx"]);
    let (status, _) = api.get("carol", "/api/v1/assets/lake%2Fteam_b%2Ffx").await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn pools_are_read_by_everyone_and_managed_by_admins() {
    let api = Api::new().await;
    let put = |token: &'static str, name: &'static str, body: Value| {
        let api = &api;
        async move {
            api.call(
                token,
                Method::PUT,
                &format!("/api/v1/pools/{name}"),
                Some(body),
            )
            .await
        }
    };
    let (status, pool) = put(
        ROOT,
        "warehouse",
        json!({"slots": 4, "description": "the DW"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{pool}");
    assert_eq!(
        pool,
        json!({"name": "warehouse", "slots": 4, "description": "the DW", "running": 0, "waiting": 0})
    );
    // Resizing keeps the pool.
    assert_eq!(
        put(ROOT, "warehouse", json!({"slots": 6})).await.0,
        StatusCode::OK
    );

    for reader in ["alice", "bob", ROOT] {
        let (status, list) = api.get(reader, "/api/v1/pools").await;
        assert_eq!(status, StatusCode::OK, "{reader}: {list}");
        assert_eq!(names(&list, "pools", "name"), ["warehouse"]);
        assert_eq!(list["pools"][0]["slots"], 6);
    }
    // A role limited to some DAGs doesn't see the shared pools.
    assert_eq!(
        api.get("carol", "/api/v1/pools").await.0,
        StatusCode::FORBIDDEN
    );
    // Only admins change them.
    for user in ["alice", "bob"] {
        assert_eq!(
            put(user, "api", json!({"slots": 1})).await.0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            api.call(user, Method::DELETE, "/api/v1/pools/warehouse", None)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        put(ROOT, "no%20spaces", json!({"slots": 1})).await.0,
        StatusCode::BAD_REQUEST
    );
    assert!(
        put(ROOT, "neg", json!({"slots": -1}))
            .await
            .0
            .is_client_error()
    );

    let delete = api
        .call(ROOT, Method::DELETE, "/api/v1/pools/warehouse", None)
        .await;
    assert_eq!(delete.0, StatusCode::NO_CONTENT);
    let again = api
        .call(ROOT, Method::DELETE, "/api/v1/pools/warehouse", None)
        .await;
    assert_eq!(again.0, StatusCode::NOT_FOUND);
    assert!(api.store.pools().await.unwrap().is_empty());
}

#[tokio::test]
async fn pool_breakers_are_set_and_shown() {
    let api = Api::new().await;
    let breaker =
        json!({"failures": 5, "window_secs": 600, "cooldown_secs": 30, "probe_timeout_secs": 3600});
    let (status, pool) = api
        .call(
            ROOT,
            Method::PUT,
            "/api/v1/pools/warehouse",
            Some(json!({"slots": 4, "breaker": breaker})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{pool}");
    assert_eq!(
        pool["breaker"],
        json!({"failures": 5, "window_secs": 600, "cooldown_secs": 30,
               "probe_timeout_secs": 3600, "state": {"state": "closed"}})
    );
    // A breaker that can't trip, or trips on nothing, is refused.
    for bad in [
        json!({"failures": 0, "window_secs": 600, "cooldown_secs": 30, "probe_timeout_secs": 60}),
        json!({"failures": 1, "window_secs": 0, "cooldown_secs": 30, "probe_timeout_secs": 60}),
    ] {
        let (status, body) = api
            .call(
                ROOT,
                Method::PUT,
                "/api/v1/pools/warehouse",
                Some(json!({"slots": 4, "breaker": bad})),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
    // Setting it without one removes it.
    let (_, pool) = api
        .call(
            ROOT,
            Method::PUT,
            "/api/v1/pools/warehouse",
            Some(json!({"slots": 4})),
        )
        .await;
    assert!(pool.get("breaker").is_none(), "{pool}");
}
