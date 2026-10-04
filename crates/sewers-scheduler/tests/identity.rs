//! Tokens for attempts: with an identity in the environment, every attempt
//! gets credentials whose claims come from the stored run and DAG, signed
//! with the store's newest key, which every scheduler sharing the store
//! uses.

mod common;

use common::Env;
use jsonwebtoken::{Algorithm, DecodingKey, Validation, jwk::Jwk};
use sewers_core::{IdentityConfig, KeyAddition, MetadataStore, RunState};
use sewers_scheduler::Scheduler;

fn config() -> IdentityConfig {
    serde_yaml_ng::from_str(
        "issuer: https://sewers.example.com\naws: { role: \"arn:aws:iam::1:role/sewers-{dag}\" }\n",
    )
    .unwrap()
}

/// The claims of `token`, checked against the store's keys.
async fn verified(store: &impl MetadataStore, token: &str) -> serde_json::Value {
    let kid = jsonwebtoken::decode_header(token).unwrap().kid.unwrap();
    let keys = store.identity_keys().await.unwrap();
    let key = keys.iter().find(|k| k.kid == kid).expect("a published key");
    let jwk: Jwk = serde_json::from_value(key.public_jwk.clone()).unwrap();
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_audience(&["https://sewers.example.com"]);
    validation.set_issuer(&["https://sewers.example.com"]);
    jsonwebtoken::decode::<serde_json::Value>(
        token,
        &DecodingKey::from_jwk(&jwk).unwrap(),
        &validation,
    )
    .unwrap()
    .claims
}

fn token_of(ctx: &sewers_core::TaskContext) -> String {
    let creds = ctx.identity.as_ref().expect("an identity");
    creds.files("/x", chrono::Utc::now()).unwrap()["token.jwt"].clone()
}

#[tokio::test]
async fn attempts_get_tokens_saying_what_the_store_says_they_are() {
    let env = Env::new();
    let sched =
        Scheduler::new(env.store().clone(), env.registry.clone(), "/logs").with_identity(config());
    let dag = env.dag(
        "name: orders\ndefaults: { retries: 1, retry_delay: 0 }\ntasks:\n\
         - { id: load, outputs: [lake/orders], run: { type: fake } }\n\
         - { id: report, depends_on: [load], run: { type: fake, fail_times: 1 } }\n",
    );
    env.store().register_dag(dag.spec(), "test").await.unwrap();
    let run_id = sched.create_run(&dag).await.unwrap();
    assert_eq!(sched.drive(&run_id).await.unwrap(), RunState::Success);

    let contexts = env.probe.contexts();
    assert_eq!(contexts.len(), 3);
    // One key, made by the first scheduler that needed one.
    assert_eq!(env.store().identity_keys().await.unwrap().len(), 1);
    for ctx in &contexts {
        let claims = verified(env.store(), &token_of(ctx)).await;
        assert_eq!(claims["sub"], format!("dag:orders:task:{}", ctx.task_id));
        assert_eq!(claims["dag"], "orders");
        assert_eq!(claims["task"], ctx.task_id.as_str());
        assert_eq!(claims["run"], run_id.as_str());
        assert_eq!(claims["try"], ctx.try_number);
        assert_eq!(claims["attempt"], ctx.attempt_id());
        let outputs = if ctx.task_id == "load" {
            vec!["lake/orders"]
        } else {
            vec![]
        };
        assert_eq!(claims["outputs"], serde_json::json!(outputs));
        let env: std::collections::BTreeMap<_, _> = ctx
            .identity
            .as_ref()
            .unwrap()
            .env("/x")
            .into_iter()
            .collect();
        assert_eq!(env["AWS_ROLE_ARN"], "arn:aws:iam::1:role/sewers-orders");
    }
    // The second attempt of `report` is try 2.
    assert!(
        contexts
            .iter()
            .any(|c| c.task_id == "report" && c.try_number == 2)
    );

    // What the attempt was dispatched with says who it was, not its tokens.
    let tasks = env.store().task_instances(&run_id).await.unwrap();
    let identity = &tasks["load"].dispatched_with.as_ref().unwrap()["identity"];
    assert_eq!(identity["subject"], "dag:orders:task:load");
    assert_eq!(identity["issuer"], "https://sewers.example.com");
    assert_eq!(identity["aws_role"], "arn:aws:iam::1:role/sewers-orders");
}

#[tokio::test]
async fn schedulers_sharing_a_store_sign_with_its_newest_key() {
    let env = Env::new();
    let dag = env.dag("name: d\ntasks:\n  - { id: t, run: { type: fake } }\n");
    let kid_of = |ctx: &sewers_core::TaskContext| {
        jsonwebtoken::decode_header(token_of(ctx))
            .unwrap()
            .kid
            .unwrap()
    };
    let mut kids = Vec::new();
    for owner in ["a", "b"] {
        let sched = env
            .scheduler(owner, std::time::Duration::from_secs(30))
            .with_identity(config());
        let run_id = sched.create_run(&dag).await.unwrap();
        sched.drive(&run_id).await.unwrap();
        kids.push(kid_of(env.probe.contexts().last().unwrap()));
    }
    assert_eq!(kids[0], kids[1]);

    // Rotated: the new key signs from the next attempt on, and the old one
    // stays published for the tokens it signed.
    let new = sewers_identity::generate_key().unwrap();
    let keys = env
        .store()
        .add_identity_key(new.clone(), KeyAddition::Rotate)
        .await
        .unwrap();
    assert_eq!(keys.len(), 2);
    let sched = env
        .scheduler("c", std::time::Duration::from_secs(30))
        .with_identity(config());
    let run_id = sched.create_run(&dag).await.unwrap();
    sched.drive(&run_id).await.unwrap();
    let ctx = env.probe.contexts().last().unwrap().clone();
    assert_eq!(kid_of(&ctx), new.kid);
    verified(env.store(), &token_of(&ctx)).await;
}

#[tokio::test]
async fn without_an_identity_attempts_get_none() {
    let env = Env::new();
    let dag = env.dag("name: d\ntasks:\n  - { id: t, run: { type: fake } }\n");
    let run_id = env.sched.create_run(&dag).await.unwrap();
    env.sched.drive(&run_id).await.unwrap();
    assert!(env.probe.contexts()[0].identity.is_none());
    assert!(env.store().identity_keys().await.unwrap().is_empty());
    let tasks = env.store().task_instances(&run_id).await.unwrap();
    assert!(
        tasks["t"]
            .dispatched_with
            .as_ref()
            .unwrap()
            .get("identity")
            .is_none()
    );
}
