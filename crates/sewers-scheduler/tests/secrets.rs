//! Secret references reach the runner as references, and the attempt's
//! record says which (never a value: sewers never has one).

mod common;

use common::Env;
use sewers_core::{MetadataStore, RunState, SecretRef};

#[tokio::test]
async fn runners_get_references_and_attempts_record_them() {
    let env = Env::new();
    let dag = env.dag(
        "name: d\ntasks:\n\
         - { id: t, secrets: { DB_PASSWORD: { vault: 'kv/data/db#pw' }, API_KEY: { k8s: creds/api } }, run: { type: fake } }\n\
         - { id: plain, run: { type: fake } }\n",
    );
    let run_id = env.sched.create_run(&dag).await.unwrap();
    assert_eq!(env.sched.drive(&run_id).await.unwrap(), RunState::Success);
    let contexts = env.probe.contexts();
    let ctx = contexts.iter().find(|c| c.task_id == "t").unwrap();
    assert_eq!(
        ctx.secrets["DB_PASSWORD"],
        SecretRef::vault("kv/data/db#pw")
    );
    assert_eq!(ctx.secrets["API_KEY"], SecretRef::k8s("creds/api"));
    let plain = contexts.iter().find(|c| c.task_id == "plain").unwrap();
    assert!(plain.secrets.is_empty());

    let tasks = env.store().task_instances(&run_id).await.unwrap();
    assert_eq!(
        tasks["t"].dispatched_with.as_ref().unwrap()["secrets"],
        serde_json::json!({ "API_KEY": "k8s creds/api", "DB_PASSWORD": "vault kv/data/db#pw" })
    );
    assert!(
        tasks["plain"]
            .dispatched_with
            .as_ref()
            .unwrap()
            .get("secrets")
            .is_none()
    );
}
