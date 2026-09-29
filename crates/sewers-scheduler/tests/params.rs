//! Run params: a run keeps the values it was given, and the defaults of the
//! rest, and its tasks see them.

mod common;

use std::collections::BTreeMap;

use common::{Env, task};
use sewers_core::{MetadataStore, RunState};
use sewers_scheduler::SchedulerError;

fn params(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn dag_yaml(schedule: &str) -> String {
    format!(
        "name: p\n{schedule}params:\n  days: {{ default: 7 }}\n  mode: {{ default: incremental, allowed: [incremental, full] }}\ntasks:\n{}",
        task("a", &[], "")
    )
}

#[tokio::test]
async fn tasks_see_the_params_their_run_was_given() {
    let env = Env::new();
    let dag = env.dag(&dag_yaml(""));
    let run_id = env
        .sched
        .create_run_with_params(&dag, None, &params(&[("mode", "full")]))
        .await
        .unwrap();
    assert_eq!(env.sched.drive(&run_id).await.unwrap(), RunState::Success);
    let ctx = &env.probe.contexts()[0];
    assert_eq!(ctx.params, params(&[("days", "7"), ("mode", "full")]));
    let run = env.store().get_run(&run_id).await.unwrap().unwrap();
    assert_eq!(run.params, ctx.params);
}

#[tokio::test]
async fn bad_params_create_no_run() {
    let env = Env::new();
    let dag = env.dag(&dag_yaml(""));
    for bad in [params(&[("mode", "partial")]), params(&[("dayz", "1")])] {
        let err = env
            .sched
            .create_run_with_params(&dag, None, &bad)
            .await
            .unwrap_err();
        assert!(matches!(err, SchedulerError::Params(_)), "{err:?}");
    }
    // A param without a default needs a value, also from `create_run`.
    let dag = env.dag(&format!(
        "name: q\nparams:\n  table: {{}}\ntasks:\n{}",
        task("a", &[], "")
    ));
    assert!(env.sched.create_run(&dag).await.is_err());
    assert!(env.store().list_runs().await.unwrap().is_empty());
}

#[tokio::test]
async fn scheduled_runs_get_the_defaults() {
    let env = Env::new();
    let dag = env.dag(&dag_yaml("schedule: \"0 3 * * *\"\n"));
    let tick = "2026-09-24T03:00:00Z".parse().unwrap();
    let run_id = env.sched.create_run_at(&dag, tick).await.unwrap();
    assert_eq!(
        env.store().get_run(&run_id).await.unwrap().unwrap().params,
        params(&[("days", "7"), ("mode", "incremental")])
    );
}
