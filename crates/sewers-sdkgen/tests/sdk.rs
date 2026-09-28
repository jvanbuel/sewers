//! The generated SDK types: up to date, and checked by each language's own
//! type checker (skipped where it isn't installed).

use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::{Value, json};
use sewers_sdkgen::{Output, outputs, standard_schema};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn committed_files_are_up_to_date() {
    for Output { path, contents } in outputs(&standard_schema()) {
        let committed = std::fs::read_to_string(root().join(&path)).unwrap_or_default();
        assert!(
            committed == contents,
            "{path} is out of date: run `cargo run -p sewers-sdkgen`"
        );
    }
}

fn validator() -> jsonschema::Validator {
    jsonschema::validator_for(&standard_schema()).unwrap()
}

fn errors(v: &jsonschema::Validator, dag: &Value) -> Vec<String> {
    v.iter_errors(dag)
        .map(|e| format!("{} at {}", e, e.instance_path))
        .collect()
}

#[test]
fn example_dags_match_the_schema() {
    let v = validator();
    let mut checked = 0;
    for dir in std::fs::read_dir(root().join("examples")).unwrap() {
        for file in std::fs::read_dir(dir.unwrap().path()).unwrap() {
            let path = file.unwrap().path();
            if path.extension().is_none_or(|e| e != "yaml") {
                continue;
            }
            let dag: Value =
                serde_yaml_ng::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            // Files with only `assets:` aren't DAGs.
            if dag.get("tasks").is_none() {
                continue;
            }
            let errs = errors(&v, &dag);
            assert!(errs.is_empty(), "{}: {errs:?}", path.display());
            checked += 1;
        }
    }
    assert!(checked >= 3, "only {checked} DAGs");
}

#[test]
fn the_schema_refuses_what_sewers_refuses() {
    let v = validator();
    for (dag, needle) in [
        (r#"{"tasks":[]}"#, "name"),
        (r#"{"name":"d","tasks":[],"typo":1}"#, "typo"),
        (
            r#"{"name":"d","tasks":[{"id":"t","run":{"type":"nope"}}]}"#,
            "nope",
        ),
        (
            r#"{"name":"d","tasks":[{"id":"t","run":{"type":"process","comand":["x"]}}]}"#,
            "comand",
        ),
        (
            r#"{"name":"d","tasks":[{"id":"t","run":{"type":"empty"},"trigger_rule":"sometimes"}]}"#,
            "sometimes",
        ),
        (
            r#"{"name":"d","tasks":[{"id":"t","run":{"type":"k8s","image":"x","image_pull_policy":"Sometimes"}}]}"#,
            "Sometimes",
        ),
        (
            r#"{"name":"d","tasks":[],"partitions":{"weekly":{}}}"#,
            "weekly",
        ),
    ] {
        let dag: Value = serde_json::from_str(dag).unwrap();
        let errs = errors(&v, &dag);
        assert!(!errs.is_empty(), "accepted {dag}");
        assert!(
            errs.iter().any(|e| e.contains(needle)) || dag.to_string().contains(needle),
            "{dag}: {errs:?}"
        );
    }
}

/// Runs `program args` in `dir`; `None` if it isn't installed.
fn try_run(dir: &Path, program: &str, args: &[&str]) -> Option<std::process::Output> {
    match Command::new(program).args(args).current_dir(dir).output() {
        Ok(out) => Some(out),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("skipped: no {program}");
            None
        }
        Err(e) => panic!("{program}: {e}"),
    }
}

fn text(out: &std::process::Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

const GOOD_TS: &str = r#"
import type { Dag } from "./types.ts";
import { k8s, process, toWire, wasm } from "./types.ts";

const dag: Dag = {
  name: "etl",
  schedule: "0 * * * *",
  partitions: { daily: { start: "2026-01-01" } },
  maxActiveTasks: 4,
  defaults: { retries: 2, retryDelay: "30s", timeout: 600 },
  tasks: [
    { id: "extract", run: process({ command: ["python", "extract.py"], env: { MY_VAR: "1" } }) },
    {
      id: "load",
      dependsOn: ["extract"],
      triggerRule: "all_done",
      run: k8s({
        image: "etl:1",
        resources: { limits: { memory: "2Gi" } },
        imagePullPolicy: "Never",
        nodeSelector: { "kubernetes.io/os": "linux" },
      }),
    },
    { id: "wasm", run: wasm({ module: "m.wasm", maxMemoryMb: 64, preopens: [{ host: "d", guest: "/d", readOnly: true }] }) },
    { id: "noop", run: { type: "empty" } },
  ],
};
console.log(JSON.stringify(toWire(dag, "Dag")));
"#;

const BAD_TS: &str = r#"
import type { Dag } from "./types.ts";
import { process } from "./types.ts";

export const a: Dag = { name: "a", tasks: [{ id: "t", run: process({ comand: ["x"] }) }] };
export const b: Dag = { name: "b", tasks: [{ id: "t", run: { type: "empty" }, triggerRule: "sometimes" }] };
export const c: Dag = { name: "c", tasks: [{ id: "t", run: { type: "k8s" } }] };
"#;

#[test]
fn generated_typescript_checks_dags() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("types.ts"),
        sewers_sdkgen::typescript(&standard_schema()),
    )
    .unwrap();
    std::fs::write(dir.path().join("good.ts"), GOOD_TS).unwrap();
    std::fs::write(dir.path().join("bad.ts"), BAD_TS).unwrap();
    let tsc = |file: &str| {
        try_run(
            dir.path(),
            "tsc",
            &[
                "--noEmit",
                "--strict",
                "--target",
                "es2022",
                "--module",
                "nodenext",
                "--allowImportingTsExtensions",
                "--lib",
                "es2022,dom",
                file,
            ],
        )
    };
    let Some(out) = tsc("good.ts") else { return };
    assert!(out.status.success(), "{}", text(&out));
    let out = tsc("bad.ts").unwrap();
    assert!(!out.status.success());
    let t = text(&out);
    for needle in ["comand", "sometimes", "image"] {
        assert!(t.contains(needle), "no `{needle}` in {t}");
    }
    // And what it builds is a DAG.
    let Some(out) = try_run(dir.path(), "node", &["good.ts"]) else {
        return;
    };
    assert!(out.status.success(), "{}", text(&out));
    let dag: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(errors(&validator(), &dag), Vec::<String>::new());
    // Written as DAG files spell it; keys of maps are the user's.
    assert_eq!(dag["max_active_tasks"], 4);
    assert_eq!(dag["defaults"]["retry_delay"], "30s");
    let load = &dag["tasks"][1];
    assert_eq!(load["depends_on"], json!(["extract"]));
    assert_eq!(load["trigger_rule"], "all_done");
    assert_eq!(load["run"]["image_pull_policy"], "Never");
    assert_eq!(
        load["run"]["node_selector"],
        json!({ "kubernetes.io/os": "linux" })
    );
    assert_eq!(dag["tasks"][0]["run"]["env"], json!({ "MY_VAR": "1" }));
    assert_eq!(dag["tasks"][2]["run"]["max_memory_mb"], 64);
    assert_eq!(dag["tasks"][2]["run"]["preopens"][0]["read_only"], true);
}

const GOOD_PY: &str = r#"
import json
from types_ import Dag, k8s, process, wasm

dag: Dag = {
    "name": "etl",
    "schedule": "0 * * * *",
    "partitions": {"daily": {"start": "2026-01-01"}},
    "defaults": {"retries": 2, "timeout": "10m"},
    "tasks": [
        {"id": "extract", "run": process(["python", "extract.py"], env={"A": "1"})},
        {
            "id": "load",
            "depends_on": ["extract"],
            "trigger_rule": "all_done",
            "run": k8s("etl:1", resources={"limits": {"memory": "2Gi"}}, image_pull_policy="Never"),
        },
        {"id": "wasm", "run": wasm("m.wasm", preopens=[{"host": "d", "guest": "/d"}])},
        {"id": "noop", "run": {"type": "empty"}},
    ],
}
print(json.dumps(dag))
"#;

const BAD_PY: &str = r#"
from types_ import Dag, process

a: Dag = {"name": "a", "tasks": [{"id": "t", "run": process(comand=["x"])}]}
b: Dag = {"name": "b", "tasks": [{"id": "t", "run": {"type": "empty"}, "trigger_rule": "sometimes"}]}
c: Dag = {"name": "c", "tasks": [{"id": "t", "run": {"type": "k8s"}}]}
"#;

#[test]
fn generated_python_checks_dags() {
    let dir = tempfile::tempdir().unwrap();
    // Not `types.py`: that would shadow the standard library's.
    std::fs::write(
        dir.path().join("types_.py"),
        sewers_sdkgen::python(&standard_schema()),
    )
    .unwrap();
    std::fs::write(dir.path().join("good.py"), GOOD_PY).unwrap();
    std::fs::write(dir.path().join("bad.py"), BAD_PY).unwrap();
    let mypy = |file: &str| try_run(dir.path(), "mypy", &["--strict", "--no-incremental", file]);
    if let Some(out) = mypy("good.py") {
        assert!(out.status.success(), "{}", text(&out));
        let out = mypy("bad.py").unwrap();
        assert!(!out.status.success());
        let t = text(&out);
        // Every bad DAG (lines 4 to 6) is caught; for the missing `image`
        // mypy names another runner, so only the line is checked.
        for needle in ["bad.py:4:", "comand", "bad.py:5:", "sometimes", "bad.py:6:"] {
            assert!(t.contains(needle), "no `{needle}` in {t}");
        }
    }
    let Some(out) = try_run(dir.path(), "python3", &["good.py"]) else {
        return;
    };
    assert!(out.status.success(), "{}", text(&out));
    let dag: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(errors(&validator(), &dag), Vec::<String>::new());
    // Settings left out are left out, not null.
    assert_eq!(
        dag["tasks"][0]["run"],
        serde_json::json!({"type": "process", "command": ["python", "extract.py"], "env": {"A": "1"}})
    );
}

/// Runs `program args` in `dir` and fails the test if it fails.
fn must_pass(dir: &Path, program: &str, args: &[&str], env: &[(&str, &str)]) {
    let mut cmd = Command::new(program);
    cmd.args(args).current_dir(dir);
    for (k, v) in env {
        cmd.env(k, v);
    }
    match cmd.output() {
        Ok(out) => assert!(
            out.status.success(),
            "{program} {args:?} in {}:\n{}",
            dir.display(),
            text(&out)
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => eprintln!("skipped: no {program}"),
        Err(e) => panic!("{program}: {e}"),
    }
}

#[test]
fn the_python_sdk_passes_its_tests_and_mypy() {
    let dir = root().join("sdk/python");
    must_pass(
        &dir,
        "python3",
        &["-m", "unittest", "discover", "-s", "tests"],
        &[("PYTHONPATH", "src")],
    );
    must_pass(&dir, "mypy", &["--no-incremental", "src", "tests"], &[]);
}

#[test]
fn the_typescript_sdk_passes_its_tests_and_tsc() {
    let dir = root().join("sdk/typescript");
    must_pass(&dir, "node", &["--test", "test/**/*.test.ts"], &[]);
    must_pass(&dir, "tsc", &["-p", ".", "--noEmit"], &[]);
}

/// The examples written with the SDKs type-check.
#[test]
fn the_sdk_examples_type_check() {
    let examples = root().join("examples");
    let sdk = root().join("sdk/python/src");
    must_pass(
        &examples.join("python"),
        "mypy",
        &["--strict", "--no-incremental", "etl.py"],
        &[("MYPYPATH", sdk.to_str().unwrap())],
    );
    must_pass(
        &examples.join("typescript"),
        "tsc",
        &[
            "--noEmit",
            "--strict",
            "--target",
            "es2022",
            "--module",
            "nodenext",
            "--allowImportingTsExtensions",
            "--lib",
            "es2022,dom",
            "etl.ts",
        ],
        &[],
    );
}
