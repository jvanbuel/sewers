//! Durable run and task-instance metadata backed by `redb`.
//!
//! Every state change is committed in its own ACID write transaction *before*
//! the scheduler acts on it (e.g. a task is marked `running` before its runner
//! is invoked), so after a crash the store is an accurate record of what may
//! have started and the scheduler can recover deterministically.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use chrono::{DateTime, Utc};
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use serde::{Deserialize, Serialize};

use crate::dag::DagSpec;
use crate::state::{RunState, TaskState};

/// run_id -> JSON [`RunRecord`]
const RUNS: TableDefinition<&str, &str> = TableDefinition::new("runs");
/// (run_id, task_id) -> JSON [`TaskInstance`]
const TASKS: TableDefinition<(&str, &str), &str> = TableDefinition::new("task_instances");
/// dag_hash -> JSON [`DagSpec`]
const DAGS: TableDefinition<&str, &str> = TableDefinition::new("dag_snapshots");
/// run_id -> () for every run that is not terminal yet
const ACTIVE: TableDefinition<&str, ()> = TableDefinition::new("active_runs");

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: String,
    pub dag_name: String,
    /// Content hash of the DAG snapshot this run executes (see
    /// [`Store::dag_snapshot`]), so a run can be resumed even if the YAML on
    /// disk has since changed. Identical definitions share one snapshot.
    pub dag_hash: String,
    pub state: RunState,
    pub created_at: DateTime<Utc>,
    pub ended_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TaskInstance {
    pub task_id: String,
    pub state: TaskState,
    /// Number of attempts started so far (1-based once running).
    pub try_number: u32,
    pub started_at: Option<DateTime<Utc>>,
    pub ended_at: Option<DateTime<Utc>>,
    pub last_error: Option<String>,
    pub log_path: Option<PathBuf>,
}

impl TaskInstance {
    pub fn new(task_id: impl Into<String>) -> Self {
        Self {
            task_id: task_id.into(),
            state: TaskState::Pending,
            try_number: 0,
            started_at: None,
            ended_at: None,
            last_error: None,
            log_path: None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("storage error: {0}")]
    Db(#[from] redb::Error),
    #[error("corrupt record: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("run `{0}` not found")]
    UnknownRun(String),
    #[error("run `{0}` already exists")]
    DuplicateRun(String),
    #[error("task `{task}` not found in run `{run}`")]
    UnknownTask { run: String, task: String },
    #[error("task `{task}` in run `{run}` is {actual}, expected {expected}")]
    Conflict {
        run: String,
        task: String,
        expected: TaskState,
        actual: TaskState,
    },
    #[error("illegal transition for task `{task}` in run `{run}`: {from} -> {to}")]
    IllegalTransition {
        run: String,
        task: String,
        from: TaskState,
        to: TaskState,
    },
}

macro_rules! db {
    ($e:expr) => {
        $e.map_err(|e| StoreError::Db(e.into()))
    };
}

/// Stable content hash of a DAG definition (SHA-256 of its JSON form).
pub fn dag_hash(spec: &DagSpec) -> String {
    use sha2::{Digest, Sha256};
    // Field order is fixed by the struct definitions and maps are BTreeMaps,
    // so the JSON form is canonical.
    let json = serde_json::to_vec(spec).expect("DagSpec always serialises");
    Sha256::digest(&json)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Cheaply cloneable handle to the metadata database.
#[derive(Clone)]
pub struct Store {
    db: Arc<Database>,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let db = db!(Database::create(path))?;
        // Create tables up front so read transactions never see them missing.
        let txn = db!(db.begin_write())?;
        db!(txn.open_table(RUNS))?;
        db!(txn.open_table(TASKS))?;
        db!(txn.open_table(DAGS))?;
        db!(txn.open_table(ACTIVE))?;
        db!(txn.commit())?;
        Ok(Self { db: Arc::new(db) })
    }

    /// Atomically records a new run of `dag` (state `running`) together with
    /// a `pending` instance for each task, storing the DAG snapshot unless an
    /// identical one already exists.
    pub fn create_run(&self, run_id: &str, dag: &DagSpec) -> Result<RunRecord, StoreError> {
        let run = RunRecord {
            run_id: run_id.to_owned(),
            dag_name: dag.name.clone(),
            dag_hash: dag_hash(dag),
            state: RunState::Running,
            created_at: Utc::now(),
            ended_at: None,
        };
        let txn = db!(self.db.begin_write())?;
        {
            let mut runs = db!(txn.open_table(RUNS))?;
            if db!(runs.get(run_id))?.is_some() {
                return Err(StoreError::DuplicateRun(run_id.to_owned()));
            }
            db!(runs.insert(run_id, serde_json::to_string(&run)?.as_str()))?;
            db!(db!(txn.open_table(ACTIVE))?.insert(run_id, ()))?;

            let mut dags = db!(txn.open_table(DAGS))?;
            if db!(dags.get(run.dag_hash.as_str()))?.is_none() {
                db!(dags.insert(run.dag_hash.as_str(), serde_json::to_string(dag)?.as_str()))?;
            }

            let mut tasks = db!(txn.open_table(TASKS))?;
            for task in &dag.tasks {
                let ti = serde_json::to_string(&TaskInstance::new(&task.id))?;
                db!(tasks.insert((run_id, task.id.as_str()), ti.as_str()))?;
            }
        }
        db!(txn.commit())?;
        Ok(run)
    }

    /// The DAG definition stored under `hash`.
    pub fn dag_snapshot(&self, hash: &str) -> Result<Option<DagSpec>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let dags = db!(txn.open_table(DAGS))?;
        let Some(raw) = db!(dags.get(hash))? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_str(raw.value())?))
    }

    /// Number of distinct DAG snapshots stored.
    pub fn snapshot_count(&self) -> Result<usize, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let dags = db!(txn.open_table(DAGS))?;
        Ok(db!(dags.len())? as usize)
    }

    /// Runs that have not reached a terminal state, oldest first, read from
    /// an index rather than by scanning every run.
    pub fn active_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let active = db!(txn.open_table(ACTIVE))?;
        let runs = db!(txn.open_table(RUNS))?;
        let mut out = Vec::new();
        for entry in db!(active.iter())? {
            let (run_id, _) = db!(entry)?;
            if let Some(raw) = db!(runs.get(run_id.value()))? {
                out.push(serde_json::from_str::<RunRecord>(raw.value())?);
            }
        }
        out.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        Ok(out)
    }

    pub fn get_run(&self, run_id: &str) -> Result<Option<RunRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let runs = db!(txn.open_table(RUNS))?;
        let Some(raw) = db!(runs.get(run_id))? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_str(raw.value())?))
    }

    /// All runs, oldest first.
    pub fn list_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let runs = db!(txn.open_table(RUNS))?;
        let mut out = Vec::new();
        for entry in db!(runs.iter())? {
            let (_, raw) = db!(entry)?;
            out.push(serde_json::from_str::<RunRecord>(raw.value())?);
        }
        out.sort_by(|a, b| a.created_at.cmp(&b.created_at));
        Ok(out)
    }

    pub fn set_run_state(&self, run_id: &str, state: RunState) -> Result<RunRecord, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let record = {
            let mut runs = db!(txn.open_table(RUNS))?;
            let mut record: RunRecord = match db!(runs.get(run_id))? {
                Some(raw) => serde_json::from_str(raw.value())?,
                None => return Err(StoreError::UnknownRun(run_id.to_owned())),
            };
            record.state = state;
            record.ended_at = state.is_terminal().then(Utc::now);
            db!(runs.insert(run_id, serde_json::to_string(&record)?.as_str()))?;
            let mut active = db!(txn.open_table(ACTIVE))?;
            if state.is_terminal() {
                db!(active.remove(run_id))?;
            } else {
                db!(active.insert(run_id, ()))?;
            }
            record
        };
        db!(txn.commit())?;
        Ok(record)
    }

    /// Task instances of a run, keyed by task id.
    pub fn task_instances(
        &self,
        run_id: &str,
    ) -> Result<BTreeMap<String, TaskInstance>, StoreError> {
        let txn = db!(self.db.begin_read())?;
        let tasks = db!(txn.open_table(TASKS))?;
        let mut out = BTreeMap::new();
        for entry in db!(tasks.range((run_id, "")..))? {
            let (key, raw) = db!(entry)?;
            let (run, task) = key.value();
            if run != run_id {
                break;
            }
            out.insert(task.to_owned(), serde_json::from_str(raw.value())?);
        }
        Ok(out)
    }

    /// Writes several task instances of one run in a single transaction.
    ///
    /// Each entry carries the state the caller believes is persisted; if any
    /// differs (a lost update), nothing is written. Legality of the state
    /// changes themselves is checked by the caller, step by step.
    pub fn commit_batch(
        &self,
        run_id: &str,
        writes: &[(TaskState, TaskInstance)],
    ) -> Result<(), StoreError> {
        let txn = db!(self.db.begin_write())?;
        {
            let mut tasks = db!(txn.open_table(TASKS))?;
            for (expected, ti) in writes {
                let key = (run_id, ti.task_id.as_str());
                let actual = match db!(tasks.get(key))? {
                    Some(raw) => serde_json::from_str::<TaskInstance>(raw.value())?.state,
                    None => {
                        return Err(StoreError::UnknownTask {
                            run: run_id.to_owned(),
                            task: ti.task_id.clone(),
                        });
                    }
                };
                if actual != *expected {
                    // Dropping the uncommitted transaction discards earlier writes.
                    return Err(StoreError::Conflict {
                        run: run_id.to_owned(),
                        task: ti.task_id.clone(),
                        expected: *expected,
                        actual,
                    });
                }
                db!(tasks.insert(key, serde_json::to_string(ti)?.as_str()))?;
            }
        }
        db!(txn.commit())
    }

    /// Moves a task to `to`, applying `update` to the instance, in a single
    /// transaction. Fails without writing if the transition is illegal.
    pub fn transition(
        &self,
        run_id: &str,
        task_id: &str,
        to: TaskState,
        update: impl FnOnce(&mut TaskInstance),
    ) -> Result<TaskInstance, StoreError> {
        let txn = db!(self.db.begin_write())?;
        let ti = {
            let mut tasks = db!(txn.open_table(TASKS))?;
            let mut ti: TaskInstance = match db!(tasks.get((run_id, task_id)))? {
                Some(raw) => serde_json::from_str(raw.value())?,
                None => {
                    return Err(StoreError::UnknownTask {
                        run: run_id.to_owned(),
                        task: task_id.to_owned(),
                    });
                }
            };
            if !ti.state.can_transition_to(to) {
                return Err(StoreError::IllegalTransition {
                    run: run_id.to_owned(),
                    task: task_id.to_owned(),
                    from: ti.state,
                    to,
                });
            }
            ti.state = to;
            update(&mut ti);
            db!(tasks.insert((run_id, task_id), serde_json::to_string(&ti)?.as_str()))?;
            ti
        };
        db!(txn.commit())?;
        Ok(ti)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::Dag;

    fn spec(name: &str) -> DagSpec {
        Dag::from_yaml_str(
            &format!(
                r#"
name: {name}
tasks:
  - {{ id: a, run: {{ type: process, command: ["true"] }} }}
  - {{ id: b, depends_on: [a], run: {{ type: process, command: ["true"] }} }}
"#
            ),
            Path::new("/"),
        )
        .unwrap()
        .spec()
        .clone()
    }

    #[test]
    fn persists_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.redb");
        {
            let store = Store::open(&path).unwrap();
            store.create_run("r1", &spec("one")).unwrap();
            store
                .transition("r1", "a", TaskState::Queued, |_| {})
                .unwrap();
            store
                .transition("r1", "a", TaskState::Running, |ti| ti.try_number = 1)
                .unwrap();
        }
        let store = Store::open(&path).unwrap();
        let tis = store.task_instances("r1").unwrap();
        assert_eq!(tis["a"].state, TaskState::Running);
        assert_eq!(tis["a"].try_number, 1);
        assert_eq!(tis["b"].state, TaskState::Pending);
        assert_eq!(store.get_run("r1").unwrap().unwrap().dag_name, "one");
    }

    #[test]
    fn rejects_illegal_transitions_without_writing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("m.redb")).unwrap();
        store.create_run("r1", &spec("one")).unwrap();
        let err = store
            .transition("r1", "a", TaskState::Success, |ti| ti.try_number = 9)
            .unwrap_err();
        assert!(matches!(err, StoreError::IllegalTransition { .. }));
        let ti = &store.task_instances("r1").unwrap()["a"];
        assert_eq!((ti.state, ti.try_number), (TaskState::Pending, 0));
    }

    #[test]
    fn isolates_task_instances_per_run() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("m.redb")).unwrap();
        // "r1" is a prefix of "r10"; range scans must not bleed across runs.
        store.create_run("r1", &spec("one")).unwrap();
        store.create_run("r10", &spec("ten")).unwrap();
        store
            .transition("r10", "a", TaskState::Queued, |_| {})
            .unwrap();
        assert_eq!(
            store.task_instances("r1").unwrap()["a"].state,
            TaskState::Pending
        );
        assert_eq!(store.task_instances("r10").unwrap().len(), 2);
        assert!(matches!(
            store.create_run("r1", &spec("one")),
            Err(StoreError::DuplicateRun(_))
        ));
        let finished = store.set_run_state("r1", RunState::Success).unwrap();
        assert!(finished.ended_at.is_some());
        assert_eq!(store.list_runs().unwrap().len(), 2);
    }

    #[test]
    fn commit_batch_writes_all_or_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("m.redb")).unwrap();
        store.create_run("r1", &spec("one")).unwrap();

        let mut a = TaskInstance::new("a");
        a.state = TaskState::Running;
        a.try_number = 1;
        let mut b = TaskInstance::new("b");
        b.state = TaskState::Queued;
        store
            .commit_batch(
                "r1",
                &[(TaskState::Pending, a.clone()), (TaskState::Pending, b)],
            )
            .unwrap();
        let tis = store.task_instances("r1").unwrap();
        assert_eq!(
            (tis["a"].state, tis["a"].try_number),
            (TaskState::Running, 1)
        );
        assert_eq!(tis["b"].state, TaskState::Queued);

        // `b` is no longer pending, so the whole batch is rejected.
        let mut a2 = a.clone();
        a2.state = TaskState::Success;
        let mut b2 = TaskInstance::new("b");
        b2.state = TaskState::Running;
        let err = store
            .commit_batch("r1", &[(TaskState::Running, a2), (TaskState::Pending, b2)])
            .unwrap_err();
        assert!(matches!(err, StoreError::Conflict { .. }), "{err}");
        let tis = store.task_instances("r1").unwrap();
        assert_eq!(
            tis["a"].state,
            TaskState::Running,
            "first write rolled back"
        );
        assert_eq!(tis["b"].state, TaskState::Queued);

        let unknown = TaskInstance::new("zzz");
        assert!(matches!(
            store.commit_batch("r1", &[(TaskState::Pending, unknown)]),
            Err(StoreError::UnknownTask { .. })
        ));
    }

    #[test]
    fn identical_dags_share_one_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("m.redb")).unwrap();
        let r1 = store.create_run("r1", &spec("one")).unwrap();
        let r2 = store.create_run("r2", &spec("one")).unwrap();
        assert_eq!(r1.dag_hash, r2.dag_hash);
        assert_eq!(r1.dag_hash, dag_hash(&spec("one")));
        assert_eq!(store.snapshot_count().unwrap(), 1);

        let r3 = store.create_run("r3", &spec("other")).unwrap();
        assert_ne!(r3.dag_hash, r1.dag_hash);
        assert_eq!(store.snapshot_count().unwrap(), 2);
        assert_eq!(
            store.dag_snapshot(&r1.dag_hash).unwrap().unwrap(),
            spec("one")
        );
        assert_eq!(store.dag_snapshot("nope").unwrap(), None);
        assert_eq!(store.get_run("r2").unwrap().unwrap(), r2);
    }

    #[test]
    fn run_records_stay_small_for_big_dags() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("m.redb")).unwrap();
        let mut yaml = String::from("name: big\ntasks:\n");
        for i in 0..5_000 {
            yaml += &format!("  - {{ id: t{i}, run: {{ type: empty }} }}\n");
        }
        let big = Dag::from_yaml_str(&yaml, Path::new("/"))
            .unwrap()
            .spec()
            .clone();
        store.create_run("r1", &big).unwrap();

        let txn = store.db.begin_read().unwrap();
        let runs = txn.open_table(RUNS).unwrap();
        let raw = runs.get("r1").unwrap().unwrap();
        assert!(
            raw.value().len() < 512,
            "run record is {} bytes",
            raw.value().len()
        );
    }

    #[test]
    fn active_runs_are_indexed() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path().join("m.redb")).unwrap();
        store.create_run("r1", &spec("one")).unwrap();
        store.create_run("r2", &spec("one")).unwrap();
        let ids = |runs: Vec<RunRecord>| runs.into_iter().map(|r| r.run_id).collect::<Vec<_>>();
        assert_eq!(ids(store.active_runs().unwrap()), ["r1", "r2"]);
        store.set_run_state("r1", RunState::Success).unwrap();
        assert_eq!(ids(store.active_runs().unwrap()), ["r2"]);
        assert_eq!(store.list_runs().unwrap().len(), 2);
    }
}
