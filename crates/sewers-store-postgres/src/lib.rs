//! PostgreSQL [`MetadataStore`] for sewers, on sqlx.
//!
//! The schema is created and upgraded by embedded migrations when the store
//! is opened. `commit_batch` is a single statement that only updates rows
//! still in their expected state, so concurrent writers to the same run
//! get [`StoreError::Conflict`] instead of silently overwriting each other.
//!
//! Timestamps are stored with microsecond precision.

use std::collections::BTreeMap;

use chrono::{DateTime, SubsecRound, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;
use sewers_core::{
    DagRecord, DagSpec, Fence, Lease, MetadataStore, NewRun, RunPage, RunQuery, RunRecord,
    RunState, RunTrigger, StoreError, TaskInstance, TaskState,
};
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{PgPool, Row};

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

const DAG_COLUMNS: &str =
    "name, dag_hash, paused, max_active_runs, registered_by, registered_at, last_seen_at";

const RUN_COLUMNS: &str = "run_id, dag_name, dag_hash, state, trigger, partition_key, \
     logical_time, created_at, started_at, ended_at";

fn backend(e: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::backend(e)
}

/// Postgres keeps microseconds; truncate up front so what we return is
/// exactly what a later read returns.
fn micros(t: DateTime<Utc>) -> DateTime<Utc> {
    t.trunc_subsecs(6)
}

/// Enum -> its serde name (`"up_for_retry"`), the form stored in the tables.
fn enum_name(value: impl Serialize) -> String {
    match serde_json::to_value(value) {
        Ok(serde_json::Value::String(s)) => s,
        other => unreachable!("state enums serialise to strings, got {other:?}"),
    }
}

fn parse_enum<T: DeserializeOwned>(name: String) -> Result<T, StoreError> {
    serde_json::from_value(serde_json::Value::String(name))
        .map_err(|e| StoreError::Corrupt(e.to_string()))
}

fn run_from_row(row: PgRow) -> Result<RunRecord, StoreError> {
    Ok(RunRecord {
        run_id: row.try_get("run_id").map_err(backend)?,
        dag_name: row.try_get("dag_name").map_err(backend)?,
        dag_hash: row.try_get("dag_hash").map_err(backend)?,
        state: parse_enum(row.try_get("state").map_err(backend)?)?,
        trigger: row
            .try_get::<Json<RunTrigger>, _>("trigger")
            .map_err(backend)?
            .0,
        partition: row.try_get("partition_key").map_err(backend)?,
        created_at: row.try_get("created_at").map_err(backend)?,
        logical_time: row.try_get("logical_time").map_err(backend)?,
        started_at: row.try_get("started_at").map_err(backend)?,
        ended_at: row.try_get("ended_at").map_err(backend)?,
    })
}

fn dag_from_row(row: PgRow) -> Result<DagRecord, StoreError> {
    let max_active_runs: i32 = row.try_get("max_active_runs").map_err(backend)?;
    Ok(DagRecord {
        name: row.try_get("name").map_err(backend)?,
        dag_hash: row.try_get("dag_hash").map_err(backend)?,
        paused: row.try_get("paused").map_err(backend)?,
        max_active_runs: u32::try_from(max_active_runs)
            .map_err(|e| StoreError::Corrupt(e.to_string()))?,
        registered_by: row.try_get("registered_by").map_err(backend)?,
        registered_at: row.try_get("registered_at").map_err(backend)?,
        last_seen_at: row.try_get("last_seen_at").map_err(backend)?,
    })
}

fn task_from_row(row: PgRow) -> Result<TaskInstance, StoreError> {
    let try_number: i32 = row.try_get("try_number").map_err(backend)?;
    Ok(TaskInstance {
        task_id: row.try_get("task_id").map_err(backend)?,
        state: parse_enum(row.try_get("state").map_err(backend)?)?,
        try_number: u32::try_from(try_number).map_err(|e| StoreError::Corrupt(e.to_string()))?,
        started_at: row.try_get("started_at").map_err(backend)?,
        ended_at: row.try_get("ended_at").map_err(backend)?,
        last_error: row.try_get("last_error").map_err(backend)?,
        log_path: row
            .try_get::<Option<String>, _>("log_path")
            .map_err(backend)?
            .map(Into::into),
    })
}

fn token_from_db(token: i64) -> Result<u64, StoreError> {
    u64::try_from(token).map_err(|e| StoreError::Corrupt(e.to_string()))
}

/// Fails unless `fence` names the run's current lease holder and token.
fn check_fence(
    run_id: &str,
    fence: Option<&Fence>,
    lease_owner: Option<&str>,
    lease_token: i64,
) -> Result<(), StoreError> {
    let Some(fence) = fence else { return Ok(()) };
    if lease_owner == Some(fence.owner.as_str()) && token_from_db(lease_token)? == fence.token {
        Ok(())
    } else {
        Err(StoreError::StaleLease {
            run: run_id.to_owned(),
            owner: fence.owner.clone(),
            token: fence.token,
        })
    }
}

/// Cheaply cloneable handle to a Postgres-backed metadata store.
#[derive(Clone)]
pub struct PgStore {
    pool: PgPool,
}

impl PgStore {
    /// Connects to `url` and applies pending migrations.
    pub async fn connect(url: &str) -> Result<Self, StoreError> {
        let pool = PgPoolOptions::new().connect(url).await.map_err(backend)?;
        Self::from_pool(pool).await
    }

    /// Uses an existing pool (e.g. with custom options) and applies pending
    /// migrations. Concurrent callers are serialised by sqlx's migration lock.
    pub async fn from_pool(pool: PgPool) -> Result<Self, StoreError> {
        MIGRATOR.run(&pool).await.map_err(backend)?;
        Ok(Self { pool })
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

impl MetadataStore for PgStore {
    async fn create_run_with(&self, new: NewRun<'_>) -> Result<RunRecord, StoreError> {
        let (run_id, dag) = (new.run_id, new.dag);
        let run = RunRecord::new(&new, micros(Utc::now()));
        let run = RunRecord {
            logical_time: micros(run.logical_time),
            ..run
        };
        let task_ids: Vec<&str> = dag.tasks.iter().map(|t| t.id.as_str()).collect();

        let mut tx = self.pool.begin().await.map_err(backend)?;
        let inserted = sqlx::query(
            "INSERT INTO runs (run_id, dag_name, dag_hash, state, trigger, partition_key,
                               logical_time, created_at, started_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (run_id) DO NOTHING",
        )
        .bind(&run.run_id)
        .bind(&run.dag_name)
        .bind(&run.dag_hash)
        .bind(enum_name(run.state))
        .bind(Json(&run.trigger))
        .bind(&run.partition)
        .bind(run.logical_time)
        .bind(run.created_at)
        .bind(run.started_at)
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        if inserted.rows_affected() == 0 {
            return Err(StoreError::DuplicateRun(run_id.to_owned()));
        }
        sqlx::query(
            "INSERT INTO dag_snapshots (hash, spec) VALUES ($1, $2) ON CONFLICT (hash) DO NOTHING",
        )
        .bind(&run.dag_hash)
        .bind(Json(dag))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query(
            "INSERT INTO task_instances (run_id, task_id, state, try_number)
             SELECT $1, t, $3, 0 FROM unnest($2::text[]) AS t",
        )
        .bind(run_id)
        .bind(&task_ids)
        .bind(enum_name(TaskState::Pending))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(run)
    }

    async fn get_run(&self, run_id: &str) -> Result<Option<RunRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {RUN_COLUMNS} FROM runs WHERE run_id = $1"
        )))
        .bind(run_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .map(run_from_row)
        .transpose()
    }

    async fn list_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {RUN_COLUMNS} FROM runs ORDER BY created_at, run_id"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(run_from_row)
        .collect()
    }

    async fn active_runs(&self) -> Result<Vec<RunRecord>, StoreError> {
        // Matches the partial index `runs_active_idx`.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {RUN_COLUMNS} FROM runs WHERE state IN ('queued', 'running')
             ORDER BY created_at, run_id"
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(run_from_row)
        .collect()
    }

    async fn dag_snapshot(&self, hash: &str) -> Result<Option<DagSpec>, StoreError> {
        let spec: Option<Json<DagSpec>> =
            sqlx::query_scalar("SELECT spec FROM dag_snapshots WHERE hash = $1")
                .bind(hash)
                .fetch_optional(&self.pool)
                .await
                .map_err(backend)?;
        Ok(spec.map(|Json(spec)| spec))
    }

    async fn task_instances(
        &self,
        run_id: &str,
    ) -> Result<BTreeMap<String, TaskInstance>, StoreError> {
        sqlx::query(
            "SELECT task_id, state, try_number, started_at, ended_at, last_error, log_path
             FROM task_instances WHERE run_id = $1",
        )
        .bind(run_id)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|row| task_from_row(row).map(|ti| (ti.task_id.clone(), ti)))
        .collect()
    }

    async fn commit_batch_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        writes: Vec<(TaskState, TaskInstance)>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // Locking the run row serialises this write against a concurrent
        // lease takeover, so the fence check holds until commit.
        let lease: Option<(Option<String>, i64)> = sqlx::query_as(
            "SELECT lease_owner, lease_token FROM runs WHERE run_id = $1 FOR UPDATE",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((lease_owner, lease_token)) = lease else {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        };
        check_fence(run_id, fence, lease_owner.as_deref(), lease_token)?;
        if writes.is_empty() {
            return Ok(());
        }

        let n = writes.len();
        let (mut ids, mut expected, mut states, mut tries) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
        let (mut started, mut ended, mut errors, mut logs) = (
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
            Vec::with_capacity(n),
        );
        for (exp, ti) in &writes {
            ids.push(ti.task_id.as_str());
            expected.push(enum_name(exp));
            states.push(enum_name(ti.state));
            tries.push(
                i32::try_from(ti.try_number).map_err(|e| StoreError::Corrupt(e.to_string()))?,
            );
            started.push(ti.started_at);
            ended.push(ti.ended_at);
            errors.push(ti.last_error.as_deref());
            logs.push(
                ti.log_path
                    .as_ref()
                    .map(|p| p.to_string_lossy().into_owned()),
            );
        }

        // One statement: only rows still in their expected state change. Under
        // READ COMMITTED a concurrent writer blocks on the row lock, then
        // re-checks `state` and updates nothing.
        let updated: Vec<String> = sqlx::query_scalar(
            "UPDATE task_instances AS t
             SET state = w.state, try_number = w.try_number, started_at = w.started_at,
                 ended_at = w.ended_at, last_error = w.last_error, log_path = w.log_path
             FROM unnest($2::text[], $3::text[], $4::text[], $5::int4[],
                         $6::timestamptz[], $7::timestamptz[], $8::text[], $9::text[])
                  AS w(task_id, expected, state, try_number, started_at, ended_at, last_error, log_path)
             WHERE t.run_id = $1 AND t.task_id = w.task_id AND t.state = w.expected
             RETURNING t.task_id",
        )
        .bind(run_id)
        .bind(&ids)
        .bind(&expected)
        .bind(&states)
        .bind(&tries)
        .bind(&started)
        .bind(&ended)
        .bind(&errors)
        .bind(&logs)
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;

        if updated.len() != n {
            // Name the first write that didn't apply; the transaction is
            // rolled back when `tx` drops.
            let (exp, ti) = writes
                .iter()
                .find(|(_, ti)| !updated.contains(&ti.task_id))
                .expect("fewer rows updated than written");
            let actual: Option<String> = sqlx::query_scalar(
                "SELECT state FROM task_instances WHERE run_id = $1 AND task_id = $2",
            )
            .bind(run_id)
            .bind(&ti.task_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
            return Err(match actual {
                None => StoreError::UnknownTask {
                    run: run_id.to_owned(),
                    task: ti.task_id.clone(),
                },
                Some(actual) => StoreError::Conflict {
                    run: run_id.to_owned(),
                    task: ti.task_id.clone(),
                    expected: *exp,
                    actual: parse_enum(actual)?,
                },
            });
        }
        tx.commit().await.map_err(backend)
    }

    async fn set_run_state_fenced(
        &self,
        run_id: &str,
        fence: Option<&Fence>,
        state: RunState,
    ) -> Result<RunRecord, StoreError> {
        let ended_at = state.is_terminal().then(|| micros(Utc::now()));
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let lease: Option<(Option<String>, i64)> = sqlx::query_as(
            "SELECT lease_owner, lease_token FROM runs WHERE run_id = $1 FOR UPDATE",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some((lease_owner, lease_token)) = lease else {
            return Err(StoreError::UnknownRun(run_id.to_owned()));
        };
        check_fence(run_id, fence, lease_owner.as_deref(), lease_token)?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE runs SET state = $2, ended_at = $3 WHERE run_id = $1 RETURNING {RUN_COLUMNS}"
        )))
        .bind(run_id)
        .bind(enum_name(state))
        .bind(ended_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let record = run_from_row(row)?;
        tx.commit().await.map_err(backend)?;
        Ok(record)
    }
    async fn acquire_lease(
        &self,
        run_id: &str,
        owner: &str,
        ttl: std::time::Duration,
    ) -> Result<Lease, StoreError> {
        let ttl_micros = i64::try_from(ttl.as_micros()).unwrap_or(i64::MAX);
        // A lease released or expiring between the two statements below
        // makes the diagnosis ambiguous; a couple of retries settle it.
        for _ in 0..3 {
            // Expiry is computed and compared with the server's clock, so
            // the schedulers' own clocks never have to agree.
            // Renewal (same owner) keeps the token; any other acquisition,
            // including after a release, bumps it. SET sees the old row.
            let acquired: Option<(i64, DateTime<Utc>)> = sqlx::query_as(
                "UPDATE runs
                 SET lease_token = CASE WHEN lease_owner = $2 THEN lease_token
                                        ELSE lease_token + 1 END,
                     lease_owner = $2,
                     lease_expires_at = now() + $3::bigint * interval '1 microsecond'
                 WHERE run_id = $1
                   AND (lease_owner IS NULL OR lease_owner = $2 OR lease_expires_at <= now())
                 RETURNING lease_token, lease_expires_at",
            )
            .bind(run_id)
            .bind(owner)
            .bind(ttl_micros)
            .fetch_optional(&self.pool)
            .await
            .map_err(backend)?;
            if let Some((token, expires_at)) = acquired {
                return Ok(Lease {
                    run_id: run_id.to_owned(),
                    owner: owner.to_owned(),
                    token: token_from_db(token)?,
                    expires_at,
                });
            }
            // Nothing updated: either no such run, or someone else holds it.
            let holder: Option<(Option<String>, Option<DateTime<Utc>>)> =
                sqlx::query_as("SELECT lease_owner, lease_expires_at FROM runs WHERE run_id = $1")
                    .bind(run_id)
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(backend)?;
            match holder {
                None => return Err(StoreError::UnknownRun(run_id.to_owned())),
                Some((Some(holder), Some(expires_at))) => {
                    return Err(StoreError::LeaseHeld {
                        run: run_id.to_owned(),
                        owner: holder,
                        expires_at,
                    });
                }
                Some(_) => continue,
            }
        }
        Err(StoreError::Corrupt(format!(
            "lease on run `{run_id}` kept changing while acquiring it"
        )))
    }

    async fn release_lease(&self, run_id: &str, owner: &str) -> Result<(), StoreError> {
        sqlx::query(
            "UPDATE runs SET lease_owner = NULL, lease_expires_at = NULL
             WHERE run_id = $1 AND lease_owner = $2",
        )
        .bind(run_id)
        .bind(owner)
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn query_runs(&self, query: RunQuery) -> Result<RunPage, StoreError> {
        if query.limit == 0 {
            return Ok(query.page(Vec::new()));
        }
        let states: Vec<String> = query.states.iter().map(|s| enum_name(*s)).collect();
        let (after_at, after_id) = match &query.after {
            Some(c) => (Some(c.created_at), Some(c.run_id.as_str())),
            None => (None, None),
        };
        // `COLLATE "C"` orders run ids bytewise, like the other stores.
        let runs = sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {RUN_COLUMNS} FROM runs
             WHERE ($1::text IS NULL OR dag_name = $1)
               AND (cardinality($2::text[]) = 0 OR state = ANY($2))
               AND ($3::text IS NULL OR partition_key = $3)
               AND ($4::timestamptz IS NULL
                    OR (created_at, run_id COLLATE \"C\") < ($4, $5::text COLLATE \"C\"))
             ORDER BY created_at DESC, run_id COLLATE \"C\" DESC
             LIMIT $6"
        )))
        .bind(&query.dag)
        .bind(&states)
        .bind(&query.partition)
        .bind(after_at)
        .bind(after_id)
        .bind(i64::try_from(query.limit.saturating_add(1)).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(run_from_row)
        .collect::<Result<Vec<_>, _>>()?;
        Ok(query.page(runs))
    }

    async fn task_instances_for(
        &self,
        run_ids: &[String],
    ) -> Result<BTreeMap<String, BTreeMap<String, TaskInstance>>, StoreError> {
        let rows = sqlx::query(
            "SELECT run_id, task_id, state, try_number, started_at, ended_at, last_error, log_path
             FROM task_instances WHERE run_id = ANY($1)",
        )
        .bind(run_ids)
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let mut out: BTreeMap<String, BTreeMap<String, TaskInstance>> = BTreeMap::new();
        for row in rows {
            let run_id: String = row.try_get("run_id").map_err(backend)?;
            let ti = task_from_row(row)?;
            out.entry(run_id)
                .or_default()
                .insert(ti.task_id.clone(), ti);
        }
        Ok(out)
    }

    async fn start_queued_runs(&self, name: &str) -> Result<Vec<RunRecord>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // The DAG's registry row lock serialises promoters, so the count
        // below stays true until commit and the limit is never exceeded.
        let dag: Option<(bool, i32)> =
            sqlx::query_as("SELECT paused, max_active_runs FROM dags WHERE name = $1 FOR UPDATE")
                .bind(name)
                .fetch_optional(&mut *tx)
                .await
                .map_err(backend)?;
        let Some((paused, max_active_runs)) = dag else {
            return Err(StoreError::UnknownDag(name.to_owned()));
        };
        if paused {
            return Ok(Vec::new());
        }
        let running: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM runs WHERE dag_name = $1 AND state = 'running'",
        )
        .bind(name)
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let free = (i64::from(max_active_runs) - running).max(0);
        if free == 0 {
            return Ok(Vec::new());
        }
        let mut started = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE runs SET state = 'running', started_at = $3
             WHERE run_id IN (
                 SELECT run_id FROM runs WHERE dag_name = $1 AND state = 'queued'
                 ORDER BY created_at, run_id COLLATE \"C\" LIMIT $2)
             RETURNING {RUN_COLUMNS}"
        )))
        .bind(name)
        .bind(free)
        .bind(micros(Utc::now()))
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?
        .into_iter()
        .map(run_from_row)
        .collect::<Result<Vec<_>, _>>()?;
        tx.commit().await.map_err(backend)?;
        started.sort_by(|a, b| (a.created_at, &a.run_id).cmp(&(b.created_at, &b.run_id)));
        Ok(started)
    }

    async fn register_dag(&self, dag: &DagSpec, owner: &str) -> Result<DagRecord, StoreError> {
        let hash = sewers_core::dag_hash(dag);
        let max_active_runs =
            i32::try_from(dag.max_active_runs).map_err(|e| StoreError::Corrupt(e.to_string()))?;
        let mut tx = self.pool.begin().await.map_err(backend)?;
        sqlx::query(
            "INSERT INTO dag_snapshots (hash, spec) VALUES ($1, $2) ON CONFLICT (hash) DO NOTHING",
        )
        .bind(&hash)
        .bind(Json(dag))
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        // One statement, so concurrent first registrations can't both insert.
        // Same rules as `DagRecord::registered`.
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO dags AS d ({DAG_COLUMNS}) VALUES ($1, $2, FALSE, $3, $4, $5, $5)
             ON CONFLICT (name) DO UPDATE SET
                 dag_hash = EXCLUDED.dag_hash,
                 max_active_runs = EXCLUDED.max_active_runs,
                 registered_by = EXCLUDED.registered_by,
                 registered_at = CASE WHEN d.dag_hash = EXCLUDED.dag_hash
                                      THEN d.registered_at ELSE EXCLUDED.registered_at END,
                 last_seen_at = EXCLUDED.last_seen_at
             RETURNING {DAG_COLUMNS}"
        )))
        .bind(&dag.name)
        .bind(&hash)
        .bind(max_active_runs)
        .bind(owner)
        .bind(micros(Utc::now()))
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let record = dag_from_row(row)?;
        tx.commit().await.map_err(backend)?;
        Ok(record)
    }

    async fn get_dag(&self, name: &str) -> Result<Option<DagRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {DAG_COLUMNS} FROM dags WHERE name = $1"
        )))
        .bind(name)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .map(dag_from_row)
        .transpose()
    }

    async fn list_dags(&self) -> Result<Vec<DagRecord>, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {DAG_COLUMNS} FROM dags ORDER BY name COLLATE \"C\""
        )))
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(dag_from_row)
        .collect()
    }

    async fn set_dag_paused(&self, name: &str, paused: bool) -> Result<DagRecord, StoreError> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE dags SET paused = $2 WHERE name = $1 RETURNING {DAG_COLUMNS}"
        )))
        .bind(name)
        .bind(paused)
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .map(dag_from_row)
        .transpose()?
        .ok_or_else(|| StoreError::UnknownDag(name.to_owned()))
    }
}
