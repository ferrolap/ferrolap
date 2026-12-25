//! Session-level execution for Routine Load SQL statements (S1-L7).

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use ferrolap_catalog::CatalogStore;
use ferrolap_common::{DbId, Error, ErrorKind, Result, TableId};
use ferrolap_load::ensure_stream_load_allowed;
use ferrolap_load::routine_load::{
    RoutineLoadState, create_kafka_consumer, create_routine_load_job,
    find_routine_load_job_by_name, list_routine_load_jobs, list_routine_load_progress,
    transition_routine_load_job, validate_create_routine_load,
};
use ferrolap_sql::{CreateRoutineLoadStmt, RoutineLoadName, RoutineLoadStmt, ShowRoutineLoadStmt};

use crate::{Engine, QueryOutput, command_complete, rows};

pub(crate) async fn execute_routine_load(
    engine: &Engine,
    current_db: Option<&str>,
    stmt: RoutineLoadStmt,
) -> Result<QueryOutput> {
    match stmt {
        RoutineLoadStmt::Create(create) => execute_create(engine, current_db, create).await,
        RoutineLoadStmt::Pause(name) => {
            execute_transition(
                engine,
                current_db,
                name,
                RoutineLoadState::Paused,
                "manual pause",
            )
            .await
        }
        RoutineLoadStmt::Resume(name) => {
            execute_transition(engine, current_db, name, RoutineLoadState::Running, "").await
        }
        RoutineLoadStmt::Stop(name) => {
            execute_transition(
                engine,
                current_db,
                name,
                RoutineLoadState::Stopped,
                "manual stop",
            )
            .await
        }
        RoutineLoadStmt::Show(show) => execute_show(engine, current_db, show).await,
    }
}

async fn resolve_db(
    engine: &Engine,
    explicit: Option<&str>,
    current_db: Option<&str>,
) -> Result<(DbId, String)> {
    let name = match explicit {
        Some(db) => db,
        None => current_db
            .ok_or_else(|| Error::new(ErrorKind::DatabaseNotFound, "no database selected"))?,
    };
    let db = engine.database(name).await?;
    Ok((db.id, db.name))
}

async fn execute_create(
    engine: &Engine,
    current_db: Option<&str>,
    stmt: CreateRoutineLoadStmt,
) -> Result<QueryOutput> {
    let (db_id, _db_name) = resolve_db(engine, stmt.job.database.as_deref(), current_db).await?;
    let table = engine
        .catalog
        .table_by_name(db_id, &stmt.table)
        .await?
        .ok_or_else(|| {
            Error::new(
                ErrorKind::TableNotFound,
                format!("table '{}' not found", stmt.table),
            )
        })?;
    ensure_stream_load_allowed(&table)?;

    // Validate security protocol, SASL/SSL properties, Secret, and job options
    // BEFORE writing anything to MetaStore.
    let spec = validate_create_routine_load(&stmt, db_id, &table)?;

    // In default builds without `ferrolap-load/kafka`, this returns
    // ErrorKind::Unsupported before persisting anything to `l/rl/job/`.
    let _consumer = create_kafka_consumer(&spec.connect)?;

    let _job = create_routine_load_job(engine.metadata.as_ref(), spec.job).await?;
    Ok(command_complete())
}

async fn execute_transition(
    engine: &Engine,
    current_db: Option<&str>,
    name: RoutineLoadName,
    target: RoutineLoadState,
    reason: &str,
) -> Result<QueryOutput> {
    let (db_id, db_name) = resolve_db(engine, name.database.as_deref(), current_db).await?;
    let Some((job, _)) =
        find_routine_load_job_by_name(engine.metadata.as_ref(), db_id, &name.name).await?
    else {
        return Err(Error::invalid_argument(format!(
            "routine load job '{}.{}' not found",
            db_name, name.name
        )));
    };
    let _ = transition_routine_load_job(
        engine.metadata.as_ref(),
        job.job_id,
        target,
        reason.to_owned(),
    )
    .await?;
    Ok(command_complete())
}

async fn execute_show(
    engine: &Engine,
    current_db: Option<&str>,
    show: ShowRoutineLoadStmt,
) -> Result<QueryOutput> {
    let (db_filter, name_filter) = match show.job {
        Some(job_name) => {
            let (db_id, _) = resolve_db(engine, job_name.database.as_deref(), current_db).await?;
            (Some(db_id), Some(job_name.name))
        }
        None => match current_db {
            Some(name) => (Some(engine.database(name).await?.id), None),
            None => (None, None),
        },
    };

    let jobs = list_routine_load_jobs(engine.metadata.as_ref(), db_filter).await?;

    // Resolve database and table names for display.
    let mut db_names: BTreeMap<DbId, String> = BTreeMap::new();
    for db in engine.catalog.list_databases().await? {
        db_names.insert(db.id, db.name);
    }
    let mut table_names: BTreeMap<TableId, String> = BTreeMap::new();

    let mut job_ids = Vec::new();
    let mut names = Vec::new();
    let mut dbs = Vec::new();
    let mut tables = Vec::new();
    let mut states = Vec::new();
    let mut epochs = Vec::new();
    let mut topics = Vec::new();
    let mut brokers = Vec::new();
    let mut formats = Vec::new();
    let mut progress_col = Vec::new();
    let mut reasons = Vec::new();

    for job in jobs {
        if !show.all && job.state == RoutineLoadState::Stopped {
            continue;
        }
        if let Some(ref want) = name_filter
            && &job.name != want
        {
            continue;
        }
        let db_name = db_names
            .get(&job.db())
            .cloned()
            .unwrap_or_else(|| job.db_id.to_string());
        let table_name = if let Some(cached) = table_names.get(&job.table()) {
            cached.clone()
        } else {
            let resolved = engine
                .catalog
                .get_table(job.table())
                .await?
                .map_or_else(|| job.table_id.to_string(), |t| t.name);
            table_names.insert(job.table(), resolved.clone());
            resolved
        };
        let prog = list_routine_load_progress(engine.metadata.as_ref(), job.job_id).await?;
        let prog_str = prog
            .iter()
            .map(|(p, v)| format!("{p}:{}", v.next_offset))
            .collect::<Vec<_>>()
            .join(",");

        job_ids.push(i64::try_from(job.job_id).unwrap_or(i64::MAX));
        names.push(job.name);
        dbs.push(db_name);
        tables.push(table_name);
        states.push(job.state.as_str().to_owned());
        epochs.push(i64::try_from(job.epoch).unwrap_or(i64::MAX));
        topics.push(job.topic);
        brokers.push(job.brokers);
        formats.push(job.format.as_str().to_owned());
        progress_col.push(prog_str);
        reasons.push(job.reason);
    }

    rows(RecordBatch::try_from_iter([
        ("JobId", Arc::new(Int64Array::from(job_ids)) as _),
        ("Name", Arc::new(StringArray::from(names)) as _),
        ("DbName", Arc::new(StringArray::from(dbs)) as _),
        ("TableName", Arc::new(StringArray::from(tables)) as _),
        ("State", Arc::new(StringArray::from(states)) as _),
        ("Epoch", Arc::new(Int64Array::from(epochs)) as _),
        ("Topic", Arc::new(StringArray::from(topics)) as _),
        ("Brokers", Arc::new(StringArray::from(brokers)) as _),
        ("Format", Arc::new(StringArray::from(formats)) as _),
        ("Progress", Arc::new(StringArray::from(progress_col)) as _),
        ("Reason", Arc::new(StringArray::from(reasons)) as _),
    ]))
}

#[cfg(test)]
mod tests {
    use arrow::array::{Int64Array, StringArray};
    use ferrolap_catalog::CatalogStore;
    use ferrolap_common::ErrorKind;
    use ferrolap_load::routine_load::{
        RoutineLoadFormat, RoutineLoadJob, RoutineLoadState, create_routine_load_job,
        kafka_feature_enabled, list_routine_load_jobs,
    };
    use futures::TryStreamExt;

    use crate::{Engine, QueryOutput};

    #[tokio::test]
    async fn default_build_create_routine_load_returns_unsupported_and_writes_nothing() {
        let engine = Engine::open();
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE rl_db").await.unwrap();
        session.execute_sql("USE rl_db").await.unwrap();
        session
            .execute_sql("CREATE TABLE events (id BIGINT, v VARCHAR(32)) DUPLICATE KEY(id)")
            .await
            .unwrap();

        // Security properties & secret must return Unsupported and write nothing.
        for sql in [
            "CREATE ROUTINE LOAD j_sasl ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't', 'property.security.protocol' = 'sasl_plaintext')",
            "CREATE ROUTINE LOAD j_ssl ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't', 'property.security.protocol' = 'ssl')",
            "CREATE ROUTINE LOAD j_sec ON events PROPERTIES ('secret' = 's1') FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't')",
        ] {
            let err = session.execute_sql(sql).await.err().unwrap();
            assert_eq!(err.kind(), &ErrorKind::Unsupported, "sql={sql}");
        }

        // Plaintext CREATE ROUTINE LOAD in default build (without `kafka` feature) returns Unsupported.
        if !kafka_feature_enabled() {
            let err = session
                .execute_sql(
                    "CREATE ROUTINE LOAD j_plain ON events FROM KAFKA ('kafka_broker_list' = '127.0.0.1:9092', 'kafka_topic' = 't')",
                )
                .await
                .err().unwrap();
            assert_eq!(err.kind(), &ErrorKind::Unsupported);
        }

        assert!(
            list_routine_load_jobs(engine.metadata.as_ref(), None)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn show_pause_resume_stop_routine_load_via_sql() {
        let engine = Engine::open();
        let session = engine.open_embedded_session();
        session.execute_sql("CREATE DATABASE rl_db").await.unwrap();
        session.execute_sql("USE rl_db").await.unwrap();
        session
            .execute_sql("CREATE TABLE events (id BIGINT, v VARCHAR(32)) DUPLICATE KEY(id)")
            .await
            .unwrap();

        let db = engine.database("rl_db").await.unwrap();
        let table = engine
            .catalog
            .table_by_name(db.id, "events")
            .await
            .unwrap()
            .unwrap();
        let job = RoutineLoadJob {
            format_version: 1,
            job_id: 0,
            db_id: db.id.0,
            name: "orders_rl".to_owned(),
            table_id: table.id.0,
            state: RoutineLoadState::Running,
            epoch: 1,
            topic: "orders_tp".to_owned(),
            brokers: "127.0.0.1:9092".to_owned(),
            partitions: Vec::new(),
            format: RoutineLoadFormat::Csv,
            column_separator: ",".to_owned(),
            columns: Vec::new(),
            strict_mode: false,
            max_filter_ratio_ppm: 1_000_000,
            max_error_number: 0,
            max_batch_interval_ms: 10_000,
            max_batch_rows: 200_000,
            max_batch_bytes: 100 * 1024 * 1024,
            secret_name: String::new(),
            created_at_ms: 1,
            paused_at_ms: 0,
            reason: String::new(),
        };
        create_routine_load_job(engine.metadata.as_ref(), job)
            .await
            .unwrap();

        async fn collect_batches(out: QueryOutput) -> Vec<arrow::record_batch::RecordBatch> {
            let QueryOutput::Rows { stream, .. } = out else {
                panic!("expected Rows");
            };
            stream.try_collect().await.unwrap()
        }

        async fn check_state(out: QueryOutput, expected_state: &str, expected_epoch: i64) {
            let batches = collect_batches(out).await;
            assert_eq!(batches.len(), 1);
            let batch = &batches[0];
            assert_eq!(batch.num_rows(), 1);
            let states = batch
                .column(4)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let epochs = batch
                .column(5)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(states.value(0), expected_state);
            assert_eq!(epochs.value(0), expected_epoch);
        }

        let out = session
            .execute_sql("SHOW ROUTINE LOAD FOR orders_rl")
            .await
            .unwrap();
        check_state(out, "RUNNING", 1).await;

        session
            .execute_sql("PAUSE ROUTINE LOAD FOR orders_rl")
            .await
            .unwrap();
        let out = session.execute_sql("SHOW ROUTINE LOAD").await.unwrap();
        check_state(out, "PAUSED", 2).await;

        session
            .execute_sql("RESUME ROUTINE LOAD FOR rl_db.orders_rl")
            .await
            .unwrap();
        let out = session.execute_sql("SHOW ROUTINE LOAD").await.unwrap();
        check_state(out, "RUNNING", 3).await;

        session
            .execute_sql("STOP ROUTINE LOAD FOR orders_rl")
            .await
            .unwrap();
        // SHOW ROUTINE LOAD hides STOPPED jobs; SHOW ALL ROUTINE LOAD includes them.
        let batches =
            collect_batches(session.execute_sql("SHOW ROUTINE LOAD").await.unwrap()).await;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 0);
        let out = session.execute_sql("SHOW ALL ROUTINE LOAD").await.unwrap();
        check_state(out, "STOPPED", 4).await;
    }
}
