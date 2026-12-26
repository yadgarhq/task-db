//! Migration 9, the id gate (yaadgaar #1075, plan `projects-refactor`, PX3).
//!
//! `task.project_id` and `task_counter.project_id` hold the project URN
//! `yadgar:project:<uuid>` after the cut-over SQL (ADR-1781). Migration 9 adds
//! a CHECK to each. A CHECK validates the rows already stored, so the
//! migration FAILS, and the store does not serve, while any row still holds a
//! name. That failure is the proof that the cut-over SQL ran first.
//!
//! Each test builds a database at 8, writes the BEFORE state itself, and then
//! runs the ordinary `apply` against the full set, as `tests/title_bound.rs`
//! does for migration 7.

mod support;

use std::time::Duration;

use support::{World, P_A, P_B, U1};
use yadgar_task_db::pb::yadgar::common::v1::Visibility;
use yadgar_task_db::pb::yadgar::task::v1::TaskStatus;
use yadgar_task_db::schema;

/// A project NAME, the value every row held before the cut-over.
const NAME: &str = "yadgarhq/docs";

async fn ledger_head(w: &World) -> u64 {
    sqlx::query_scalar(
        "SELECT CAST(COALESCE(MAX(version), 0) AS UNSIGNED) FROM yadgar_schema_migrations",
    )
    .fetch_one(&w.pool)
    .await
    .expect("the migration ledger")
}

async fn apply(w: &World) -> Result<u64, yadgar_store::migrate::MigrationError> {
    yadgar_store::migrate::apply(
        &w.pool,
        &schema::migrations().expect("set"),
        &support::lock(),
    )
    .await
}

async fn seed_counter(w: &World, project: &str, next: u32) {
    sqlx::query("INSERT INTO task_counter (project_id, next_number) VALUES (?, ?)")
        .bind(project)
        .bind(next)
        .execute(&w.pool)
        .await
        .expect("seed counter");
}

async fn stored_project(w: &World, id: &str) -> String {
    sqlx::query_scalar("SELECT project_id FROM task WHERE id = ?")
        .bind(id)
        .fetch_one(&w.pool)
        .await
        .expect("the row")
}

/// Assert the refusal is the CHECK failing on existing rows, and names
/// `constraint`. A "Duplicate CHECK constraint name" error names the
/// constraint too, so the text `failed for` is asserted as well.
fn assert_refused_by(refused: Result<u64, impl std::fmt::Display>, constraint: &str) {
    let err = match refused {
        Ok(v) => panic!("migration 9 must refuse a name, and it applied up to {v}"),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains("migration 9"),
        "the refusal names migration 9: {err}"
    );
    assert!(
        err.contains(constraint) && err.contains("failed for"),
        "the refusal names {constraint} failing on a stored row: {err}"
    );
}

/// Every row holds an id, so migration 9 applies, and the CHECK is then in
/// force for every later writer.
#[tokio::test]
async fn migration_9_applies_when_every_row_holds_an_id() {
    let w = World::fresh_at("td_m9_admit", 8).await;
    w.seed_rows(P_A, U1, 2, TaskStatus::Open).await;
    w.seed_row(P_B, U1, 1, Visibility::Org as i8, "").await;
    seed_counter(&w, P_B, 1).await;

    assert_eq!(w.migrate_to_head().await, 10);

    let refused = sqlx::query("INSERT INTO task_counter (project_id, next_number) VALUES (?, 1)")
        .bind(NAME)
        .execute(&w.pool)
        .await
        .expect_err("after migration 9 a name is refused");
    assert!(
        refused.to_string().contains("ck_task_counter_project_id"),
        "{refused}"
    );
}

/// One `task` row holding a name stops migration 9, names
/// `ck_task_project_id`, records nothing in the ledger and changes no row.
#[tokio::test]
async fn a_task_row_holding_a_name_stops_migration_9() {
    let w = World::fresh_at("td_m9_task", 8).await;
    w.seed_row(P_A, U1, 1, Visibility::Private as i8, "").await;
    let named = w.seed_row(NAME, U1, 1, Visibility::Private as i8, "").await;

    assert_refused_by(apply(&w).await, "ck_task_project_id");
    assert_eq!(ledger_head(&w).await, 8, "migration 9 must not be recorded");
    assert_eq!(
        stored_project(&w, &named).await,
        NAME,
        "the row is unchanged"
    );
}

/// The same refusal for `task_counter`, with no `task` row holding a name.
#[tokio::test]
async fn a_task_counter_row_holding_a_name_stops_migration_9() {
    let w = World::fresh_at("td_m9_counter", 8).await;
    w.seed_rows(P_A, U1, 1, TaskStatus::Open).await;
    seed_counter(&w, NAME, 3).await;

    assert_refused_by(apply(&w).await, "ck_task_counter_project_id");
    assert_eq!(ledger_head(&w).await, 8, "migration 9 must not be recorded");
}

/// DDL is not transactional: when only `task_counter` refuses, the `task`
/// CHECK is already in place at ledger 8. Once the operator rewrites the row,
/// the next boot applies migration 9 instead of failing on a duplicate
/// constraint.
#[tokio::test]
async fn migration_9_applies_on_the_next_boot_once_the_rows_are_rewritten() {
    let w = World::fresh_at("td_m9_retry", 8).await;
    w.seed_rows(P_A, U1, 1, TaskStatus::Open).await;
    seed_counter(&w, NAME, 3).await;
    assert_refused_by(apply(&w).await, "ck_task_counter_project_id");

    sqlx::query("UPDATE task_counter SET project_id = ? WHERE project_id = ?")
        .bind(P_B)
        .bind(NAME)
        .execute(&w.pool)
        .await
        .expect("the cut-over rewrite");

    assert_eq!(apply(&w).await.expect("the retry applies"), 10);
}

/// The binary itself: against a database holding a name it exits non-zero,
/// prints the constraint, and never listens.
#[tokio::test]
async fn the_store_does_not_serve_while_a_row_holds_a_name() {
    const DB: &str = "td_m9_boot";
    let w = World::fresh_at(DB, 8).await;
    w.seed_row(NAME, U1, 1, Visibility::Private as i8, "").await;
    w.pool.close().await;

    let root =
        std::env::temp_dir().join(format!("yadgar-task-db-m9-fixture-{}", std::process::id()));
    std::fs::create_dir_all(&root).expect("the fixture directory");
    let env = support::boot_cleartext_env(DB, &root.join("db-password"));

    let mut task_db = support::Booted::start(&env);
    let status = task_db.wait_for_exit("on the refused migration", Duration::from_secs(60));
    let seen = task_db.seen().join("\n");

    assert!(
        !status.success(),
        "a refused migration exits non-zero: {seen}"
    );
    assert!(
        seen.contains("ck_task_project_id"),
        "the operator reads the constraint: {seen}"
    );
    assert!(
        !seen.contains("\"task-db listening\""),
        "the store must not serve: {seen}"
    );
}
