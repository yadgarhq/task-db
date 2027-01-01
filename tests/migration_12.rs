//! Migration 12: ids and claim keys compare byte for byte (yaadgaar #1489,
//! ADR-1808; supersedes #1054).
//!
//! Before it, every string column took the server default collation,
//! `utf8mb4_uca1400_ai_ci`. That collation folds case and accents and is PAD
//! SPACE, so `'k'` and `'k '` were one claim key, and a task id in another
//! case, or with a trailing space, matched the stored row.
//!
//! Each behaviour test goes through the service, against a database the whole
//! set built. The shape test reads `information_schema`, so it also proves
//! that type, nullability and default survived the MODIFY. The upgrade test
//! builds at 11, writes rows, and runs the ordinary `apply` over them.

mod support;

use support::{World, P_A, P_B, U1};
use tonic::{Code, Request};
use yadgar_task_db::pb::yadgar::common::v1::Visibility;
use yadgar_task_db::pb::yadgar::task::v1::task_db_service_server::TaskDbService as _;
use yadgar_task_db::pb::yadgar::task::v1::*;

/// `(table, column, COLUMN_TYPE, IS_NULLABLE, COLUMN_DEFAULT)` for every
/// column migration 12 moves. `COLUMN_DEFAULT` is as MariaDB reports it: a
/// quoted literal, or `None` for no default. The set is built to head, so
/// `team_id` is the width migration 13 gives it.
const MOVED: [(&str, &str, &str, &str, Option<&str>); 10] = [
    ("task", "id", "varchar(96)", "NO", None),
    ("task", "project_id", "varchar(255)", "NO", None),
    ("task", "owner_user_id", "varchar(64)", "NO", None),
    ("task", "team_id", "varchar(96)", "NO", Some("''")),
    ("task", "created_by", "varchar(64)", "NO", None),
    ("task", "updated_by", "varchar(64)", "NO", None),
    ("task_counter", "project_id", "varchar(255)", "NO", None),
    ("task_write", "project_id", "varchar(255)", "NO", None),
    ("task_write", "user_id", "varchar(64)", "NO", None),
    ("task_write", "idem_key", "varchar(255)", "NO", None),
];

async fn get_by_id(w: &World, id: &str) -> Result<GetTaskResponse, tonic::Status> {
    w.db.get_task(Request::new(GetTaskRequest {
        scope: w.scope(P_A, U1),
        key: Some(get_task_request::Key::Id(id.into())),
    }))
    .await
    .map(|r| r.into_inner())
}

fn created_id(r: CreateTaskResponse) -> String {
    r.meta.expect("meta").id
}

/// `k` and `k ` are two claims. Each replays its own answer and never the
/// other's. The titles are the same, so under PAD SPACE the second create
/// was a REPLAY of the first and answered with the first task's id.
#[tokio::test]
async fn keys_differing_by_a_trailing_space_are_distinct_claims() {
    let w = World::fresh("td_m12_idem").await;

    let first = created_id(w.create_keyed("k", "same").await.expect("create k"));
    let second = created_id(w.create_keyed("k ", "same").await.expect("create k-space"));
    assert_ne!(
        first, second,
        "'k ' is its own claim, so it creates its own task"
    );

    let again_first = created_id(w.create_keyed("k", "same").await.expect("replay k"));
    let again_second = created_id(w.create_keyed("k ", "same").await.expect("replay k-space"));
    assert_eq!(again_first, first, "'k' replays its own answer");
    assert_eq!(again_second, second, "'k ' replays its own answer");
    assert_eq!(w.count_titled("same").await, 2, "two keys, two tasks");
}

/// A task id with a trailing space does not read the stored row.
#[tokio::test]
async fn a_trailing_space_id_does_not_match_the_stored_row() {
    let w = World::fresh("td_m12_pad").await;
    let id = w.create(P_A, U1, "stored").await;
    assert!(get_by_id(&w, &id).await.is_ok(), "the id itself reads");

    let refused = get_by_id(&w, &format!("{id} "))
        .await
        .expect_err("a trailing-space id is another id");
    assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
}

/// A task id in another case does not read the stored row. Only the UUID is
/// upper-cased: the id stays a well-formed URN, so nothing but the
/// collation decides the answer.
#[tokio::test]
async fn an_id_in_another_case_does_not_match_the_stored_row() {
    let w = World::fresh("td_m12_case").await;
    let id = w.create(P_A, U1, "stored").await;
    let uuid = id.strip_prefix("yadgar:task:").expect("a task URN");
    let upper = format!("yadgar:task:{}", uuid.to_uppercase());
    assert_ne!(upper, id, "the UUID holds hex letters to upper-case");

    let refused = get_by_id(&w, &upper)
        .await
        .expect_err("an id in another case is another id");
    assert_eq!(refused.code(), Code::NotFound, "{refused:?}");
}

/// Every moved column is `utf8mb4` / `utf8mb4_nopad_bin`, and keeps the type,
/// nullability and default migrations 1, 3 and 4 gave it.
#[tokio::test]
async fn every_id_and_key_column_is_nopad_bin_with_its_shape_kept() {
    let w = World::fresh("td_m12_shape").await;
    for (table, column, ty, nullable, default) in MOVED {
        let row: (String, String, String, String, Option<String>) = sqlx::query_as(
            "SELECT CHARACTER_SET_NAME, COLLATION_NAME, COLUMN_TYPE, IS_NULLABLE,
                    COLUMN_DEFAULT
               FROM information_schema.COLUMNS
              WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?",
        )
        .bind(table)
        .bind(column)
        .fetch_one(&w.pool)
        .await
        .unwrap_or_else(|e| panic!("{table}.{column}: {e}"));
        assert_eq!(row.0, "utf8mb4", "{table}.{column} character set");
        assert_eq!(row.1, "utf8mb4_nopad_bin", "{table}.{column} collation");
        assert_eq!(row.2, ty, "{table}.{column} type");
        assert_eq!(row.3, nullable, "{table}.{column} nullability");
        assert_eq!(row.4.as_deref(), default, "{table}.{column} default");
    }
}

/// Over a database at 11 that holds rows, migration 12 applies, keeps every
/// row, and keeps migration 9's CHECKs and the per-project number UNIQUE.
#[tokio::test]
async fn migration_12_keeps_the_rows_and_the_constraints() {
    let w = World::fresh_at("td_m12_upgrade", 11).await;
    let a = w.seed_row(P_A, U1, 1, Visibility::Private as i8, "").await;
    let b = w.seed_row(P_B, U1, 1, Visibility::Org as i8, "").await;
    sqlx::query("INSERT INTO task_counter (project_id, next_number) VALUES (?, 1), (?, 1)")
        .bind(P_A)
        .bind(P_B)
        .execute(&w.pool)
        .await
        .expect("seed counters");

    assert_eq!(w.migrate_to_head().await, 13);

    for id in [&a, &b] {
        assert!(support::row_exists(&w.pool, id).await, "{id} survives");
    }
    let checks: Vec<String> = sqlx::query_scalar(
        "SELECT CONSTRAINT_NAME FROM information_schema.CHECK_CONSTRAINTS
          WHERE CONSTRAINT_SCHEMA = DATABASE() ORDER BY CONSTRAINT_NAME",
    )
    .fetch_all(&w.pool)
    .await
    .expect("check constraints");
    for name in ["ck_task_counter_project_id", "ck_task_project_id"] {
        assert!(checks.iter().any(|c| c == name), "{name} kept: {checks:?}");
    }
    let duplicate = sqlx::query(
        "INSERT INTO task
           (id, project_id, owner_user_id, visibility, created_by, updated_by,
            number, title, body, status)
         VALUES ('yadgar:task:dup', ?, ?, 1, ?, ?, 1, 't', 'b', 1)",
    )
    .bind(P_A)
    .bind(U1)
    .bind(U1)
    .bind(U1)
    .execute(&w.pool)
    .await
    .expect_err("a second task 1 in P_A is refused");
    assert!(
        duplicate.to_string().contains("uq_task_project_number"),
        "the per-project number stays unique: {duplicate}"
    );
}
