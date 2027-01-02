//! Migration 14: the child table `task_tag_ids` (proto v23.0.0, yaadgaar
//! #1097 stage 2).
//!
//! Over a database at 13 that holds tasks, the migration applies, keeps every
//! row, and the table it creates takes ids for an old task. Its shape is the
//! one the plan states: `task_id` restating `task.id`, `ord`, `tag_id`, the
//! primary key, the tag index and the cascading foreign key.

mod support;

use support::{World, P_A, U1};
use yadgar_task_db::pb::yadgar::common::v1::Visibility;

#[tokio::test]
async fn migration_14_keeps_the_rows_and_adds_the_table() {
    let w = World::fresh_at("td_m14_upgrade", 13).await;
    let old = w.seed_row(P_A, U1, 1, Visibility::Private as i8, "").await;

    assert_eq!(w.migrate_to_head().await, 14);

    let task = w.read(P_A, U1, &old).await.expect("the old task reads");
    assert_eq!(task.title, "seeded 1");
    assert!(task.tag_ids.is_empty(), "an old task holds no ids");

    let id = "yadgar:tag:0192a000-0000-7000-8000-000000000001";
    sqlx::query("INSERT INTO task_tag_ids (task_id, ord, tag_id) VALUES (?, 0, ?)")
        .bind(&old)
        .bind(id)
        .execute(&w.pool)
        .await
        .expect("an old task takes an id");
    assert_eq!(
        w.read(P_A, U1, &old).await.expect("read").tag_ids,
        vec![id.to_string()]
    );
}

#[tokio::test]
async fn task_tag_ids_has_the_planned_shape() {
    let w = World::fresh("td_m14_shape").await;
    let columns: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
        "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE, COLLATION_NAME
           FROM information_schema.COLUMNS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'task_tag_ids'
          ORDER BY ORDINAL_POSITION",
    )
    .fetch_all(&w.pool)
    .await
    .expect("columns");
    let nopad = Some("utf8mb4_nopad_bin".to_string());
    assert_eq!(
        columns,
        vec![
            (
                "task_id".into(),
                "varchar(96)".into(),
                "NO".into(),
                nopad.clone()
            ),
            ("ord".into(), "smallint(6)".into(), "NO".into(), None),
            ("tag_id".into(), "varchar(47)".into(), "NO".into(), nopad),
        ]
    );

    let keys: Vec<(String, String, u64)> = sqlx::query_as(
        "SELECT INDEX_NAME, COLUMN_NAME, CAST(SEQ_IN_INDEX AS UNSIGNED)
           FROM information_schema.STATISTICS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'task_tag_ids'
          ORDER BY INDEX_NAME, SEQ_IN_INDEX",
    )
    .fetch_all(&w.pool)
    .await
    .expect("keys");
    assert_eq!(
        keys,
        vec![
            ("ix_task_tag_ids_tag".into(), "tag_id".into(), 1),
            ("ix_task_tag_ids_tag".into(), "task_id".into(), 2),
            ("PRIMARY".into(), "task_id".into(), 1),
            ("PRIMARY".into(), "tag_id".into(), 2),
        ]
    );

    let fk: (String, String, String) = sqlx::query_as(
        "SELECT CONSTRAINT_NAME, REFERENCED_TABLE_NAME, DELETE_RULE
           FROM information_schema.REFERENTIAL_CONSTRAINTS
          WHERE CONSTRAINT_SCHEMA = DATABASE() AND TABLE_NAME = 'task_tag_ids'",
    )
    .fetch_one(&w.pool)
    .await
    .expect("the foreign key");
    assert_eq!(
        fk,
        (
            "fk_task_tag_ids_task".into(),
            "task".into(),
            "CASCADE".into()
        )
    );
}
