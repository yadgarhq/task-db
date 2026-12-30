//! The tombstone erase, end to end against a real MariaDB (stage B4,
//! ADR-1719 BGQ5, ADR-1721).
//!
//! The loop and its policy are `yadgar-sweep`'s and are tested there. These
//! tests prove task-db's WIRING: migration 11's index, the statement, the
//! window, and what a caller sees once a soft-deleted task is erased.
//!
//! `T0` is the engine's `NOW()`. `D(t, age)` is task `t` with
//! `deleted_at = T0 - age`. The window is 30 days throughout.

mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{MySqlConnection, Row};
use support::{age_tombstone, count_tombstones, row_exists, seed_tombstones, World, P_A, U1};
use tonic::{Request, Status};
use yadgar_sweep::{run_pass, Batch, BatchFuture, Cutoff, Outcome};
use yadgar_task_db::pb::yadgar::task::v1::task_db_service_server::TaskDbService as _;
use yadgar_task_db::pb::yadgar::task::v1::{
    get_task_request, GetTaskRequest, Task, TaskStatus, UpdateTaskRequest,
};
use yadgar_task_db::sweep::{
    self, TombstoneBatch, BATCH_CAP, BATCH_SIZE, INTERVAL, MODULE, TOMBSTONE_KIND,
};

const WINDOW: u32 = 30;
const NEVER: &str = "yadgar:task:0192ffff-ffff-7fff-bfff-ffffffffffff";

fn spec() -> yadgar_sweep::SweepSpec {
    sweep::tombstone_spec(WINDOW).expect("spec")
}

/// A task created and then deleted through the RPCs, its tombstone aged to
/// `days` days before `T0`. Answers its id and number.
async fn tombstone(w: &World, title: &str, days: u32) -> (String, u32) {
    let made = w.try_create(P_A, U1, title).await.expect("create");
    let id = made.meta.expect("meta").id;
    w.delete_keyed(&id, 1, None).await.expect("delete");
    age_tombstone(&w.pool, &id, days).await;
    (id, made.number)
}

/// The row as stored, for an "unchanged" comparison.
async fn stored(w: &World, id: &str) -> (u64, Option<String>, String, String) {
    let row = sqlx::query(
        "SELECT version, CAST(deleted_at AS CHAR) AS d, title, body FROM task WHERE id = ?",
    )
    .bind(id)
    .fetch_one(&w.pool)
    .await
    .expect("stored row");
    (
        row.try_get("version").expect("version"),
        row.try_get("d").expect("deleted_at"),
        row.try_get("title").expect("title"),
        row.try_get("body").expect("body"),
    )
}

fn same(a: &Status, b: &Status) -> bool {
    a.code() == b.code() && a.message() == b.message()
}

/// The constants are the claim sweep's, and the metrics are named `taskdb` /
/// `tombstone`.
#[test]
fn the_spec_carries_the_claim_sweeps_constants() {
    assert_eq!((MODULE, TOMBSTONE_KIND), ("taskdb", "tombstone"));
    let s = spec();
    assert_eq!(s.retention_days(), WINDOW);
    assert_eq!(s.batch_size(), BATCH_SIZE);
    assert_eq!(s.batch_cap(), BATCH_CAP);
    assert_eq!(s.interval(), INTERVAL);
}

/// Window 30: `D(t1, 31 days)` is erased; `D(t2, 29 days)` and a live `t3`
/// are unchanged.
#[tokio::test]
async fn the_window_erases_31_days_and_keeps_29_and_the_live_task() {
    let w = World::fresh("td_tomb_boundary").await;
    let (t1, _) = tombstone(&w, "t1", 31).await;
    let (t2, _) = tombstone(&w, "t2", 29).await;
    let t3 = w.create(P_A, U1, "t3").await;
    let (t2_before, t3_before) = (stored(&w, &t2).await, stored(&w, &t3).await);

    let report = run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 1));

    assert!(!row_exists(&w.pool, &t1).await, "t1 survived the pass");
    assert_eq!(stored(&w, &t2).await, t2_before, "t2 changed");
    assert_eq!(stored(&w, &t3).await, t3_before, "t3 changed");
    assert_eq!(t3_before.1, None, "t3 is live");
}

/// 2,500 expired tombstones and 3 live tasks: 3 `DELETE` statements of at
/// most 1,000 rows, the 3 live tasks remain, and `EXPLAIN` of the batch is a
/// `range` scan on `ix_task_deleted`.
#[tokio::test]
async fn three_batches_erase_2500_and_the_statement_is_a_range_scan() {
    let w = World::fresh("td_tomb_batches").await;
    seed_tombstones(&w.pool, "old-", 100, 2500, 31).await;
    let live = [
        w.create(P_A, U1, "a").await,
        w.create(P_A, U1, "b").await,
        w.create(P_A, U1, "c").await,
    ];
    sqlx::query("ANALYZE TABLE task")
        .execute(&w.pool)
        .await
        .expect("analyze");

    let mut conn = w.pool.acquire().await.expect("acquire");
    let cutoff: String =
        sqlx::query_scalar("SELECT DATE_FORMAT(NOW() - INTERVAL 30 DAY, '%Y-%m-%d %H:%i:%s')")
            .fetch_one(&mut *conn)
            .await
            .expect("cutoff");
    let explain = format!("EXPLAIN {}", sweep::TOMBSTONE_STATEMENT);
    let row = sqlx::query(sqlx::AssertSqlSafe(explain))
        .bind(&cutoff)
        .bind(BATCH_SIZE)
        .fetch_one(&mut *conn)
        .await
        .expect("explain");
    let key: Option<String> = row.try_get("key").expect("key column");
    let access: String = row.try_get("type").expect("type column");
    drop(conn);
    assert_eq!(key.as_deref(), Some("ix_task_deleted"));
    assert_eq!(access, "range");

    let report = run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 2500));
    assert_eq!(
        (report.batches, report.attempts),
        (3, 3),
        "3 DELETE statements"
    );
    assert_eq!(count_tombstones(&w.pool).await, 0);
    for id in &live {
        assert!(row_exists(&w.pool, id).await, "live task {id} was erased");
    }
}

/// A batch never erases past its limit: the statement carries `LIMIT ?`
/// bound to the crate's limit.
#[tokio::test]
async fn one_batch_erases_exactly_its_limit() {
    struct Once(AtomicBool);
    impl Batch for Once {
        fn run<'a>(
            &'a self,
            conn: &'a mut MySqlConnection,
            cutoff: &'a Cutoff,
            limit: u32,
        ) -> BatchFuture<'a> {
            self.0.store(true, Ordering::SeqCst);
            TombstoneBatch.run(conn, cutoff, limit)
        }
    }
    let w = World::fresh("td_tomb_limit").await;
    seed_tombstones(&w.pool, "k-", 0, 1500, 31).await;
    let one_batch =
        yadgar_sweep::SweepSpec::new(MODULE, TOMBSTONE_KIND, WINDOW, BATCH_SIZE, 1, INTERVAL)
            .expect("spec");
    let batch = Once(AtomicBool::new(false));
    let report = run_pass(&w.pool, &one_batch, &batch).await;
    assert!(batch.0.load(Ordering::SeqCst));
    assert_eq!((report.outcome, report.deleted), (Outcome::Capped, 1000));
    assert_eq!(count_tombstones(&w.pool).await, 500);
}

/// Task number 5 erased with `task_counter.next_number` 7: the next
/// `CreateTask` gets 8, and no task in the project has number 5 again.
#[tokio::test]
async fn an_erased_number_is_never_reissued() {
    let w = World::fresh("td_tomb_counter").await;
    let mut ids = Vec::new();
    for i in 1..=7u32 {
        let made = w
            .try_create(P_A, U1, &format!("n{i}"))
            .await
            .expect("create");
        assert_eq!(made.number, i);
        ids.push(made.meta.expect("meta").id);
    }
    w.delete_keyed(&ids[4], 1, None).await.expect("delete 5");
    age_tombstone(&w.pool, &ids[4], 31).await;
    let report = run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 1));
    assert!(!row_exists(&w.pool, &ids[4]).await);

    let next: u32 = sqlx::query_scalar("SELECT next_number FROM task_counter WHERE project_id = ?")
        .bind(P_A)
        .fetch_one(&w.pool)
        .await
        .expect("counter");
    assert_eq!(next, 7);
    let made = w.try_create(P_A, U1, "after").await.expect("create");
    assert_eq!(made.number, 8);
    let fives: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM task WHERE project_id = ? AND number = 5")
            .bind(P_A)
            .fetch_one(&w.pool)
            .await
            .expect("count");
    assert_eq!(fives, 0);
}

/// `t1` erased: `GetTask`, `GetTaskByNumber`, `ListTasks` and `UpdateTask`
/// each answer exactly as for an id that never existed.
#[tokio::test]
async fn an_erased_task_reads_as_one_that_never_existed() {
    let w = World::fresh("td_tomb_reads").await;
    let (t1, number) = tombstone(&w, "erased", 31).await;
    let kept = w.create(P_A, U1, "kept").await;
    run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert!(!row_exists(&w.pool, &t1).await);

    let get = |key| {
        w.db.get_task(Request::new(GetTaskRequest {
            scope: w.scope(P_A, U1),
            key: Some(key),
        }))
    };
    let erased = get(get_task_request::Key::Id(t1.clone()))
        .await
        .expect_err("erased");
    let never = get(get_task_request::Key::Id(NEVER.into()))
        .await
        .expect_err("never");
    assert!(same(&erased, &never), "GetTask: {erased:?} vs {never:?}");

    let erased = get(get_task_request::Key::Number(number))
        .await
        .expect_err("erased number");
    let never = get(get_task_request::Key::Number(9999))
        .await
        .expect_err("never number");
    assert!(
        same(&erased, &never),
        "GetTaskByNumber: {erased:?} vs {never:?}"
    );

    let listed: Vec<String> = w
        .list(P_A, U1)
        .await
        .into_iter()
        .map(|t| t.meta.expect("meta").id)
        .collect();
    assert_eq!(listed, [kept]);

    let update = |id: &str| {
        w.db.update_task(Request::new(UpdateTaskRequest {
            scope: w.scope(P_A, U1),
            id: id.into(),
            expect_version: 2,
            task: Some(Task {
                title: "late".into(),
                body: "b".into(),
                status: TaskStatus::Open as i32,
                ..Default::default()
            }),
            update_mask: None,
            caller_fingerprint: vec![],
            idempotency: None,
        }))
    };
    let erased = update(&t1).await.expect_err("erased update");
    let never = update(NEVER).await.expect_err("never update");
    assert!(same(&erased, &never), "UpdateTask: {erased:?} vs {never:?}");
}

/// `DeleteTask(t1)` with key `k9`, then `t1` erased: the same `DeleteTask`
/// with `k9` replays OK while its claim exists (the claim outlives the row).
#[tokio::test]
async fn a_delete_replays_from_its_claim_after_the_erase() {
    let w = World::fresh("td_tomb_replay").await;
    let t1 = w.create(P_A, U1, "doomed").await;
    w.delete_keyed(&t1, 1, Some("k9")).await.expect("delete");
    age_tombstone(&w.pool, &t1, 31).await;
    run_pass(&w.pool, &spec(), &TombstoneBatch).await;
    assert!(!row_exists(&w.pool, &t1).await);
    let claims: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM task_write WHERE idem_key = 'k9'")
        .fetch_one(&w.pool)
        .await
        .expect("claim");
    assert_eq!(claims, 1, "the erase took the delete's claim with the row");

    w.delete_keyed(&t1, 1, Some("k9"))
        .await
        .expect("the repeat replays from the claim");
}

/// `sweep::start_tombstones` makes the boot pass at once, and the shutdown
/// signal ends the task.
#[tokio::test(flavor = "multi_thread")]
async fn start_runs_a_pass_on_boot_and_stops_on_the_signal() {
    let w = World::fresh("td_tomb_start").await;
    seed_tombstones(&w.pool, "k-", 0, 3, 31).await;
    let stop = Arc::new(tokio::sync::Notify::new());
    let s = stop.clone();
    let handle = sweep::start_tombstones(w.pool.clone(), WINDOW, async move { s.notified().await })
        .expect("start");

    let deadline = Instant::now() + Duration::from_secs(10);
    while count_tombstones(&w.pool).await > 0 {
        assert!(Instant::now() < deadline, "no boot pass within 10 s");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.notify_one();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the loop ended on the signal")
        .expect("the loop did not panic");
}

/// `sweep::start_tombstones` refuses a window of 0, which only a broken boot
/// check could hand it (the knob's minimum is 1).
#[tokio::test]
async fn start_refuses_a_zero_window() {
    let w = World::fresh("td_tomb_zero").await;
    let refused = sweep::start_tombstones(w.pool.clone(), 0, std::future::pending::<()>());
    assert!(refused.is_err());
}

/// The tombstone sweep is a second statement on the same crate: the
/// statement names its index, and `Cargo.lock` holds one `yadgar-sweep`.
/// `tests/claim_retention.rs` bans a loop, a sleep and a retry in
/// `src/sweep.rs`.
#[test]
fn the_tombstone_sweep_is_a_second_statement_on_the_same_crate() {
    assert!(
        sweep::TOMBSTONE_STATEMENT.starts_with("DELETE FROM task FORCE INDEX (ix_task_deleted)")
    );
    assert!(sweep::TOMBSTONE_STATEMENT.contains("WHERE deleted_at < ?"));
    assert!(sweep::TOMBSTONE_STATEMENT.ends_with("ORDER BY deleted_at LIMIT ?"));
    let lock = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.lock"))
        .expect("Cargo.lock");
    assert_eq!(lock.matches("name = \"yadgar-sweep\"").count(), 1);
}

/// The binary: given `RETENTION_TOMBSTONE_DAYS=30`, it boots, the startup
/// line states the window (JSON, so `"retention.tombstoneDays":30`), and its
/// boot pass erases the expired tombstone and keeps the young one: `main`
/// starts the erase.
#[tokio::test(flavor = "multi_thread")]
async fn the_binary_boots_states_the_window_and_erases() {
    const DB: &str = "td_tomb_boot";
    let w = World::fresh(DB).await;
    seed_tombstones(&w.pool, "old-", 0, 3, 31).await;
    seed_tombstones(&w.pool, "young-", 3, 1, 29).await;
    let root = std::env::temp_dir().join(format!(
        "yadgar-task-db-tomb-fixture-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("the fixture directory");
    let env = support::boot_cleartext_env(DB, &root.join("db-password"));
    assert!(env
        .iter()
        .any(|(k, v)| k == "RETENTION_TOMBSTONE_DAYS" && v == "30"));

    let mut task_db = support::Booted::start(&env);
    task_db.wait_until_listening();
    let deadline = Instant::now() + Duration::from_secs(10);
    while count_tombstones(&w.pool).await > 1 {
        assert!(
            Instant::now() < deadline,
            "the binary made no boot pass in 10 s"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let seen = task_db.seen().join("\n");
    task_db.terminate();
    task_db.wait_for_exit("after SIGTERM", Duration::from_secs(30));
    let line = seen
        .lines()
        .find(|l| l.contains("\"task-db listening\""))
        .expect("the listening line");
    assert!(
        line.contains("\"retention.tombstoneDays\":30"),
        "the startup line does not state the window: {line}"
    );
    assert_eq!(
        count_tombstones(&w.pool).await,
        1,
        "the young tombstone stays"
    );
}

/// `PROTO_VERSION` names a tag at or after B0T (proto v10.0.0), whose
/// vendored `task.proto` states the erase on `DeleteTask`. CI exports the tag
/// and fails on any difference from `proto/`, so the vendored file is the tag.
#[test]
fn the_vendored_contract_states_the_erase_on_delete_task() {
    let root = env!("CARGO_MANIFEST_DIR");
    let version = std::fs::read_to_string(format!("{root}/PROTO_VERSION")).expect("PROTO_VERSION");
    let major: u32 = version
        .trim()
        .trim_start_matches('v')
        .split('.')
        .next()
        .and_then(|m| m.parse().ok())
        .expect("a vMAJOR.MINOR.PATCH tag");
    assert!(major >= 10, "{version:?} predates B0T (v10.0.0)");
    let proto = std::fs::read_to_string(format!("{root}/proto/yadgar/task/v1/task.proto"))
        .expect("task.proto");
    let at = proto
        .find("rpc DeleteTask(")
        .expect("DeleteTask in task.proto");
    let comment = &proto[proto[..at].rfind("rpc ListTasks(").expect("ListTasks")..at];
    assert!(comment.contains("retention.tombstoneDays"), "{comment}");
    assert!(comment.contains("never existed"), "{comment}");
    assert!(comment.contains("not reissued"), "{comment}");
}
