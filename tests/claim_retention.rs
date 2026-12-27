//! The D9 claim sweep, end to end against a real MariaDB (stage B1,
//! ADR-1841).
//!
//! The loop and its policy are `yadgar-sweep`'s and are tested there. These
//! tests prove task-db's WIRING: migration 10's index, the statement, the
//! window, and what a caller of `CreateTask` sees on each side of it.
//!
//! `T0` is the engine's `NOW()`. A claim "aged N days" has
//! `created_at = T0 - N days`. The window is 30 days throughout.

mod support;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::{Connection, MySqlConnection, Row};
use support::{age_claim, count_claims, seed_claims, World};
use yadgar_sweep::{run_pass, Batch, BatchFuture, Cutoff, Hooks, Inject, Outcome};
use yadgar_task_db::sweep::{self, ClaimBatch, BATCH_CAP, BATCH_SIZE, INTERVAL, KIND, MODULE};

const WINDOW: u32 = 30;

fn spec() -> yadgar_sweep::SweepSpec {
    sweep::spec(WINDOW).expect("spec")
}

/// The contract constants are the plan's, as AU5's: 1,000 rows a batch, 100
/// batches a pass, a pass an hour, and the metrics named `taskdb` / `claim`.
#[test]
fn the_spec_carries_the_plans_constants() {
    assert_eq!(BATCH_SIZE, 1000);
    assert_eq!(BATCH_CAP, 100);
    assert_eq!(INTERVAL, Duration::from_secs(3600));
    assert_eq!((MODULE, KIND), ("taskdb", "claim"));
    let s = spec();
    assert_eq!(s.retention_days(), WINDOW);
    assert_eq!(s.batch_size(), 1000);
    assert_eq!(s.batch_cap(), 100);
}

/// Given an empty `task_write`, one pass is one short batch: `ok`, nothing
/// deleted, and the store still serves.
#[tokio::test]
async fn an_empty_table_is_one_short_batch_and_ok() {
    let w = World::fresh("td_claim_empty").await;
    let report = run_pass(&w.pool, &spec(), &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!((report.deleted, report.batches), (0, 1));
    assert_eq!(count_claims(&w.pool).await, 0);
}

/// The window boundary: a claim aged 31 days goes, one aged 29 days stays, and
/// so does one created 1 day ago.
#[tokio::test]
async fn the_window_boundary_keeps_29_days_and_deletes_31() {
    let w = World::fresh("td_claim_boundary").await;
    seed_claims(&w.pool, "old-", 5, 31).await;
    seed_claims(&w.pool, "edge-", 5, 29).await;
    seed_claims(&w.pool, "new-", 5, 1).await;

    let report = run_pass(&w.pool, &spec(), &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!(report.deleted, 5);

    let left: Vec<String> = sqlx::query_scalar("SELECT idem_key FROM task_write ORDER BY idem_key")
        .fetch_all(&w.pool)
        .await
        .expect("keys");
    assert_eq!(left.len(), 10);
    assert!(
        left.iter().all(|k| !k.starts_with("old-")),
        "a claim older than the window survived: {left:?}"
    );
}

/// 2,500 old rows and 3 newer ones: 3 batches of at most 1,000, the 3 newer
/// rows remain, and `EXPLAIN` of the batch statement is a `range` scan on
/// `ix_task_write_created`.
#[tokio::test]
async fn three_batches_delete_2500_and_the_statement_is_a_range_scan() {
    let w = World::fresh("td_claim_batches").await;
    seed_claims(&w.pool, "k-", 2500, 31).await;
    seed_claims(&w.pool, "n-", 3, 1).await;
    sqlx::query("ANALYZE TABLE task_write")
        .execute(&w.pool)
        .await
        .expect("analyze");

    let mut conn = w.pool.acquire().await.expect("acquire");
    // The cutoff a pass binds: the engine's `NOW() - 30 days`, as text.
    let cutoff: String =
        sqlx::query_scalar("SELECT DATE_FORMAT(NOW() - INTERVAL 30 DAY, '%Y-%m-%d %H:%i:%s')")
            .fetch_one(&mut *conn)
            .await
            .expect("cutoff");
    let explain = format!("EXPLAIN {}", sweep::STATEMENT);
    let row = sqlx::query(sqlx::AssertSqlSafe(explain))
        .bind(&cutoff)
        .bind(BATCH_SIZE)
        .fetch_one(&mut *conn)
        .await
        .expect("explain");
    let key: Option<String> = row.try_get("key").expect("key column");
    let access: String = row.try_get("type").expect("type column");
    drop(conn);
    assert_eq!(key.as_deref(), Some("ix_task_write_created"));
    assert_eq!(access, "range");

    let report = run_pass(&w.pool, &spec(), &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!(report.deleted, 2500);
    assert_eq!(
        (report.batches, report.attempts),
        (3, 3),
        "3 DELETE statements"
    );
    let left: Vec<String> = sqlx::query_scalar("SELECT idem_key FROM task_write ORDER BY idem_key")
        .fetch_all(&w.pool)
        .await
        .expect("keys");
    assert_eq!(left, ["n-1", "n-2", "n-3"]);
}

/// 150,000 old rows: the pass stops after 100 batches and 50,000 remain.
/// The `capped` counter is read in `tests/claim_retention_metrics.rs`.
#[tokio::test]
async fn a_pass_stops_after_100_batches() {
    let w = World::fresh("td_claim_capped").await;
    seed_claims(&w.pool, "k-", 150_000, 31).await;

    let report = run_pass(&w.pool, &spec(), &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Capped);
    assert_eq!(report.batches, 100);
    assert_eq!(count_claims(&w.pool).await, 50_000);
}

/// Inside the window the replay holds: a claim aged 29 days answers the first
/// task's id, and one task exists.
#[tokio::test]
async fn a_retry_inside_the_window_replays() {
    let w = World::fresh("td_claim_replay").await;
    let first = w.create_keyed("k1", "once").await.expect("create");
    age_claim(&w.pool, "k1", 29).await;

    run_pass(&w.pool, &spec(), &ClaimBatch).await;
    let again = w.create_keyed("k1", "once").await.expect("repeat");

    assert_eq!(again.meta.expect("meta").id, first.meta.expect("meta").id);
    assert_eq!(w.count_titled("once").await, 1);
}

/// After the window the key is new: a claim aged 31 days is gone after a
/// pass, and the same `CreateTask` creates a second task. This is the cost
/// ADR-1841 rules on, pinned so nobody reads the window as forever.
#[tokio::test]
async fn a_retry_after_the_window_is_a_new_write() {
    let w = World::fresh("td_claim_expired").await;
    let first = w.create_keyed("k1", "twice").await.expect("create");
    age_claim(&w.pool, "k1", 31).await;

    run_pass(&w.pool, &spec(), &ClaimBatch).await;
    let again = w.create_keyed("k1", "twice").await.expect("repeat");

    assert_ne!(again.meta.expect("meta").id, first.meta.expect("meta").id);
    assert_eq!(w.count_titled("twice").await, 2);
}

/// A batch held open after its `DELETE` does not block a claim of a fresh key:
/// READ COMMITTED takes no gap lock, and 500 rows end the batch short, so it
/// reads past the last old row. Under REPEATABLE READ the same batch locks the
/// supremum and the insert waits (plan B1, measured).
#[tokio::test(flavor = "multi_thread")]
async fn a_held_batch_does_not_block_a_fresh_claim() {
    let w = World::fresh("td_claim_held").await;
    seed_claims(&w.pool, "k-", 500, 31).await;

    let held = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let (h, r) = (held.clone(), release.clone());
    let hooks = Hooks::new().after_statement(Arc::new(move || {
        let (h, r) = (h.clone(), r.clone());
        Box::pin(async move {
            h.notify_one();
            r.notified().await;
        })
    }));
    let pool = w.pool.clone();
    let sweeping =
        tokio::spawn(async move { run_pass(&pool, &spec().with_hooks(hooks), &ClaimBatch).await });
    tokio::time::timeout(Duration::from_secs(30), held.notified())
        .await
        .expect("the sweep batch never reached its statement");

    let started = Instant::now();
    let created = tokio::time::timeout(Duration::from_secs(1), w.create_keyed("fresh", "t")).await;
    let waited = started.elapsed();
    release.notify_one();
    let report = sweeping.await.expect("pass");

    created
        .expect("a fresh claim waited on the held batch for over 1 s")
        .expect("create");
    assert!(waited < Duration::from_secs(1));
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!(report.deleted, 500);
}

/// After a pass, the next transaction on the connection the sweep used runs at
/// the pool's default level (ADR-0513). Proved by behaviour, as the crate's
/// own `tests/isolation.rs` does: `@@tx_isolation` cannot show a one-shot
/// level on MariaDB 11.8 (docs#288). A row committed mid-transaction by
/// another connection stays unseen at the default REPEATABLE READ.
#[tokio::test(flavor = "multi_thread")]
async fn the_connection_the_sweep_used_reverts_to_the_default_level() {
    let w = World::fresh("td_claim_level").await;
    seed_claims(&w.pool, "k-", 3, 31).await;
    let one = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect_with((*w.pool.connect_options()).clone())
        .await
        .expect("pool of one");

    let report = run_pass(&one, &spec(), &ClaimBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 3));

    let mut pooled = one.acquire().await.expect("the connection the sweep used");
    let mut tx = Connection::begin(&mut *pooled).await.expect("begin");
    let before = count_in(&mut tx).await;
    seed_claims(&w.pool, "late-", 1, 1).await;
    let after = count_in(&mut tx).await;
    tx.rollback().await.expect("rollback");
    assert_eq!(
        after, before,
        "the next transaction saw a row committed mid-transaction: READ COMMITTED leaked"
    );
}

async fn count_in(conn: &mut MySqlConnection) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM task_write")
        .fetch_one(conn)
        .await
        .expect("count")
}

/// A batch that answers 1213 three times stops the pass with `deadlock`, the
/// rows remain, and the next pass deletes them.
#[tokio::test]
async fn three_deadlocks_stop_the_pass_and_the_next_pass_deletes() {
    let w = World::fresh("td_claim_deadlock").await;
    seed_claims(&w.pool, "k-", 7, 31).await;

    let hooks = Hooks::new().inject([Inject::Deadlock; 3]);
    let report = run_pass(&w.pool, &spec().with_hooks(hooks), &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Deadlock);
    assert_eq!(report.attempts, 3);
    assert_eq!(count_claims(&w.pool).await, 7);

    let next = run_pass(&w.pool, &spec(), &ClaimBatch).await;
    assert_eq!((next.outcome, next.deleted), (Outcome::Ok, 7));
}

/// The store unreachable at a tick: the pass answers `unavailable`, nothing
/// panics, and once the store is back a pass and a `GetTask` both succeed.
#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_store_is_unavailable_and_the_service_recovers() {
    let w = World::fresh("td_claim_unreachable").await;
    let id = w.create(support::P_A, support::U1, "kept").await;
    seed_claims(&w.pool, "k-", 4, 31).await;

    let mut proxy = support::proxy::Proxy::start().await;
    let via = w.pool_via("td_claim_unreachable", proxy.port()).await;
    proxy.down().await;
    let report = run_pass(&via, &spec(), &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Unavailable);

    proxy.up().await;
    let report = run_pass(&via, &spec(), &ClaimBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 4));
    let read = w
        .read(support::P_A, support::U1, &id)
        .await
        .expect("GetTask");
    assert_eq!(read.title, "kept");
}

/// The loop the binary runs: `sweep::start` makes the boot pass at once, and
/// the shutdown signal ends the task.
#[tokio::test(flavor = "multi_thread")]
async fn start_runs_a_pass_on_boot_and_stops_on_the_signal() {
    let w = World::fresh("td_claim_start").await;
    seed_claims(&w.pool, "k-", 3, 31).await;
    let stop = Arc::new(tokio::sync::Notify::new());
    let s = stop.clone();
    let handle =
        sweep::start(w.pool.clone(), WINDOW, async move { s.notified().await }).expect("start");

    let deadline = Instant::now() + Duration::from_secs(10);
    while count_claims(&w.pool).await > 0 {
        assert!(Instant::now() < deadline, "no boot pass within 10 s");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.notify_one();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the loop ended on the signal")
        .expect("the loop did not panic");
}

/// `sweep::start` refuses a window of 0, which only a broken boot check could
/// hand it (the knob's minimum is 2).
#[tokio::test]
async fn start_refuses_a_zero_window() {
    let w = World::fresh("td_claim_zero").await;
    let refused = sweep::start(w.pool.clone(), 0, std::future::pending::<()>());
    assert!(refused.is_err());
}

/// The statement names its index and its table, and `src/sweep.rs` carries no
/// loop, sleep or retry of its own (ADR-1721 BGQ8): those are the crate's.
#[test]
fn the_sweep_file_holds_the_statement_and_the_spec_only() {
    let src = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/src/sweep.rs"))
        .expect("src/sweep.rs");
    let code: String = src
        .lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    for banned in ["loop", "while ", "sleep", "interval(", "retry"] {
        assert!(
            !code.contains(banned),
            "src/sweep.rs has `{banned}`: the loop and the retry are the crate's"
        );
    }
    assert!(sweep::STATEMENT.contains("FORCE INDEX (ix_task_write_created)"));
    assert!(sweep::STATEMENT.contains("ORDER BY created_at LIMIT ?"));
}

/// A batch that reports its row count must not count past its limit: the
/// owner's statement carries `LIMIT ?` bound to the crate's limit, so a batch
/// over a table larger than the limit deletes exactly the limit.
#[tokio::test]
async fn one_batch_deletes_exactly_its_limit() {
    struct Once(AtomicBool);
    impl Batch for Once {
        fn run<'a>(
            &'a self,
            conn: &'a mut MySqlConnection,
            cutoff: &'a Cutoff,
            limit: u32,
        ) -> BatchFuture<'a> {
            self.0.store(true, Ordering::SeqCst);
            ClaimBatch.run(conn, cutoff, limit)
        }
    }
    let w = World::fresh("td_claim_limit").await;
    seed_claims(&w.pool, "k-", 1500, 31).await;
    let one_batch =
        yadgar_sweep::SweepSpec::new(MODULE, KIND, WINDOW, BATCH_SIZE, 1, INTERVAL).expect("spec");
    let batch = Once(AtomicBool::new(false));
    let report = run_pass(&w.pool, &one_batch, &batch).await;
    assert!(batch.0.load(Ordering::SeqCst));
    assert_eq!((report.outcome, report.deleted), (Outcome::Capped, 1000));
    assert_eq!(count_claims(&w.pool).await, 500);
}

/// The binary: given `RETENTION_CLAIM_DAYS=30`, it boots, and the startup
/// line states the window (JSON, so `"retention.claimDays":30`).
#[tokio::test]
async fn the_binary_boots_and_states_the_window() {
    const DB: &str = "td_claim_boot";
    support::fresh_boot_database(DB).await;
    let root = std::env::temp_dir().join(format!(
        "yadgar-task-db-claim-fixture-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&root).expect("the fixture directory");
    let env = support::boot_cleartext_env(DB, &root.join("db-password"));
    assert!(env
        .iter()
        .any(|(k, v)| k == "RETENTION_CLAIM_DAYS" && v == "30"));

    let mut task_db = support::Booted::start(&env);
    task_db.wait_until_listening();
    let seen = task_db.seen().join("\n");
    task_db.terminate();
    task_db.wait_for_exit("after SIGTERM", Duration::from_secs(30));
    let line = seen
        .lines()
        .find(|l| l.contains("\"task-db listening\""))
        .expect("the listening line");
    assert!(
        line.contains("\"retention.claimDays\":30"),
        "the startup line does not state the window: {line}"
    );
}
