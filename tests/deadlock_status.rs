//! What an RPC answers on lock contention (ADR-1616, stage B1).
//!
//! "Every -db service, on MariaDB error 1213 (deadlock), retries the whole
//! transaction up to 3 times inside its own deadline, then answers
//! UNAVAILABLE. On error 1205 (lock wait timeout) it answers UNAVAILABLE with
//! no retry." task-db used to answer `ABORTED` to both, with no retry.
//!
//! The errors are real engine errors, raised with `SIGNAL` inside the RPC's
//! transaction by the `test-support` hook, so the mapping is the production
//! one.

mod support;

use support::{World, P_A, U1};
use yadgar_task_db::service::TaskDb;

async fn world(name: &str, errors: &[u16]) -> World {
    let w = World::fresh(name).await;
    World {
        db: TaskDb::with_injected(w.pool.clone(), errors.iter().copied()),
        pool: w.pool,
    }
}

/// 1213 twice, then a clean attempt: the RPC answers OK, and exactly one task
/// exists — the two refused attempts rolled back whole.
#[tokio::test]
async fn two_deadlocks_then_a_commit_answers_ok() {
    let w = world("td_dl_two", &[1213, 1213]).await;
    w.try_create(P_A, U1, "retried")
        .await
        .expect("OK after two deadlocks");
    assert_eq!(w.db.injected_left(), 0);
    assert_eq!(w.count_titled("retried").await, 1);
}

/// 1213 on all four attempts (1 try + 3 retries): `UNAVAILABLE`, and nothing
/// written. A fifth injected error stays unused: four attempts in all.
#[tokio::test]
async fn four_deadlocks_answer_unavailable() {
    let w = world("td_dl_four", &[1213, 1213, 1213, 1213, 1213]).await;
    let status = w
        .try_create(P_A, U1, "never")
        .await
        .expect_err("4 deadlocks");
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert_eq!(w.db.injected_left(), 1, "exactly 4 attempts");
    assert_eq!(w.count_titled("never").await, 0);
}

/// 1020 (`ER_CHECKREAD`, a snapshot conflict, SQLSTATE HY000) shares the 1213
/// budget (ADR-1616): two of them, then a clean attempt, answer OK.
#[tokio::test]
async fn two_snapshot_conflicts_then_a_commit_answers_ok() {
    let w = world("td_dl_1020_two", &[1020, 1020]).await;
    w.try_create(P_A, U1, "retried1020")
        .await
        .expect("OK after two 1020s");
    assert_eq!(w.db.injected_left(), 0);
    assert_eq!(w.count_titled("retried1020").await, 1);
}

/// 1020 on all four attempts answers `UNAVAILABLE`, not `INTERNAL`, and writes
/// nothing. A fifth injected error stays unused.
#[tokio::test]
async fn four_snapshot_conflicts_answer_unavailable() {
    let w = world("td_dl_1020_four", &[1020, 1020, 1020, 1020, 1020]).await;
    let status = w
        .try_create(P_A, U1, "never1020")
        .await
        .expect_err("4 snapshot conflicts");
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert_eq!(w.db.injected_left(), 1, "exactly 4 attempts");
    assert_eq!(w.count_titled("never1020").await, 0);
}

/// 1205 once: `UNAVAILABLE` at once, with no retry — the second injected error
/// stays unused.
#[tokio::test]
async fn a_lock_wait_timeout_answers_unavailable_with_no_retry() {
    let w = world("td_dl_1205", &[1205, 1213]).await;
    let status = w.try_create(P_A, U1, "waited").await.expect_err("1205");
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert_eq!(w.db.injected_left(), 1, "no retry after 1205");
    assert_eq!(w.count_titled("waited").await, 0);
}

/// The same budget on `UpdateTask`: one transaction, retried whole (`DeleteTask`
/// takes the same `retrying` path in `service.rs`).
#[tokio::test]
async fn update_retries_a_deadlock_too() {
    let plain = World::fresh("td_dl_upd").await;
    let id = plain.create(P_A, U1, "subject").await;
    let w = World {
        db: TaskDb::with_injected(plain.pool.clone(), [1213, 1213, 1213, 1213, 1213, 1213]),
        pool: plain.pool.clone(),
    };
    let edited = w.edit_as(&w.scope(P_A, U1), &id, "edited").await;
    assert_eq!(
        edited.expect_err("4 deadlocks").code(),
        tonic::Code::Unavailable
    );
    let edited = w.edit_as(&w.scope(P_A, U1), &id, "edited").await;
    edited.expect("OK after two deadlocks");
    assert_eq!(w.db.injected_left(), 0);
}
