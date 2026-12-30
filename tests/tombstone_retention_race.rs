//! The tombstone erase under concurrency (stage B4, ADR-1722 BGQ10).
//!
//! Two passes in two connections are released from one
//! `tokio::sync::Barrier` on a multi-thread runtime, for 6 rounds, with
//! `innodb_lock_wait_timeout` 2, as `tests/claim_retention_race.rs` does.
//! Every replica sweeps with no lease: the erase is idempotent, so a row a
//! peer erased first is simply not found.

mod support;

use std::sync::Arc;

use support::{count_tombstones, seed_tombstones, World};
use tokio::sync::Barrier;
use yadgar_sweep::{run_pass, Outcome};
use yadgar_task_db::sweep::{self, TombstoneBatch};

const ROUNDS: u32 = 6;
const LOCK_WAIT_SECS: u32 = 2;
const TOMBSTONES: u32 = 5000;

/// Two passes over the same 5,000 expired tombstones: every round ends with
/// none left, both passes answer `ok`, and the erased counts sum to 5,000.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replicas_erase_the_same_tombstones_and_both_end_ok() {
    let w = World::lock_wait("td_tomb_race", 4, LOCK_WAIT_SECS).await;
    for round in 0..ROUNDS {
        seed_tombstones(
            &w.pool,
            &format!("r{round}-"),
            round * TOMBSTONES,
            u64::from(TOMBSTONES),
            31,
        )
        .await;
        let barrier = Arc::new(Barrier::new(2));
        let mut racers = Vec::new();
        for _ in 0..2 {
            let (pool, barrier) = (w.pool.clone(), barrier.clone());
            racers.push(tokio::spawn(async move {
                barrier.wait().await;
                let spec = sweep::tombstone_spec(30).expect("spec");
                run_pass(&pool, &spec, &TombstoneBatch).await
            }));
        }
        let mut erased = 0;
        for racer in racers {
            let report = racer.await.expect("racer");
            assert_eq!(report.outcome, Outcome::Ok, "round {round}: {report:?}");
            erased += report.deleted;
        }
        assert_eq!(erased, u64::from(TOMBSTONES), "round {round}");
        assert_eq!(count_tombstones(&w.pool).await, 0, "round {round}");
    }
}
