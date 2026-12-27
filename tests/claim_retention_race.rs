//! The claim sweep under concurrency (stage B1, ADR-1722 BGQ10, ADR-1616).
//!
//! Both suites release their racers from one `tokio::sync::Barrier` on a
//! multi-thread runtime, for 6 rounds, with `innodb_lock_wait_timeout` 2, as
//! `tests/concurrency.rs` does.
//!
//! **NO `SKIP LOCKED` ON THIS ENGINE.** ADR-1849's "a batch cut short by SKIP
//! LOCKED ends the pass ok" is the PostgreSQL arm's rule. The MariaDB batch is
//! the plan's range `DELETE` with `FORCE INDEX`, which waits on a row a peer
//! holds instead of skipping it, and finds that row gone once the peer commits.
//! The first suite below is the case a skip would cover: four replicas over
//! the same old rows, every pass `ok`, no row deleted twice, none left.

mod support;

use std::collections::HashMap;
use std::sync::Arc;

use support::{age_claim, count_claims, seed_claims, World};
use tokio::sync::Barrier;
use yadgar_sweep::{run_pass, Outcome};
use yadgar_task_db::sweep::{self, ClaimBatch};

const ROUNDS: usize = 6;
const LOCK_WAIT_SECS: u32 = 2;

/// Four sweepers in four connections over the same 5,000 old rows: every
/// round ends with no old row, every sweeper answers `ok`, and the deleted
/// counts sum to 5,000.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_replicas_sweep_the_same_rows_and_all_end_ok() {
    let w = World::lock_wait("td_claim_race4", 8, LOCK_WAIT_SECS).await;
    for round in 0..ROUNDS {
        seed_claims(&w.pool, &format!("r{round}-"), 5000, 31).await;
        let barrier = Arc::new(Barrier::new(4));
        let mut racers = Vec::new();
        for _ in 0..4 {
            let (pool, barrier) = (w.pool.clone(), barrier.clone());
            racers.push(tokio::spawn(async move {
                barrier.wait().await;
                run_pass(&pool, &sweep::spec(30).expect("spec"), &ClaimBatch).await
            }));
        }
        let mut deleted = 0;
        for racer in racers {
            let report = racer.await.expect("racer");
            assert_eq!(report.outcome, Outcome::Ok, "round {round}: {report:?}");
            deleted += report.deleted;
        }
        assert_eq!(deleted, 5000, "round {round}");
        assert_eq!(count_claims(&w.pool).await, 0, "round {round}");
    }
}

/// 200 claims aged past the window; a sweep pass and a repeat of each key's
/// `CreateTask` race behind one barrier. Every repeat answers the first
/// task's id (the replay won), `UNAVAILABLE` (ADR-1616), or a new task (the
/// sweep won); none answers `INTERNAL` or `ABORTED`. A further repeat of each
/// key that the race answered with a NEW task answers that task again.
///
/// A key whose repeat REPLAYED is not held to that: a replay leaves the claim
/// 31 days old, so the pass deletes it once the replay commits, and the
/// further repeat is a new write. The plan's criterion reads "the same task as
/// its last non-`UNAVAILABLE` answer" for every key, which a completed pass
/// cannot meet for a replayed key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_at_the_window_edge_replays_or_is_new_never_internal() {
    let w = Arc::new(World::lock_wait("td_claim_edge", 12, LOCK_WAIT_SECS).await);
    for round in 0..ROUNDS {
        let mut first = HashMap::new();
        for i in 0..200 {
            let key = format!("r{round}-k{i}");
            let made = w.create_keyed(&key, "edge").await.expect("first create");
            first.insert(key.clone(), made.meta.expect("meta").id);
            age_claim(&w.pool, &key, 31).await;
        }

        let barrier = Arc::new(Barrier::new(201));
        let pool = w.pool.clone();
        let b = barrier.clone();
        let sweeping = tokio::spawn(async move {
            b.wait().await;
            run_pass(&pool, &sweep::spec(30).expect("spec"), &ClaimBatch).await
        });
        let mut repeats = Vec::new();
        for key in first.keys().cloned() {
            let (w, barrier) = (w.clone(), barrier.clone());
            repeats.push(tokio::spawn(async move {
                barrier.wait().await;
                let answer = w.create_keyed(&key, "edge").await;
                (key, answer)
            }));
        }
        let mut last = HashMap::new();
        for repeat in repeats {
            let (key, answer) = repeat.await.expect("repeat");
            match answer {
                Ok(made) => {
                    last.insert(key, made.meta.expect("meta").id);
                }
                Err(status) => assert_eq!(
                    status.code(),
                    tonic::Code::Unavailable,
                    "round {round}, key {key}: {status:?}"
                ),
            }
        }
        let report = sweeping.await.expect("sweep");
        assert!(
            matches!(report.outcome, Outcome::Ok | Outcome::Deadlock),
            "round {round}: {report:?}"
        );

        for (key, original) in &first {
            let again = w
                .create_keyed(key, "edge")
                .await
                .unwrap_or_else(|s| panic!("round {round}, key {key}: {s:?}"));
            let again = again.meta.expect("meta").id;
            match last.get(key) {
                // The repeat wrote a new task: its claim is fresh, inside the
                // window, so the further repeat replays it.
                Some(seen) if seen != original => {
                    assert_eq!(&again, seen, "round {round}, key {key}")
                }
                // The repeat replayed the original. A replay does not move
                // `created_at`, so the pass may delete that claim after the
                // replay committed (plan B1, measured): the further repeat is
                // the original if the claim survived, or a new write.
                _ => {}
            }
        }
    }
}
