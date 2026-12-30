//! The erase the binary starts carries the `tombstone` kind (stage B4). Its
//! own test binary, so the global debugging recorder sees only this loop.
//!
//! `tests/tombstone_retention_metrics.rs` drives `run_pass` with
//! `tombstone_spec` directly, so it cannot see which spec
//! `sweep::start_tombstones` hands the crate. This test starts the loop the
//! way `main` does and reads the metric names.

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::MetricKind;
use support::{count_tombstones, seed_tombstones, World};
use yadgar_task_db::sweep;

#[tokio::test(flavor = "multi_thread")]
async fn start_tombstones_counts_under_the_tombstone_kind() {
    let recorder = DebuggingRecorder::new();
    let snap = recorder.snapshotter();
    recorder
        .install()
        .expect("the only recorder in this binary");
    let w = World::fresh("td_tomb_start_kind").await;
    seed_tombstones(&w.pool, "k-", 0, 3, 31).await;

    let stop = Arc::new(tokio::sync::Notify::new());
    let s = stop.clone();
    let handle = sweep::start_tombstones(w.pool.clone(), 30, async move { s.notified().await })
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

    // Read once the loop has ended, so the pass's metrics are recorded.
    let rows = snap.snapshot().into_vec();
    let named = |name: &str| {
        rows.iter()
            .find(|(k, _, _, _)| k.kind() == MetricKind::Counter && k.key().name() == name)
            .map_or(0, |(_, _, _, v)| match v {
                DebugValue::Counter(n) => *n,
                _ => 0,
            })
    };
    assert_eq!(named("yadgar_taskdb_tombstones_deleted_total"), 3);
    assert_eq!(named("yadgar_taskdb_claims_deleted_total"), 0);
}
