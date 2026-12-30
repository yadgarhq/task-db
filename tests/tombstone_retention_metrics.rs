//! The tombstone erase's metrics, named `taskdb` / `tombstone` (stage B4).
//! Its own test binary, so a global debugging recorder sees the counters
//! whatever thread a pass runs on. One test, so no two passes share a
//! snapshot. The recorder sits on the `metrics` 0.25 facade that
//! `yadgar-sweep` and `yadgar-telemetry` share (yaadgaar #1221).

mod support;

use metrics::{SharedString, Unit};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::{CompositeKey, MetricKind};
use support::{seed_tombstones, World};
use yadgar_sweep::{run_pass, Outcome};
use yadgar_task_db::sweep::{self, TombstoneBatch};

type Rows = Vec<(CompositeKey, Option<Unit>, Option<SharedString>, DebugValue)>;

fn counter(rows: &Rows, name: &str, outcome: Option<&str>) -> u64 {
    rows.iter()
        .find(|(key, _, _, _)| {
            key.kind() == MetricKind::Counter
                && key.key().name() == name
                && outcome.is_none_or(|o| {
                    key.key()
                        .labels()
                        .any(|l| l.key() == "outcome" && l.value() == o)
                })
        })
        .map_or(0, |(_, _, _, v)| match v {
            DebugValue::Counter(n) => *n,
            _ => 0,
        })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_that_erases_3_moves_the_taskdb_tombstone_metrics() {
    let recorder = DebuggingRecorder::new();
    let snap = recorder.snapshotter();
    recorder
        .install()
        .expect("the only recorder in this binary");
    let w = World::fresh("td_tomb_metrics").await;
    seed_tombstones(&w.pool, "k-", 0, 3, 31).await;
    seed_tombstones(&w.pool, "young-", 3, 2, 29).await;
    let _ = snap.snapshot();

    let report = run_pass(
        &w.pool,
        &sweep::tombstone_spec(30).expect("spec"),
        &TombstoneBatch,
    )
    .await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 3));
    let rows = snap.snapshot().into_vec();
    assert_eq!(
        counter(&rows, "yadgar_taskdb_tombstones_deleted_total", None),
        3
    );
    assert_eq!(
        counter(&rows, "yadgar_taskdb_tombstone_sweep_total", Some("ok")),
        1
    );
}
