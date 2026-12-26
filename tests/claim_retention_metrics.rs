//! The claim sweep's metrics, named `taskdb` / `claim` (stage B1). Its own
//! test binary, so a global debugging recorder sees the counters whatever
//! thread a pass runs on. One test, so no two passes share a snapshot.
//!
//! **WHAT THIS PROVES, AND WHAT IT DOES NOT.** It proves the crate EMITS the
//! three metrics under task-db's names. The recorder here sits on the
//! `metrics` 0.24 facade, which `yadgar-sweep` v0.1.2 records through. The
//! binary's exporter (`yadgar-telemetry` v0.3.0) sits on 0.25, so in
//! production these counters reach no recorder until yaadgaar #1221 lands and
//! the pin moves.

mod support;

use std::time::{SystemTime, UNIX_EPOCH};

use metrics::{SharedString, Unit};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::{CompositeKey, MetricKind};
use support::{seed_claims, World};
use yadgar_sweep::{run_pass, Outcome};
use yadgar_task_db::sweep::{self, ClaimBatch};

type Rows = Vec<(CompositeKey, Option<Unit>, Option<SharedString>, DebugValue)>;

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}

fn find<'r>(
    rows: &'r Rows,
    kind: MetricKind,
    name: &str,
    outcome: Option<&str>,
) -> Option<&'r DebugValue> {
    rows.iter()
        .find(|(key, _, _, _)| {
            key.kind() == kind
                && key.key().name() == name
                && outcome.is_none_or(|o| {
                    key.key()
                        .labels()
                        .any(|l| l.key() == "outcome" && l.value() == o)
                })
        })
        .map(|(_, _, _, v)| v)
}

fn counter(rows: &Rows, name: &str, outcome: Option<&str>) -> u64 {
    match find(rows, MetricKind::Counter, name, outcome) {
        Some(DebugValue::Counter(n)) => *n,
        _ => 0,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_moves_the_taskdb_claim_metrics() {
    let recorder = DebuggingRecorder::new();
    let snap = recorder.snapshotter();
    recorder
        .install()
        .expect("the only recorder in this binary");
    let w = World::fresh("td_claim_metrics").await;

    // 3 old claims: one `ok` pass that deletes 3.
    seed_claims(&w.pool, "k-", 3, 31).await;
    let _ = snap.snapshot();
    let started = now();
    let report = run_pass(&w.pool, &sweep::spec(30).expect("spec"), &ClaimBatch).await;
    let ended = now();
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 3));
    let rows = snap.snapshot().into_vec();
    assert_eq!(
        counter(&rows, "yadgar_taskdb_claims_deleted_total", None),
        3
    );
    assert_eq!(
        counter(&rows, "yadgar_taskdb_claim_sweep_total", Some("ok")),
        1
    );
    let Some(DebugValue::Gauge(last)) = find(
        &rows,
        MetricKind::Gauge,
        "yadgar_taskdb_claim_sweep_last_success_timestamp_seconds",
        None,
    ) else {
        panic!("no last-success gauge");
    };
    let last = last.into_inner();
    assert!(
        last >= started.floor() && last <= ended.ceil(),
        "last success {last} is not the pass's end ({started}..{ended})"
    );

    // 150,000 old claims: the pass is capped, and `capped` rises by one.
    seed_claims(&w.pool, "c-", 150_000, 31).await;
    let _ = snap.snapshot();
    let report = run_pass(&w.pool, &sweep::spec(30).expect("spec"), &ClaimBatch).await;
    assert_eq!(report.outcome, Outcome::Capped);
    let rows = snap.snapshot().into_vec();
    assert_eq!(
        counter(&rows, "yadgar_taskdb_claim_sweep_total", Some("capped")),
        1
    );
    assert_eq!(
        counter(&rows, "yadgar_taskdb_claims_deleted_total", None),
        100_000
    );
}
