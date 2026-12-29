//! No erased task's id, title or body in any log line or span field (stage
//! B4). Its own test binary, so the captured subscriber, with `log` bridged,
//! sees every line a pass emits on any thread.

mod support;

use std::io::Write;
use std::sync::{Arc, Mutex};

use support::{seed_tombstones, World};
use yadgar_sweep::{run_pass, Hooks, Inject, Outcome};
use yadgar_task_db::sweep::{self, TombstoneBatch};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("captured").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn no_log_line_names_an_erased_task() {
    let out = Captured::default();
    let writer = out.clone();
    tracing_log::LogTracer::init().expect("bridge log into tracing");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("the only subscriber");

    let w = World::fresh("td_tomb_logs").await;
    // Ids `yadgar:task:tomb-secret-title-<n>`, titles `secret-title-<n>`,
    // bodies `body of secret-title-<n>`.
    seed_tombstones(&w.pool, "secret-title-", 0, 2500, 31).await;
    out.0.lock().expect("captured").clear();

    // A refused attempt too, so the error path's lines are read as well.
    let spec = sweep::tombstone_spec(30)
        .expect("spec")
        .with_hooks(Hooks::new().inject([Inject::Deadlock]));
    let report = run_pass(&w.pool, &spec, &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 2500));

    let text = String::from_utf8(out.0.lock().expect("captured").clone()).expect("utf8");
    assert!(
        text.contains("tombstone"),
        "the pass line names the kind: {text}"
    );
    for leak in ["secret-title-", "tomb-", "body of"] {
        assert!(
            !text.contains(leak),
            "an erased task's {leak:?} reached a log line:\n{text}"
        );
    }
}
