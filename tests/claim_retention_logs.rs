//! No deleted key in any log line, span field or wide event (stage B1). Its
//! own test binary, so the captured subscriber, with `log` bridged, sees
//! every line a pass emits on any thread.

mod support;

use std::io::Write;
use std::sync::{Arc, Mutex};

use support::{seed_claims, World};
use yadgar_sweep::{run_pass, Hooks, Inject, Outcome};
use yadgar_task_db::sweep::{self, ClaimBatch};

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
async fn no_log_line_names_a_deleted_key() {
    let out = Captured::default();
    let writer = out.clone();
    tracing_log::LogTracer::init().expect("bridge log into tracing");
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::TRACE)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    tracing::subscriber::set_global_default(subscriber).expect("the only subscriber");

    let w = World::fresh("td_claim_logs").await;
    seed_claims(&w.pool, "secret-key-", 2500, 31).await;
    out.0.lock().expect("captured").clear();

    // A refused attempt too, so the error path's lines are read as well.
    let spec = sweep::spec(30)
        .expect("spec")
        .with_hooks(Hooks::new().inject([Inject::Deadlock]));
    let report = run_pass(&w.pool, &spec, &ClaimBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 2500));

    let text = String::from_utf8(out.0.lock().expect("captured").clone()).expect("utf8");
    assert!(
        text.contains("taskdb"),
        "the pass line names the module: {text}"
    );
    assert!(
        !text.contains("secret-key-"),
        "a key reached a log line:\n{text}"
    );
}

/// No `task-db` log line carries an idempotency key today: no `tracing` or
/// `log` macro in `src/` names `idem_key`, `key =` or the request's key.
#[test]
fn no_source_log_line_names_a_key() {
    let mut offenders = Vec::new();
    let mut stack = vec![std::path::PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src"
    ))];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("src") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                stack.push(path);
                continue;
            }
            let text = std::fs::read_to_string(&path).expect("source");
            for (n, line) in text.lines().enumerate() {
                let logs = ["tracing::", "info!", "warn!", "error!", "debug!", "trace!"]
                    .iter()
                    .any(|m| line.contains(m));
                if logs
                    && (line.contains("idem_key")
                        || line.contains(".key")
                        || line.contains("key ="))
                {
                    offenders.push(format!("{}:{}: {line}", path.display(), n + 1));
                }
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "a log line names a key:\n{}",
        offenders.join("\n")
    );
}
