//! The D9 claim sweep (stage B1, ADR-1619, ADR-1841) and the tombstone erase
//! (stage B4, ADR-1719 BGQ5, ADR-1721): the statements and the specs, and
//! nothing else.
//!
//! The loop, the isolation, the retry, the metrics and the shutdown are the
//! shared `yadgar-sweep` crate's (ADR-1721 BGQ8). This file supplies what the
//! crate cannot know: the table, the index, and the window. It holds no loop,
//! no sleep and no retry of its own.
//!
//! **WHAT A CALLER SEES.** A `task_write` claim older than
//! `retention.claimDays` is deleted, so a retry of that key after the window
//! is a new write (ADR-1841; `task.proto`, `service TaskDbService`). A claim
//! inside the window still replays. Every replica sweeps: the delete is
//! idempotent and needs no lease (ADR-1722 BGQ10).
//!
//! **THE TOMBSTONE ERASE.** A `task` row soft-deleted longer ago than
//! `retention.tombstoneDays` is erased, and no operator can restore it. Every
//! read then answers as for an id that never existed; `task_counter` keeps the
//! last number handed out, so the number is not reissued; a claim that outlives
//! the row holds no title or body and still replays (`task.proto`,
//! `DeleteTask`). A live row's `deleted_at` is NULL, and `NULL < cutoff` is
//! never true, so no live row is erased however old.

use std::future::Future;
use std::time::Duration;

use sqlx::{MySqlConnection, MySqlPool};
use tokio::task::JoinHandle;
use yadgar_sweep::{Batch, BatchFuture, Cutoff, SpecError, SweepSpec};

/// The `module` and `kind` that name the metrics:
/// `yadgar_taskdb_claims_deleted_total`,
/// `yadgar_taskdb_claim_sweep_total{outcome}` and
/// `yadgar_taskdb_claim_sweep_last_success_timestamp_seconds`.
pub const MODULE: &str = "taskdb";
pub const KIND: &str = "claim";
/// The tombstone erase's `kind`: `yadgar_taskdb_tombstones_deleted_total`,
/// `yadgar_taskdb_tombstone_sweep_total{outcome}` and
/// `yadgar_taskdb_tombstone_sweep_last_success_timestamp_seconds`.
pub const TOMBSTONE_KIND: &str = "tombstone";

/// Rows one batch deletes at most.
pub const BATCH_SIZE: u32 = 1000; // ADR-0569-EXCEPTION(CB): plan B1 contract constant, as AU5's.
/// Batches one pass runs at most; the next pass resumes.
pub const BATCH_CAP: u32 = 100; // ADR-0569-EXCEPTION(CB): plan B1 contract constant, as AU5's.
/// The wait between the end of one pass and the start of the next.
pub const INTERVAL: Duration = Duration::from_secs(3600); // ADR-0569-EXCEPTION(CB): plan B1 contract constant, as AU5's.

/// The batch statement. `FORCE INDEX` because the optimizer does not pick
/// migration 10's index reliably: measured on `mariadb:11.8.8`, the plain
/// statement scanned the table and locked every old row, not 1,000 (plan B1,
/// "The index"). With the index named, `EXPLAIN` shows a `range` scan.
pub const STATEMENT: &str = "DELETE FROM task_write FORCE INDEX (ix_task_write_created) \
     WHERE created_at < ? ORDER BY created_at LIMIT ?";

/// The tombstone batch, on migration 11's index, with `FORCE INDEX` for the
/// reason [`STATEMENT`] carries it; `tests/tombstone_retention.rs` pins
/// `EXPLAIN` to a `range` scan on `ix_task_deleted`.
pub const TOMBSTONE_STATEMENT: &str = "DELETE FROM task FORCE INDEX (ix_task_deleted) \
     WHERE deleted_at < ? ORDER BY deleted_at LIMIT ?";

/// The claim sweep's spec, with the window from `retention.claimDays`.
pub fn spec(retention_days: u32) -> Result<SweepSpec, SpecError> {
    SweepSpec::new(
        MODULE,
        KIND,
        retention_days,
        BATCH_SIZE,
        BATCH_CAP,
        INTERVAL,
    )
}

/// The tombstone erase's spec, with the window from `retention.tombstoneDays`
/// and the claim sweep's constants.
pub fn tombstone_spec(retention_days: u32) -> Result<SweepSpec, SpecError> {
    SweepSpec::new(
        MODULE,
        TOMBSTONE_KIND,
        retention_days,
        BATCH_SIZE,
        BATCH_CAP,
        INTERVAL,
    )
}

/// Run `statement` with the pass's cutoff and the batch limit; the rows it
/// deleted.
fn delete<'a>(
    statement: &'static str,
    conn: &'a mut MySqlConnection,
    cutoff: &'a Cutoff,
    limit: u32,
) -> BatchFuture<'a> {
    Box::pin(async move {
        let done = sqlx::query(statement)
            .bind(cutoff)
            .bind(limit)
            .execute(conn)
            .await?;
        Ok(done.rows_affected())
    })
}

/// One batch: delete up to `limit` claims older than the pass's cutoff.
///
/// A range `DELETE` with `LIMIT` deletes `limit` rows while that many old rows
/// exist, so a short batch means none is left (the crate's `Batch` contract).
pub struct ClaimBatch;

impl Batch for ClaimBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        delete(STATEMENT, conn, cutoff, limit)
    }
}

/// One tombstone batch: erase up to `limit` rows soft-deleted before the
/// pass's cutoff.
pub struct TombstoneBatch;

impl Batch for TombstoneBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        delete(TOMBSTONE_STATEMENT, conn, cutoff, limit)
    }
}

/// Hand the spec and the batch to the crate's loop. Call it after the
/// migrations: the first pass starts at once.
pub fn start<S>(
    pool: MySqlPool,
    retention_days: u32,
    shutdown: S,
) -> Result<JoinHandle<()>, SpecError>
where
    S: Future<Output = ()> + Send + 'static,
{
    Ok(yadgar_sweep::spawn(
        pool,
        spec(retention_days)?,
        ClaimBatch,
        shutdown,
    ))
}

/// Hand the tombstone spec and batch to the crate's loop, as [`start`] does
/// for claims. Call it after the migrations and the exporter.
pub fn start_tombstones<S>(
    pool: MySqlPool,
    retention_days: u32,
    shutdown: S,
) -> Result<JoinHandle<()>, SpecError>
where
    S: Future<Output = ()> + Send + 'static,
{
    Ok(yadgar_sweep::spawn(
        pool,
        tombstone_spec(retention_days)?,
        TombstoneBatch,
        shutdown,
    ))
}
