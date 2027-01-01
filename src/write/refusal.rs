//! WHY a write was refused, worked out on the refusal path only (yaadgaar 154).
//!
//! `UpdateTask` and `DeleteTask` refuse through ONE combined predicate — id,
//! version, reach, `deleted_at` — so the statement that refuses cannot say
//! which conjunct failed. This file asks afterwards, in the same transaction,
//! and attaches the answer as a `yadgar.store` ErrorInfo detail
//! ([`refuse`]). Ruling (a): the reason is INTERNAL. `task` reads it for its
//! log, its counter and its choice among constant bodies, and strips it before
//! it answers. The MESSAGE below is what the caller reads, and it is the same
//! for every cause: the indistinguishability at the end caller is still the
//! property.
//!
//! **THE SUCCESS PATH NEVER COMES HERE.** The reads run only after the write
//! has already been refused, so a write that succeeds issues exactly the
//! statements it issued before. `tests/store_refusal.rs` pins that through
//! [`TaskDb::note_classified`].

use sqlx::{MySql, Transaction};
use tonic::{Code, Status};
use yadgar_telemetry::grpc::store_refusal::refuse;
use yadgar_telemetry::pb::yadgar::common::v1::StoreRefusalReason;

use crate::pb::yadgar::common::v1::Scope;
use crate::service::TaskDb;
use crate::sql::{internal, Reach};

/// What `UpdateTask` says when its compare-and-set matches no row.
///
/// **THE ADVICE IS THE LOAD-BEARING HALF, AND ENFORCEMENT BROKE IT.** The
/// message used to end "re-read and retry", which was followable while the
/// three causes agreed: a caller who could not edit a record could not read it
/// either, so the re-read failed and the caller stopped. ADR-0522 grants an
/// owner outside the team of their own record the READ and deliberately does
/// not widen the edit ([`Reach::predicate`] carries no ADR-0522 arm), so the
/// re-read now succeeds and returns the SAME version. A caller obeying the old
/// advice re-sent an identical request forever.
///
/// So the advice is CONDITIONAL on something the caller can observe, and it
/// covers every outcome a re-read has: the version moved, the version did not,
/// or there was nothing to return. Only the first is worth retrying.
///
/// **IT NAMES A THIRD CAUSE AND CONFIRMS NONE OF THEM.** Three disjuncts
/// disclose no more than two did: a caller who reaches the record already knows
/// it exists, and one who does not gets `NOT_FOUND` from the re-read. Whether
/// the row is there is not decidable from this string.
const UPDATE_REFUSED: &str = "version mismatch, no such task in this scope, or a task this \
     caller may read but not edit. Re-read: if the version has moved, retry with the new one. \
     If the read returns the same version, or returns nothing, retrying will fail identically.";

/// What `DeleteTask` says when its owner-only compare-and-set matches no row.
const DELETE_REFUSED: &str = "version mismatch, not the owner, or no such task in this scope";

/// The verb whose compare-and-set refused. Each has its own write predicate,
/// and that predicate — WITHOUT the version — is the first probe.
pub(super) enum Verb {
    Update,
    Delete,
}

impl Verb {
    fn message(&self) -> &'static str {
        match self {
            Verb::Update => UPDATE_REFUSED,
            Verb::Delete => DELETE_REFUSED,
        }
    }
}

impl TaskDb {
    /// The refusal for `verb` on `id`, with its reason attached, and `tx`
    /// rolled back.
    ///
    /// **EVERY REFUSAL OF ONE VERB GOES THROUGH HERE.** `UpdateTask` refuses at
    /// two statements — the prior-status read and the compare-and-set — with
    /// identical conditions, and both call this, so they cannot drift apart in
    /// text or in reason.
    ///
    /// A classification that fails (an engine error, or a scope whose read
    /// setting states no policy) attaches UNSPECIFIED rather than turning the
    /// refusal into a different error: the caller's answer is the one it got
    /// before this existed.
    pub(super) async fn refused(
        &self,
        mut tx: Transaction<'_, MySql>,
        scope: &Scope,
        id: &str,
        verb: Verb,
    ) -> Status {
        self.note_classified();
        let reason = match classify(&mut tx, scope, id, &verb).await {
            Ok(reason) => reason,
            Err(error) => {
                tracing::warn!(%error, "a refused write could not be classified");
                StoreRefusalReason::Unspecified
            }
        };
        if let Err(e) = tx.rollback().await {
            return internal(e);
        }
        refuse(Code::FailedPrecondition, reason, verb.message())
    }
}

/// Two probes, most specific first.
///
/// 1. The verb's own write predicate WITHOUT the version. A match means
///    everything but the version held: VERSION_MOVED.
/// 2. The READ predicate, ADR-0522 included, over the read set — the re-read the
///    message advises. A match means the caller can see the record and may not
///    change it: NOT_MODIFIABLE. That wins over a moved version on purpose: a
///    retry at the new version would fail identically.
/// 3. Neither: NOT_FOUND_IN_SCOPE.
///
/// Plain reads, no `FOR UPDATE`: the transaction is rolled back right after, so
/// a lock would only be held for nothing.
async fn classify(
    tx: &mut Transaction<'_, MySql>,
    scope: &Scope,
    id: &str,
    verb: &Verb,
) -> Result<StoreRefusalReason, Status> {
    let write = Reach::of(scope);
    // AUDIT: every interpolation below is this module's own predicate; every
    // caller value is a bound parameter.
    let writable = match verb {
        Verb::Update => {
            let sql = format!(
                "SELECT 1 FROM task WHERE id = ? AND deleted_at IS NULL AND {}",
                write.predicate()
            );
            write
                .bind(sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id))
                .fetch_optional(&mut **tx)
                .await
        }
        Verb::Delete => {
            let sql = format!(
                "SELECT 1 FROM task WHERE id = ? AND deleted_at IS NULL
                   AND owner_user_id = ? AND {}",
                write.within()
            );
            write
                .bind_within(
                    sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(id)
                        .bind(&scope.user_id),
                )
                .fetch_optional(&mut **tx)
                .await
        }
    }
    .map_err(internal)?;
    if writable.is_some() {
        return Ok(StoreRefusalReason::VersionMoved);
    }

    let read = Reach::read(scope)?;
    let clause = read.read_predicate()?;
    let sql = format!(
        "SELECT 1 FROM task WHERE id = ? AND deleted_at IS NULL AND {}",
        clause.sql()
    );
    let readable = clause
        .bind(read.bind(sqlx::query(sqlx::AssertSqlSafe(sql)).bind(id)))
        .fetch_optional(&mut **tx)
        .await
        .map_err(internal)?;
    Ok(match readable {
        Some(_) => StoreRefusalReason::NotModifiable,
        None => StoreRefusalReason::NotFoundInScope,
    })
}
