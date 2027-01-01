//! The internal reason a refused write carries (yaadgaar 154, ruling (a)).
//!
//! `UpdateTask` and `DeleteTask` refuse through ONE combined predicate — id,
//! version, reach and `deleted_at` — so the statement that refuses cannot say
//! which conjunct failed. The reason comes from a read on the refusal path
//! only, in the same transaction, and travels as a `yadgar.store` ErrorInfo
//! detail that `task` reads and strips. The MESSAGE a caller sees is unchanged:
//! every test here also pins it, so the reason adds a distinction for the logic
//! tier and none for the end caller.

mod support;

use support::{shipped_setting, two_projects_two_users, World, P_A, P_B, U1, U2, U3};
use tonic::{Code, Request, Status};
use yadgar_task_db::pb::yadgar::task::v1::task_db_service_server::TaskDbService as _;
use yadgar_task_db::pb::yadgar::task::v1::{
    DeleteTaskRequest, Task, TaskStatus, UpdateTaskRequest,
};
use yadgar_telemetry::grpc::store_refusal::reason_of;
use yadgar_telemetry::pb::yadgar::common::v1::StoreRefusalReason;

const UPDATE_REFUSED: &str = "version mismatch, no such task in this scope, or a task this \
     caller may read but not edit. Re-read: if the version has moved, retry with the new one. \
     If the read returns the same version, or returns nothing, retrying will fail identically.";
const DELETE_REFUSED: &str = "version mismatch, not the owner, or no such task in this scope";

async fn update(
    w: &World,
    scope: Option<yadgar_task_db::pb::yadgar::common::v1::Scope>,
    id: &str,
    expect_version: u64,
) -> Result<(), Status> {
    w.db.update_task(Request::new(UpdateTaskRequest {
        scope,
        id: id.into(),
        expect_version,
        task: Some(Task {
            title: "renamed".into(),
            body: "b".into(),
            status: TaskStatus::Open as i32,
            ..Default::default()
        }),
        update_mask: None,
        caller_fingerprint: vec![],
        idempotency: None,
    }))
    .await
    .map(|_| ())
}

async fn delete(
    w: &World,
    scope: Option<yadgar_task_db::pb::yadgar::common::v1::Scope>,
    id: &str,
    expect_version: u64,
) -> Result<(), Status> {
    w.db.delete_task(Request::new(DeleteTaskRequest {
        scope,
        id: id.into(),
        expect_version,
        caller_fingerprint: vec![],
        idempotency: None,
    }))
    .await
    .map(|_| ())
}

fn refused(result: Result<(), Status>, message: &str) -> StoreRefusalReason {
    let status = result.expect_err("the write must be refused");
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    assert_eq!(
        status.message(),
        message,
        "the caller-visible text is unchanged"
    );
    reason_of(&status)
}

// ---------------------------------------------------------------------------
// UpdateTask
// ---------------------------------------------------------------------------

/// Catches: a classifier that reports every refusal as one reason, or one that
/// puts the version back into its first probe (then a moved version reads as
/// "not found").
#[tokio::test]
async fn update_with_stale_version_carries_version_moved_reason() {
    let c = two_projects_two_users("td_reason_update_moved").await;
    update(&c, c.scope(P_A, U1), &c.u1_private, 1)
        .await
        .expect("the first edit moves the version to 2");

    let reason = refused(
        update(&c, c.scope(P_A, U1), &c.u1_private, 1).await,
        UPDATE_REFUSED,
    );
    assert_eq!(reason, StoreRefusalReason::VersionMoved);
}

/// A record the caller cannot read at all — another user's PRIVATE record, a
/// record in another project, a tombstone, an id that never existed — reads as
/// not found in scope.
///
/// Catches: a probe that drops the reach (another user's record would read as
/// VERSION_MOVED) or drops `deleted_at` (the tombstone would).
#[tokio::test]
async fn update_out_of_reach_carries_not_found_in_scope_reason() {
    let c = two_projects_two_users("td_reason_update_notfound").await;
    delete(&c, c.scope(P_A, U2), &c.u2_private, 1)
        .await
        .expect("U2 tombstones their own record");

    for (label, scope, id) in [
        (
            "another user's private",
            c.scope(P_A, U1),
            c.u3_team.clone(),
        ),
        ("another project", c.scope(P_A, U1), c.u1_elsewhere.clone()),
        ("a tombstone", c.scope(P_A, U2), c.u2_private.clone()),
        (
            "no such id",
            c.scope(P_A, U1),
            "yadgar:task:00000000-0000-7000-8000-000000000000".to_string(),
        ),
    ] {
        let reason = refused(update(&c, scope, &id, 1).await, UPDATE_REFUSED);
        assert_eq!(reason, StoreRefusalReason::NotFoundInScope, "{label}");
    }
}

/// ADR-0522: an owner outside the team of their own TEAM record may READ it and
/// may not EDIT it. The re-read the message advises succeeds, so this cause is
/// the one where a retry never helps.
///
/// Catches: a second probe that uses the edit predicate (this would read as
/// NOT_FOUND_IN_SCOPE), or one that skips the read widening.
#[tokio::test]
async fn update_of_a_readable_but_uneditable_task_carries_not_modifiable_reason() {
    let c = two_projects_two_users("td_reason_update_readonly").await;
    let scope = c.scope_with(P_A, U3, &[], Some(shipped_setting()));
    c.read_as(&scope, &c.u3_team)
        .await
        .expect("ADR-0522 grants the read, which is what makes the cause NOT_MODIFIABLE");

    let reason = refused(update(&c, scope, &c.u3_team, 1).await, UPDATE_REFUSED);
    assert_eq!(reason, StoreRefusalReason::NotModifiable);
}

/// Readable and uneditable wins over a moved version: retrying with the new
/// version would fail identically, so VERSION_MOVED would be the wrong advice.
#[tokio::test]
async fn an_uneditable_task_at_a_stale_version_still_reads_not_modifiable() {
    let c = two_projects_two_users("td_reason_update_readonly_stale").await;
    let scope = c.scope_with(P_A, U3, &[], Some(shipped_setting()));

    let reason = refused(update(&c, scope, &c.u3_team, 7).await, UPDATE_REFUSED);
    assert_eq!(reason, StoreRefusalReason::NotModifiable);
}

/// A scope whose read setting states no policy cannot be re-read (the read
/// path refuses it), so the second probe cannot run. The refusal keeps its code
/// and its text and carries UNSPECIFIED, rather than turning into the read
/// path's INVALID_ARGUMENT.
///
/// Catches: a classifier error propagated with `?` out of the refusal.
#[tokio::test]
async fn an_unclassifiable_refusal_keeps_todays_answer_and_reads_unspecified() {
    let c = two_projects_two_users("td_reason_update_unclassifiable").await;
    let scope = c.scope_with(P_A, U3, &[], None);

    let reason = refused(update(&c, scope, &c.u3_team, 1).await, UPDATE_REFUSED);
    assert_eq!(reason, StoreRefusalReason::Unspecified);
}

// ---------------------------------------------------------------------------
// DeleteTask
// ---------------------------------------------------------------------------

#[tokio::test]
async fn delete_with_stale_version_carries_version_moved_reason() {
    let c = two_projects_two_users("td_reason_delete_moved").await;
    update(&c, c.scope(P_A, U1), &c.u1_private, 1)
        .await
        .expect("the edit moves the version to 2");

    let reason = refused(
        delete(&c, c.scope(P_A, U1), &c.u1_private, 1).await,
        DELETE_REFUSED,
    );
    assert_eq!(reason, StoreRefusalReason::VersionMoved);
}

/// D26: seeing a task is not permission to delete it. U2 reads U3's ORG record
/// and may not delete it.
///
/// Catches: a delete probe that drops the owner conjunct (this would read as
/// VERSION_MOVED or succeed the probe at version 1).
#[tokio::test]
async fn delete_by_a_reader_who_is_not_the_owner_carries_not_modifiable_reason() {
    let c = two_projects_two_users("td_reason_delete_notowner").await;
    c.read(P_A, U2, &c.u3_org)
        .await
        .expect("an ORG record is readable by everyone in the project");

    let reason = refused(
        delete(&c, c.scope(P_A, U2), &c.u3_org, 1).await,
        DELETE_REFUSED,
    );
    assert_eq!(reason, StoreRefusalReason::NotModifiable);
}

#[tokio::test]
async fn delete_out_of_reach_carries_not_found_in_scope_reason() {
    let c = two_projects_two_users("td_reason_delete_notfound").await;
    for (label, scope, id) in [
        (
            "another user's private",
            c.scope(P_A, U2),
            c.u1_private.clone(),
        ),
        ("another project", c.scope(P_B, U2), c.u1_elsewhere.clone()),
    ] {
        let reason = refused(delete(&c, scope, &id, 1).await, DELETE_REFUSED);
        assert_eq!(reason, StoreRefusalReason::NotFoundInScope, "{label}");
    }
}

// ---------------------------------------------------------------------------
// The success path pays nothing
// ---------------------------------------------------------------------------

/// The classifying read runs on the REFUSAL path only. A successful update or
/// delete must not enter it, so the success path gains no statement.
///
/// The seam counts entries into the classifier (`test-support` only); it does
/// not count statements. The classifier is the only code this change adds that
/// issues a statement, so zero entries is zero new statements.
///
/// Catches: a classifier called before the compare-and-set, or on every path.
#[tokio::test]
async fn a_successful_write_never_enters_the_refusal_classifier() {
    let c = two_projects_two_users("td_reason_success_path").await;
    update(&c, c.scope(P_A, U1), &c.u1_private, 1)
        .await
        .expect("edit");
    delete(&c, c.scope(P_A, U1), &c.u1_private, 2)
        .await
        .expect("delete");
    assert_eq!(c.db.refusals_classified(), 0);

    let _ = update(&c, c.scope(P_A, U1), &c.u1_private, 3).await;
    let _ = delete(&c, c.scope(P_A, U2), &c.u2_private, 9).await;
    assert_eq!(
        c.db.refusals_classified(),
        2,
        "each refusal is classified once, which is what makes the zero above mean something"
    );
}
