//! `GetTask` and `ListTasks` return the record fields `Meta` documents
//! (yaadgaar #1536).
//!
//! `rows::COLUMNS` used to select only id, version, project_id and
//! owner_user_id, so every read answered `visibility = VISIBILITY_UNSPECIFIED`
//! and `team_id = ""` — even for a PRIVATE task, although common.proto says
//! UNSPECIFIED is never stored and migration 5 rewrote every row to 1, 2 or 3.
//!
//! No RPC promotes a task (D42), so each TEAM test writes the column through
//! the fixture and reads the task back through the service.
//!
//! `updated_at` is NOT asserted: no write path moves the column yet, so a read
//! does not return it (see `rows::COLUMNS`).

mod support;

use sqlx::Row;
use support::{World, P_A, TEAM, U1, U2};
use yadgar_task_db::pb::yadgar::common::v1::{Meta, Visibility};

fn meta(task: &yadgar_task_db::pb::yadgar::task::v1::Task) -> &Meta {
    task.meta.as_ref().expect("meta")
}

/// What the `created_at` column holds, in seconds since the epoch.
async fn stored_created_s(w: &World, id: &str) -> i64 {
    sqlx::query("SELECT CAST(UNIX_TIMESTAMP(created_at) AS SIGNED) AS s FROM task WHERE id = ?")
        .bind(id)
        .fetch_one(&w.pool)
        .await
        .expect("select")
        .try_get("s")
        .expect("s")
}

/// A new task is PRIVATE, and both reads say so; its authorship and creation
/// time come back as stored.
#[tokio::test]
async fn a_private_task_reads_back_private_with_its_authorship() {
    let w = World::fresh("td_read_meta_private").await;
    let id = w.create(P_A, U1, "mine").await;
    let created = stored_created_s(&w, &id).await;

    let got = w.read(P_A, U1, &id).await.expect("read");
    let listed = w.list(P_A, U1).await;
    assert_eq!(listed.len(), 1);
    for task in [&got, &listed[0]] {
        let m = meta(task);
        assert_eq!(m.visibility, Visibility::Private as i32, "{m:?}");
        assert_eq!(m.team_id, "", "{m:?}");
        assert_eq!(m.created_by, U1, "{m:?}");
        assert_eq!(m.updated_by, U1, "{m:?}");
        let at = m.created_at.as_ref().expect("created_at");
        assert_eq!(at.seconds, created, "{m:?}");
        assert_eq!(at.nanos, 0, "{m:?}");
        assert!(
            m.updated_at.is_none(),
            "updated_at is not maintained: {m:?}"
        );
    }
}

/// A promoted TEAM task reads back TEAM with its team id, through `GetTask`
/// and through `ListTasks`, for a team member who does not own it.
#[tokio::test]
async fn a_team_task_reads_back_team_and_its_team_id() {
    let w = World::fresh("td_read_meta_team").await;
    let id = w.create(P_A, U1, "shared").await;
    w.promote(&id, Visibility::Team, TEAM).await;
    let member = w.scope_in(P_A, U2, &[TEAM]);

    let got = w.read_as(&member, &id).await.expect("a member reads it");
    let listed = w.list_as(&member).await;
    assert_eq!(listed.len(), 1);
    for task in [&got, &listed[0]] {
        let m = meta(task);
        assert_eq!(m.visibility, Visibility::Team as i32, "{m:?}");
        assert_eq!(m.team_id, TEAM, "{m:?}");
        assert_eq!(m.owner_user_id, U1, "{m:?}");
    }
}

/// An ORG task reads back ORG.
#[tokio::test]
async fn an_org_task_reads_back_org() {
    let w = World::fresh("td_read_meta_org").await;
    let id = w.create(P_A, U1, "everyone").await;
    w.promote(&id, Visibility::Org, "").await;

    let got = w
        .read(P_A, U2, &id)
        .await
        .expect("anyone reads an ORG task");
    assert_eq!(meta(&got).visibility, Visibility::Org as i32);
}

/// An edit by another member changes `updated_by` and keeps `created_by`
/// and the owner: authorship is distinct from ownership (common.proto).
#[tokio::test]
async fn an_edit_by_a_teammate_moves_updated_by_only() {
    let w = World::fresh("td_read_meta_edit").await;
    let id = w.create(P_A, U1, "shared").await;
    w.promote(&id, Visibility::Team, TEAM).await;
    let member = w.scope_in(P_A, U2, &[TEAM]);
    w.edit_as(&member, &id, "edited")
        .await
        .expect("a member edits");

    let got = w.read_as(&member, &id).await.expect("read");
    let m = meta(&got);
    assert_eq!(m.updated_by, U2, "{m:?}");
    assert_eq!(m.created_by, U1, "{m:?}");
    assert_eq!(m.owner_user_id, U1, "{m:?}");
}
