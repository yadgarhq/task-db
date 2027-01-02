//! `Task.tag_ids` and `ListTasksRequest.require_tags` against a real MariaDB
//! (proto v23.0.0, ADR-1796, ADR-1799, yaadgaar #1097 stage 2).
//!
//! The ids live in the child table `task_tag_ids` (migration 14). A write
//! stores them in the order sent; a read returns them in that order; an update
//! replaces them only when its mask names `tag_ids`; `require_tags` is AND
//! across sets and OR within one; the legacy `tags` strings never match.

mod support;

use sqlx::Row as _;
use support::{age_tombstone, row_exists, World, P_A, U1, U2};
use tonic::{Code, Request, Status};
use yadgar_sweep::{run_pass, Outcome};
use yadgar_task_db::pb::yadgar::common::v1::Idempotency;
use yadgar_task_db::pb::yadgar::tag::v1::TagIdSet;
use yadgar_task_db::pb::yadgar::task::v1::task_db_service_server::TaskDbService as _;
use yadgar_task_db::pb::yadgar::task::v1::*;
use yadgar_task_db::sweep::{self, TombstoneBatch};

fn tag(n: u32) -> String {
    format!("yadgar:tag:0192a000-0000-7000-8000-{n:012}")
}

fn tags(ns: &[u32]) -> Vec<String> {
    ns.iter().map(|n| tag(*n)).collect()
}

fn task(title: &str, tag_ids: Vec<String>) -> Task {
    Task {
        title: title.into(),
        body: "b".into(),
        status: TaskStatus::Open as i32,
        tag_ids,
        ..Default::default()
    }
}

async fn create(w: &World, title: &str, tag_ids: Vec<String>) -> Result<String, Status> {
    create_keyed(w, title, tag_ids, None)
        .await
        .map(|r| r.meta.expect("meta").id)
}

async fn create_keyed(
    w: &World,
    title: &str,
    tag_ids: Vec<String>,
    key: Option<&str>,
) -> Result<CreateTaskResponse, Status> {
    w.db.create_task(Request::new(CreateTaskRequest {
        scope: w.scope(P_A, U1),
        task: Some(task(title, tag_ids)),
        idempotency: key.map(|k| Idempotency { key: k.into() }),
    }))
    .await
    .map(|r| r.into_inner())
}

async fn update(
    w: &World,
    id: &str,
    version: u64,
    tag_ids: Vec<String>,
    mask: Option<&[&str]>,
) -> Result<UpdateTaskResponse, Status> {
    w.db.update_task(Request::new(UpdateTaskRequest {
        scope: w.scope(P_A, U1),
        id: id.into(),
        expect_version: version,
        task: Some(task("t", tag_ids)),
        update_mask: mask.map(|paths| prost_types::FieldMask {
            paths: paths.iter().map(|p| (*p).to_string()).collect(),
        }),
        caller_fingerprint: vec![],
        idempotency: None,
    }))
    .await
    .map(|r| r.into_inner())
}

async fn list(w: &World, sets: Vec<Vec<String>>) -> Result<Vec<String>, Status> {
    w.db.list_tasks(Request::new(ListTasksRequest {
        scope: w.scope(P_A, U1),
        require_tags: sets.into_iter().map(|ids| TagIdSet { ids }).collect(),
        ..Default::default()
    }))
    .await
    .map(|r| r.into_inner().tasks.into_iter().map(|t| t.title).collect())
}

fn invalid(r: Result<impl std::fmt::Debug, Status>, field: &str) {
    let err = r.expect_err("refused");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert!(err.message().contains(field), "names {field}: {err:?}");
}

/// The ids come back in the order sent, on `GetTask` and on `ListTasks`, and
/// the legacy `tags` beside them as given.
#[tokio::test]
async fn tag_ids_round_trip_in_order() {
    let w = World::fresh("td_tag_ids_round_trip").await;
    let sent = tags(&[3, 1, 2]);
    let id =
        w.db.create_task(Request::new(CreateTaskRequest {
            scope: w.scope(P_A, U1),
            task: Some(Task {
                tags: vec!["legacy".into()],
                ..task("tagged", sent.clone())
            }),
            idempotency: None,
        }))
        .await
        .expect("create")
        .into_inner()
        .meta
        .expect("meta")
        .id;
    let plain = create(&w, "plain", vec![]).await.expect("create");

    let read = w.read(P_A, U1, &id).await.expect("read");
    assert_eq!(read.tag_ids, sent, "GetTask keeps the order sent");
    assert_eq!(read.tags, vec!["legacy".to_string()]);
    assert!(w
        .read(P_A, U1, &plain)
        .await
        .expect("read")
        .tag_ids
        .is_empty());

    let listed = w.list(P_A, U1).await;
    let by_title = |t: &str| listed.iter().find(|x| x.title == t).expect(t).clone();
    assert_eq!(by_title("tagged").tag_ids, sent, "ListTasks keeps it too");
    assert!(by_title("plain").tag_ids.is_empty());
}

/// Every refusal the proto states, on `CreateTask`, with nothing written.
#[tokio::test]
async fn a_create_refuses_bad_tag_ids_and_writes_nothing() {
    let w = World::fresh("td_tag_ids_refused").await;
    let over: Vec<String> = (0..33).map(tag).collect();
    invalid(create(&w, "r", over).await, "tag_ids");
    let bad = [
        "yadgar:tag:not-a-uuid".to_string(),
        "tag:0192a000-0000-7000-8000-000000000001".to_string(),
        format!("{}\0", tag(1)),
    ];
    for entry in bad {
        invalid(create(&w, "r", vec![tag(1), entry]).await, "tag_ids[1]");
    }
    invalid(create(&w, "r", tags(&[1, 2, 1])).await, "tag_ids[2]");
    assert_eq!(
        w.count_titled("r").await,
        0,
        "a refused create writes no task"
    );

    let full: Vec<String> = (0..32).map(tag).collect();
    let id = create(&w, "full", full.clone()).await.expect("32 ids");
    assert_eq!(w.read(P_A, U1, &id).await.expect("read").tag_ids, full);
}

/// A mask naming `tag_ids` replaces them, and an empty list clears them; an
/// update that does not name it leaves them; a mask of `tag_ids` alone moves
/// the version like any update.
#[tokio::test]
async fn an_update_replaces_tag_ids_only_when_the_mask_names_them() {
    let w = World::fresh("td_tag_ids_update").await;
    let id = create(&w, "t", tags(&[1, 2])).await.expect("create");

    let done = update(&w, &id, 1, tags(&[4, 3]), Some(&["tag_ids"]))
        .await
        .expect("a mask of tag_ids alone");
    assert_eq!(done.meta.expect("meta").version, 2);
    let read = w.read(P_A, U1, &id).await.expect("read");
    assert_eq!(read.tag_ids, tags(&[4, 3]));
    assert_eq!(read.meta.expect("meta").version, 2);

    update(&w, &id, 2, vec![], None)
        .await
        .expect("an unmasked update");
    assert_eq!(
        w.read(P_A, U1, &id).await.expect("read").tag_ids,
        tags(&[4, 3]),
        "an unmasked update leaves tag_ids"
    );
    update(&w, &id, 3, tags(&[9]), Some(&["title"]))
        .await
        .expect("a mask without tag_ids");
    assert_eq!(
        w.read(P_A, U1, &id).await.expect("read").tag_ids,
        tags(&[4, 3]),
        "a mask without tag_ids leaves them"
    );

    update(&w, &id, 4, vec![], Some(&["title", "tag_ids"]))
        .await
        .expect("clear");
    assert!(w.read(P_A, U1, &id).await.expect("read").tag_ids.is_empty());
}

/// An update whose mask names `tag_ids` is refused as a create is, and moves
/// nothing. One whose mask does not name it does not judge the field.
#[tokio::test]
async fn an_update_refuses_bad_tag_ids_only_when_the_mask_names_them() {
    let w = World::fresh("td_tag_ids_update_refused").await;
    let id = create(&w, "t", tags(&[1])).await.expect("create");

    invalid(
        update(&w, &id, 1, tags(&[2, 2]), Some(&["tag_ids"])).await,
        "tag_ids[1]",
    );
    invalid(
        update(&w, &id, 1, vec!["x".into()], Some(&["tag_ids"])).await,
        "tag_ids[0]",
    );
    let read = w.read(P_A, U1, &id).await.expect("read");
    assert_eq!(read.tag_ids, tags(&[1]));
    assert_eq!(read.meta.expect("meta").version, 1, "nothing moved");

    update(&w, &id, 1, vec!["x".into()], Some(&["title"]))
        .await
        .expect("a mask without tag_ids does not judge it");
    assert_eq!(
        w.read(P_A, U1, &id).await.expect("read").tag_ids,
        tags(&[1])
    );
}

/// AND across sets, OR within one; a set with no ids matches nothing; no sets
/// is no filter; the legacy `tags` strings never match.
#[tokio::test]
async fn require_tags_is_and_across_sets_and_or_within_one() {
    let w = World::fresh("td_tag_ids_filter").await;
    create(&w, "a", tags(&[1])).await.expect("a");
    create(&w, "ab", tags(&[1, 2])).await.expect("ab");
    create(&w, "bc", tags(&[2, 3])).await.expect("bc");
    create(&w, "none", vec![]).await.expect("none");
    w.db.create_task(Request::new(CreateTaskRequest {
        scope: w.scope(P_A, U1),
        task: Some(Task {
            tags: vec![tag(1)],
            ..task("legacy", vec![])
        }),
        idempotency: None,
    }))
    .await
    .expect("legacy");

    let sorted = |mut v: Vec<String>| {
        v.sort();
        v
    };
    assert_eq!(list(&w, vec![]).await.expect("no filter").len(), 5);
    assert_eq!(
        sorted(list(&w, vec![tags(&[1])]).await.expect("1")),
        vec!["a", "ab"],
        "the legacy string equal to the id does not match"
    );
    assert_eq!(
        sorted(list(&w, vec![tags(&[1, 3])]).await.expect("1 or 3")),
        vec!["a", "ab", "bc"]
    );
    assert_eq!(
        list(&w, vec![tags(&[1]), tags(&[2])])
            .await
            .expect("1 and 2"),
        vec!["ab"]
    );
    assert_eq!(
        sorted(
            list(&w, vec![tags(&[1, 3]), tags(&[2])])
                .await
                .expect("(1|3)&2")
        ),
        vec!["ab", "bc"]
    );
    assert!(list(&w, vec![tags(&[1]), vec![]])
        .await
        .expect("an empty set")
        .is_empty());
    assert!(list(&w, vec![tags(&[7])]).await.expect("unused").is_empty());
}

/// The filter applies within the caller's reach: another user's tagged
/// PRIVATE task is not listed.
#[tokio::test]
async fn require_tags_stays_inside_the_callers_reach() {
    let w = World::fresh("td_tag_ids_reach").await;
    create(&w, "mine", tags(&[1])).await.expect("mine");
    w.db.create_task(Request::new(CreateTaskRequest {
        scope: w.scope(P_A, U2),
        task: Some(task("theirs", tags(&[1]))),
        idempotency: None,
    }))
    .await
    .expect("theirs");
    assert_eq!(list(&w, vec![tags(&[1])]).await.expect("1"), vec!["mine"]);
}

/// The bounds the proto states on `require_tags`.
#[tokio::test]
async fn require_tags_refuses_what_the_proto_refuses() {
    let w = World::fresh("td_tag_ids_filter_refused").await;
    invalid(list(&w, vec![tags(&[1]); 33]).await, "require_tags");
    let wide: Vec<String> = (0..501).map(tag).collect();
    invalid(list(&w, vec![wide]).await, "require_tags[0]");
    invalid(
        list(&w, vec![tags(&[1]), vec![tag(2), "nope".into()]]).await,
        "require_tags[1].ids[1]",
    );
    let full: Vec<String> = (0..500).map(tag).collect();
    list(&w, vec![full; 32]).await.expect("32 sets of 500");
}

/// The D9 fingerprint covers `tag_ids`: a key reused with a create that
/// differs only in `tag_ids` is refused, and the identical retry replays.
#[tokio::test]
async fn a_key_reused_with_other_tag_ids_is_refused() {
    let w = World::fresh("td_tag_ids_fingerprint").await;
    let first = create_keyed(&w, "k", tags(&[1]), Some("k1"))
        .await
        .expect("first");
    let replay = create_keyed(&w, "k", tags(&[1]), Some("k1"))
        .await
        .expect("the identical retry replays");
    assert_eq!(replay, first);
    let err = create_keyed(&w, "k", tags(&[2]), Some("k1"))
        .await
        .expect_err("other tag_ids under the same key");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    assert_eq!(w.count_titled("k").await, 1);
}

/// The tombstone erase deletes the `task` row; its ids go with it.
#[tokio::test]
async fn the_tombstone_erase_removes_the_ids() {
    let w = World::fresh("td_tag_ids_erase").await;
    let gone = create(&w, "gone", tags(&[1, 2])).await.expect("gone");
    let kept = create(&w, "kept", tags(&[1])).await.expect("kept");
    w.delete_keyed(&gone, 1, None).await.expect("delete");
    age_tombstone(&w.pool, &gone, 31).await;

    let spec = sweep::tombstone_spec(30).expect("spec");
    let report = run_pass(&w.pool, &spec, &TombstoneBatch).await;
    assert_eq!((report.outcome, report.deleted), (Outcome::Ok, 1));
    assert!(!row_exists(&w.pool, &gone).await);

    let rows = sqlx::query("SELECT task_id FROM task_tag_ids ORDER BY task_id")
        .fetch_all(&w.pool)
        .await
        .expect("rows");
    let left: Vec<String> = rows.iter().map(|r| r.get("task_id")).collect();
    assert_eq!(left, vec![kept], "only the kept task's id is left");
}
