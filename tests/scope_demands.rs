//! Demand what you read (plans/scope-demand-audit-task-db-iam-db.md, findings
//! 1-4; yaadgaar 1513). Every RPC reads `Scope.user_id` (owner stamp, PRIVATE
//! rung, delete owner test, idempotency claim key), binds `Scope.team_ids`
//! entries into `team_id IN (...)` and `Scope.project_ids` entries into
//! `project_id IN (...)`. So `scope_of` refuses, with INVALID_ARGUMENT naming
//! the field and before any connection is taken:
//!
//! - an empty `user_id` (every empty-user caller would share one identity);
//! - a `user_id` over 64 code points or a `project_id` over 255 (the columns);
//! - an empty `team_ids` entry;
//! - a `project_ids` entry that is not a project URN, or is over 255.
//!
//! The server runs over a lazy pool that never connects, as in
//! `message_limits.rs`: a request that reached the pool would answer
//! `UNAVAILABLE` or `INTERNAL`, not what these tests pin.

use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;

use yadgar_task_db::pb::yadgar::common::v1::Scope;
use yadgar_task_db::pb::yadgar::task::v1::*;
use yadgar_task_db::service::TaskDb;

async fn serve() -> Channel {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .acquire_timeout(Duration::from_secs(2))
        .connect_lazy("mysql://unused:unused@127.0.0.1:1/unused")
        .expect("a lazy pool opens no connection");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let router = Server::builder().add_service(TaskDb::new(pool).into_server());
    tokio::spawn(async move {
        let _ = router
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    Channel::from_shared(format!("http://127.0.0.1:{port}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect")
}

async fn call<Req>(channel: &Channel, rpc: &'static str, req: Req) -> tonic::Status
where
    Req: prost::Message + Send + Sync + 'static,
{
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("ready");
    let path = PathAndQuery::from_maybe_shared(format!("/yadgar.task.v1.TaskDbService/{rpc}"))
        .expect("path");
    let codec: ProstCodec<Req, ()> = ProstCodec::default();
    grpc.unary(Request::new(req), path, codec)
        .await
        .expect_err(rpc)
}

const PROJECT: &str = "yadgar:project:p";

fn scope() -> Scope {
    Scope {
        user_id: "yadgar:user:u".into(),
        project_id: PROJECT.into(),
        ..Default::default()
    }
}

/// A project URN of exactly `n` code points.
fn urn_of(n: usize) -> String {
    let prefix = "yadgar:project:";
    format!("{prefix}{}", "p".repeat(n - prefix.len()))
}

/// All six RPCs, each carrying `s`, in the order the plan's Table A lists them.
async fn all_six(channel: &Channel, s: &Scope) -> Vec<(&'static str, tonic::Status)> {
    let some = || Some(s.clone());
    vec![
        (
            "CreateTask",
            call(
                channel,
                "CreateTask",
                CreateTaskRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "GetTask",
            call(
                channel,
                "GetTask",
                GetTaskRequest {
                    scope: some(),
                    key: Some(get_task_request::Key::Id("x".into())),
                },
            )
            .await,
        ),
        (
            "ListTasks",
            call(
                channel,
                "ListTasks",
                ListTasksRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "UpdateTask",
            call(
                channel,
                "UpdateTask",
                UpdateTaskRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "DeleteTask",
            call(
                channel,
                "DeleteTask",
                DeleteTaskRequest {
                    scope: some(),
                    id: "x".into(),
                    ..Default::default()
                },
            )
            .await,
        ),
        (
            "LookupWrite",
            call(
                channel,
                "LookupWrite",
                LookupWriteRequest {
                    scope: some(),
                    ..Default::default()
                },
            )
            .await,
        ),
    ]
}

async fn refused_on_all_six(channel: &Channel, field: &str, s: Scope) {
    for (rpc, status) in all_six(channel, &s).await {
        assert_eq!(
            status.code(),
            Code::InvalidArgument,
            "{rpc} {field}: {status:?}"
        );
        assert!(
            status.message().contains(field),
            "{rpc} {field}: {status:?}"
        );
    }
}

/// Past the scope check, DeleteTask takes the lazy pool, which cannot connect:
/// anything but INVALID_ARGUMENT proves the scope passed.
async fn passes_the_scope_check(channel: &Channel, s: Scope) {
    let status = call(
        channel,
        "DeleteTask",
        DeleteTaskRequest {
            scope: Some(s.clone()),
            id: "x".into(),
            ..Default::default()
        },
    )
    .await;
    assert_ne!(status.code(), Code::InvalidArgument, "{s:?}: {status:?}");
}

#[tokio::test]
async fn an_empty_user_id_is_refused_on_every_rpc_before_any_database_work() {
    let channel = serve().await;
    let s = Scope {
        user_id: String::new(),
        ..scope()
    };
    refused_on_all_six(&channel, "scope.user_id", s).await;
}

#[tokio::test]
async fn a_user_id_over_64_code_points_is_refused_on_every_rpc() {
    let channel = serve().await;
    let s = Scope {
        user_id: "u".repeat(65),
        ..scope()
    };
    refused_on_all_six(&channel, "scope.user_id", s).await;
}

#[tokio::test]
async fn a_project_id_over_255_code_points_is_refused_on_every_rpc() {
    let channel = serve().await;
    let s = Scope {
        project_id: urn_of(256),
        ..scope()
    };
    refused_on_all_six(&channel, "scope.project_id", s).await;
}

#[tokio::test]
async fn an_empty_team_ids_entry_is_refused_on_every_rpc() {
    let channel = serve().await;
    let s = Scope {
        team_ids: vec!["yadgar:team:t".into(), String::new()],
        ..scope()
    };
    refused_on_all_six(&channel, "scope.team_ids", s).await;
}

#[tokio::test]
async fn a_project_ids_entry_that_is_not_a_project_id_is_refused_on_every_rpc() {
    let channel = serve().await;
    for bad in ["yadgarhq/docs", "", "yadgar:team:t", "Yadgar:project:q"] {
        let s = Scope {
            project_ids: vec![PROJECT.into(), bad.into()],
            ..scope()
        };
        refused_on_all_six(&channel, "scope.project_ids", s).await;
    }
}

#[tokio::test]
async fn a_project_ids_entry_over_255_code_points_is_refused_on_every_rpc() {
    let channel = serve().await;
    let s = Scope {
        project_ids: vec![PROJECT.into(), urn_of(256)],
        ..scope()
    };
    refused_on_all_six(&channel, "scope.project_ids", s).await;
}

/// Each bound is inclusive and counts code points, never bytes: 64 two-byte
/// characters in `user_id` and 255 code points in `project_id` and in a
/// `project_ids` entry pass, as do real team and project ids.
#[tokio::test]
async fn the_exact_bounds_and_real_shapes_pass_the_scope_check() {
    let channel = serve().await;
    let wide = urn_of(255);
    let fits = [
        Scope {
            user_id: "ی".repeat(64),
            ..scope()
        },
        Scope {
            project_id: wide.clone(),
            ..scope()
        },
        Scope {
            project_ids: vec![PROJECT.into(), wide],
            ..scope()
        },
        Scope {
            project_ids: vec![
                PROJECT.into(),
                "yadgar:project:0192f3a4-5b6c-7d8e-9f01-23456789abc1".into(),
            ],
            team_ids: vec!["yadgar:team:t".into()],
            ..scope()
        },
    ];
    for s in fits {
        passes_the_scope_check(&channel, s).await;
    }
}
