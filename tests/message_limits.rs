//! The gRPC request size cap task-db serves with, and the Scope bounds that
//! refuse before any database work (yaadgaar 1312, as wiki-db#9 did for 1290).
//!
//! The REAL server (`TaskDb::into_server`, as `main` serves it) runs over a lazy
//! pool that never connects, so every refusal here is proven to happen BEFORE a
//! connection is taken: a request that reached the pool would answer
//! `UNAVAILABLE` or `INTERNAL`, not what these tests pin.
//!
//! Tonic 0.14 answers a decode over the cap with `OUT_OF_RANGE`.

use std::time::Duration;

use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Server};
use tonic::{Code, Request};
use tonic_prost::ProstCodec;

use yadgar_task_db::pb::yadgar::common::v1::Scope;
use yadgar_task_db::pb::yadgar::task::v1::*;
use yadgar_task_db::service::{TaskDb, MAX_DECODING_MESSAGE_BYTES};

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
    let mut grpc = tonic::client::Grpc::new(channel.clone()).max_encoding_message_size(usize::MAX);
    grpc.ready().await.expect("ready");
    let path = PathAndQuery::from_maybe_shared(format!("/yadgar.task.v1.TaskDbService/{rpc}"))
        .expect("path");
    let codec: ProstCodec<Req, ()> = ProstCodec::default();
    grpc.unary(Request::new(req), path, codec)
        .await
        .expect_err(rpc)
}

/// A `DeleteTaskRequest` with no scope whose encoding is exactly `bytes`.
fn request_of_encoded_len(bytes: usize) -> DeleteTaskRequest {
    let mut request = DeleteTaskRequest::default();
    let mut padding = bytes.saturating_sub(prost::Message::encoded_len(&request));
    loop {
        request.id = "a".repeat(padding);
        let have = prost::Message::encoded_len(&request);
        if have == bytes {
            return request;
        }
        padding = padding + bytes - have;
    }
}

fn scope() -> Scope {
    Scope {
        user_id: "yadgar:user:u".into(),
        project_id: "yadgar:project:p".into(),
        ..Default::default()
    }
}

#[test]
fn the_cap_is_tonics_default_4_mib_written_down() {
    assert_eq!(MAX_DECODING_MESSAGE_BYTES, 4_194_304);
}

#[tokio::test]
async fn a_request_over_the_cap_is_refused_out_of_range() {
    let channel = serve().await;
    let status = call(
        &channel,
        "DeleteTask",
        request_of_encoded_len(MAX_DECODING_MESSAGE_BYTES + 1),
    )
    .await;
    assert_eq!(status.code(), Code::OutOfRange, "{status:?}");
}

#[tokio::test]
async fn a_request_at_the_cap_is_decoded_and_reaches_the_handler() {
    let channel = serve().await;
    let status = call(
        &channel,
        "DeleteTask",
        request_of_encoded_len(MAX_DECODING_MESSAGE_BYTES),
    )
    .await;
    // Decoded; the handler then refuses the missing scope on its own merits.
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    assert!(status.message().contains("scope is required"), "{status:?}");
}

#[tokio::test]
async fn an_over_bound_scope_field_is_refused_before_any_database_work() {
    let channel = serve().await;
    let over: [(&str, Scope); 4] = [
        (
            "scope.team_ids",
            Scope {
                team_ids: vec!["t".into(); 257],
                ..scope()
            },
        ),
        (
            "scope.team_ids",
            Scope {
                team_ids: vec!["t".repeat(97)],
                ..scope()
            },
        ),
        (
            "scope.request_id",
            Scope {
                request_id: "r".repeat(129),
                ..scope()
            },
        ),
        (
            "scope.instance_id",
            Scope {
                instance_id: "i".repeat(129),
                ..scope()
            },
        ),
    ];
    for (field, s) in over {
        let read = call(
            &channel,
            "GetTask",
            GetTaskRequest {
                scope: Some(s.clone()),
                key: Some(get_task_request::Key::Id("x".into())),
            },
        )
        .await;
        let write = call(
            &channel,
            "DeleteTask",
            DeleteTaskRequest {
                scope: Some(s),
                id: "x".into(),
                ..Default::default()
            },
        )
        .await;
        for (rpc, status) in [("GetTask", read), ("DeleteTask", write)] {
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
}

/// The widest legal team id: "yadgar:team:" (12) plus a 63-character name is
/// 75, and iam-db's column is 96. A bound of 64 would lock these members out.
/// Counted in code points: 96 two-byte characters pass, 97 do not.
#[tokio::test]
async fn a_real_shape_team_id_and_the_exact_bounds_pass_the_scope_check() {
    let channel = serve().await;
    let real = format!("yadgar:team:a{}", "b".repeat(62));
    assert_eq!(real.chars().count(), 75);
    let fits: [Scope; 4] = [
        Scope {
            team_ids: vec![real],
            ..scope()
        },
        Scope {
            team_ids: vec!["ی".repeat(96); 256],
            ..scope()
        },
        Scope {
            request_id: "r".repeat(128),
            ..scope()
        },
        Scope {
            instance_id: "i".repeat(128),
            ..scope()
        },
    ];
    for s in fits {
        let status = call(
            &channel,
            "DeleteTask",
            DeleteTaskRequest {
                scope: Some(s),
                id: "x".into(),
                ..Default::default()
            },
        )
        .await;
        // Past the scope check, the handler takes the lazy pool, which cannot
        // connect: anything but INVALID_ARGUMENT proves the scope passed.
        assert_ne!(status.code(), Code::InvalidArgument, "{status:?}");
    }
}

/// `Scope.project_id` is the project URN `yadgar:project:<uuid>` (common.proto,
/// ADR-1781), never a name. Migration 9 stores only that shape, so a name used
/// to reach the `ck_task_project_id` CHECK and answer INTERNAL on a create, and
/// match nothing on a read. It is refused with INVALID_ARGUMENT before any
/// connection is taken (yaadgaar 1088).
#[tokio::test]
async fn a_scope_project_id_that_is_not_an_id_is_refused_before_any_database_work() {
    let channel = serve().await;
    for bad in [
        "yadgarhq/docs",
        "docs",
        "",
        "yadgar:team:t",
        "Yadgar:project:p",
    ] {
        let s = Scope {
            project_id: bad.into(),
            ..scope()
        };
        let create = call(
            &channel,
            "CreateTask",
            CreateTaskRequest {
                scope: Some(s.clone()),
                ..Default::default()
            },
        )
        .await;
        let list = call(
            &channel,
            "ListTasks",
            ListTasksRequest {
                scope: Some(s),
                ..Default::default()
            },
        )
        .await;
        for (rpc, status) in [("CreateTask", create), ("ListTasks", list)] {
            assert_eq!(
                status.code(),
                Code::InvalidArgument,
                "{rpc} {bad:?}: {status:?}"
            );
            assert!(
                status.message().contains("scope.project_id"),
                "{rpc} {bad:?}: {status:?}"
            );
        }
    }
}

/// A real project id passes the check: the minted shape, and the label-style ids
/// the suites use (migration 9 asks only for the prefix).
#[tokio::test]
async fn a_project_urn_passes_the_scope_project_id_check() {
    let channel = serve().await;
    for good in [
        "yadgar:project:0192f3a4-5b6c-7d8e-9f01-23456789abc1",
        "yadgar:project:p",
    ] {
        let status = call(
            &channel,
            "DeleteTask",
            DeleteTaskRequest {
                scope: Some(Scope {
                    project_id: good.into(),
                    ..scope()
                }),
                id: "x".into(),
                ..Default::default()
            },
        )
        .await;
        assert_ne!(status.code(), Code::InvalidArgument, "{good}: {status:?}");
    }
}
