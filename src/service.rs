//! `TaskDbService`: the RPC surface and its instrumentation.
//!
//! One RPC is one transaction (D5), and scope is enforced on every path rather
//! than trusted from the caller. The operations themselves live next door —
//! `read` for the two that answer questions, `write` for the three that change
//! something, `idem::lookup` for the read of the claim ledger — because what a handler does HERE is start a `Call`, hand off, and
//! record what came back. Keeping the boundary and the statements in one file is
//! what made a missing `WHERE` clause hard to see.

use sqlx::MySqlPool;
use tonic::{Request, Response, Status};
use yadgar_dial::Deadline;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::pb::yadgar::task::v1::task_db_service_server::TaskDbService;
use crate::pb::yadgar::task::v1::*;
use crate::sql::{retrying, tel_scope};

/// This service's name, on every telemetry record and on the rotation watcher's
/// gauges. ONE spelling, because a dashboard selects on it — it was eleven
/// string literals until `rotate::watch_set` needed the same word.
pub const SERVICE: &str = "task-db";

/// The request size the server decodes, written down: tonic's own default, 4
/// MiB, now stated so a library change cannot move it (yaadgaar 1312).
pub const MAX_DECODING_MESSAGE_BYTES: usize = 4 * 1024 * 1024; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.

pub struct TaskDb {
    pub(crate) pool: MySqlPool,
    #[cfg(feature = "test-support")]
    injected: std::sync::Mutex<std::collections::VecDeque<u16>>,
    /// How many refusals the write path classified (`test-support` only), so a
    /// test can show the success path never enters the classifier.
    #[cfg(feature = "test-support")]
    classified: std::sync::atomic::AtomicUsize,
}

impl TaskDb {
    pub fn new(pool: MySqlPool) -> Self {
        Self {
            pool,
            #[cfg(feature = "test-support")]
            injected: std::sync::Mutex::default(),
            #[cfg(feature = "test-support")]
            classified: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// The service as `main` serves it, with the request size cap stated.
    pub fn into_server(
        self,
    ) -> crate::pb::yadgar::task::v1::task_db_service_server::TaskDbServiceServer<Self> {
        crate::pb::yadgar::task::v1::task_db_service_server::TaskDbServiceServer::new(self)
            .max_decoding_message_size(MAX_DECODING_MESSAGE_BYTES)
    }

    /// The same service, whose next write transactions each answer one of
    /// `errors` (1213, 1205 or 1020) before their first statement, in order
    /// (`test-support` only). The error is a real engine error raised with
    /// `SIGNAL` inside the transaction, so the mapping under test is the one
    /// production takes.
    #[cfg(feature = "test-support")]
    pub fn with_injected(pool: MySqlPool, errors: impl IntoIterator<Item = u16>) -> Self {
        let db = Self::new(pool);
        db.injected.lock().expect("injected").extend(errors);
        db
    }

    /// How many injected errors no transaction has answered yet.
    #[cfg(feature = "test-support")]
    pub fn injected_left(&self) -> usize {
        self.injected.lock().expect("injected").len()
    }

    /// How many refused writes entered the refusal classifier
    /// (`test-support` only).
    #[cfg(feature = "test-support")]
    pub fn refusals_classified(&self) -> usize {
        self.classified.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Count one entry into the refusal classifier. A no-op in every build
    /// without `test-support`.
    pub(crate) fn note_classified(&self) {
        #[cfg(feature = "test-support")]
        self.classified
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Answer the next injected error inside `tx`, if any. A no-op in every
    /// build without `test-support`.
    pub(crate) async fn injected(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::MySql>,
    ) -> Result<(), Status> {
        #[cfg(feature = "test-support")]
        {
            let next = self.injected.lock().expect("injected").pop_front();
            let sql = match next {
                Some(1213) => "SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO = 1213, MESSAGE_TEXT = 'injected deadlock'",
                Some(1020) => "SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1020, MESSAGE_TEXT = 'injected snapshot conflict'",
                Some(1205) => "SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1205, MESSAGE_TEXT = 'injected lock wait timeout'",
                Some(other) => panic!("no injection for engine error {other}"),
                None => return Ok(()),
            };
            sqlx::raw_sql(sql)
                .execute(&mut **tx)
                .await
                .map_err(crate::sql::internal)?;
        }
        #[cfg(not(feature = "test-support"))]
        let _ = tx;
        Ok(())
    }
}

/// What every handler records. `rows` is the one field that differs, and it is
/// the one a blanket value gets wrong: the row count for a list is the LIST, not
/// one, or every page looks like a single-row read.
fn envelope<T: prost::Message + std::fmt::Debug>(response: &T, rows: u32) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!("{response:?}"),
        encoded_bytes: Some(prost::Message::encoded_len(response) as u64),
        class: Class::Envelope,
        rows,
        ..Default::default()
    }
}

#[tonic::async_trait]
impl TaskDbService for TaskDb {
    async fn create_task(
        &self,
        request: Request<CreateTaskRequest>,
    ) -> Result<Response<CreateTaskResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "CreateTask", Kind::Write, tel_scope(&req.scope));

        call.run(
            retrying(|| self.create(req.clone(), deadline)),
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn get_task(
        &self,
        request: Request<GetTaskRequest>,
    ) -> Result<Response<GetTaskResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "GetTask", Kind::Read, tel_scope(&req.scope));

        call.run(
            retrying(|| self.get(req.clone(), deadline)),
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn list_tasks(
        &self,
        request: Request<ListTasksRequest>,
    ) -> Result<Response<ListTasksResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "ListTasks", Kind::Read, tel_scope(&req.scope));

        call.run(
            retrying(|| self.list(req.clone(), deadline)),
            |r| envelope(r, r.tasks.len() as u32),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn update_task(
        &self,
        request: Request<UpdateTaskRequest>,
    ) -> Result<Response<UpdateTaskResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "UpdateTask", Kind::Write, tel_scope(&req.scope));

        call.run(
            retrying(|| self.update(req.clone(), deadline)),
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn delete_task(
        &self,
        request: Request<DeleteTaskRequest>,
    ) -> Result<Response<DeleteTaskResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "DeleteTask", Kind::Write, tel_scope(&req.scope));

        // DeleteTaskResponse is empty — nothing to measure. Recorded anyway: a
        // delete costs time and belongs in the count, and omitting it would make
        // deletes invisible.
        call.run(
            retrying(|| self.delete(req.clone(), deadline)),
            |r| envelope(r, 1),
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn lookup_write(
        &self,
        request: Request<LookupWriteRequest>,
    ) -> Result<Response<LookupWriteResponse>, Status> {
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        // A READ (ADR-1051): it takes no lock and writes nothing, whatever it
        // answers. One row on a hit, none on a miss — and a miss is `OK`.
        let call = Call::start(SERVICE, "LookupWrite", Kind::Read, tel_scope(&req.scope));

        call.run(
            retrying(|| self.lookup(req.clone(), deadline)),
            |r| envelope(r, u32::from(r.outcome.is_some())),
            status_name,
        )
        .await
        .map(Response::new)
    }
}
