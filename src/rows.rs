//! One row, one `Task`.

use prost_types::Timestamp;
use sqlx::types::Json;
use sqlx::Row;
use tonic::Status;

use crate::pb::yadgar::common::v1::Meta;
use crate::pb::yadgar::task::v1::Task;
use crate::sql::internal;

/// Named once, so the two read paths cannot drift into selecting different
/// columns and `row_to_task` cannot ask for one that a statement forgot.
///
/// Every record field `Meta` documents that this table keeps is read back
/// (yaadgaar #1536). It used to stop at `owner_user_id`, so every read said
/// `visibility = VISIBILITY_UNSPECIFIED` — a value common.proto says is never
/// stored — and `team_id = ""`, even for a TEAM task.
///
/// `created_at` is a `TIMESTAMP`, converted in SQL because this crate builds
/// sqlx with no date feature. `UNIX_TIMESTAMP` of a `TIMESTAMP` column does not
/// depend on the session time zone, and the cast fixes the type at BIGINT.
///
/// `updated_at` is read the same way. Migration 1 declares it
/// `ON UPDATE CURRENT_TIMESTAMP`, and every `update` moves `version`, so the
/// column moves on each edit (yaadgaar #1539). It has second precision.
pub const COLUMNS: &str = "id, version, project_id, owner_user_id, team_id, visibility, \
     created_by, updated_by, CAST(UNIX_TIMESTAMP(created_at) AS SIGNED) AS created_s, \
     CAST(UNIX_TIMESTAMP(updated_at) AS SIGNED) AS updated_s, number, title, body, status, tags, links";

pub fn row_to_task(row: &sqlx::mysql::MySqlRow) -> Result<Task, Status> {
    let strings = |name| {
        row.try_get::<Json<Vec<String>>, _>(name)
            .map(|j| j.0)
            .map_err(internal)
    };
    Ok(Task {
        meta: Some(Meta {
            id: row.try_get("id").map_err(internal)?,
            version: row.try_get("version").map_err(internal)?,
            project_id: row.try_get("project_id").map_err(internal)?,
            owner_user_id: row.try_get("owner_user_id").map_err(internal)?,
            team_id: row.try_get("team_id").map_err(internal)?,
            visibility: i32::from(row.try_get::<i8, _>("visibility").map_err(internal)?),
            created_by: row.try_get("created_by").map_err(internal)?,
            updated_by: row.try_get("updated_by").map_err(internal)?,
            created_at: Some(Timestamp {
                seconds: row.try_get("created_s").map_err(internal)?,
                nanos: 0,
            }),
            updated_at: Some(Timestamp {
                seconds: row.try_get("updated_s").map_err(internal)?,
                nanos: 0,
            }),
            ..Default::default()
        }),
        number: row.try_get("number").map_err(internal)?,
        title: row.try_get("title").map_err(internal)?,
        body: row.try_get("body").map_err(internal)?,
        status: row.try_get::<i8, _>("status").map_err(internal)? as i32,
        tags: strings("tags")?,
        links: strings("links")?,
        // In the child table `task_tag_ids`, not in this row: the read path
        // fills a whole page with one statement (`tag_ids::fill`).
        tag_ids: Vec::new(),
    })
}
