//! `Task.tag_ids` and `ListTasksRequest.require_tags` (proto v23.0.0,
//! ADR-1796, ADR-1799, yaadgaar #1097 stage 2).
//!
//! The ids live in the child table `task_tag_ids` (migration 14), one row per
//! id, `ord` its position in the list the writer sent. A child table and not a
//! JSON column, because `require_tags` filters BY an id: migration 2 said the
//! day a tag filter appears the JSON becomes a child table.
//!
//! task-db makes no tag call. It stores the ids a writer sends, in order, and
//! matches the id sets a reader sends. The legacy `tags` strings stay in their
//! JSON column as given and never match a `require_tags` set.

use std::collections::HashMap;

use sqlx::mysql::MySqlArguments;
use sqlx::query::Query;
use sqlx::{MySql, MySqlConnection, Row as _};
use tonic::Status;

use crate::pb::yadgar::tag::v1::TagIdSet;
use crate::pb::yadgar::task::v1::Task;
use crate::sql::internal;

/// Entries in `Task.tag_ids` (task.proto).
pub(crate) const MAX_TAG_IDS: usize = 32; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// Sets in `ListTasksRequest.require_tags` (task.proto).
pub(crate) const MAX_TAG_SETS: usize = 32; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// Ids in one `require_tags` set (task.proto).
pub(crate) const MAX_SET_IDS: usize = 500; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.

const PREFIX: &str = "yadgar:tag:";

/// `yadgar:tag:` followed by a UUID in its canonical form: 36 characters,
/// lower-case hex, hyphenated, as tag issues it. 47 characters in all, the
/// width of `task_tag_ids.tag_id`. The column compares bytes
/// (`utf8mb4_nopad_bin`), so an upper-case spelling of a stored id would be a
/// second id that no filter matches; refusing it keeps one spelling per id.
fn is_tag_id(entry: &str) -> bool {
    let Some(rest) = entry.strip_prefix(PREFIX) else {
        return false;
    };
    uuid::Uuid::try_parse(rest).is_ok_and(|u| u.hyphenated().to_string() == rest)
}

/// One id, refused with `INVALID_ARGUMENT` naming `field`. U+0000 is named
/// apart, as task.proto names it, although no UUID can hold it.
fn check_id(field: &str, entry: &str) -> Result<(), Status> {
    if entry.contains('\0') {
        return Err(Status::invalid_argument(format!("{field} holds U+0000")));
    }
    if !is_tag_id(entry) {
        return Err(Status::invalid_argument(format!(
            "{field} is not `{PREFIX}` followed by a UUID"
        )));
    }
    Ok(())
}

/// A write's `tag_ids`, checked before any connection is taken: at most
/// [`MAX_TAG_IDS`] entries, each a tag id, no id twice. `field` is the path the
/// caller set, `task.tag_ids`.
pub(crate) fn check_write(field: &str, ids: &[String]) -> Result<(), Status> {
    if ids.len() > MAX_TAG_IDS {
        return Err(Status::invalid_argument(format!(
            "{field} holds {} ids; at most {MAX_TAG_IDS} are allowed",
            ids.len()
        )));
    }
    for (i, entry) in ids.iter().enumerate() {
        check_id(&format!("{field}[{i}]"), entry)?;
        if let Some(first) = ids[..i].iter().position(|e| e == entry) {
            return Err(Status::invalid_argument(format!(
                "{field}[{i}] repeats {field}[{first}]"
            )));
        }
    }
    Ok(())
}

/// Insert `ids` for `task_id`, `ord` their position. Nothing for an empty list.
pub(crate) async fn insert(
    conn: &mut MySqlConnection,
    task_id: &str,
    ids: &[String],
) -> Result<(), Status> {
    if ids.is_empty() {
        return Ok(());
    }
    let holes = vec!["(?, ?, ?)"; ids.len()].join(", ");
    // AUDIT: the interpolation is a count of placeholders; every value is bound.
    let sql = format!("INSERT INTO task_tag_ids (task_id, ord, tag_id) VALUES {holes}");
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for (ord, id) in ids.iter().enumerate() {
        // At most MAX_TAG_IDS entries, checked before this runs.
        query = query.bind(task_id).bind(ord as i16).bind(id);
    }
    query.execute(conn).await.map_err(internal)?;
    Ok(())
}

/// Replace every id of `task_id` with `ids`, on the caller's transaction.
pub(crate) async fn replace(
    conn: &mut MySqlConnection,
    task_id: &str,
    ids: &[String],
) -> Result<(), Status> {
    sqlx::query("DELETE FROM task_tag_ids WHERE task_id = ?")
        .bind(task_id)
        .execute(&mut *conn)
        .await
        .map_err(internal)?;
    insert(conn, task_id, ids).await
}

/// Fill `tag_ids` on every task of a page, in `ord` order, with ONE statement
/// for the page rather than one per row.
pub(crate) async fn fill(conn: &mut MySqlConnection, tasks: &mut [Task]) -> Result<(), Status> {
    let ids: Vec<&str> = tasks
        .iter()
        .filter_map(|t| t.meta.as_ref().map(|m| m.id.as_str()))
        .collect();
    if ids.is_empty() {
        return Ok(());
    }
    let holes = vec!["?"; ids.len()].join(", ");
    // AUDIT: the interpolation is a count of placeholders; every value is bound.
    let sql = format!(
        "SELECT task_id, tag_id FROM task_tag_ids
          WHERE task_id IN ({holes}) ORDER BY task_id, ord"
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql));
    for id in &ids {
        query = query.bind(*id);
    }
    let rows = query.fetch_all(conn).await.map_err(internal)?;
    let mut by_task: HashMap<String, Vec<String>> = HashMap::new();
    for row in rows {
        let task: String = row.try_get("task_id").map_err(internal)?;
        let tag: String = row.try_get("tag_id").map_err(internal)?;
        by_task.entry(task).or_default().push(tag);
    }
    for task in tasks.iter_mut() {
        if let Some(found) = task.meta.as_ref().and_then(|m| by_task.remove(&m.id)) {
            task.tag_ids = found;
        }
    }
    Ok(())
}

/// What `require_tags` adds to a `ListTasks` statement.
pub(crate) enum Filter<'r> {
    /// No sets: no tag filter.
    None,
    /// A set with no ids matches nothing, so the page is empty and no
    /// statement runs.
    Nothing,
    /// One `AND EXISTS` per set; a task qualifies when it holds at least one id
    /// of every set.
    Sets(&'r [TagIdSet]),
}

/// `require_tags`, checked before any connection is taken.
pub(crate) fn filter(sets: &[TagIdSet]) -> Result<Filter<'_>, Status> {
    if sets.len() > MAX_TAG_SETS {
        return Err(Status::invalid_argument(format!(
            "require_tags holds {} sets; at most {MAX_TAG_SETS} are allowed",
            sets.len()
        )));
    }
    for (i, set) in sets.iter().enumerate() {
        if set.ids.len() > MAX_SET_IDS {
            return Err(Status::invalid_argument(format!(
                "require_tags[{i}].ids holds {} ids; at most {MAX_SET_IDS} are allowed",
                set.ids.len()
            )));
        }
        for (j, entry) in set.ids.iter().enumerate() {
            check_id(&format!("require_tags[{i}].ids[{j}]"), entry)?;
        }
    }
    Ok(match sets {
        [] => Filter::None,
        _ if sets.iter().any(|s| s.ids.is_empty()) => Filter::Nothing,
        _ => Filter::Sets(sets),
    })
}

impl Filter<'_> {
    /// The clauses, appended to a statement over `task`.
    pub(crate) fn sql(&self) -> String {
        let Filter::Sets(sets) = self else {
            return String::new();
        };
        sets.iter()
            .map(|set| {
                let holes = vec!["?"; set.ids.len()].join(", ");
                format!(
                    " AND EXISTS (SELECT 1 FROM task_tag_ids t
                                   WHERE t.task_id = task.id AND t.tag_id IN ({holes}))"
                )
            })
            .collect()
    }

    /// Bind the ids, in the order [`Filter::sql`] placed their holes.
    pub(crate) fn bind<'q>(
        &self,
        mut query: Query<'q, MySql, MySqlArguments>,
    ) -> Query<'q, MySql, MySqlArguments> {
        if let Filter::Sets(sets) = self {
            for set in sets.iter() {
                for id in &set.ids {
                    query = query.bind(id.clone());
                }
            }
        }
        query
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "yadgar:tag:0192a000-0000-7000-8000-000000000001";
    const B: &str = "yadgar:tag:0192a000-0000-7000-8000-000000000002";

    fn ids(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| (*s).to_string()).collect()
    }

    fn refused(r: Result<(), Status>) -> String {
        let s = r.expect_err("refused");
        assert_eq!(s.code(), tonic::Code::InvalidArgument, "{s:?}");
        s.message().to_string()
    }

    #[test]
    fn a_well_formed_list_passes() {
        check_write("task.tag_ids", &ids(&[A, B])).expect("two ids");
        check_write("task.tag_ids", &[]).expect("none");
        let full: Vec<String> = (0..MAX_TAG_IDS)
            .map(|i| format!("yadgar:tag:0192a000-0000-7000-8000-{i:012}"))
            .collect();
        check_write("task.tag_ids", &full).expect("exactly 32");
    }

    #[test]
    fn each_refusal_names_the_field() {
        let over: Vec<String> = (0..=MAX_TAG_IDS)
            .map(|i| format!("yadgar:tag:0192a000-0000-7000-8000-{i:012}"))
            .collect();
        assert!(refused(check_write("task.tag_ids", &over)).contains("task.tag_ids holds 33"));
        for bad in [
            "tag:0192a000-0000-7000-8000-000000000001",
            "yadgar:tag:not-a-uuid",
            "yadgar:tag:0192A000-0000-7000-8000-000000000001",
            "yadgar:tag:0192a000000070008000000000000001",
            "yadgar:tag:{0192a000-0000-7000-8000-000000000001}",
            "yadgar:project:0192a000-0000-7000-8000-000000000001",
        ] {
            let m = refused(check_write("task.tag_ids", &ids(&[A, bad])));
            assert!(m.contains("task.tag_ids[1] is not"), "{bad}: {m}");
        }
        let m = refused(check_write("task.tag_ids", &ids(&[&format!("{A}\0")])));
        assert!(m.contains("task.tag_ids[0] holds U+0000"), "{m}");
        let m = refused(check_write("task.tag_ids", &ids(&[A, B, A])));
        assert!(m.contains("task.tag_ids[2] repeats task.tag_ids[0]"), "{m}");
    }

    #[test]
    fn the_filter_shapes() {
        assert!(matches!(filter(&[]), Ok(Filter::None)));
        let sets = vec![TagIdSet { ids: ids(&[A]) }, TagIdSet { ids: vec![] }];
        assert!(matches!(filter(&sets), Ok(Filter::Nothing)));
        let sets = vec![TagIdSet { ids: ids(&[A, B]) }, TagIdSet { ids: ids(&[B]) }];
        let f = filter(&sets).expect("two sets");
        assert_eq!(f.sql().matches("AND EXISTS").count(), 2);
        assert_eq!(f.sql().matches('?').count(), 3);
    }

    #[test]
    fn the_filter_refusals_name_the_field() {
        let many = vec![TagIdSet { ids: ids(&[A]) }; MAX_TAG_SETS + 1];
        let s = filter(&many).err().expect("33 sets");
        assert!(s.message().contains("require_tags holds 33 sets"), "{s:?}");
        let wide = vec![TagIdSet {
            ids: vec![A.to_string(); MAX_SET_IDS + 1],
        }];
        let s = filter(&wide).err().expect("501 ids");
        assert!(
            s.message().contains("require_tags[0].ids holds 501"),
            "{s:?}"
        );
        let bad = vec![
            TagIdSet { ids: ids(&[A]) },
            TagIdSet {
                ids: ids(&[B, "x"]),
            },
        ];
        let s = filter(&bad).err().expect("a bad id");
        assert!(
            s.message().contains("require_tags[1].ids[1] is not"),
            "{s:?}"
        );
        assert_eq!(s.code(), tonic::Code::InvalidArgument);
    }
}
