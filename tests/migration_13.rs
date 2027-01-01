//! Migration 13: `task.team_id` holds every legal team id (yaadgaar #1523).
//!
//! A legal team id is `yadgar:team:` plus a name of up to 63 characters (75
//! code points). iam-db's `iam_team.id` and the `Scope.team_ids` bound
//! (`sql::MAX_TEAM_ID`) are 96. Migration 1 made the column VARCHAR(64), so a
//! team whose name is longer than 52 characters could not own a TEAM task.
//!
//! No RPC writes `team_id` (D42): a task is created PRIVATE, and the fixture
//! promotes it by writing the column, as every TEAM test here does. So each
//! test writes the column directly and reads the task back through the
//! service, under the scope the TEAM arm matches.

mod support;

use support::{World, P_A, U1, U2};
use yadgar_task_db::pb::yadgar::common::v1::Visibility;

/// 96 code points, the `Scope.team_ids` bound. Two-byte characters, so the
/// column is shown to count code points, not bytes.
fn widest() -> String {
    let id = format!("yadgar:team:{}", "ی".repeat(84));
    assert_eq!(id.chars().count(), 96);
    id
}

/// The longest id iam mints: a 63-character name.
fn longest_real() -> String {
    let id = format!("yadgar:team:a{}", "b".repeat(62));
    assert_eq!(id.chars().count(), 75);
    id
}

/// A TEAM task whose team id is 75 or 96 code points is stored whole, and a
/// member of that team who does not own it reads it through the TEAM arm. A
/// caller whose team is the id's first 64 code points does not: the arm
/// matches the whole id, never a truncated one.
///
/// The column is read directly to show it holds the id whole, and `GetTask`
/// returns the same id in `meta.team_id` (yaadgaar #1536).
#[tokio::test]
async fn a_team_task_with_the_widest_team_id_round_trips() {
    let w = World::fresh("td_m13_round_trip").await;
    for team in [longest_real(), widest()] {
        let id = w.create(P_A, U1, "team task").await;
        w.promote(&id, Visibility::Team, &team).await;
        assert_eq!(w.stored_team(&id).await, team, "the column holds it whole");

        let seen = w
            .read_as(&w.scope_in(P_A, U2, &[team.as_str()]), &id)
            .await
            .expect("a member of the team reads the TEAM task");
        assert_eq!(seen.title, "team task");
        assert_eq!(
            seen.meta.expect("meta").team_id,
            team,
            "the read returns it whole"
        );

        let prefix: String = team.chars().take(64).collect();
        let refused = w
            .read_as(&w.scope_in(P_A, U2, &[prefix.as_str()]), &id)
            .await
            .expect_err("a 64-code-point prefix is another team");
        assert_eq!(refused.code(), tonic::Code::NotFound, "{refused:?}");
    }
}

/// `team_id` is VARCHAR(96) and keeps migration 12's character set and
/// collation, its nullability and its default.
#[tokio::test]
async fn team_id_is_varchar_96_with_its_collation_kept() {
    let w = World::fresh("td_m13_shape").await;
    let row: (String, String, String, String, Option<String>) = sqlx::query_as(
        "SELECT CHARACTER_SET_NAME, COLLATION_NAME, COLUMN_TYPE, IS_NULLABLE,
                COLUMN_DEFAULT
           FROM information_schema.COLUMNS
          WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'task'
            AND COLUMN_NAME = 'team_id'",
    )
    .fetch_one(&w.pool)
    .await
    .expect("task.team_id");
    assert_eq!(row.0, "utf8mb4", "character set");
    assert_eq!(row.1, "utf8mb4_nopad_bin", "collation");
    assert_eq!(row.2, "varchar(96)", "type");
    assert_eq!(row.3, "NO", "nullability");
    assert_eq!(row.4.as_deref(), Some("''"), "default");
}

/// Over a database at 12 that holds TEAM rows, migration 13 applies and keeps
/// each row and its team id; a 96-code-point id then fits.
#[tokio::test]
async fn migration_13_keeps_the_rows_and_widens_the_column() {
    let w = World::fresh_at("td_m13_upgrade", 12).await;
    let old = "yadgar:team:".to_string() + &"t".repeat(52);
    assert_eq!(old.chars().count(), 64, "the widest id the old column held");
    let kept = w.seed_row(P_A, U1, 1, Visibility::Team as i8, &old).await;
    let private = w.seed_row(P_A, U1, 2, Visibility::Private as i8, "").await;

    assert_eq!(w.migrate_to_head().await, 13);

    assert_eq!(w.stored_team(&kept).await, old, "the old team id is kept");
    assert_eq!(
        w.stored_team(&private).await,
        "",
        "the empty default is kept"
    );
    w.promote(&private, Visibility::Team, &widest()).await;
    assert_eq!(w.stored_team(&private).await, widest());
}
