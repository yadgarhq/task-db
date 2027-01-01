//! How a caller's reach becomes a `WHERE` clause, and how an engine error
//! becomes a status.
//!
//! Everything here exists because scope is enforced in the STATEMENT rather than
//! after it. A row the caller may not see must never be fetched and then
//! filtered — the difference matters the day someone logs the pre-filter result,
//! and it is the difference between a leak and a bug.

use sqlx::mysql::MySqlArguments;
use sqlx::query::Query;
use sqlx::MySql;
use tonic::Status;

use crate::pb::yadgar::common::v1::{InheritedSetting, Scope, Visibility};
use crate::setting::owner_reach;

/// How an engine error becomes a status — the second half of this module's
/// job, in its own file because the first half filled this one.
mod status;
pub use status::{internal, retrying};

/// The gateway attests scope from credentials; it is never supplied by the
/// caller (D12). An absent scope is a programming error upstream, not a
/// permissive default — so it is refused rather than treated as "everything".
///
/// The read set is checked here too, because every RPC calls this before it
/// touches the pool: a malformed set is refused before any query runs.
pub fn scope_of(scope: &Option<Scope>) -> Result<&Scope, Status> {
    let scope = scope.as_ref().ok_or_else(|| {
        Status::invalid_argument("scope is required and is attested by the gateway")
    })?;
    read_set_of(scope)?;
    scope_widths(scope)?;
    Ok(scope)
}

/// `Scope.user_id`, in code points: `task.owner_user_id` is VARCHAR(64).
pub const MAX_USER_ID: usize = 64; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// `Scope.project_id` and each `Scope.project_ids` entry, in code points:
/// `task.project_id` is VARCHAR(255).
pub const MAX_PROJECT_ID: usize = 255; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// Entries in `Scope.team_ids` (yaadgaar 1312).
pub const MAX_TEAM_IDS: usize = 256; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// One `Scope.team_ids` entry, in code points. A legal team id is
/// "yadgar:team:" plus a 63-character name (75), and iam-db's `iam_team.id` is
/// VARCHAR(96). NEVER 64: it would lock out members of legal teams.
pub const MAX_TEAM_ID: usize = 96; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// `Scope.request_id`, in code points.
pub const MAX_REQUEST_ID: usize = 128; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.
/// `Scope.instance_id`, in code points.
pub const MAX_INSTANCE_ID: usize = 128; // ADR-0569-EXCEPTION(CB): contract bound, not a knob.

/// The caller-supplied scope strings no column bounds, checked before any
/// connection is taken. Each refusal is `INVALID_ARGUMENT` naming the field.
/// Lengths count code points, never bytes.
///
/// DEMAND WHAT YOU READ (ADR-1921, stated in common.proto `Scope` since proto
/// v21.0.0): every RPC reads `user_id` (the owner stamp, the PRIVATE rung, the
/// delete owner test, the idempotency claim key), so an empty one is refused —
/// otherwise every empty-user caller would share one identity. An unknown but
/// well-formed user id is not refused.
fn scope_widths(scope: &Scope) -> Result<(), Status> {
    if scope.user_id.is_empty() {
        return Err(Status::invalid_argument(
            "scope.user_id is required and is attested by the gateway",
        ));
    }
    width("scope.user_id", &scope.user_id, MAX_USER_ID)?;
    project_id_is_urn(&scope.project_id)?;
    width("scope.project_id", &scope.project_id, MAX_PROJECT_ID)?;
    width("scope.request_id", &scope.request_id, MAX_REQUEST_ID)?;
    width("scope.instance_id", &scope.instance_id, MAX_INSTANCE_ID)?;
    if scope.team_ids.len() > MAX_TEAM_IDS {
        return Err(Status::invalid_argument(format!(
            "scope.team_ids holds {} ids; at most {MAX_TEAM_IDS} are allowed",
            scope.team_ids.len()
        )));
    }
    for team in &scope.team_ids {
        // An empty entry would match every `team_id = ''` row (ADR-1921).
        if team.is_empty() {
            return Err(Status::invalid_argument(
                "scope.team_ids holds an empty entry; every entry is a team id",
            ));
        }
        width("scope.team_ids", team, MAX_TEAM_ID)?;
    }
    Ok(())
}

/// `Scope.project_id` is the project URN `yadgar:project:<uuid>` (common.proto,
/// ADR-1781), never a name. The gateway resolves a name to an id before it
/// calls a -db. Only the prefix is checked, as migration 9's `ck_task_project_id`
/// does: the suites mint labelled ids, and a stricter shape would be a new
/// contract (ADR-1804). A name used to reach that CHECK and answer INTERNAL on a
/// write, and match nothing on a read (yaadgaar 1088).
const PROJECT_URN_PREFIX: &str = "yadgar:project:";

fn project_id_is_urn(project_id: &str) -> Result<(), Status> {
    if !project_id.starts_with(PROJECT_URN_PREFIX) {
        return Err(Status::invalid_argument(format!(
            "scope.project_id must be a project id starting with \"{PROJECT_URN_PREFIX}\", \
             not a project name"
        )));
    }
    Ok(())
}

fn width(field: &str, value: &str, max: usize) -> Result<(), Status> {
    let n = value.chars().count();
    if n > max {
        return Err(Status::invalid_argument(format!(
            "{field} is {n} code points; at most {max} are allowed"
        )));
    }
    Ok(())
}

/// The most project ids one read set may hold (`Scope.project_ids`, OQ1). A
/// contract bound, stated by this store as the proto allows; the estate holds
/// about 38 projects.
const MAX_PROJECT_IDS: usize = 1024;

/// The projects a READ matches (OQ1): `scope.project_ids`, or
/// `{scope.project_id}` when the set is empty.
///
/// The gateway expands a parent name into this set; this store never expands
/// anything. A set that does not hold `scope.project_id` is malformed, and one
/// over [`MAX_PROJECT_IDS`] is refused naming its count.
fn read_set_of(scope: &Scope) -> Result<Vec<String>, Status> {
    let set = &scope.project_ids;
    if set.is_empty() {
        return Ok(vec![scope.project_id.clone()]);
    }
    if set.len() > MAX_PROJECT_IDS {
        return Err(Status::invalid_argument(format!(
            "scope.project_ids holds {} ids; at most {MAX_PROJECT_IDS} are allowed",
            set.len()
        )));
    }
    // Every entry is bound into `project_id IN (...)`, so each is a project URN
    // within the column, as `scope.project_id` is (ADR-1921).
    for entry in set {
        if !entry.starts_with(PROJECT_URN_PREFIX) {
            return Err(Status::invalid_argument(format!(
                "scope.project_ids holds an entry that is not a project id starting with \
                 \"{PROJECT_URN_PREFIX}\""
            )));
        }
        width("scope.project_ids", entry, MAX_PROJECT_ID)?;
    }
    if !set.contains(&scope.project_id) {
        return Err(Status::invalid_argument(
            "scope.project_ids does not hold scope.project_id; the read set must contain \
             the resolved project",
        ));
    }
    Ok(set.clone())
}

/// Copy the scope fields a record needs, before the request is consumed.
///
/// Empty strings when the scope is absent: the call is refused on its own merits,
/// and telemetry must never be the thing that fails a request (D67).
pub fn tel_scope(scope: &Option<Scope>) -> yadgar_telemetry::observe::Scope {
    let field = |f: fn(&Scope) -> &String| scope.as_ref().map(f).cloned().unwrap_or_default();
    yadgar_telemetry::observe::Scope {
        request_id: field(|s| &s.request_id),
        instance_id: field(|s| &s.instance_id),
        user_id: field(|s| &s.user_id),
        project_id: field(|s| &s.project_id),
    }
}

/// What one caller can reach, on both axes.
///
/// Scoping is TWO-DIMENSIONAL and the axes are independent (D53): visibility
/// says WHO may see a record, the project says WHERE it lives, and a record
/// has to pass on both. Collapsing them into one ladder is the plausible-looking
/// mistake, so they are two predicates joined by AND and never one.
pub struct Reach {
    project: String,
    /// The projects [`Reach::within`] matches: the read set for a read,
    /// `{project}` alone for a write.
    projects: Vec<String>,
    user: String,
    teams: Vec<String>,
    /// ADR-0522's setting, carried UNRESOLVED. The answer depends on the team
    /// of the row, so the inputs travel this far and are resolved by
    /// [`Reach::readable`] and nowhere else.
    setting: Option<InheritedSetting>,
}

impl Reach {
    /// The reach of a WRITE: `scope.project_id` only, whatever the read set
    /// holds. `Scope.project_ids` is a read set, and a write targets
    /// `project_id` alone, so an edit or a delete never reaches another
    /// project in the set.
    pub fn of(scope: &Scope) -> Self {
        Self::over(scope, vec![scope.project_id.clone()])
    }

    /// The reach of a READ: every project in the read set (OQ1).
    ///
    /// Fallible for a scope that did not pass through [`scope_of`]; every RPC
    /// calls that first, so the refusal here is a second line, not the first.
    pub fn read(scope: &Scope) -> Result<Self, Status> {
        Ok(Self::over(scope, read_set_of(scope)?))
    }

    fn over(scope: &Scope, projects: Vec<String>) -> Self {
        Self {
            project: scope.project_id.clone(),
            projects,
            user: scope.user_id.clone(),
            teams: scope.team_ids.clone(),
            setting: scope.owner_reads_own_record.clone(),
        }
    }

    /// The predicate for both axes, WITHOUT ADR-0522's widening.
    ///
    /// **THIS IS THE EDIT PATH'S PREDICATE AND `UpdateTask` IS ITS ONLY CALLER.
    /// A READ WANTS [`Reach::read_predicate`].** The setting is named
    /// `owner_reads_own_record` and `Scope` scopes it to reads — "whether an
    /// owner READS their own record" — so widening an UPDATE with it would hand
    /// out edit authority from a setting whose name promises a read. That is
    /// the same class of silent widening the setting exists to prevent, one
    /// step worse, so the edit path keeps the ladder it had.
    ///
    /// The invariant `UpdateTask` states — "a record the caller may not see is
    /// also one it cannot edit" — is one-directional and survives: reads
    /// widening while edits do not SHRINKS the unseeable set, and everything
    /// unseeable is still uneditable. D26 already makes `DeleteTask` narrower
    /// than the ladder, so a mutating path narrower than a read is this
    /// module's existing shape rather than a new one.
    pub fn predicate(&self) -> String {
        format!("{} AND {}", self.within(), self.visible())
    }

    /// The predicate for both axes AS A READ SEES THEM, which is where
    /// ADR-0522 applies.
    ///
    /// Fallible because the setting can name no policy, and a store may not
    /// choose one on its behalf. Its parameters are bound by [`Reach::bind`]
    /// FOLLOWED BY [`Readable::bind`], in that order.
    pub fn read_predicate(&self) -> Result<Readable, Status> {
        let readable = self.readable()?;
        Ok(Readable {
            sql: format!("{} AND {}", self.within(), readable.sql),
            binds: readable.binds,
        })
    }

    /// The project axis ALONE, for `DeleteTask`. D26 makes delete owner-only,
    /// which is already narrower than the ladder — and ANDing the ladder on top
    /// would lock an owner out of their own record the day they leave the team
    /// it is shared with.
    ///
    /// A project id is a URN (ADR-1781), matched by set membership and never as
    /// a pattern: the hierarchy lives in the names, and the gateway turns it
    /// into the set (OQ1). One hole per project; the set is never empty.
    pub fn within(&self) -> String {
        let holes = vec!["?"; self.projects.len()].join(", ");
        format!("project_id IN ({holes})")
    }

    /// The D12 ladder: PRIVATE is the owner's, TEAM is the named team's, ORG is
    /// everyone's.
    ///
    /// There is STILL deliberately no unconditional `OR owner_user_id = ?` arm
    /// spanning the whole clause, and ADR-0522 did not make one safe. It reads
    /// like a safe addition — surely an owner may see their own record — and it
    /// would quietly make every TEAM test pass for the wrong reason. What
    /// ADR-0522 adds is an arm the SETTING gates, resolved against the team of
    /// the ROW, and it is added by [`Reach::readable`] rather than here: a
    /// blanket arm reaches the same rows in the shipped configuration and
    /// reaches them for a reason nobody stated, which is why `tests/scope.rs`
    /// still pins it as refused.
    ///
    /// The visibility axis ALONE, for the one statement that pins the project
    /// by equality rather than by the read set: a `number` is unique within its
    /// own project, and matching the set there would let an ancestor scope find
    /// several different tasks numbered 1 and return whichever came first.
    pub fn visible(&self) -> String {
        let (team, org) = (Visibility::Team as i8, Visibility::Org as i8);
        // An empty team list drops the TEAM arm entirely. Rendering `IN ()` is a
        // syntax error, and rendering the arm without it is worse: `visibility =
        // 2` alone would make every team record visible to everybody.
        let team_arm = if self.teams.is_empty() {
            String::new()
        } else {
            let holes = vec!["?"; self.teams.len()].join(", ");
            format!(" OR (visibility = {team} AND team_id IN ({holes}))")
        };
        // The PRIVATE rung is "anything that is not one of the wider two",
        // rather than `visibility = 1`, and that is the difference between
        // failing closed and failing INVISIBLE. `unwrap_or(1)` used to accept
        // VISIBILITY_UNSPECIFIED, so rows carrying 0 may exist; against three
        // equality arms such a row matches none of them and becomes unreadable
        // by everyone including its owner — a quiet way to lose data that no
        // test starting from an empty table can see. Migration 5 heals the rows
        // themselves; this makes any value nobody anticipated land on the most
        // restrictive rung that still has an owner, which is what D12 says the
        // default is.
        format!("(visibility = {org} OR (visibility NOT IN ({team}, {org}) AND owner_user_id = ?){team_arm})")
    }

    /// The visibility axis AS A READ SEES IT: the D12 ladder, plus ADR-0522's
    /// arm where the setting grants one.
    ///
    /// **THIS IS THE CALL SITE THAT PUTS THIS SERVICE IN THE ENFORCING STATE.**
    /// `yadgar/common/v1` admits exactly two states and names the
    /// discriminator — "WHICH ONE IT IS IN IS DECIDED BY WHETHER IT READS THIS
    /// FIELD" — and this reads it. The refusal therefore binds absolutely: an
    /// absent setting and a present one stating nothing are one case, both
    /// refused, and there is no third state in which this tolerates an unset
    /// one. A default substituted here is the silent wrong policy the whole
    /// setting exists to prevent.
    ///
    /// **THE ARM IS COMPOSED ONTO THE LADDER, NEVER A SECOND LADDER.** The
    /// clause is literally [`Reach::visible`] with one `OR` appended, so there
    /// is one statement of D12 in this module and an additive exception beside
    /// it. Two ladders would be two answers to one question, and the one that
    /// drifts is the one a reader happens to open.
    ///
    /// **THE ARM IS KEYED ON THE ROW'S `team_id`, WHICH IS THE WHOLE POINT.**
    /// `owner_reach` answers for every team the setting can answer differently
    /// for, and the answer is rendered against the COLUMN — never against the
    /// caller's `team_ids`, because the defect ADR-0522 fixes is an owner who
    /// has LEFT the team, whose membership list no longer names it.
    pub fn readable(&self) -> Result<Readable, Status> {
        let reach = owner_reach(&self.setting)?;
        let ladder = self.visible();

        // Three shapes, and the empty one is a shape rather than an omission:
        // a setting that grants nothing must render NO arm, not an arm no row
        // can satisfy — `OR (owner_user_id = ? AND team_id IN ())` is a syntax
        // error for the same reason the TEAM arm above is dropped when the
        // caller belongs to no team.
        let (arm, binds) = if reach.reaches_nothing() {
            (String::new(), Vec::new())
        } else if reach.exceptions().is_empty() {
            (" OR owner_user_id = ?".to_string(), vec![self.user.clone()])
        } else {
            // The exceptions are the teams whose answer DIFFERS from the one
            // every unnamed team gets, so the operator follows that default:
            // where ownership reaches by default the arm SUBTRACTS them, and
            // where it does not the arm is the only thing that grants them.
            // Rendering an inclusion list in both directions would return the
            // complement of the policy in one of them.
            let holes = vec!["?"; reach.exceptions().len()].join(", ");
            let operator = if reach.default_on() { "NOT IN" } else { "IN" };
            let mut binds = vec![self.user.clone()];
            binds.extend(reach.exceptions().iter().cloned());
            (
                format!(" OR (owner_user_id = ? AND team_id {operator} ({holes}))"),
                binds,
            )
        };

        Ok(Readable {
            sql: format!("({ladder}{arm})"),
            binds,
        })
    }

    /// Bind what [`Reach::predicate`] left holes for, in the same order.
    pub fn bind<'q>(
        &'q self,
        query: Query<'q, MySql, MySqlArguments>,
    ) -> Query<'q, MySql, MySqlArguments> {
        self.bind_visible(self.bind_within(query))
    }

    /// The parameters of [`Reach::within`], in the same order.
    pub fn bind_within<'q>(
        &'q self,
        query: Query<'q, MySql, MySqlArguments>,
    ) -> Query<'q, MySql, MySqlArguments> {
        let mut query = query;
        for project in &self.projects {
            query = query.bind(project);
        }
        query
    }

    /// The parameters of [`Reach::visible`], in the same order.
    ///
    /// **THE `self.user` BOUND HERE AND THE ONE [`Reach::readable`] PUTS FIRST
    /// IN ITS [`Readable`] ARE THE SAME VALUE.** A read therefore binds this
    /// user id twice, in two positions that cannot be told apart by any test.
    /// [`Readable::bind`] carries the reason and the measurement.
    pub fn bind_visible<'q>(
        &'q self,
        query: Query<'q, MySql, MySqlArguments>,
    ) -> Query<'q, MySql, MySqlArguments> {
        let mut query = query.bind(&self.user);
        for team in &self.teams {
            query = query.bind(team);
        }
        query
    }

    pub fn project(&self) -> &str {
        &self.project
    }
}

/// A read's visibility clause together with the parameters ADR-0522's arm
/// added, which is why they are ONE value rather than two.
///
/// **THE SQL AND ITS BINDINGS CANNOT DRIFT APART BECAUSE NOTHING CAN PRODUCE
/// ONE WITHOUT THE OTHER.** Every other clause in this module renders holes in
/// one method and fills them in another, which works only while both read the
/// same fields — and this arm's hole count depends on a RESOLUTION, so a second
/// method would have to resolve the setting again and agree. A binding that
/// silently disagrees with its statement is how a caller's user id lands in a
/// team column.
pub struct Readable {
    sql: String,
    binds: Vec<String>,
}

impl Readable {
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The parameters ADR-0522's arm added, in the order it rendered them.
    ///
    /// These come LAST: after [`Reach::bind_within`] and [`Reach::bind_visible`],
    /// because the arm is appended to the end of the ladder.
    ///
    /// **THE FIRST OF THESE AND [`Reach::bind_visible`]'S FIRST ARE THE SAME
    /// VALUE, SO SWAPPING THEM IS AN EQUIVALENT MUTANT RATHER THAN AN UNTESTED
    /// ONE.** A read binds `self.user` twice — once for the ladder's PRIVATE
    /// rung, once for this arm's `owner_user_id` — and the swapped program
    /// hands the engine a byte-identical argument list. NO fixture discriminates
    /// the two positions. One with several teams and a distinct exception per
    /// team does not either: the swap is invisible because the two values are
    /// equal, not because the suite is thin. This is written down because the
    /// observation reads like a test gap and has been filed as one; ADR-0598
    /// asks that a claim of unreachability carry the evidence that establishes
    /// it, and the rest of this comment is that evidence.
    ///
    /// **BOTH HOLES ARE LIVE, WHICH IS THE PART A READER CANNOT TAKE ON
    /// TRUST.** Measured 2026-09-06 against `mariadb:11.8.9`, one sentinel at a
    /// time, whole suite green before each. Replacing THIS binding's value with
    /// a literal reddens
    /// `an_owner_outside_the_team_reaches_their_own_team_record` — "with the
    /// setting ON, an owner reads their own record from outside its team:
    /// Status { code: NotFound }" — and six tests with it. Replacing
    /// [`Reach::bind_visible`]'s `self.user` instead reddens 16 tests, measured
    /// 2026-10-02 the same way — a `'static` literal in that binding's place,
    /// `cargo test --no-fail-fast` against `mariadb:11.8`, whole suite green
    /// beforehand: 3 in `tests/contract.rs`, 4 in `tests/idempotency.rs`, 1 in
    /// `tests/known_answer.rs`, 1 in `tests/list.rs`, 1 in `tests/migration.rs`
    /// — `a_healed_row_reads_as_private_through_the_service` — 4 in
    /// `tests/previous_status.rs`, and 2 in `tests/scope.rs`, among them
    /// `a_row_with_an_unrecognised_visibility_falls_back_to_private`. Most of
    /// the 16 are reached through [`Reach::predicate`], which `UpdateTask`
    /// (`src/write.rs:222,304`) also uses — the write path, not a read-only
    /// hole. Both of those two named tests state `ladder_only`; a third test
    /// states it
    /// too — `the_owner_of_a_team_task_reads_it_through_the_team_arm`'s second
    /// half, added by ledger 475 — and stays green here, because its row is TEAM
    /// and the TEAM arm answers it without the PRIVATE rung's owner hole.
    /// Under `ladder_only` the setting states OFF and
    /// locked, so `OwnerReach::reaches_nothing` holds, this arm renders nothing
    /// and this value binds nothing — the ladder's hole is the only one left to
    /// fill. `tests/migration.rs` stays GREEN under the first sentinel and goes
    /// RED under the second, so the two holes are told apart on two independent
    /// test binaries rather than on one. Neither hole is carried by the other.
    ///
    /// **AND THE ALIGNMENT BETWEEN THE TWO VARIABLE-LENGTH LISTS IS ALREADY
    /// PINNED, so no fixture is owed for that either.** Binding this group
    /// BEFORE [`Reach::bind_visible`] — the one misalignment a single edit can
    /// express, since the caller's teams and the setting's exceptions otherwise
    /// never meet — reddens `a_teammate_sees_a_team_task`,
    /// `the_owner_of_a_team_task_reads_it_through_the_team_arm`,
    /// `an_override_on_the_records_team_reaches_an_owner_who_is_in_no_team` and
    /// `the_number_arm_carries_adr_0522_as_well`. The lists cannot cross any
    /// other way: [`Reach::bind_visible`] reads `self.teams` and never sees the
    /// exceptions, which [`Reach::readable`] resolves and hands straight to this
    /// value, and each clause counts its holes off the same field its binder
    /// iterates.
    pub fn bind<'q>(
        &'q self,
        query: Query<'q, MySql, MySqlArguments>,
    ) -> Query<'q, MySql, MySqlArguments> {
        let mut query = query;
        for value in &self.binds {
            query = query.bind(value);
        }
        query
    }
}
