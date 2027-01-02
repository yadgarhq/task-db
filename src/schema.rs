//! This module's migrations. `yadgar-store` runs them; it never holds them (D7).
//!
//! Migrations are APPENDED, never edited. Every one of these has already run
//! against a live database, and a store that has applied version 1 will never
//! apply it again — so a correction to an old migration is a correction only new
//! installations receive, which is the worst of both.
//!
//! One function each rather than one list of literals: a migration is an
//! independent, immutable unit, and giving each a name puts its reasoning next
//! to its SQL instead of in a comment halfway down a table.

use yadgar_store::migrate::{Migration, MigrationError, MigrationSet};

pub fn migrations() -> Result<MigrationSet, MigrationError> {
    MigrationSet::new(all())
}

/// The same set, truncated at `version`.
///
/// **This exists because a data migration is untestable without it.** Migration
/// 5 heals rows that a database created today cannot contain: a fixture that
/// only ever builds from the whole set has no way to present the BEFORE state,
/// so the one migration that touches existing rows was the one migration no
/// test could reach. Truncating the set is the seam — a test builds a database
/// at 4, writes the rows the old code wrote, and then runs the ordinary
/// `apply` against the full set, which is the production path rather than a
/// second one.
///
/// Nothing in the service calls this; the service always migrates to head.
pub fn migrations_upto(version: u64) -> Result<MigrationSet, MigrationError> {
    MigrationSet::new(all().into_iter().filter(|m| m.version <= version).collect())
}

/// One list, in one place, so `migrations` and `migrations_upto` cannot drift
/// into disagreeing about what the set is.
fn all() -> Vec<Migration> {
    vec![
        create_task(),
        task_tags_and_links(),
        task_number_counter(),
        task_write_idempotency(),
        heal_unspecified_visibility(),
        task_write_request_fingerprint(),
        task_title_at_most_128(),
        task_write_caller_fingerprint(),
        task_project_is_id(),
        task_write_created_index(),
        task_deleted_index(),
        exact_ids_and_claim_keys(),
        team_id_at_most_96(),
        task_tag_ids(),
    ]
}

/// The name of migration 7's constraint, which `sql::internal` matches to
/// tell a too-long title apart from every other CHECK that can fail.
pub(crate) const TITLE_CHECK: &str = "ck_task_title_len";

/// A task title is at most 128 Unicode code points (yaadgaar #396,
/// `yadgar.task.v1.Task.title`). `task` refuses a longer one first; this is the
/// bound in the table, for every writer that is not `task`.
///
/// **A CHECK, NOT `MODIFY title VARCHAR(128)`.** Under a non-strict `sql_mode`
/// a narrowing MODIFY truncates every longer title in place and reports a
/// warning nobody reads. `ADD CONSTRAINT ... CHECK` instead validates the rows
/// already stored and FAILS the migration if one is longer, so boot refuses —
/// the loud failure. `CHAR_LENGTH` over utf8mb4 counts code points, the unit
/// the contract names.
///
/// **THE RELEASE GATE.** Because it validates existing rows, this migration may
/// run only once `SELECT COUNT(*) FROM task WHERE CHAR_LENGTH(title) > 128` is
/// 0 — every project and status, soft-deleted rows included. It is not
/// reversible by a rollback either: `yadgar-store` refuses to boot an older
/// binary against a database already at 7.
fn task_title_at_most_128() -> Migration {
    Migration {
        version: 7,
        name: "task_title_at_most_128".into(),
        sql: format!(
            "ALTER TABLE task
               ADD CONSTRAINT {TITLE_CHECK} CHECK (CHAR_LENGTH(title) <= 128)"
        ),
    }
}

/// `id` is a URN carrying a UUIDv7 (D42) — never the engine's integer key, which
/// stops being portable the moment a module swaps engines (D7).
///
/// `number` is the semantic reference a human uses. It is per-project, not
/// global: two projects both having task 1 is correct, and the UNIQUE is on the
/// pair.
///
/// `project_id` was a hierarchical path (D53) matched by PREFIX when this ran.
/// Migration 9 makes it the project URN, matched by equality or set.
fn create_task() -> Migration {
    Migration {
        version: 1,
        name: "create_task".into(),
        sql: "CREATE TABLE task (
                  id             VARCHAR(96)  NOT NULL PRIMARY KEY,
                  version        BIGINT UNSIGNED NOT NULL DEFAULT 1,
                  project_id     VARCHAR(255) NOT NULL,
                  owner_user_id  VARCHAR(64)  NOT NULL,
                  team_id        VARCHAR(64)  NOT NULL DEFAULT '',
                  visibility     TINYINT      NOT NULL,
                  created_by     VARCHAR(64)  NOT NULL,
                  updated_by     VARCHAR(64)  NOT NULL,
                  created_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  updated_at     TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
                                              ON UPDATE CURRENT_TIMESTAMP,
                  deleted_at     TIMESTAMP    NULL DEFAULT NULL,
                  number         INT UNSIGNED NOT NULL,
                  title          VARCHAR(512) NOT NULL,
                  body           MEDIUMTEXT   NOT NULL,
                  status         TINYINT      NOT NULL,
                  UNIQUE KEY uq_task_project_number (project_id, number),
                  KEY ix_task_project_status (project_id, status),
                  KEY ix_task_project_created (project_id, created_at)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            .into(),
    }
}

/// The contract carried both from its first tag and the store had neither, so
/// `row_to_task` returned an empty vec for each and a caller's tags vanished
/// without a word.
///
/// JSON rather than a child table, deliberately: nothing queries BY a tag today,
/// so a join per read would cost an extra statement and an ordering problem to
/// serve no query. The day a tag filter appears this becomes a child table, and
/// that is a migration. MariaDB's JSON is LONGTEXT with a json_valid CHECK, so a
/// DEFAULT is permitted here where MySQL would refuse it.
fn task_tags_and_links() -> Migration {
    Migration {
        version: 2,
        name: "task_tags_and_links".into(),
        sql: "ALTER TABLE task
                ADD COLUMN tags  JSON NOT NULL DEFAULT '[]',
                ADD COLUMN links JSON NOT NULL DEFAULT '[]'"
            .into(),
    }
}

/// `SELECT MAX(number) + 1 ... FOR UPDATE` locks the rows it reads, and an empty
/// project has none — so the statement meant to serialise allocation took no
/// lock at all in precisely the case that needed one. Two concurrent creates in
/// a new project both read 1, and the UNIQUE then turned one of them into a
/// failure.
///
/// A counter ROW always exists to be locked, which is the whole difference.
/// `next_number` is the last number HANDED OUT, so a fresh project starts at 0
/// and its first allocation is 1.
///
/// The backfill does NOT filter on deleted_at: a deleted task keeps its number,
/// and reissuing one would point an old reference at a different task.
fn task_number_counter() -> Migration {
    Migration {
        version: 3,
        name: "task_number_counter".into(),
        sql: "CREATE TABLE task_counter (
                  project_id  VARCHAR(255) NOT NULL PRIMARY KEY,
                  next_number INT UNSIGNED NOT NULL
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
              INSERT INTO task_counter (project_id, next_number)
                   SELECT project_id, MAX(number) FROM task GROUP BY project_id"
            .into(),
    }
}

/// D9: a repeated key is a replay, so the ORIGINAL outcome has to still exist to
/// be returned. `response` is the encoded response message and `rpc` names which
/// one it is — decoding a stored CreateTaskResponse as a DeleteTaskResponse
/// would succeed and mean nothing.
///
/// Keyed on (project, user, key) rather than on the key alone: the key is
/// CLIENT-supplied, so two clients will eventually choose the same string, and
/// deduplicating across users would hand one of them the other's record.
fn task_write_idempotency() -> Migration {
    Migration {
        version: 4,
        name: "task_write_idempotency".into(),
        sql: "CREATE TABLE task_write (
                  project_id VARCHAR(255)    NOT NULL,
                  user_id    VARCHAR(64)     NOT NULL,
                  idem_key   VARCHAR(255)    NOT NULL,
                  rpc        VARCHAR(32)     NOT NULL,
                  response   VARBINARY(4096) NOT NULL,
                  created_at TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
                  PRIMARY KEY (project_id, user_id, idem_key)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            .into(),
    }
}

/// `visibility` was bound from the request with `unwrap_or(1)`, and a caller
/// that set nothing sent 0 — so rows may carry VISIBILITY_UNSPECIFIED, which
/// common.proto says is never persisted. Nothing read the column, so nothing
/// noticed.
///
/// It matters NOW because something does read it. A ladder written as three
/// equality arms matches such a row on none of them, and the row becomes
/// unreadable by everyone including its owner — the fix for a leak turning into
/// a quiet loss of access. The predicate fails closed to PRIVATE as well; this
/// heals the stored rows so the invariant is true in the table rather than only
/// compensated for in every query.
///
/// Idempotent, and a no-op on any database created after the module began
/// assigning visibility itself.
fn heal_unspecified_visibility() -> Migration {
    Migration {
        version: 5,
        name: "heal_unspecified_visibility".into(),
        sql: "UPDATE task SET visibility = 1 WHERE visibility NOT IN (1, 2, 3)".into(),
    }
}

/// The column D9's amendment needs, and the one O21 books as this module's
/// debt.
///
/// A uniqueness constraint on the key detects a REPEAT; it cannot detect a
/// DIFFERING repeat. `task_write` kept the prior RESPONSE and never the prior
/// request, so comparing payloads was structurally impossible here — which is
/// why a key reused with a different payload was replayed and the operation the
/// caller actually asked for was discarded.
///
/// A SHA-256 digest, so it is exactly 32 bytes and `BINARY(32)` never pads.
///
/// **NULLABLE, and that is the load-bearing part.** Every row written before
/// this migration has no fingerprint, and NULL is the only value that means
/// "there is nothing to compare against". `NOT NULL DEFAULT ''` would make an
/// identical retry of a pre-migration key mismatch the empty string and be
/// REFUSED — D9's core rule regressed by the migration implementing D9's
/// amendment. An absent fingerprint replays, exactly as it did before.
fn task_write_request_fingerprint() -> Migration {
    Migration {
        version: 6,
        name: "task_write_request_fingerprint".into(),
        sql: "ALTER TABLE task_write
                ADD COLUMN request_fingerprint BINARY(32) NULL DEFAULT NULL"
            .into(),
    }
}

/// The caller fingerprint a claim stores (ADR-1051 rule 4): the logic service's
/// own SHA-256 of the request it was answering, so `LookupWrite` can compare a
/// retry against the claim BEFORE that service reads the task, and so a claim
/// collision can be decided on the caller's request rather than on a store
/// payload built from a read that may since have moved.
///
/// `BINARY(32)` for the reason migration 6's column is: a SHA-256 digest is
/// exactly 32 bytes and never pads. The writer binds an absent fingerprint as
/// NULL, never as empty bytes, which this type would pad to 32 zeros.
///
/// **NULLABLE, and NULL means "nothing to compare", as on migration 6.** Every
/// claim recorded before this migration, every `CreateTask` claim, and every
/// write sent without one carries NULL, and a NULL replays: a lookup does not
/// compare, and a colliding write falls back to the store fingerprint.
///
/// **THE DERIVATION IS A COMPATIBILITY SURFACE.** A change to how the logic
/// service computes these bytes needs a migration here that sets the column to
/// NULL; otherwise every retry across that deploy is refused as a different
/// request (ADR-1051 rule 5).
fn task_write_caller_fingerprint() -> Migration {
    Migration {
        version: 8,
        name: "task_write_caller_fingerprint".into(),
        sql: "ALTER TABLE task_write
                ADD COLUMN caller_fingerprint BINARY(32) NULL DEFAULT NULL"
            .into(),
    }
}

/// The constraints migration 9 adds. Named so a test and an operator can match
/// the refusal on them.
pub(crate) const TASK_PROJECT_CHECK: &str = "ck_task_project_id";
pub(crate) const COUNTER_PROJECT_CHECK: &str = "ck_task_counter_project_id";

/// `task.project_id` and `task_counter.project_id` hold the project URN
/// `yadgar:project:<uuid>` (ADR-1781), never a name. Names live in project-db;
/// the gateway resolves one to an id and stamps the id into the scope.
///
/// **THE ID GATE, in the shape of migration 7.** `ADD CONSTRAINT ... CHECK`
/// validates the rows already stored and FAILS the migration while any row
/// holds a name, so boot refuses and the store does not serve. That refusal is
/// the proof that the cut-over SQL rewrote every row first. `task_write` gets
/// no CHECK: the cut-over rewrites or deletes its rows, and a refused scope
/// may be empty.
///
/// **`IF NOT EXISTS` ON BOTH, BECAUSE DDL IS NOT TRANSACTIONAL.** When only
/// `task_counter` refuses, `task`'s constraint is already in place and the
/// ledger still says 8. Without `IF NOT EXISTS`, the next boot after the rows
/// are rewritten would fail on a duplicate constraint name instead of applying.
fn task_project_is_id() -> Migration {
    Migration {
        version: 9,
        name: "task_project_is_id".into(),
        sql: format!(
            "ALTER TABLE task
               ADD CONSTRAINT IF NOT EXISTS {TASK_PROJECT_CHECK}
               CHECK (project_id LIKE 'yadgar:project:%');
             ALTER TABLE task_counter
               ADD CONSTRAINT IF NOT EXISTS {COUNTER_PROJECT_CHECK}
               CHECK (project_id LIKE 'yadgar:project:%')"
        ),
    }
}

/// The claim sweep's index (stage B1, ADR-1841; plan "The index").
///
/// The sweep deletes `task_write` rows older than `retention.claimDays` in
/// batches of 1,000, ordered by `created_at`. The primary key
/// `(project_id, user_id, idem_key)` is not ordered by time, so without this
/// index every batch scans the table and locks every old row it reads.
///
/// **MIGRATION 10, NOT 9.** The plan names 9; the project-id CHECK (PX3,
/// #1075) shipped as 9 first.
///
/// **`CREATE INDEX`, NOT THE PLAN'S `ALTER TABLE … ADD INDEX, ALGORITHM=INPLACE,
/// LOCK=NONE`.** The argocd migration gate (E4, ADR-1099) admits `ALTER TABLE`
/// only for `ADD COLUMN`, and admits no `ALGORITHM` or `LOCK` index option. A
/// plain `CREATE INDEX` is class B. MariaDB 11.8 builds a secondary InnoDB
/// index in place and without a write lock by default; what the plan's clauses
/// added was a refusal instead of a copying fallback, which this form gives up.
///
/// **`IF NOT EXISTS`, BECAUSE DDL IS NOT TRANSACTIONAL**, as migration 9: if the
/// index is built and the ledger row is not written, the next boot applies
/// this again instead of failing on a duplicate index name.
fn task_write_created_index() -> Migration {
    Migration {
        version: 10,
        name: "task_write_created_index".into(),
        sql: "CREATE INDEX IF NOT EXISTS ix_task_write_created ON task_write (created_at)".into(),
    }
}

/// The tombstone erase's index (stage B4, ADR-1719 BGQ5, ADR-1721).
///
/// The erase deletes `task` rows soft-deleted longer ago than
/// `retention.tombstoneDays`, in batches of 1,000, ordered by `deleted_at`.
/// No index holds `deleted_at`, so without this one every batch scans the
/// table and locks every row it reads.
///
/// **MIGRATION 11.** The plan names 10 after B1's 9; B1's index shipped as 10,
/// after the project-id CHECK took 9 (yaadgaar #1223).
///
/// **`CREATE INDEX IF NOT EXISTS`**, for migration 10's two reasons: the
/// argocd migration gate (E4) admits no `ALTER TABLE … ADD INDEX` with
/// `ALGORITHM` or `LOCK`, and DDL is not transactional.
fn task_deleted_index() -> Migration {
    Migration {
        version: 11,
        name: "task_deleted_index".into(),
        sql: "CREATE INDEX IF NOT EXISTS ix_task_deleted ON task (deleted_at)".into(),
    }
}

/// Task ids, project ids, user ids and claim keys compare byte for byte
/// (ADR-1808, yaadgaar #1489; supersedes #1054).
///
/// Migrations 1, 3 and 4 gave no column a collation, so each took the server
/// default, `utf8mb4_uca1400_ai_ci`: it folds case and accents and is PAD
/// SPACE. So `'k'` and `'k '` were one claim key, and the second write
/// replayed the first one's answer; and a task id in another case, or with a
/// trailing space, matched the stored row.
///
/// **`utf8mb4_nopad_bin`, NOT `utf8mb4_bin`.** `utf8mb4_bin` is PAD SPACE in
/// MariaDB (`'k ' = 'k'` is true, measured on 11.8.9). The NO PAD binary
/// collation compares the bytes and nothing else. Each MODIFY restates the
/// column's type, nullability and default exactly as its migration wrote it.
///
/// **NO KEY CAN COLLIDE.** The old collation is looser than the new one: two
/// values it held apart, the new one holds apart too. Values it called equal
/// were already one row in every PRIMARY KEY and UNIQUE, so each stays
/// unique. The other columns are in no unique key.
///
/// **MIGRATION 9'S CHECKS ARE RE-VALIDATED.** MariaDB copies the table and
/// checks `ck_task_project_id` and `ck_task_counter_project_id` on every row.
/// Under this collation `LIKE 'yadgar:project:%'` is case-sensitive, so a row
/// whose prefix is in another case fails the migration and boot refuses. No
/// writer stores one: task-db refuses a scope without the lower-case prefix.
///
/// **SAFE TO RE-RUN, SO NO GUARD.** DDL is not transactional, so a boot can
/// alter `task` and stop before the ledger records 12. Unlike migration 9's
/// `ADD CONSTRAINT`, a MODIFY to the definition a column already has succeeds
/// again, so the next boot re-applies this cleanly.
///
/// **THE ARGOCD GATE HOLDS THIS RELEASE.** E4 (ADR-1099) admits no `ALTER
/// TABLE ... MODIFY` and no multi-statement migration, so the pin that
/// carries this needs a hand pin with a NEEDS-HUMAN ack, as migration 9 did.
fn exact_ids_and_claim_keys() -> Migration {
    Migration {
        version: 12,
        name: "exact_ids_and_claim_keys".into(),
        sql: "ALTER TABLE task
                  MODIFY id            VARCHAR(96)  CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL,
                  MODIFY project_id    VARCHAR(255) CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL,
                  MODIFY owner_user_id VARCHAR(64)  CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL,
                  MODIFY team_id       VARCHAR(64)  CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL DEFAULT '',
                  MODIFY created_by    VARCHAR(64)  CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL,
                  MODIFY updated_by    VARCHAR(64)  CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL;
              ALTER TABLE task_counter
                  MODIFY project_id    VARCHAR(255) CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL;
              ALTER TABLE task_write
                  MODIFY project_id    VARCHAR(255) CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL,
                  MODIFY user_id       VARCHAR(64)  CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL,
                  MODIFY idem_key      VARCHAR(255) CHARACTER SET utf8mb4
                                       COLLATE utf8mb4_nopad_bin NOT NULL"
            .into(),
    }
}

/// `task.team_id` holds every legal team id (yaadgaar #1523).
///
/// A team id is `yadgar:team:` plus a name of up to 63 characters: 75 code
/// points. iam-db's `iam_team.id` and the `Scope.team_ids` bound
/// (`sql::MAX_TEAM_ID`) are 96. Migration 1 made this column 64, so a team
/// whose name is longer than 52 characters could not own a TEAM task. 96, not
/// 75: the column then holds every id the scope check admits, and a later
/// change to the name rule needs no second migration.
///
/// **THE MODIFY RESTATES MIGRATION 12'S DEFINITION** with only the width
/// changed: `utf8mb4`, `utf8mb4_nopad_bin`, `NOT NULL DEFAULT ''`. A MODIFY
/// that left out the collation would put the column back on the server
/// default, which folds case and pads spaces (ADR-1808).
///
/// **WIDENING LOSES NOTHING.** Every stored value is at most 64 code points and
/// fits. The length prefix is two bytes at 64 and at 96 characters (256 and
/// 384 bytes in utf8mb4), and the column is in no index or CHECK. A MODIFY to
/// the definition a column already has succeeds again, so a boot that stops
/// before the ledger records 13 re-applies it cleanly.
///
/// **THE ARGOCD GATE HOLDS THIS RELEASE.** E4 (ADR-1099) admits no `ALTER
/// TABLE ... MODIFY`, so the pin that carries this needs a hand pin with a
/// NEEDS-HUMAN ack, as migrations 9 and 12 did.
fn team_id_at_most_96() -> Migration {
    Migration {
        version: 13,
        name: "team_id_at_most_96".into(),
        sql: "ALTER TABLE task
                  MODIFY team_id VARCHAR(96) CHARACTER SET utf8mb4
                                 COLLATE utf8mb4_nopad_bin NOT NULL DEFAULT ''"
            .into(),
    }
}

/// `Task.tag_ids` (proto v23.0.0, ADR-1796, ADR-1799, yaadgaar #1097 stage 2):
/// one row per id, `ord` its position in the list the writer sent.
///
/// **A CHILD TABLE, AS MIGRATION 2 SAID.** Migration 2 kept `tags` as JSON
/// because nothing queried by a tag, and said the day a tag filter appears
/// this becomes a child table. `ListTasksRequest.require_tags` is that filter:
/// `ix_task_tag_ids_tag` serves its `EXISTS`, and the primary key serves the
/// per-page read and the per-task replace. The legacy `tags` column stays as
/// it is; a later major drops it (the plan's stage 6).
///
/// **`task_id` RESTATES `task.id` EXACTLY** as migration 12 left it:
/// `VARCHAR(96)`, `utf8mb4`, `utf8mb4_nopad_bin`. A foreign key needs the same
/// type, and the same collation keeps the join byte-exact (ADR-1808).
/// `tag_id` is `yadgar:tag:` plus a canonical UUID: 47 characters.
///
/// **ON DELETE CASCADE**, so the tombstone erase (migration 11's index), which
/// deletes `task` rows, removes their ids in the same statement.
///
/// **ONE `CREATE TABLE`, CLASS A** of the argocd migration gate (E4,
/// ADR-1099): a new table, so its keys and its foreign key touch no existing
/// row. `IF NOT EXISTS`, because DDL is not transactional: a boot that creates
/// the table and stops before the ledger records 14 applies this again.
fn task_tag_ids() -> Migration {
    Migration {
        version: 14,
        name: "task_tag_ids".into(),
        sql: "CREATE TABLE IF NOT EXISTS task_tag_ids (
                  task_id VARCHAR(96) CHARACTER SET utf8mb4
                          COLLATE utf8mb4_nopad_bin NOT NULL,
                  ord     SMALLINT    NOT NULL,
                  tag_id  VARCHAR(47) CHARACTER SET utf8mb4
                          COLLATE utf8mb4_nopad_bin NOT NULL,
                  PRIMARY KEY (task_id, tag_id),
                  KEY ix_task_tag_ids_tag (tag_id, task_id),
                  CONSTRAINT fk_task_tag_ids_task FOREIGN KEY (task_id)
                      REFERENCES task (id) ON DELETE CASCADE
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            .into(),
    }
}
