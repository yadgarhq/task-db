# task-db migration notes

## Stage B4: `retention.tombstoneDays` (required, no default)

This release adds the tombstone erase (ADR-1719 BGQ5, ADR-1721). A task
soft-deleted longer ago than `retention.tombstoneDays` days is erased. After
the erase no operator can restore it.

**Pin this release only after the parent sets the value (ADR-1851, P5
yaadgaar #908).** The chart schema requires `retention.tombstoneDays` (an
integer, 1 to 3650) and `values.yaml` ships no default. A render without the
value fails and names `retention.tombstoneDays`. The binary refuses to boot
without `RETENTION_TOMBSTONE_DAYS` and names both.

The order (ADR-1851):

1. A task-db release declares `retention.tombstoneDays` in the schema
   without `required` and with no consumer (yaadgaar #1403).
2. The parent chart (yadgarhq/chart) sets `task-db.retention.tombstoneDays`
   in its CI and example values and pins that release.
3. Only then pin this release. The estate (yadgarhq/argocd) sets
   `task-db.retention.tombstoneDays` beside `task-db.retention.claimDays` in
   the same move as that pin.

Migration 11 (`task_deleted_index`) adds `ix_task_deleted` on
`task.deleted_at` with `CREATE INDEX IF NOT EXISTS`. The statement names no
`ALGORITHM` or `LOCK` clause (the argocd E4 gate admits none). MariaDB 11.8's
default builds a secondary InnoDB index in place without a write lock, but
the statement does not force that: if the engine cannot build it in place, it
falls back to a copy instead of refusing.

The first pass after the rollout erases every task whose `deleted_at` is
already older than the window.

## Migration 12: byte-exact ids and claim keys (yaadgaar #1489, ADR-1808)

Migration 12 (`exact_ids_and_claim_keys`) moves ten columns to
`CHARACTER SET utf8mb4 COLLATE utf8mb4_nopad_bin`: `task.id`, `project_id`,
`owner_user_id`, `team_id`, `created_by`, `updated_by`;
`task_counter.project_id`; `task_write.project_id`, `user_id`, `idem_key`.
Type, nullability and default stay as they were.

**The argocd gate holds this release.** The E4 classifier (ADR-1099) admits
no `ALTER TABLE ... MODIFY` and no multi-statement migration. The pin needs a
hand pin with a NEEDS-HUMAN ack, as migration 9 did (argocd#285).

**Release gate.** MariaDB copies each table and re-checks migration 9's
CHECKs. Under the new collation `LIKE 'yadgar:project:%'` is case-sensitive.
Before the pin, each of these must return 0:

```sql
SELECT COUNT(*) FROM task         WHERE project_id NOT LIKE BINARY 'yadgar:project:%';
SELECT COUNT(*) FROM task_counter WHERE project_id NOT LIKE BINARY 'yadgar:project:%';
```

A row that fails stops the migration, and boot refuses. No row is lost: the
failed table copy is discarded and the ledger stays at 11. A table already
altered keeps the new collation, and the next boot re-applies migration 12
once the rows are fixed.

**Cost.** Each `ALTER TABLE` copies its table and blocks writes to it while
it runs. Measured on a 2-CPU MariaDB 11.8.9 container: 100,000 `task` rows
(1.5 KB body each) took 1.9 s; 100,000 `task_write` rows took 5.1 s. The
estate's row counts are not known here.
