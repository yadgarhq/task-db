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
