# task-db migration notes

## Stage B4: `retention.tombstoneDays` (required, no default)

This release adds the tombstone erase (ADR-1719 BGQ5, ADR-1721). A task
soft-deleted longer ago than `retention.tombstoneDays` days is erased. After
the erase no operator can restore it.

**Set the value in the same move as the first pin of this release (P5,
yaadgaar #908).** The chart schema requires `retention.tombstoneDays`
(an integer, 1 to 3650) and `values.yaml` ships no default. A render
without the value fails and names `retention.tombstoneDays`. The binary
refuses to boot without `RETENTION_TOMBSTONE_DAYS` and names both.

1. In the parent chart and the estate values, set
   `task-db.retention.tombstoneDays` beside `task-db.retention.claimDays`.
2. Pin this release in the same change.

Migration 11 (`task_deleted_index`) adds `ix_task_deleted` on
`task.deleted_at` with `CREATE INDEX IF NOT EXISTS`. MariaDB 11.8 builds it
in place, with no write lock.

The first pass after the rollout erases every task whose `deleted_at` is
already older than the window.
