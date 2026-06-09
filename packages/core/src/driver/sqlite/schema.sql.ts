/**
 * SQLite schema. A single `jobs` table holds every state (cheap to query by
 * the partial indices below), plus auxiliary tables for logs, schedulers,
 * metrics, and key/value metadata.
 *
 * The `parent_id` / `parent_queue` / `pending_children` columns and `dedup_until`
 * are present from day one so flows (M4) and dedup TTL slot in without a
 * migration.
 */
export const SCHEMA_SQL = /* sql */ `
CREATE TABLE IF NOT EXISTS jobs (
  id               TEXT PRIMARY KEY,
  queue            TEXT NOT NULL,
  name             TEXT NOT NULL,
  state            TEXT NOT NULL,
  priority         INTEGER NOT NULL DEFAULT 0,
  seq              INTEGER NOT NULL,
  data             TEXT,
  opts             TEXT,
  attempts_made    INTEGER NOT NULL DEFAULT 0,
  attempts_allowed INTEGER NOT NULL DEFAULT 1,
  delay_until      INTEGER,
  lock_token       TEXT,
  locked_until     INTEGER,
  processed_by     TEXT,
  stalled_count    INTEGER NOT NULL DEFAULT 0,
  progress         TEXT,
  return_value     TEXT,
  failed_reason    TEXT,
  stacktrace       TEXT,
  dedup_key        TEXT,
  dedup_until      INTEGER,
  parent_id        TEXT,
  parent_queue     TEXT,
  pending_children INTEGER NOT NULL DEFAULT 0,
  created_at       INTEGER NOT NULL,
  processed_on     INTEGER,
  finished_on      INTEGER
);

-- Ready set: drives reserve ordering (priority asc, then insertion order).
CREATE INDEX IF NOT EXISTS ix_ready ON jobs (state, priority, seq);
-- Delayed promotion scans by due time.
CREATE INDEX IF NOT EXISTS ix_delayed ON jobs (state, delay_until);
-- Stalled recovery scans active jobs by lock expiry.
CREATE INDEX IF NOT EXISTS ix_active ON jobs (state, locked_until);
-- Retention / clean scans finished jobs by finish time.
CREATE INDEX IF NOT EXISTS ix_finished ON jobs (state, finished_on);
-- Deduplication: at most one live job per key.
CREATE UNIQUE INDEX IF NOT EXISTS ux_dedup ON jobs (dedup_key) WHERE dedup_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS job_logs (
  job_id  TEXT NOT NULL,
  ts      INTEGER NOT NULL,
  seq     INTEGER NOT NULL,
  message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_logs ON job_logs (job_id, seq);

CREATE TABLE IF NOT EXISTS schedulers (
  id       TEXT PRIMARY KEY,
  name     TEXT NOT NULL,
  data     TEXT,
  repeat   TEXT NOT NULL,
  opts     TEXT,
  next_run INTEGER NOT NULL,
  count    INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS ix_next_run ON schedulers (next_run);

CREATE TABLE IF NOT EXISTS metrics (
  bucket INTEGER NOT NULL,
  kind   TEXT NOT NULL,
  count  INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (bucket, kind)
);

CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT
);
`
