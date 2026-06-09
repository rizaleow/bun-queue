/**
 * Connection pragmas. WAL + `synchronous = NORMAL` is the durable-but-fast
 * sweet spot for SQLite (crash-safe at commit, no fsync per write). The rest
 * tune cache/mmap for throughput.
 */
import type { Database } from 'bun:sqlite'

export function applyPragmas(db: Database, opts: { memory: boolean }): void {
  // :memory: databases can't use WAL; skip journal pragmas there.
  if (!opts.memory) {
    db.exec('PRAGMA journal_mode = WAL')
    db.exec('PRAGMA synchronous = NORMAL')
    db.exec('PRAGMA wal_autocheckpoint = 1000')
    db.exec('PRAGMA mmap_size = 268435456') // 256 MiB
  }
  db.exec('PRAGMA busy_timeout = 5000')
  db.exec('PRAGMA cache_size = -16000') // ~16 MiB
  db.exec('PRAGMA foreign_keys = OFF')
}
