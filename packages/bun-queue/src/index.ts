/**
 * `bun-queue` — meta package.
 *
 * This is the friendly install name (`bun add bun-queue`). It re-exports the
 * full public surface of the engine, which lives in `@bun-queue/core`. The
 * scoped packages `@bun-queue/server`, `@bun-queue/dashboard`, and
 * `@bun-queue/cli` build on top of the same core.
 */
export * from '@bun-queue/core'
