# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`bun-queue` is a Bun-native, zero-config, type-safe job queue. It runs on `bun:sqlite` out of the box and scales to `Bun.redis` by changing only the connection. A monorepo (Bun workspaces, private root `bun-queue-monorepo`) with two **published** packages:

- `@bun-queue/core` (`packages/core`) — the queue engine: `defineTask`, `createQueue`, `createWorker`, `Job`, the driver seam, and the scheduling/retry/rate-limit machinery. Depends on `croner` (cron parsing) and an optional peer on `@standard-schema/spec` (input validation). Also exposes two subpath entries: `@bun-queue/core/driver` (the `QueueDriver` contract for backend authors) and `@bun-queue/core/conformance` (the shared driver parity suite).
- `bun-queue` (`packages/bun-queue`) — the friendly install name (`bun add bun-queue`). A thin `export * from '@bun-queue/core'`; the surface stays automatically in sync. Future scoped packages (`@bun-queue/server`, `@bun-queue/dashboard`, `@bun-queue/cli`) will build on the same core.

## Commands

```bash
bun test                              # run all tests
bun test packages/core/src/api/queue.test.ts   # run a single test file
bun test --test-name-pattern "<regex>"         # run tests matching a name
bun run test:coverage                 # tests with coverage
bun run typecheck                     # tsc --noEmit (whole workspace)
bun run lint                          # biome check .
bun run format                        # biome format --write .
bun --filter='@bun-queue/core' run build   # build a single package (bun build + tsc declarations)
bun run build                         # build every package (bun --filter='*' run build)
bun run example:zero-config           # run the bun:sqlite example
bun run example:cron                  # run the scheduler example
```

Note the `--filter='*'` form (with `=`). The space-separated `--filter '*'` form does not match packages under Bun 1.3.x.

## Test notes

Tests are **colocated** with source (`packages/core/src/**/*.test.ts`). `bunfig.toml` sets `[test] root = "packages"` so the runner only discovers our suites (not `node_modules` or `_references`). Driver behaviour is proven once via the shared conformance suite (`driver/conformance.ts`) and run against each backend; all time is injected via a `ManualClock`, so tests advance the clock instead of sleeping. Coverage (`bun run test:coverage`) enforces 95% line / 90% function thresholds.

## Releasing

Both published packages (`@bun-queue/core`, `bun-queue`) are versioned in **lockstep** — bump them to the same version together. The publish flow:

1. `bun run build` — every package emits `dist/` (gitignored, but included in the npm tarball via each package's `files`), so building before publish is mandatory.
2. `bun publish` `core` first (the meta package depends on it), then `bun-queue`. `bun publish` rewrites the `workspace:*` dep to the exact current version, which under lockstep resolves correctly.

The build targets Bun (`bun build --target=bun`): the engine imports Bun builtins (`bun:sqlite`, `RedisClient` from `bun`), so the bundled `dist/` is Bun-only. The `exports` map still ships a `bun` condition pointing at `src/*.ts` (run from source under Bun) alongside `import`/`default` → `dist/*.js` and `types` → `dist/*.d.ts`.

## Architecture

A job flows producer → storage → worker. The layers, each in its own directory under `packages/core/src`:

- **api** — the public handles. `defineTask` pairs a name with a handler and an optional Standard Schema for its input; the registry maps a job's name back to its task. `createQueue` is the producer/admin handle (enqueue, schedule, introspect, control) and the `JobHost` for the `Job` facades it returns. `createWorker` reserves jobs, runs handlers, and owns the reserve loop, lock renewal, retry/backoff decisions, delayed-job promotion, and graceful shutdown.
- **engine** — backend-agnostic policy: `scheduler` (promotes due delayed jobs, generates cron/interval occurrences via `croner` against the injected clock), `rate-limiter` (`TokenBucket`), `backoff`, `state-machine`, `lock-manager`, `stalled-monitor`, `deduper`, `dlq`, `metrics`.
- **driver** — the storage seam. Every backend implements `QueueDriver` (`driver/driver.ts`), whose methods are atomic at their boundary so the upper layers never see partial transitions. `driver/sqlite` is the default; `driver/redis` is the scale-out backend. `driver/conformance.ts` is the parity proof: any driver passing `runDriverConformance` is interchangeable.
- **transport** — `connection` resolves an optional `Connection` (or `BUN_QUEUE_URL`, or nothing) into a normalized config without opening anything; `embedded` is the driver factory that actually instantiates the backend; `wakeup-bus` wakes idle workers.
- **shared** — cross-cutting primitives: `errors` (the taxonomy handlers throw — `UnrecoverableError`, `RateLimitError`, `WaitingChildrenError`, …), `types`, `time` (injectable `Clock` / `systemClock`), `rng`, `id`, `serialize`, `standard-schema`, `emitter`.

`@bun-queue/core/src/index.ts` is the public barrel; the `bun-queue` meta package re-exports it wholesale.

## Conventions

- **Module docstrings**: every source file opens with a `/** ... */` block explaining its role. Match this when adding files.
- **TypeScript is strict** with `noUncheckedIndexedAccess`, `verbatimModuleSyntax`, and `allowImportingTsExtensions` — **imports use explicit `.ts` extensions** (e.g. `from './errors.ts'`) and type-only imports must use `import type`.
- **Biome** formats: single quotes, no semicolons, trailing commas, 2-space indent, 100 col. `noExplicitAny` and `noDelete` are off. (`noNonNullAssertion` stays on but surfaces as advisory warnings only — `noUncheckedIndexedAccess` makes `!` common after index access.)
- **Time is injected** via `Clock` everywhere — never call `Date.now()` / `new Date()` directly in engine code, so tests stay deterministic.
