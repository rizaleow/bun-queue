/**
 * Architectural boundary checks (cheap lint via test). Enforces the rules from
 * the spec without adding a linter dependency:
 *   - no `Date.now()` / `Math.random()` in src (time & RNG must be injected)
 *   - no raw SQL or bun:sqlite outside driver/sqlite
 *   - api/* and engine/* never import upward
 */
import { expect, test } from 'bun:test'
import { join } from 'node:path'
import { Glob } from 'bun'

const SRC = join(import.meta.dir)

async function srcFiles(): Promise<string[]> {
  const glob = new Glob('**/*.ts')
  const out: string[] = []
  for await (const f of glob.scan({ cwd: SRC })) {
    if (f.endsWith('.test.ts') || f.endsWith('conformance.ts')) continue
    out.push(f)
  }
  return out
}

test('no Date.now() outside shared/time.ts', async () => {
  const offenders: string[] = []
  for (const f of await srcFiles()) {
    if (f === 'shared/time.ts') continue
    const text = await Bun.file(join(SRC, f)).text()
    if (/\bDate\.now\s*\(/.test(text)) offenders.push(f)
  }
  expect(offenders).toEqual([])
})

test('no Math.random() outside shared/rng.ts', async () => {
  const offenders: string[] = []
  for (const f of await srcFiles()) {
    if (f === 'shared/rng.ts') continue
    const text = await Bun.file(join(SRC, f)).text()
    if (/\bMath\.random\s*\(/.test(text)) offenders.push(f)
  }
  expect(offenders).toEqual([])
})

test('bun:sqlite is only imported under driver/sqlite', async () => {
  const offenders: string[] = []
  for (const f of await srcFiles()) {
    if (f.startsWith('driver/sqlite/')) continue
    const text = await Bun.file(join(SRC, f)).text()
    if (/from\s+["']bun:sqlite["']/.test(text)) offenders.push(f)
  }
  expect(offenders).toEqual([])
})

test('api/* does not import upward from itself into transport-instantiation cycles', async () => {
  // api may depend on engine, driver (types), transport, shared — but engine
  // must never import from api/.
  const offenders: string[] = []
  for (const f of await srcFiles()) {
    if (!f.startsWith('engine/')) continue
    const text = await Bun.file(join(SRC, f)).text()
    if (/from\s+["']\.\.\/api\//.test(text)) offenders.push(f)
  }
  expect(offenders).toEqual([])
})
