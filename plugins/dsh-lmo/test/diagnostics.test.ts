import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mkdtemp, mkdir, readFile, rm, utimes, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { exportDiagnostics } from '../src/diagnostics.ts'

test('diagnostics use completed 1.4 turns, ignore stale files and omit private fields', async t => {
  const home = await mkdtemp(join(tmpdir(), 'lmo-export-'))
  t.after(() => rm(home, { recursive: true, force: true }))
  assert.equal((await exportDiagnostics(home, 7)).path, null)
  await assert.rejects(exportDiagnostics(home, 0), /INVALID_RANGE/)
  const dir = join(home, 'turns', 'a'.repeat(64))
  await mkdir(dir, { recursive: true })
  const row = { version: '1.4.0', startedAt: 42, turn: 1, text: 'PRIVATE',
    routing: { events: [{ tool: 'pwsh', input: 'PRIVATE', reason: 'short' }], secret: 'PRIVATE' },
    workers: [{ id: 'abc', output: 'PRIVATE', usage: { inputTokens: 100 } }],
    attempts: [{ phase: 'primary', failureDetail: 'PRIVATE' }] }
  await writeFile(join(dir, '1.json'), JSON.stringify(row))
  await writeFile(join(dir, '2.json'), JSON.stringify({ ...row, version: '1.4.1', turn: 2 }))
  const old = new Date(Date.now() - 2 * 86400000)
  await utimes(join(dir, '1.json'), old, old)
  await writeFile(join(dir, '3.json'), '{')
  await writeFile(join(dir, '4.json'), JSON.stringify({ ...row, version: '1.3.13' }))
  assert.equal((await exportDiagnostics(home, 1)).count, 1)
  const result = await exportDiagnostics(home, 7)
  assert.equal(result.unreadable, 1)
  assert.equal(result.count, 2)
  const text = await readFile(result.path!, 'utf8')
  assert.doesNotMatch(text, /PRIVATE/)
  assert.equal(JSON.parse(text).turns[0].workers[0].usage.inputTokens, 100)
  assert.equal(JSON.parse(text).turns[0].routing.events[0].tool, 'pwsh')
})
