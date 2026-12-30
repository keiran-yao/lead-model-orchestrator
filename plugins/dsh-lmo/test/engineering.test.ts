import assert from 'node:assert/strict'
import { test } from 'node:test'
import { assist } from '../src/engineering.ts'
import { parsePool, PROTOCOL } from '../src/config.ts'
import { overlap } from '../src/turn-history.ts'

const base = { endpoints: [{ id: 'local', name: 'local', protocol: PROTOCOL, baseURL: 'http://localhost/v1' }],
  primary: { id: 'deepseek', endpoint: 'local' }, workers: [{ id: 'qwen', endpoint: 'local' }] }
const pool = parsePool(base)
const sample = 'error ' + 'private-test-data'.repeat(50)
function run(turn: any, content = sample, name = 'wsl', key = '1', config: any = pool, overrides = {}) {
  const messages: any[] = [{ role: 'assistant', tool_calls: [{ id: key, function: { name } }] },
    { role: 'tool', tool_call_id: key, content }]
  const tasks = { workerSlotsUsed: () => 0, workerPoolUnderPressure: () => false, dispatch: () => [{ id: key }],
    get: () => [{ id: key, status: 'running' }], ...overrides }
  assist(config, turn, messages, tasks as any, true)
  return messages[1].content
}
test('legacy pools default to balanced and invalid modes fail closed', () => {
  assert.equal(pool.mode, 'balanced')
  assert.throws(() => parsePool({ ...base, mode: 'invalid' }))
})
test('opt outs, previews, sensitive outputs and foreign workers never auto-dispatch', () => {
  for (const config of [{ mode: 'primary' }, { mode: 'conservative' }, { autoRoute: false },
    { workers: [{ endpoint: 'other' }] }]) assert.equal(run({}, sample, 'wsl', '1', { ...pool, ...config }), sample)
  for (const turn of [{ off: true }, { preview: true }]) assert.equal(run(turn), sample)
  assert.equal(run({}, 'API_KEY=' + sample), 'API_KEY=' + sample)
  assert.equal(run({}, sample, 'write'), sample)
})
test('routing log excludes source text, deduplicates without a cumulative quota', () => {
  const t: any = {}
  run(t)
  run(t)
  run(t, sample, 'pwsh', '2')
  for (let i = 3; i <= 5; i++) run(t, sample + i, 'job_output', String(i))
  assert.deepEqual(t.routing.skipped, { duplicate_call: 1, duplicate_content: 1 })
  assert.equal(t.routing.events.filter((e: any) => e.id).length, 4)
  assert.ok(!JSON.stringify(t).includes('private-test-data'))
})
test('backpressure and queue failure preserve original evidence', () => {
  for (const opts of [{ workerSlotsUsed: () => 2 }, { workerPoolUnderPressure: () => true }, { dispatch() { throw new Error('LMO_QUEUE_LIMIT') } }]) {
    assert.equal(run({}, sample, 'pwsh', '1', pool, opts), sample)
  }
})
test('long workflows lower threshold, proactive routes earlier', () => {
  const t: any = {}
  const text = 'x'.repeat(2700)
  for (let i = 0; i < 4; i++) assert.equal(run(t, text, 'pwsh', String(i)), text)
  assert.match(run(t, text, 'pwsh', '4'), /background/)
  assert.match(run({}, text, 'pwsh', '1', { ...pool, mode: 'proactive' }), /background/)
})
test('overlap is union wall time, excluding gaps and parallel double counting', () => {
  assert.equal(overlap([{ phase: 'primary', startedAt: 2, elapsedMs: 12 }] as any,
    [{ startedAt: 10, finishedAt: 12, spans: [[1, 4], [10, 12]] }] as any), 4)
  assert.equal(overlap([{ phase: 'primary', startedAt: 2, elapsedMs: 10 }, { phase: 'primary', startedAt: 14, elapsedMs: 8 }] as any,
    [{ startedAt: 0, finishedAt: 7 }, { startedAt: 5, finishedAt: 16 }] as any), 12)
})

test('115-step turn reuses both slots, limits simultaneous work and delivers each draft once', async () => {
  const { Tasks } = await import('../src/tasks.ts')
  const turn: any = { session: 'bench', turn: 1, signal: new AbortController().signal, include: new Set() }
  let running = 0, peak = 0, completed = 0
  const tasks = new Tasks(null as any, undefined, (async () => {
    peak = Math.max(peak, ++running)
    await new Promise(resolve => setImmediate(resolve))
    running--
    completed++
    return { message: { role: 'assistant', content: 'draft-' + completed }, finishReason: 'stop' }
  }) as any)
  const send = (key: string, text: string) => {
    const rows: any[] = [{ role: 'assistant', tool_calls: [{ id: key, function: { name: 'pwsh' } }] },
      { role: 'tool', tool_call_id: key, content: text }]
    assist(pool, turn, rows, tasks, true)
    return rows[1].content
  }
  try {
    for (let i = 0; i < 115; i++) {
      const body = send(String(i), sample + i)
      assert.match(body, /background analysis/)
      if (i % 2 || i === 114) {
        if (i === 1) {
          assert.equal(tasks.workerSlotsUsed(), 2)
          send('full', sample + 'full')
          assert.equal(turn.routing.skipped.concurrency_full, 1)
        }
        await new Promise(resolve => setImmediate(() => setImmediate(resolve)))
        assert.equal(tasks.workerSlotsUsed(), 0)
      }
    }
    assert.equal(completed, 115)
    assert.equal(peak, 2)
    assert.match(send('end', 'ok'), /draft-115/)
    assert.equal(send('again', 'ok'), 'ok')
    assert.equal(turn.routing.events.filter((e: any) => e.delivery === 'injected').length, 115)
    assert.equal(tasks.timing(turn.session, turn.turn).workers.length, 115)
  } finally { tasks.dispose() }
})

test('batch short command results without mixing sensitive data, edits or old results', () => {
  const turn: any = {}
  let material = ''
  const opts = { dispatch(_t: any, _id: string, jobs: any[]) {
    material = jobs[0].input
    return [{ id: 'batch' }]
  } }
  const input = (i: number, name: string, text: string) => run(turn, text, name, String(i), pool, opts)
  input(1, 'pwsh', 'X'.repeat(1200))
  input(2, 'pwsh', 'password=' + 'Y'.repeat(999))
  input(3, 'apply_patch', 'Z'.repeat(999))
  input(4, 'job_list', 'A'.repeat(900))
  assert.match(material, /step 1 pwsh/)
  assert.match(material, /step 4 job_list/)
  assert.doesNotMatch(material, /YYY|ZZZ/)
  assert.equal(turn.routing.events.at(-1).items, 2)
  assert.doesNotMatch(JSON.stringify(turn), /XXX|YYY/)
  for (let i = 5; i < 18; i++) input(i, 'shell', 'ok')
  for (let i = 18; i < 22; i++) input(i, 'apply_patch', 'patch' + i + 'B'.repeat(100))
  assert.equal(turn.routing.events.at(-1).reason, 'batch_changes')
  assert.doesNotMatch(material, /ZZZ/)
})
test('compaction preserves source, distinct commands, errors and exact progress counts', async () => {
  const { compact } = await import('../src/engineering.ts')
  const log: any = {}
  const rows: any[] = []
  const add = (id: string, text: string, name = 'pwsh', args = '{}') => {
    rows.push({ role: 'assistant', tool_calls: [{ id, function: { name, arguments: args } }] })
    const result = { role: 'tool', tool_call_id: id, content: text }
    rows.push(result)
    return result
  }
  const text = 'v'.repeat(1000)
  const original = add('a', text)
  const duplicate = add('b', text)
  const distinct = add('c', text, 'pwsh', '{"dir":"other"}')
  const error = add('d', text)
  const progress = ('Waiting for server ' + 'a'.repeat(60) + '\n').repeat(20) + 'done'
  const source = add('e', progress, 'read')
  const folded = add('f', progress)
  const failure = add('g', progress + ' failed')
  rows.push({ role: 'user', content: 'new request' })
  const latest = add('h', text)
  compact(rows.slice(0, -3), log, new Set(['d']))
  compact(rows, log)
  for (const row of [original, distinct, error, latest]) assert.equal(row.content, text)
  assert.equal(source.content, progress)
  assert.equal(failure.content, progress + ' failed')
  assert.match(duplicate.content, /tool_call_id=a/)
  assert.match(folded.content, /20 times total\]\ndone$/)
  assert.equal(log.compactedRows, 2)
  assert.ok(log.savedChars > 1800)
})
