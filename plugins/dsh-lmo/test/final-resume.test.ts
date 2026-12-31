import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import { Gateway } from '../src/gateway.ts'
import { parsePool, PROTOCOL } from '../src/config.ts'
import { ModelActivity } from '../src/model-activity.ts'
import type { TurnTrace } from '../src/turn-history.ts'

// The host SDK is supplied by Harness, so provide its small adapter contract for this test.
const sdk = 'data:text/javascript,' + encodeURIComponent(`
  export class LlmAdapter {}
  export class LlmError extends Error {
    constructor(message, code) { super(message); this.code = code }
  }
  export const resolveRetryPolicy = value => value
`)
const loader = registerHooks({
  resolve(specifier, context, next) {
    return specifier === '@deepseek-ai/dsh-llm'
      ? { url: sdk, shortCircuit: true } : next(specifier, context)
  },
})
const { LeadRoute } = await import('../src/model-route.ts')
loader.deregister()

const pool = parsePool({
  endpoints: [{ id: 'local', name: 'Local', baseURL: 'http://localhost/v1', protocol: PROTOCOL }],
  primary: { id: 'lead', endpoint: 'local' }, workers: [{ id: 'worker', endpoint: 'local' }], autoRoute: false,
})
const packet = (delta: object, finish?: string) => 'data: ' + JSON.stringify({
  model: 'actual-lead', choices: [{ delta, ...(finish ? { finish_reason: finish } : {}) }],
}) + '\n\n'
const done = packet({}, 'stop') + 'data: [DONE]\n\n'

function fixture(responses: string[], collected = true, controller = new AbortController()) {
  const bodies: any[] = []
  const gateway = new Gateway(async () => 'test', async (_url, options) => {
    bodies.push(JSON.parse(String(options?.body)))
    return new Response(responses[bodies.length - 1] ?? '', { headers: { 'content-type': 'text/event-stream' } })
  })
  const trace: TurnTrace = { session: 'session', turn: 1, signal: controller.signal,
    include: new Set(), startedAt: Date.now(), attempts: [], collected }
  const activity = new ModelActivity()
  activity.startTurn(trace.session, trace.turn)
  const tasks = { primaryRateLimit() {}, dispatch() { throw new Error('Evidence must not run again') } } as any
  const route = new LeadRoute(() => pool, gateway, tasks, () => trace, undefined, activity)
  const stream = route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal: controller.signal,
    tools: [{ name: 'lmo_dispatch', parameters: {} }],
    messages: [{ role: 'tool', toolCallId: 'evidence-completed',
      content: [{ type: 'text', text: '{"tasks":[{"status":"succeeded","output":"existing evidence"}]}' }] }] })
  return { bodies, trace, activity, stream, controller }
}

test('an unterminated final answer retains observed evidence but never starts a continuation', async () => {
  const usagePacket = 'data: ' + JSON.stringify({ choices: [], usage: { prompt_tokens: 10, completion_tokens: 3 } }) + '\n\n'
  const run = fixture([packet({ content: 'A complete. B par' }) + usagePacket,
    packet({ content: 'tial completed. C complete.' }) + usagePacket + done])
  const chunks: any[] = []
  await assert.rejects(async () => { for await (const chunk of run.stream) chunks.push(chunk) },
    { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.equal(run.bodies.length, 1)
  assert.equal(chunks.filter(c => c.type === 'text-delta').map(c => c.text).join(''), 'A complete. B par')
  const starts = chunks.filter(c => c.type === 'block-start').map(c => c.index)
  assert.equal(new Set(starts).size, starts.length)
  assert.equal(chunks.filter(c => c.type === 'finish').length, 0)
  assert.equal(chunks.filter(c => c.type === 'usage').length, 0)
  assert.equal(run.trace.attempts[0].usage?.inputTokens, 10)
  assert.equal(run.trace.attempts[0].usage?.outputTokens, 3)
  assert.deepEqual(run.trace.attempts.map(a => [a.phase, a.error, a.outcome]),
    [['after-collect', 'LMO_UPSTREAM_UNKNOWN', 'unknown']])
  assert.equal(run.activity.finishTurn('session', 1)[0].count, 1)
  assert.equal(run.trace.attempts[0].failureDetail, 'STREAM_ENDED_WITHOUT_TERMINAL')
})

test('a second truncated answer fixture is never requested after unknown termination', async () => {
  const run = fixture([packet({ content: 'First part.' }), packet({ content: 'Second part.' })])
  await assert.rejects(async () => { for await (const _ of run.stream) {} }, { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.equal(run.bodies.length, 1)
  assert.equal(run.trace.attempts[0].failureDetail, 'STREAM_ENDED_WITHOUT_TERMINAL')
})

test('cancellation never starts an answer continuation', async () => {
  const run = fixture([packet({ content: 'Partial.' })])
  await run.stream.next()
  run.controller.abort(new Error('User cancelled'))
  await assert.rejects(async () => { for await (const _ of run.stream) {} }, /User cancelled/)
  assert.equal(run.bodies.length, 1)
})

test('a partial tool call is never continued or replayed', async () => {
  const run = fixture([packet({ tool_calls: [{ index: 0, id: 'call', function: {
    name: 'lmo_dispatch', arguments: '{' } }] })])
  await assert.rejects(async () => { for await (const _ of run.stream) {} }, { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.equal(run.bodies.length, 1)
  assert.equal(run.trace.attempts[0].outcome, 'unknown')
  assert.equal(run.trace.attempts[0].failureDetail, 'STREAM_ENDED_WITHOUT_TERMINAL')
})

test('answers before collecting results also block retry on unknown termination', async () => {
  const run = fixture([packet({ content: 'Partial.' })], false)
  await assert.rejects(async () => { for await (const _ of run.stream) {} }, { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.equal(run.bodies.length, 1)
  assert.equal(run.trace.attempts[0].outcome, 'unknown')
  assert.equal(run.trace.attempts[0].failureDetail, 'STREAM_ENDED_WITHOUT_TERMINAL')
})

test('a continuation that would fail before text is never sent after unknown termination', async () => {
  const run = fixture([packet({ content: 'First part.' }), ''])
  await assert.rejects(async () => { for await (const _ of run.stream) {} }, { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.equal(run.bodies.length, 1)
  assert.equal(run.trace.attempts[0].outcome, 'unknown')
  assert.equal(run.trace.attempts[0].failureDetail, 'STREAM_ENDED_WITHOUT_TERMINAL')
})

test('a socket failure before a terminal packet retains detail and blocks retry', async () => {
  let sends = 0
  const gateway = new Gateway(async () => 'test', async () => {
    sends++
    return new Response(new ReadableStream({
      start(controller) { controller.enqueue(Buffer.from(packet({ content: 'Partial.' }))) },
      pull(controller) { controller.error(new Error('socket closed')) },
    }))
  })
  await assert.rejects(async () => {
    for await (const _ of gateway.stream(pool.endpoints[0], {}, new AbortController().signal)) {}
  }, { code: 'LMO_UPSTREAM_UNKNOWN', detail: 'STREAM_READ_FAILED' })
  assert.equal(sends, 1)
})

test('a socket failure after a finish reason keeps the completed answer', async () => {
  const gateway = new Gateway(async () => 'test', async () => new Response(new ReadableStream({
    start(controller) { controller.enqueue(Buffer.from(packet({ content: 'Complete.' }, 'stop'))) },
    pull(controller) { controller.error(new Error('socket closed after finish')) },
  })))
  const packets = []
  for await (const value of gateway.stream(pool.endpoints[0], {}, new AbortController().signal)) packets.push(value)
  assert.equal(packets[0].choices[0].finish_reason, 'stop')
})

test('lead completes a step before the automatic worker is released, then gets its draft without a duplicate', { timeout: 5000 }, async () => {
  const { Tasks } = await import('../src/tasks.ts')
  const { TurnHistory } = await import('../src/turn-history.ts')
  const { mkdtemp } = await import('node:fs/promises')
  const { tmpdir } = await import('node:os')
  const { join } = await import('node:path')
  const history = new TurnHistory(join(await mkdtemp(join(tmpdir(), 'lmo-engineering-')), 'turns'))
  const gate = Promise.withResolvers<void>()
  const entered = Promise.withResolvers<void>()
  const bodies: any[] = []
  const gateway = new Gateway(async () => 'test', async (_url, options) => {
    bodies.push(JSON.parse(String(options?.body)))
    await entered.promise
    await new Promise(resolve => setTimeout(resolve, 20))
    return new Response(packet({ content: 'next' }) + done, { headers: { 'content-type': 'text/event-stream' } })
  })
  let count = 0
  const tasks = new Tasks(gateway, undefined, (async () => {
    count++
    entered.resolve()
    await gate.promise
    return { message: { role: 'assistant', content: 'draft123' }, finishReason: 'stop', responseModel: 'qwen' }
  }) as any)
  const t: TurnTrace = { session: 'engineering', turn: 1, startedAt: Date.now(), attempts: [],
    signal: new AbortController().signal, include: new Set() }
  const route = new LeadRoute(() => ({ ...pool, autoRoute: true }), gateway, tasks, () => t)
  const text = 'error src/test.c ' + 'x'.repeat(600)
  const options = { provider: 'lmo', model: 'lmo', sessionId: t.session, signal: t.signal,
    tools: [{ name: 'lmo_collect', parameters: {} }], messages: [
      { role: 'assistant', content: [{ type: 'tool-call', id: 'abc', name: 'pwsh', arguments: {} }] },
      { role: 'tool', toolCallId: 'abc', content: [{ type: 'text', text }] },
      { role: 'user', source: { kind: 'runtime-context' }, content: [{ type: 'text', text: 'host metadata' }] }] }
  try {
    await Array.fromAsync(route.stream(options))
    assert.equal(bodies[0].messages.at(-1).content, 'host metadata')
    assert.match(bodies[0].messages.at(-2).content, /background analysis/)
    const id = t.routing!.events[0].id!
    assert.equal(tasks.get(t, [id])[0].status, 'running')
    gate.resolve()
    await tasks.collect(t, [id], t.signal, true, false)
    await Array.fromAsync(route.stream(options))
    assert.match(bodies[1].messages.at(-2).content, /draft123/)
    assert.equal(count, 1)
    assert.equal(options.messages[1].content[0].text, text)
    await history.finish(t, tasks)
    const saved = await history.read(t.session, 1)
    assert.ok(saved.workerLeadOverlapMs > 0)
    assert.equal(saved.routing.events[0].delivery, 'injected')
    assert.doesNotMatch(JSON.stringify(saved), /draft123|src\/test/)
  } finally { gate.resolve(); tasks.dispose() }
})
