import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import { Gateway } from '../src/gateway.ts'
import { parsePool, PROTOCOL } from '../src/config.ts'
import type { TurnTrace } from '../src/turn-history.ts'

// Synthetic fault vectors only. Fail closed if any code accidentally uses real fetch.
globalThis.fetch = async () => { throw new Error('Unexpected network access in offline history test') }
const sdk = 'data:text/javascript,' + encodeURIComponent(`
  export class LlmAdapter {}
  export class LlmError extends Error {
    constructor(message, code, options = {}) {
      super(message); this.code = code; this.failure = Object.freeze({message, code, ...options})
    }
  }
  export const resolveRetryPolicy = value => value
`)
const loader = registerHooks({ resolve(specifier, context, next) {
  return specifier === '@deepseek-ai/dsh-llm' ? { url: sdk, shortCircuit: true } : next(specifier, context)
} })
const { LeadRoute } = await import('../src/model-route.ts')
loader.deregister()

const lead = 'lead'
const worker = 'qwen-synthetic'
const user = (text: string) => ({ role: 'user', content: [{ type: 'text', text }] })
const history = (label = 'status') => [
  user('Return only the ' + label + ' field'),
  { role: 'assistant', content: [{ type: 'reasoning', text: 'synthetic private paired thought' },
    { type: 'tool-call', name: 'read', id: 'paired-read', arguments: '{}' }] },
  { role: 'tool', toolCallId: 'paired-read', content: [{ type: 'text', text: '{"status":"ok"}' }] },
]
const readTools = [{ name: 'read', parameters: {} }]
const mixed = [...readTools, { name: 'lmo_apply_patch', parameters: {} }]
const packet = (delta: object, finish?: string) => 'data: ' + JSON.stringify({
  choices: [{ delta, ...(finish ? { finish_reason: finish } : {}) }],
}) + '\n\n'
const sse = (x: string) => new Response(x, { headers: { 'content-type': 'text/event-stream' } })
const ok = () => sse(packet({ content: 'ok' }, 'stop') + 'data: [DONE]\n\n')
const refused = (status = 400) => new Response(JSON.stringify({
  error: { code: 'unsupported_parameter', message: 'synthetic provider diagnostic must not leak' },
}), { status, headers: { 'x-request-id': 'synthetic-provider-id' } })

type Reply = (body: any) => Response | Promise<Response>
function fixture(reply: Reply, opts: { verified?: boolean, scoped?: boolean, deadline?: number, workerRead?: boolean } = {}) {
  const pool = parsePool({
    strategy: 'adaptive', deadlineMs: opts.deadline ?? 60_000, parallel: 2,
    endpoints: [
      { id: 'main', name: 'Main', baseURL: 'https://lead.invalid/v1', protocol: PROTOCOL },
      { id: 'worker', name: 'Worker', baseURL: 'https://worker.invalid/v1', protocol: PROTOCOL },
    ],
    primary: { id: lead, endpoint: 'main' },
    workers: [{ id: worker, endpoint: 'worker', capabilities: opts.workerRead === false ? ['analysis'] : ['read'],
      verifiedToolHistory: opts.verified ?? true }],
  })
  const signal = new AbortController().signal
  const trace: TurnTrace = { session: 'synthetic-session', turn: 1, startedAt: Date.now(), signal,
    include: new Set(), attempts: [], readOnlyScope: opts.scoped ?? false }
  const sent: any[] = []
  let active = 0, peak = 0, actions = 0
  const gateway = new Gateway(async () => 'synthetic', async (url, init) => {
    assert.match(String(url), /^https:\/\/(lead|worker)\.invalid\/v1\/chat\/completions$/)
    assert.equal(init?.method, 'POST')
    const body = JSON.parse(String(init?.body))
    sent.push(body)
    active++; peak = Math.max(peak, active)
    try { return await reply(body) } finally { active-- }
  })
  gateway.configure(pool)
  const tasks = { dispatch() { actions++; throw new Error('Unexpected tool dispatch') } }
  const route = new LeadRoute(() => pool, gateway, tasks as any, () => trace)
  const run = (tools: any[] = [], messages: any[] = history(), chunks: any[] = []) => (async () => {
    for await (const chunk of route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session,
      signal, messages, tools, maxTokens: 128 })) chunks.push(chunk)
    return chunks
  })()
  return { pool, signal, trace, gateway, route, sent, run, peak: () => peak, actions: () => actions,
    async slowLead() {
      // Train the actual Router with a synthetic terminal sample, not a network call.
      const permit = await gateway.router.acquire(pool.endpoints[0], { model: lead, messages: [], max_tokens: 128 }, signal, 'read')
      gateway.router.dispatch(permit); permit!.started! -= 6000
      gateway.router.packet(permit, { choices: [{ delta: { content: 'synthetic sample' }, finish_reason: 'stop' }] })
      gateway.router.finish(permit)
    } }
}
type Fixture = ReturnType<typeof fixture>
const models = (f: Fixture) => f.sent.map(x => x.model)
const finishCount = (chunks: any[]) => chunks.filter(c => c.type === 'finish').length
const publications = (chunks: any[]) => chunks.filter(c => c.type === 'tool-call-delta' ||
  c.blockType === 'tool-call' || c.block?.type === 'tool-call').length
function assertRestored(f: Fixture, tools: any[]) {
  assert.deepEqual(models(f), [worker, lead])
  const [w, m] = f.sent
  assert.equal(w.messages.find((x: any) => x.role === 'assistant').reasoning_content, undefined)
  assert.equal(m.messages.find((x: any) => x.role === 'assistant').reasoning_content, 'synthetic private paired thought')
  assert.equal(w.messages.find((x: any) => x.role === 'tool').tool_call_id, 'paired-read')
  assert.equal(m.messages.find((x: any) => x.role === 'tool').tool_call_id, 'paired-read')
  assert.deepEqual(m.messages.find((x: any) => x.role === 'tool'), w.messages.find((x: any) => x.role === 'tool'))
  assert.deepEqual(m.messages.find((x: any) => x.role === 'assistant').tool_calls, w.messages.find((x: any) => x.role === 'assistant').tool_calls)
  assert.deepEqual(m.tools?.map((x: any) => x.function.name) ?? [], tools.map(x => x.name))
  assert.equal(w.chat_template_kwargs.enable_thinking, false)
  assert.equal(m.chat_template_kwargs, undefined)
  assert.deepEqual(f.trace.attempts.map(a => [a.requestedModel, a.phase, a.outcome]), [
    [worker, 'read-route', 'refused'], [lead, 'read-failover', 'terminal'],
  ])
  assert.equal(f.trace.attempts[0].failureDetail, 'unsupported_parameter')
  assert.equal(f.trace.attempts[0].httpStatus, 400)
  assert.equal(f.trace.attempts[0].error, 'BAD_REQUEST')
  assert.doesNotMatch(JSON.stringify(f.trace.attempts), /synthetic provider diagnostic|synthetic-provider-id/)
  assert.equal(f.gateway.stats().active, 0)
  assert.equal(f.gateway.stats().quarantined, 0)
  assert.equal(f.peak(), 1)
  assert.equal(f.actions(), 0)
}

for (const [label, tools] of [['pure read catalog', readTools], ['no current tools', []]] as const) {
  test(label + ': verified history with HTTP 400 restores lead history once and pins the same turn', async () => {
    const f = fixture(body => body.model === worker ? refused() : ok())
    await f.slowLead()
    const chunks = await f.run([...tools])
    assertRestored(f, [...tools])
    assert.equal(finishCount(chunks), 1)
    assert.equal(publications(chunks), 0)
    assert.equal(chunks.filter(c => c.type === 'text-delta').map(c => c.text).join(''), 'ok')
    await f.run([...tools])
    assert.deepEqual(models(f), [worker, lead, lead])
    assert.equal(f.trace.attempts.filter(a => a.phase === 'read-failover').length, 1)
  })

  test(label + ': successful worker sends only once and publishes one finish', async () => {
    const f = fixture(() => ok())
    await f.slowLead()
    const chunks = await f.run([...tools])
    assert.deepEqual(models(f), [worker])
    assert.equal(finishCount(chunks), 1)
    assert.equal(f.trace.attempts[0].outcome, 'terminal')
    assert.equal(publications(chunks), 0)
    assert.equal(f.actions(), 0)
  })

  test(label + ': worker without verifiedToolHistory cannot receive paired history', async () => {
    const f = fixture(() => ok(), { verified: false })
    await f.slowLead()
    await f.run([...tools])
    assert.deepEqual(models(f), [lead])
    assert.equal(f.sent[0].messages.find((x: any) => x.role === 'assistant').reasoning_content, 'synthetic private paired thought')
  })

  test(label + ': explicit authentication refusal is never retried', async () => {
    const f = fixture(() => refused(401))
    await f.slowLead()
    await assert.rejects(f.run([...tools]), { code: 'AUTH' })
    assert.deepEqual(models(f), [worker])
    assert.equal(f.trace.attempts[0].httpStatus, 401)
    assert.equal(f.trace.attempts[0].outcome, 'refused')
  })

  test(label + ': unknown dispatched 503 is never retried', async () => {
    const f = fixture(() => refused(503))
    await f.slowLead()
    await assert.rejects(f.run([...tools]), { code: 'LMO_UPSTREAM_UNKNOWN' })
    assert.deepEqual(models(f), [worker])
    assert.equal(f.trace.attempts[0].outcome, 'unknown')
    assert.equal(f.gateway.stats().quarantined, 1)
  })

  test(label + ': main also rejects after one serial fallback; no third send', async () => {
    const f = fixture(() => refused())
    await f.slowLead()
    await assert.rejects(f.run([...tools]), { code: 'BAD_REQUEST' })
    assert.deepEqual(models(f), [worker, lead])
    assert.equal(f.trace.attempts.filter(a => a.phase === 'read-failover').length, 1)
    assert.equal(f.peak(), 1)
  })
}

test('expired fallback reserve: worker sends 400, remaining budget <= 1000 ms so no main replay', async () => {
  const f = fixture(() => refused(), { deadline: 60_000 })
  await f.slowLead()
  f.trace.startedAt = Date.now() - 59_300
  await assert.rejects(f.run(), { code: 'BAD_REQUEST' })
  assert.deepEqual(models(f), [worker])
  assert.equal(f.trace.attempts[0].outcome, 'refused')
})

test('no current tools: partial text then embedded HTTP400 claim is unknown, not an HTTP refusal', async () => {
  const f = fixture(() => sse(packet({ content: 'partial answer' }) + 'data: {"error":{"status":400}}\n\n'))
  await f.slowLead()
  const chunks: any[] = []
  await assert.rejects(f.run([], history(), chunks), { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.deepEqual(models(f), [worker])
  assert.equal(chunks.filter(c => c.type === 'text-delta').map(c => c.text).join(''), 'partial answer')
  assert.equal(finishCount(chunks), 0)
  assert.equal(f.trace.attempts[0].outcome, 'unknown')
})

test('pure read: truncated tool arguments must not publish or cause any fallback', async () => {
  const f = fixture(() => sse(packet({ tool_calls: [{ index: 0, id: 'new-read', function: { name: 'read', arguments: '{' } }] })))
  await f.slowLead()
  const chunks: any[] = []
  await assert.rejects(f.run(readTools, history(), chunks), { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.deepEqual(models(f), [worker])
  assert.equal(publications(chunks), 0)
  assert.equal(finishCount(chunks), 0)
  assert.equal(f.actions(), 0)
  assert.equal(f.trace.attempts[0].failureDetail, 'STREAM_ENDED_WITHOUT_TERMINAL')
})

test('mixed writable or unresolved inventory remains lead; verified scoped mixed restores full catalog', async () => {
  const unscoped = fixture(() => ok())
  await unscoped.slowLead()
  await unscoped.run(mixed)
  assert.deepEqual(models(unscoped), [lead])
  assert.deepEqual(unscoped.sent[0].tools.map((x: any) => x.function.name), mixed.map(x => x.name))
  const scoped = fixture(body => body.model === worker ? refused() : ok(), { scoped: true })
  await scoped.slowLead()
  await scoped.run(mixed)
  assertRestored(scoped, mixed)
  assert.deepEqual(scoped.sent[0].tools.map((x: any) => x.function.name), ['read'])
})

test('no current tools and no paired tool history: a bare worker HTTP400 does not create history recovery', async () => {
  const f = fixture(() => refused())
  await f.slowLead()
  await assert.rejects(f.run([], [user('Reply only OK')]), { code: 'BAD_REQUEST' })
  assert.deepEqual(models(f), [worker])
})

test('two distinct same-turn calls already sent to Qwen share one refusal pin; only one restores lead', { timeout: 3000 }, async () => {
  const both = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  let workerEntered = 0
  const f = fixture(async body => {
    if (body.model !== worker) return ok()
    workerEntered++
    if (workerEntered === 2) both.resolve()
    await release.promise
    return refused()
  })
  await f.slowLead()
  const settled = Promise.allSettled([f.run([], history('status')), f.run([], history('second'))])
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    await Promise.race([both.promise, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('Both independent iterators did not reach mock POST')), 1000)
    })])
    assert.deepEqual(models(f), [worker, worker])
    assert.equal(f.peak(), 2)
  } finally {
    clearTimeout(timer)
    release.resolve()
  }
  const results = await settled
  assert.deepEqual(models(f), [worker, worker, lead])
  assert.equal(results.filter(x => x.status === 'fulfilled').length, 1)
  const rejected = results.filter(x => x.status === 'rejected') as PromiseRejectedResult[]
  assert.equal(rejected.length, 1)
  assert.equal(rejected[0].reason.code, 'BAD_REQUEST')
  assert.equal(f.trace.attempts.filter(a => a.phase === 'read-failover').length, 1)
  await f.run([], history('third'))
  assert.deepEqual(models(f), [worker, worker, lead, lead])
  assert.equal(f.actions(), 0)
})

// Complex paired read results exercise the Qwen thinking=true wire branch.
for (const [label, tools] of [['pure read catalog', readTools], ['no current tools', []]] as const) {
  test(label + ' tool-analysis: thinking=true, worker HTTP400 restores lead once', async () => {
    const f = fixture(body => body.model === worker ? refused() : ok())
    await f.slowLead()
    const messages = history()
    messages[0] = user('Analyze latency in the synthetic read result.')
    const chunks = await f.run([...tools], messages)
    assert.deepEqual(models(f), [worker, lead])
    const [w, m] = f.sent
    assert.equal(w.chat_template_kwargs.enable_thinking, true)
    assert.equal(m.chat_template_kwargs, undefined)
    assert.deepEqual(f.trace.attempts.map(a => [a.step, a.thinking, a.phase, a.outcome]), [
      ['tool-analysis', true, 'read-route', 'refused'],
      ['tool-analysis', undefined, 'read-failover', 'terminal'],
    ])
    const wa = w.messages.find((x: any) => x.role === 'assistant')
    const ma = m.messages.find((x: any) => x.role === 'assistant')
    assert.equal(wa.reasoning_content, undefined)
    assert.equal(ma.reasoning_content, 'synthetic private paired thought')
    assert.deepEqual(wa.tool_calls, ma.tool_calls)
    assert.equal(m.messages.find((x: any) => x.role === 'tool').tool_call_id, 'paired-read')
    assert.deepEqual(w.messages.find((x: any) => x.role === 'tool'), m.messages.find((x: any) => x.role === 'tool'))
    assert.deepEqual(m.tools?.map((x: any) => x.function.name) ?? [], tools.map(x => x.name))
    assert.equal(f.trace.attempts[0].httpStatus, 400)
    assert.equal(f.trace.attempts[0].failureDetail, 'unsupported_parameter')
    assert.equal(f.trace.attempts[0].error, 'BAD_REQUEST')
    assert.equal(finishCount(chunks), 1)
    assert.equal(publications(chunks), 0)
    assert.equal(f.peak(), 1)
    assert.equal(f.actions(), 0)
    assert.equal(f.gateway.stats().quarantined, 0)
  })
  test(label + ' tool-analysis: thinking=true, successful worker sends only once', async () => {
    const f = fixture(() => ok())
    await f.slowLead()
    const messages = history()
    messages[0] = user('Analyze latency in the synthetic read result.')
    const chunks = await f.run([...tools], messages)
    assert.deepEqual(models(f), [worker])
    assert.equal(f.sent[0].chat_template_kwargs.enable_thinking, true)
    assert.deepEqual(f.trace.attempts.map(a => [a.step, a.thinking, a.phase, a.outcome]),
      [['tool-analysis', true, 'read-route', 'terminal']])
    assert.equal(f.sent[0].messages.find((x: any) => x.role === 'assistant').reasoning_content, undefined)
    assert.equal(f.sent[0].messages.find((x: any) => x.role === 'tool').tool_call_id, 'paired-read')
    assert.equal(finishCount(chunks), 1)
    assert.equal(publications(chunks), 0)
    assert.equal(f.actions(), 0)
  })
}
