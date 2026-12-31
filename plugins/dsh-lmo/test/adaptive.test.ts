import assert from 'node:assert/strict'
import wireCases from './e3-wire.json' with { type: 'json' }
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
    constructor(message, code, options = {}) { super(message); this.code = code; this.failure = Object.freeze({message, code, ...options}) }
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

import { mkdtemp, readFile, realpath, rm, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { Router, prefillCost } from '../src/router.ts'
import { ExtraAttempts, guardedRead, portable } from '../src/read-safety.ts'
import { applyReviewed, rollbackLatest } from '../src/workspace.ts'

const base = {
  endpoints: [{ id: 'a', name: 'A', baseURL: 'https://shared.example/v1', protocol: PROTOCOL },
    { id: 'b', name: 'B', baseURL: 'https://local.example/v1', protocol: PROTOCOL, independent: true }],
  primary: { id: 'lead', endpoint: 'a' },
  workers: [{ id: 'local', endpoint: 'b', capabilities: ['read', 'analysis'] }],
}
const signal = new AbortController().signal
const pool = parsePool({ ...base, strategy: 'adaptive' })
const payload = { messages: [], model: 'lead', max_tokens: 100 }
async function temp(t: any) {
  // Windows runners may expose an 8.3 TEMP alias. Production workspace roots
  // are canonicalized before safePath checks existing files.
  const dir = await realpath(await mkdtemp(join(tmpdir(), 'lmo-test-')))
  t.after(() => rm(dir, { recursive: true, force: true }))
  return dir
}

test('legacy settings default to classic. Reject invalid limits and fake isolation', () => {
  assert.equal(parsePool(base).strategy, 'classic')
  assert.deepEqual(parsePool(JSON.parse(JSON.stringify(pool))), pool)
  for (const patch of [{ strategy: 'random' }, { deadlineMs: -1 }, { prefillLimit: 0 },
    { endpoints: [base.endpoints[0], { ...base.endpoints[1], baseURL: base.endpoints[0].baseURL }] },
    { workers: [{ ...base.workers[0], verifiedToolHistory: 'true' }] },
    { endpoints: [{ ...base.endpoints[0], verified429Refusal: 'yes' }, base.endpoints[1]] },
    { workers: [{ ...base.workers[0], capabilities: ['write'] }] }]) {
    assert.throws(() => parsePool({ ...base, ...patch }))
  }
})

test('admission limits by shared GPU even across gateways and releases aborted waiters', async () => {
  const router = new Router()
  const shared = parsePool({ ...base, strategy: 'adaptive', endpoints: base.endpoints.map(e => ({ ...e, independent: false })) })
  router.configure(shared)
  const a = await router.acquire(shared.endpoints[0], payload, signal)
  const b = await router.acquire(shared.endpoints[1], payload, signal)
  const ac = new AbortController()
  const pending = router.acquire(shared.endpoints[1], payload, ac.signal)
  assert.equal(router.stats().queued, 1)
  ac.abort()
  await assert.rejects(pending)
  router.finish(a)
  router.finish(b)
  assert.equal(router.stats().active, 0)
  router.configure({ ...pool, prefillLimit: prefillCost(payload) - 1 })
  await assert.rejects(router.acquire(pool.endpoints[0], payload, signal), /PREFILL_LIMIT/)
})

test('read step moves to a qualified independent node. Writes and private reasoning stay pinned', async () => {
  const models: string[] = []
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    const model = JSON.parse(String(init?.body)).model
    models.push(model)
    return new Response('data: ' + JSON.stringify({ model, choices: [{ delta: { content: 'OK' }, finish_reason: 'stop' }] }) + '\n\n')
  })
  gateway.configure(pool)
  const a = await gateway.router.acquire(pool.endpoints[0], payload, signal)
  const b = await gateway.router.acquire(pool.endpoints[0], payload, signal)
  const trace: TurnTrace = { session: 's', turn: 1, startedAt: Date.now(), attempts: [], include: new Set(), signal }
  const route = new LeadRoute(() => pool, gateway, {} as any, () => trace)
  const run = (tools: any[]) => Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: 's',
    messages: [{ role: 'user', content: [{ type: 'text', text: 'read' }] }], tools, signal }))
  await run([])
  gateway.router.finish(a)
  gateway.router.finish(b)
  await run([{ name: 'shell' }])
  assert.deepEqual(models, ['local', 'lead'])
  assert.deepEqual(trace.attempts.map(a => a.phase), ['read-route', 'primary'])
  assert.equal(portable([{ role: 'assistant', content: null, reasoning_content: 'hidden' }]), false)
  assert.equal(portable([{ role: 'tool', content: 'unpaired' }]), false)
})

test('verified 429 before commitment can fail over once to independent read worker. Credits persist', async t => {
  const dir = await temp(t)
  const policy = parsePool({ ...base, strategy: 'resilient', baselineTokens: 500000, baselineRequests: 50,
    endpoints: [{ ...base.endpoints[0], verified429Refusal: true }, base.endpoints[1]] })
  const calls: string[] = []
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    const model = JSON.parse(String(init?.body)).model
    calls.push(model)
    if (model === 'lead') return new Response('', { status: 429, headers: { 'retry-after': '6' } })
    return new Response('data: ' + JSON.stringify({ choices: [{ delta: { content: 'ok' }, finish_reason: 'stop' }] }) + '\n\n')
  }, undefined, dir)
  gateway.configure(policy)
  gateway.beginTurn(policy, 'turn')
  const trace: TurnTrace = { session: 's', turn: 1, startedAt: Date.now(), attempts: [], include: new Set(), signal }
  const route = new LeadRoute(() => policy, gateway, { primaryRateLimit() {} } as any, () => trace, undefined, undefined, dir)
  const chunks = await Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: 's', messages: [], signal }))
  assert.equal(chunks.filter(c => c.type === 'finish').length, 1)
  assert.deepEqual(calls, ['lead', 'local'])
  assert.equal(trace.attempts[1].phase, 'read-failover')
  const next = new ExtraAttempts(dir)
  next.begin(policy, trace)
  assert.equal(next.reserve(trace, 1), false)
  assert.ok(gateway.stats().groups.some(g => g.cap === 1 && g.cooldownMs > 0))
})

test('quarantine unknown transport outcomes and refuse overspending after restart', async t => {
  const dir = await temp(t)
  const budget = { ...pool, parallel: 1, baselineTokens: 500 }
  const r = new Router(dir)
  r.configure(budget)
  r.beginTurn(budget, 'turn')
  const permit = await r.acquire(pool.endpoints[0], payload, signal)
  r.dispatch(permit)
  r.finish(permit, new Error('disconnected'))
  assert.equal(r.stats().quarantined, 1)
  await assert.rejects(r.acquire(pool.endpoints[0], payload, signal), /QUARANTINED/)
  const restarted = new Router(dir)
  restarted.configure(budget)
  restarted.beginTurn(budget, 'turn')
  await assert.rejects(restarted.acquire(pool.endpoints[0], payload, signal), /QUARANTINED/)
  assert.equal(JSON.parse(await (await import('node:fs/promises')).readFile(join(dir, 'routing-tokens.json'), 'utf8')).balance,
    525 - prefillCost(payload) - payload.max_tokens)
})

test('hedge cannot leak partial invalid output, and a committed stream cannot replay', async () => {
  async function* slow() { await new Promise(resolve => setTimeout(resolve, 15)); yield 'winner' }
  async function* broken() { yield 'partial'; throw new Error('invalid') }
  const fail = () => { throw new Error('unexpected fallback') }
  assert.deepEqual(await Array.fromAsync(guardedRead(signal, slow, fail, { delay: 1, open: () => broken })), ['winner'])
  await assert.rejects(Array.fromAsync(guardedRead(signal, broken, fail)), /invalid/)
})

test('implicit rollback cannot replay against an older patch', async t => {
  const root = await temp(t), recovery = await temp(t)
  const file = join(root, 'a.txt')
  await writeFile(file, '0')
  for (const i of [1, 2]) {
    const preimage = Buffer.from(String(i - 1))
    await applyReviewed({ root, id: String(i), diff: '', head: null, files: [
      { path: 'a.txt', baseline: preimage, preimage, edit: Buffer.from(String(i)) },
    ] }, signal, () => {}, recovery, 'apply-' + i)
  }
  await rollbackLatest(root, recovery, signal, () => {}, undefined, 'same-intent')
  await assert.rejects(rollbackLatest(root, recovery, signal, () => {}, undefined, 'same-intent'), /ALREADY_COMMITTED/)
  assert.equal(await readFile(file, 'utf8'), '1')
})

test('repeated latency samples change the read model. No hedge across shared domains', async () => {
  let clock = 0
  const router = new Router(undefined, () => clock)
  const policy = parsePool({ ...base, strategy: 'advanced', endpoints: base.endpoints.map(e => ({ ...e, cancelSafe: true })) })
  router.configure(policy)
  for (const model of [policy.primary, ...policy.workers]) {
    const e = policy.endpoints.find(e => e.id === model.endpoint)!
    for (let i = 0; i < 100; i++) {
      const permit = await router.acquire(e, { ...payload, model: model.id }, signal, 'read')
      router.dispatch(permit)
      clock += e.independent ? 50 : i % 20 === 0 ? 15000 : 3000
      router.packet(permit, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] })
      router.finish(permit)
    }
  }
  const [alt] = policy.workers
  assert.equal(router.select(policy, payload, 'read'), alt)
  assert.equal(router.hedgeDelay(policy, policy.primary, alt, payload, 10000), 4000)
  assert.equal(router.hedgeDelay({ ...policy, endpoints: policy.endpoints.map(e => ({ ...e, gatewayGroup: 'same' })) },
    policy.primary, alt, payload, 10000), undefined)
  assert.equal(router.canHedge(policy, policy.primary, alt, payload, 10000), true)
  assert.equal(router.canHedge(policy, policy.primary, alt, payload, 10000), false)
})

test('one non-borrowable extra attempt per 50 frozen requests', async t => {
  const credits = new ExtraAttempts(await temp(t))
  const policy = { ...pool, strategy: 'advanced' as const, baselineRequests: 1, baselineTokens: 1000 }
  for (let i = 1; i <= 50; i++) {
    const turn = { session: 'test', turn: i } as TurnTrace
    credits.begin(policy, turn)
    credits.begin(policy, turn)
    assert.equal(credits.reserve(turn, 2500), i === 50)
    assert.equal(credits.reserve(turn, 1), false)
  }
})

test('latency benchmark retains failures and runs paired isolated profiles', async t => {
  const { summary, observation, compare } = await import('../bench/latency.mjs')
  const bad = observation({ accepted: false, elapsedMs: 2, trace: {} }, 100)
  const good = observation({ accepted: true, elapsedMs: 10, trace: {} }, 100)
  assert.equal(summary([...Array(19).fill(good), bad], 100).p95Ms, 10)
  assert.equal(summary([...Array(18).fill(good), bad, bad], 100).p95Ms, null)
  const { createHash } = await import('node:crypto')
  const { mkdir } = await import('node:fs/promises')
  const a = await temp(t), b = await temp(t)
  class Harness {
    constructor(private options: any) {}
    async start() {}
    async close() {}
    async run(prompt: string, { sessionId }: any) {
      const dir = join(this.options.root, 'turns', createHash('sha256').update(sessionId).digest('hex'))
      await mkdir(dir, { recursive: true })
      await writeFile(join(dir, '1.json'), JSON.stringify({ strategy: this.options.root === a ? 'classic' : 'adaptive',
        attempts: [{ phase: 'primary', usage: { totalTokens: 42 } }], workers: [], batches: [] }))
      return { sessionId, finishReason: 'completed', events: [], finalResponse: prompt }
    }
  }
  const report = await compare(Harness, { blocks: 2, intervalMs: 1, modes: {
    classic: { stateDirectory: a, root: a }, adaptive: { stateDirectory: b, root: b },
  } }, [{ id: '1', prompt: 'OK', expected: 'OK', category: 'routine' }])
  assert.equal(report.tokenRatio, 1)
  assert.equal(report.experiment.accepted, 2)
})

test('untrusted tool call never escapes a read-only step, even as a delta', async () => {
  const gateway = new Gateway(async () => 'test', async () => {
    const delta = { tool_calls: [{ id: 'call', index: 0, function: { name: 'shell', arguments: '{}' } }] }
    return new Response('data: ' + JSON.stringify({ choices: [{ delta, finish_reason: 'tool_calls' }] }) + '\n\n')
  })
  gateway.configure(pool)
  const trace: TurnTrace = { session: 'r', turn: 1, startedAt: Date.now(), attempts: [], signal, include: new Set() }
  const route = new LeadRoute(() => pool, gateway, {} as any, () => trace)
  const stream = route.stream({ provider: 'lmo', model: 'lmo', sessionId: 'r', messages: [],
    tools: [{ name: 'read', parameters: {} }], signal })
  await assert.rejects(stream.next(), /UNEXPECTED_TOOL/)
  assert.equal(trace.attempts.length, 1)
})

test('unknown write outcome freezes further changes in that workspace', async t => {
  const root = await temp(t), recovery = await temp(t)
  const { mkdir } = await import('node:fs/promises')
  const { createHash } = await import('node:crypto')
  const dir = join(recovery, createHash('sha256').update(process.platform === 'win32' ? root.toLowerCase() : root).digest('hex'))
  await mkdir(dir)
  await writeFile(join(dir, 'pending-write'), 'unresolved')
  await assert.rejects(applyReviewed({ root, id: 'p', diff: '', head: null, files: [
    { path: 'new.txt', preimage: null, baseline: null, edit: Buffer.from('test') },
  ] }, signal, () => {}, recovery, 'next-intent'), /RECONCILIATION_REQUIRED/)
  await assert.rejects(readFile(join(root, 'new.txt')), { code: 'ENOENT' })
})

test('server deadline alone never authorizes a retry on another endpoint', async t => {
  const dir = await temp(t)
  const policy = parsePool({ ...base, strategy: 'resilient', baselineTokens: 500000, baselineRequests: 50,
    endpoints: [{ ...base.endpoints[0], serverLimitMs: 1000 }, base.endpoints[1]] })
  const sent: string[] = []
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    const model = JSON.parse(String(init?.body)).model
    sent.push(model)
    if (model === 'lead') return new Promise<Response>((_, reject) => {
      init!.signal!.addEventListener('abort', () => reject(init!.signal!.reason), { once: true })
    })
    return new Response('data: ' + JSON.stringify({ choices: [{ delta: { content: 'accepted' }, finish_reason: 'stop' }] }) + '\n\n')
  }, undefined, dir)
  gateway.configure(policy)
  gateway.beginTurn(policy, 'turn')
  const trace: TurnTrace = { session: 's', turn: 1, startedAt: Date.now(), attempts: [], signal, include: new Set() }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace, undefined, undefined, dir)
  await assert.rejects(Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: 's', messages: [], signal })), { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.deepEqual(trace.attempts.map(a => [a.error, a.outcome]), [['LMO_UPSTREAM_UNKNOWN', 'unknown']])
  assert.deepEqual(sent, ['lead'])
  assert.equal(gateway.stats().quarantined, 1)
})

test('healthy primary stays preferred and worker reasoning remains task-specific', async () => {
  const { classifyRead, thinkingFor } = await import('../src/step-policy.ts')
  const classify = (content: string) => classifyRead([{ role: 'user', content }])
  assert.equal(classify('提取编号仅输出编号：工单编号 T01'), 'extract')
  assert.equal(classify('提取日志中等待最长的请求ID，计算耗时'), 'analysis')
  assert.equal(thinkingFor('qwen38-fp8', 'extract'), false)
  assert.equal(thinkingFor('Qwen38', 'analysis'), true)
  assert.equal(thinkingFor('another-provider', 'analysis'), undefined)
  const r = new Router()
  r.configure(pool)
  for (let i = 0; i < 60; i++) assert.equal(r.select(pool, payload, 'read').id, 'lead')
  assert.equal(r.select({ ...pool, workers: [{ ...pool.workers[0], capabilities: ['analysis'] }] },
    payload, 'read').id, 'lead')
  assert.equal(r.select({ ...pool, mode: 'primary' }, payload, 'read').id, 'lead')
})

test('post-read handoff preserves tool IDs, removes private reasoning and refuses write tools', async () => {
  const bodies: any[] = []
  const policy = parsePool({ ...base, strategy: 'adaptive', workers: [{ ...base.workers[0], verifiedToolHistory: true, id: 'qwen38-fp8' }] })
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    bodies.push(JSON.parse(String(init?.body)))
    return new Response('data: ' + JSON.stringify({ choices: [{ delta: { content: 'OK' }, finish_reason: 'stop' }] }) + '\n\n')
  })
  gateway.configure(policy)
  const trace: TurnTrace = { session: 's', turn: 2, startedAt: Date.now(), signal, attempts: [], include: new Set() }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
  const messages = [
    { role: 'user', content: [{ type: 'text', text: '读文件后只返回status值' }] },
    { role: 'assistant', content: [{ type: 'reasoning', text: 'private' },
      { type: 'tool-call', name: 'read', id: 'one', arguments: '{}' }] },
    { role: 'tool', toolCallId: 'one', content: [{ type: 'text', text: '{"status":"OK"}' }] },
  ]
  const run = (tool: string) => Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: 's',
    signal, messages, tools: [{ name: tool, parameters: {} }] }))
  await run('read')
  assert.equal(bodies.pop().model, 'lead')
  // Only a degraded lead or measured advantage should move a continuation.
  const held = await Promise.all([1, 2].map(() => gateway.router.acquire(policy.endpoints[0], payload, signal)))
  await run('read')
  assert.equal(bodies[0].model, 'qwen38-fp8')
  assert.equal(bodies[0].chat_template_kwargs.enable_thinking, false)
  assert.equal(bodies[0].messages[1].reasoning_content, undefined)
  assert.equal(bodies[0].messages[2].tool_call_id, 'one')
  messages[0].content[0].text = '分析请求等待时序'
  await run('read')
  assert.equal(bodies[1].chat_template_kwargs.enable_thinking, true)
  held.forEach(p => gateway.router.finish(p))
  await run('shell')
  assert.equal(bodies[2].model, 'lead')
  assert.equal(bodies[2].messages[1].reasoning_content, 'private')
  messages[2].toolCallId = 'bad'
  await assert.rejects(run('read'), /Unpaired tool history/)
  assert.equal(bodies.length, 3)
})

test('one severe first-generation delay steers the next eligible call without parallel retries', async () => {
  let now = 0
  const r = new Router(undefined, () => now)
  r.configure(pool)
  const a = await r.acquire(pool.endpoints[0], payload, signal, 'read')
  r.dispatch(a)
  now += 8000
  r.packet(a, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] })
  r.finish(a)
  assert.equal(r.select(pool, payload, 'read').id, 'local')
  assert.equal(r.stats().dispatched, 1)
  now += 31000
  assert.equal(r.select(pool, payload, 'read').id, 'lead')
})

test('early first packet does not conceal a long generation', () => {
  let now = 0
  const r = new Router(undefined, () => now)
  r.configure(pool)
  return r.acquire(pool.endpoints[0], payload, signal, 'read').then(permit => {
    r.dispatch(permit)
    now = 210
    r.packet(permit, { choices: [{ delta: { reasoning: 'thinking' } }] })
    now = 22537
    r.packet(permit, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] })
    r.finish(permit)
    assert.equal(r.select(pool, payload, 'read').id, 'local')
  })
})

test('paired trial requires complete matching blocks and retains every failed arrival', async () => {
  const { summarizeTrial } = await import('../bench/paired-summary.mjs')
  const rows = ['classic', 'adaptive'].flatMap(strategy =>
    ['extract', 'code', 'log', 'tool', 'trace'].map(task => ({ pair: 0, task, strategy,
      ok: strategy === 'classic' || task !== 'log', ms: 1000, queue: 1,
      attempts: [{ requestedModel: 'test', elapsedMs: 999, usage: { totalTokens: 5 } }] })))
  assert.throws(() => summarizeTrial(rows.slice(1)), /Incomplete/)
  const result = summarizeTrial(rows)
  assert.equal(result.adaptive.p95, Infinity)
  assert.equal(result.adaptive.accepted, 4)
  assert.equal(result.adaptive.tokens, 25)
  assert.equal(result.classic.p95, 1000)
  assert.equal(result.ratioUpper95, Infinity)
})

test('the metered worker path preserves Qwen thinking for analysis and Classic keeps the old setting', async () => {
  const { Tasks } = await import('../src/tasks.ts')
  const { meterWorkerCalls } = await import('../src/metering.ts')
  const seen: boolean[] = []
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    seen.push(JSON.parse(String(init?.body)).chat_template_kwargs.enable_thinking)
    return Response.json({ choices: [{ message: { role: 'assistant', content: 'ok' }, finish_reason: 'stop' }] })
  })
  const ctx = { llm: {}, waterfall: (_: unknown, _event: string, _opts: unknown, next: () => unknown) => next() }
  const tasks = new Tasks(gateway, undefined, meterWorkerCalls(ctx, gateway))
  const owner = { session: 'worker-test', turn: 1, signal, include: new Set<string>() }
  try {
    for (const [strategy, objective] of [['adaptive', '计算时序差异'], ['adaptive', '提取编号：A1'], ['classic', '分析原因']]) {
      const policy = parsePool({ ...base, strategy, workers: [{ ...base.workers[0], verifiedToolHistory: true, id: 'qwen38-fp8' }] })
      gateway.configure(policy)
      const [task] = tasks.dispatch(owner, strategy + objective, [{ kind: 'analysis', objective, input: 'sample' }], policy)
      await tasks.collect(owner, [task!.id], signal, true, false)
    }
    assert.deepEqual(seen, [true, false, false])
  } finally { tasks.dispose() }
})

test('code review stays on the lead when read is the only substitute qualification', async () => {
  const policy = parsePool({ ...base, strategy: 'adaptive', workers: [{ ...base.workers[0], capabilities: ['read'] }] })
  const gateway = new Gateway(async () => 'test', async () =>
    new Response('data: ' + JSON.stringify({ choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] }) + '\n\n'))
  gateway.configure(policy)
  const trace: TurnTrace = { session: 'review', turn: 1, startedAt: Date.now(), signal, attempts: [], include: new Set() }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
  await Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal,
    messages: [{ role: 'user', content: [{ type: 'text', text: '代码审查并分析边界条件' }] }], tools: [] }))
  assert.equal(trace.attempts[0].step, 'review')
  assert.equal(trace.attempts[0].requestedModel, 'lead')
})

test('healthy primary handles small extraction; slow read calls move follow-up without replay', async () => {
  const policy = parsePool({ ...base, strategy: 'adaptive', workers: [{ ...base.workers[0], verifiedToolHistory: true, id: 'qwen38-fp8' }] })
  const sent: any[] = []
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    sent.push(JSON.parse(String(init?.body)))
    return new Response('data: ' + JSON.stringify({ choices: [{ delta: { content: 'ok' }, finish_reason: 'stop' }] }) + '\n\n')
  })
  gateway.configure(policy)
  const trace: TurnTrace = { session: 'step', turn: 1, startedAt: Date.now(), signal, attempts: [], include: new Set() }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
  const user = (text: string) => ({ role: 'user', content: [{ type: 'text', text }] })
  const run = (messages: any[], tools: any[] = []) => Array.fromAsync(route.stream({
    provider: 'lmo', model: 'lmo', sessionId: trace.session, signal, messages, tools }))
  await run([user('提取编号：T91')])
  await run([user('提取编号：' + 'x'.repeat(5000))])
  await run([user('分析请求耗时')])
  const permit = await gateway.router.acquire(policy.endpoints[0], payload, signal, 'read')
  gateway.router.dispatch(permit)
  permit!.started! -= 6000
  gateway.router.packet(permit, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] })
  gateway.router.finish(permit)
  await run([user('读取后只返回status值'),
    { role: 'assistant', content: [{ type: 'tool-call', name: 'read', id: 'x', arguments: '{}' }] },
    { role: 'tool', toolCallId: 'x', content: [{ type: 'text', text: '{"status":"ok"}' }] }], [{ name: 'read' }])
  assert.deepEqual(sent.map(b => b.model), ['lead', 'lead', 'lead', 'qwen38-fp8'])
  assert.equal(sent[3].chat_template_kwargs.enable_thinking, false)
  assert.equal(sent[3].messages.at(-1).tool_call_id, 'x')
})


test('host permission must be positively resolved and cannot be inferred from text', async () => {
  const { hostReadOnly } = await import('../src/turn-guard.ts')
  const session = { id: 's' }
  let mode = 'read-only'
  const ctx = { get: (_: string) => ({ resolve: (input: any) => {
    assert.equal(input.session, session); return { mode }
  } }) }
  assert.equal(hostReadOnly(ctx, session), true)
  mode = 'workspace-write'
  assert.equal(hostReadOnly(ctx, session), false)
  assert.equal(hostReadOnly({ get: () => undefined }, session), false)
  assert.equal(hostReadOnly({ get: () => { throw Error('unavailable') } }, session), false)
  assert.equal(hostReadOnly(ctx, undefined), false)
})

test('verified read-only host: healthy primary keeps full tools; slow primary moves only the allowed read continuation', async () => {
  const policy = parsePool({ ...base, strategy: 'adaptive', workers: [{ ...base.workers[0], verifiedToolHistory: true, id: 'qwen38-fp8' }] })
  const sent: any[] = []
  let unexpected = false
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    const body = JSON.parse(String(init?.body)); sent.push(body)
    const delta = unexpected ? { tool_calls: [{ id: 'bad', index: 0, function: { name: 'lmo_apply_patch', arguments: '{}' } }] } : { content: 'ok' }
    return new Response('data: ' + JSON.stringify({ choices: [{ delta, finish_reason: unexpected ? 'tool_calls' : 'stop' }] }) + '\n\n')
  })
  gateway.configure(policy)
  const trace: TurnTrace = { session: 'scoped', turn: 1, startedAt: Date.now(), signal, include: new Set(), attempts: [], readOnlyScope: true }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
  const tools = ['read', 'grep', 'lmo_apply_patch', 'lmo_dispatch', 'lmo_collect', 'lmo_rollback_patch'].map(name => ({ name, parameters: {} }))
  const user = (text: string) => ({ role: 'user', content: [{ type: 'text', text }] })
  const runtime = { ...user('Runtime policy: read-only'), source: { kind: 'runtime-context' } }
  const messages = [user('读取后只返回status值'),
    { role: 'assistant', content: [{ type: 'reasoning', text: 'private paired thought' }, { type: 'tool-call', name: 'read', id: 'x', arguments: '{}' }] },
    { role: 'tool', toolCallId: 'x', content: [{ type: 'text', text: '{"status":"ok"}' }] }, runtime,
    { role: 'system', content: [{ type: 'text', text: 'Host refreshes the system context.' }] }]
  const run = (history: any[]) => Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal, messages: history, tools }))
  await run([user('提取编号：T91'), runtime])
  assert.equal(sent[0].model, 'lead')
  assert.deepEqual(sent[0].tools.map((t: any) => t.function.name), tools.map(t => t.name))
  assert.equal(trace.attempts[0].phase, 'read-route')
  const permit = await gateway.router.acquire(policy.endpoints[0], sent[0], signal, 'read')
  gateway.router.dispatch(permit); permit!.started! -= 6000
  gateway.router.packet(permit, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] }); gateway.router.finish(permit)
  await run(messages)
  assert.equal(sent[1].model, 'qwen38-fp8')
  assert.deepEqual(sent[1].tools.map((t: any) => t.function.name), ['read', 'grep'])
  assert.equal(sent[1].messages.find((m: any) => m.role === 'assistant').reasoning_content, undefined)
  assert.equal(sent[1].messages.find((m: any) => m.role === 'tool').tool_call_id, 'x')
  assert.equal(sent[1].messages.at(-2).content, 'Runtime policy: read-only')
  assert.match(sent[1].messages.at(-1).content, /Read-only routing/)
  assert.equal(trace.attempts[1].step, 'tool-field')
  assert.equal(sent[1].chat_template_kwargs.enable_thinking, false)
  // Unexpected mutation from a substitute never produces even a partial call.
  unexpected = true
  const count = sent.length
  const stream = route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal, messages, tools })
  await assert.rejects(stream.next(), /UNEXPECTED_TOOL/)
  assert.equal(sent.length, count + 1)
  unexpected = false
  // Writable/unknown host policy cannot narrow and switch the mixed catalog.
  trace.readOnlyScope = false
  await run(messages)
  assert.equal(sent.at(-1).model, 'lead')
  assert.equal(sent.at(-1).messages.find((m: any) => m.role === 'assistant').reasoning_content, 'private paired thought')
  // A prior unknown or write call cannot migrate even in a verified read-only host.
  trace.readOnlyScope = true
  const unsafe = [...messages]; unsafe[1] = { role: 'assistant', content: [{ type: 'tool-call', name: 'lmo_apply_patch', id: 'x', arguments: '{}' }] }
  await run(unsafe)
  assert.equal(sent.at(-1).model, 'lead')
  assert.equal(trace.attempts.at(-1)?.phase, 'primary')
})


test('recent small-input stall affects larger read continuation but a large-input stall is not applied to a smaller request', async () => {
  let now = 0
  const r = new Router(undefined, () => now)
  r.configure(pool)
  const big = { ...payload, messages: [{ role: 'user', content: 'x'.repeat(18000) }] }
  async function sample(input: object, ms: number) {
    const permit = await r.acquire(pool.endpoints[0], input, signal, 'read')
    r.dispatch(permit); now += ms
    r.packet(permit, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] }); r.finish(permit)
  }
  await sample(big, 6000)
  assert.equal(r.select(pool, payload, 'read').id, 'lead')
  await sample(payload, 6000)
  assert.equal(r.select(pool, big, 'read').id, 'local')
  await sample(payload, 100)
  assert.equal(r.select(pool, payload, 'read').id, 'lead')
  now += 31000
  assert.equal(r.select(pool, big, 'read').id, 'lead')
})

test('code review remains primary qualified even after a read result', async () => {
  const { classifyRead } = await import('../src/step-policy.ts')
  assert.equal(classifyRead([{ role: 'user', content: '代码审查并定位越界问题' },
    { role: 'assistant', content: null, tool_calls: [{ id: 's', type: 'function', function: { name: 'read', arguments: '{}' } }] },
    { role: 'tool', tool_call_id: 's', content: 'code' }, { role: 'system', content: 'runtime' }]), 'review')
})

test('adapter-rejected terminal is not a healthy read sample; next safe request chooses another model', async () => {
  const policy = parsePool({ ...base, strategy: 'adaptive' })
  const sent: string[] = []
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    const { model } = JSON.parse(String(init?.body))
    sent.push(model)
    return new Response('data: ' + JSON.stringify({ model, choices: [{
      delta: { content: model === 'lead' ? 'partial' : 'OK' },
      finish_reason: model === 'lead' ? 'length' : 'stop',
    }] }) + '\n\n')
  })
  gateway.configure(policy)
  const trace: TurnTrace = { session: 'terminal-health', turn: 1, startedAt: Date.now(), signal, attempts: [], include: new Set() }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
  const run = () => Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal,
    messages: [{ role: 'user', content: [{ type: 'text', text: 'Extract ID: T91' }] }], tools: [] }))
  await assert.rejects(run())
  assert.equal(trace.attempts[0].phase, 'read-route')
  assert.equal(trace.attempts[0].error, 'BAD_OUTPUT')
  assert.equal(gateway.router.stats().routes.find(row => row.model === 'lead')?.samples, 0)
  assert.equal(gateway.stats().active, 0)
  assert.equal(gateway.stats().quarantined, 0)
  const chunks = await run()
  assert.deepEqual(sent, ['lead', 'local'])
  assert.equal(chunks.filter(chunk => chunk.type === 'finish').length, 1)
})

test('invalid routed terminal tool output cannot pollute healthy profile or publish tool calls', async () => {
  for (const call of [
    { index: 0, id: ' ', function: { name: 'read', arguments: '{}' } },
    { index: -1, id: 'bad', function: { name: 'read', arguments: '{}' } },
    { index: 0, id: 'bad', function: { name: 'write', arguments: '{}' } },
    { index: 0, id: 'bad', function: { name: 'read', arguments: '{' } },
    { index: 0, id: 'bad', function: { arguments: '{}' } },
  ]) {
    const policy = parsePool({ ...base, strategy: 'adaptive' })
    const sent: string[] = []
    const gateway = new Gateway(async () => 'test', async (_, init) => {
      const { model } = JSON.parse(String(init?.body))
      sent.push(model)
      return new Response('data: ' + JSON.stringify({ model, choices: [{
        delta: model === 'lead' ? { tool_calls: [call] } : { content: 'OK' },
        finish_reason: model === 'lead' ? 'tool_calls' : 'stop',
      }] }) + '\n\n')
    })
    gateway.configure(policy)
    const trace: TurnTrace = { session: 'bad-tool', turn: 1, startedAt: Date.now(), signal, attempts: [], include: new Set() }
    const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
    const run = () => route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal,
      messages: [{ role: 'user', content: [{ type: 'text', text: 'Extract ID: T91' }] }], tools: [{ name: 'read', description: 'read', parameters: {} }] })
    await assert.rejects(run().next())
    assert.equal(gateway.router.stats().routes.find(row => row.model === 'lead')?.samples, 0)
    assert.equal(gateway.stats().active, 0)
    assert.equal(gateway.stats().quarantined, 0)
    const chunks = await Array.fromAsync(run())
    assert.deepEqual(sent, ['lead', 'local'])
    assert.equal(chunks.filter(chunk => chunk.type === 'finish').length, 1)
  }
})

test('explicit worker HTTP 400 falls back serially and pins the turn to primary', async () => {
  const policy = parsePool({ ...base, strategy: 'adaptive', workers: [{ ...base.workers[0], verifiedToolHistory: true, id: 'qwen38-fp8' }] })
  const sent: any[] = []
  let rejectWorker = true
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    const body = JSON.parse(String(init?.body)); sent.push(body)
    if (rejectWorker && body.model === 'qwen38-fp8') return new Response(JSON.stringify({
      error: { code: 'unsupported_parameter', message: 'secret-error-body' },
    }), { status: 400, headers: { 'x-request-id': 'private-provider-id' } })
    const delta = { content: 'ok' }
    return new Response('data: ' + JSON.stringify({ choices: [{ delta, finish_reason: 'stop' }] }) + '\n\n')
  })
  gateway.configure(policy)
  const trace: TurnTrace = { session: 'scoped', turn: 1, startedAt: Date.now(), signal, include: new Set(), attempts: [], readOnlyScope: true }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
  const tools = ['read', 'grep', 'lmo_apply_patch', 'lmo_dispatch', 'lmo_collect', 'lmo_rollback_patch'].map(name => ({ name, parameters: {} }))
  const user = (text: string) => ({ role: 'user', content: [{ type: 'text', text }] })
  const runtime = { ...user('Runtime policy: read-only'), source: { kind: 'runtime-context' } }
  const messages = [user('读取后只返回status值'),
    { role: 'assistant', content: [{ type: 'reasoning', text: 'private paired thought' }, { type: 'tool-call', name: 'read', id: 'x', arguments: '{}' }] },
    { role: 'tool', toolCallId: 'x', content: [{ type: 'text', text: '{"status":"ok"}' }] }, runtime,
    { role: 'system', content: [{ type: 'text', text: 'Host refreshes the system context.' }] }]
  const run = (history: any[]) => Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal, messages: history, tools }))
  await run([user('提取编号：T91'), runtime])
  assert.equal(sent[0].model, 'lead')
  assert.deepEqual(sent[0].tools.map((t: any) => t.function.name), tools.map(t => t.name))
  assert.equal(trace.attempts[0].phase, 'read-route')
  const permit = await gateway.router.acquire(policy.endpoints[0], sent[0], signal, 'read')
  gateway.router.dispatch(permit); permit!.started! -= 6000
  gateway.router.packet(permit, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] }); gateway.router.finish(permit)
  const chunks = await run(messages)
  assert.deepEqual(sent.map(x => x.model), ['lead', 'qwen38-fp8', 'lead'])
  assert.equal(trace.attempts[1].failureDetail, 'unsupported_parameter')
  assert.equal(trace.attempts[1].httpStatus, 400)
  assert.equal(trace.attempts[1].outcome, 'refused')
  assert.match(trace.attempts[1].upstreamHash!, /^[a-f0-9]{64}$/)
  assert.doesNotMatch(JSON.stringify(trace.attempts), /secret-error-body|private-provider-id/)
  assert.equal(trace.attempts[1].error, 'BAD_REQUEST')
  assert.equal(trace.attempts[2].phase, 'read-failover')
  assert.equal(sent[2].messages.find((m: any) => m.role === 'tool').tool_call_id, 'x')
  assert.equal(sent[2].messages.find((m: any) => m.role === 'assistant').reasoning_content, 'private paired thought')
  assert.ok(chunks.some((c: any) => c.type === 'finish'))
  await run(messages)
  assert.deepEqual(sent.map(x => x.model), ['lead', 'qwen38-fp8', 'lead', 'lead'])
  assert.equal(gateway.stats().active, 0)
  assert.equal(gateway.stats().quarantined, 0)
})

test('worker authentication refusal does not cause a serial retry', async () => {
  const policy = parsePool({ ...base, strategy: 'adaptive', workers: [{ ...base.workers[0], verifiedToolHistory: true, id: 'qwen38-fp8' }] })
  const sent: any[] = []
  let rejectWorker = true
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    const body = JSON.parse(String(init?.body)); sent.push(body)
    if (rejectWorker && body.model === 'qwen38-fp8') return new Response('synthetic incompatible request', { status: 401 })
    const delta = { content: 'ok' }
    return new Response('data: ' + JSON.stringify({ choices: [{ delta, finish_reason: 'stop' }] }) + '\n\n')
  })
  gateway.configure(policy)
  const trace: TurnTrace = { session: 'scoped', turn: 1, startedAt: Date.now(), signal, include: new Set(), attempts: [], readOnlyScope: true }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
  const tools = ['read', 'grep', 'lmo_apply_patch', 'lmo_dispatch', 'lmo_collect', 'lmo_rollback_patch'].map(name => ({ name, parameters: {} }))
  const user = (text: string) => ({ role: 'user', content: [{ type: 'text', text }] })
  const runtime = { ...user('Runtime policy: read-only'), source: { kind: 'runtime-context' } }
  const messages = [user('读取后只返回status值'),
    { role: 'assistant', content: [{ type: 'reasoning', text: 'private paired thought' }, { type: 'tool-call', name: 'read', id: 'x', arguments: '{}' }] },
    { role: 'tool', toolCallId: 'x', content: [{ type: 'text', text: '{"status":"ok"}' }] }, runtime,
    { role: 'system', content: [{ type: 'text', text: 'Host refreshes the system context.' }] }]
  const run = (history: any[]) => Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal, messages: history, tools }))
  await run([user('提取编号：T91'), runtime])
  assert.equal(sent[0].model, 'lead')
  assert.deepEqual(sent[0].tools.map((t: any) => t.function.name), tools.map(t => t.name))
  assert.equal(trace.attempts[0].phase, 'read-route')
  const permit = await gateway.router.acquire(policy.endpoints[0], sent[0], signal, 'read')
  gateway.router.dispatch(permit); permit!.started! -= 6000
  gateway.router.packet(permit, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] }); gateway.router.finish(permit)
  await assert.rejects(run(messages), /AUTH/)
  assert.deepEqual(sent.map(x => x.model), ['lead', 'qwen38-fp8'])
})

test('worker upstream failure does not cause a serial retry', async () => {
  const policy = parsePool({ ...base, strategy: 'adaptive', workers: [{ ...base.workers[0], verifiedToolHistory: true, id: 'qwen38-fp8' }] })
  const sent: any[] = []
  let rejectWorker = true
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    const body = JSON.parse(String(init?.body)); sent.push(body)
    if (rejectWorker && body.model === 'qwen38-fp8') return new Response('synthetic incompatible request', { status: 503 })
    const delta = { content: 'ok' }
    return new Response('data: ' + JSON.stringify({ choices: [{ delta, finish_reason: 'stop' }] }) + '\n\n')
  })
  gateway.configure(policy)
  const trace: TurnTrace = { session: 'scoped', turn: 1, startedAt: Date.now(), signal, include: new Set(), attempts: [], readOnlyScope: true }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace)
  const tools = ['read', 'grep', 'lmo_apply_patch', 'lmo_dispatch', 'lmo_collect', 'lmo_rollback_patch'].map(name => ({ name, parameters: {} }))
  const user = (text: string) => ({ role: 'user', content: [{ type: 'text', text }] })
  const runtime = { ...user('Runtime policy: read-only'), source: { kind: 'runtime-context' } }
  const messages = [user('读取后只返回status值'),
    { role: 'assistant', content: [{ type: 'reasoning', text: 'private paired thought' }, { type: 'tool-call', name: 'read', id: 'x', arguments: '{}' }] },
    { role: 'tool', toolCallId: 'x', content: [{ type: 'text', text: '{"status":"ok"}' }] }, runtime,
    { role: 'system', content: [{ type: 'text', text: 'Host refreshes the system context.' }] }]
  const run = (history: any[]) => Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session, signal, messages: history, tools }))
  await run([user('提取编号：T91'), runtime])
  assert.equal(sent[0].model, 'lead')
  assert.deepEqual(sent[0].tools.map((t: any) => t.function.name), tools.map(t => t.name))
  assert.equal(trace.attempts[0].phase, 'read-route')
  const permit = await gateway.router.acquire(policy.endpoints[0], sent[0], signal, 'read')
  gateway.router.dispatch(permit); permit!.started! -= 6000
  gateway.router.packet(permit, { choices: [{ delta: { content: 'done' }, finish_reason: 'stop' }] }); gateway.router.finish(permit)
  await assert.rejects(run(messages), { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.deepEqual(sent.map(x => x.model), ['lead', 'qwen38-fp8'])
  assert.equal(trace.attempts[1].outcome, 'unknown')
  assert.equal(trace.attempts[1].error, 'LMO_UPSTREAM_UNKNOWN')
  assert.equal(gateway.stats().quarantined, 1)
})

test('a lost response survives restart, only matching authoritative status clears isolation', async t => {
  const dir = await temp(t)
  const endpoint = pool.endpoints[0]
  let sends = 0, id = ''
  const gateway = new Gateway(async () => 'hidden', async (_, init) => {
    sends++
    id = new Headers(init?.headers).get('x-client-request-id')!
    return new Response('data: {"choices":[]}\n\n', { headers: { 'x-request-id': 'provider-42' } })
  }, undefined, dir)
  gateway.configure(pool)
  await assert.rejects(Array.fromAsync(gateway.stream(endpoint, payload, signal)), { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.equal(gateway.stats().quarantined, 1)
  assert.match(id, /^[0-9a-f-]{36}$/)
  const disk = await (await import('node:fs/promises')).readFile(join(dir, 'routing-pending', id + '.json'), 'utf8')
  assert.doesNotMatch(disk, /provider-42|hidden|shared.example/)
  assert.match(JSON.parse(disk).upstreamHash, /^[a-f0-9]{64}$/)
  assert.equal(sends, 1)
  const next = new Router(dir)
  next.configure(pool)
  assert.equal(next.stats().quarantined, 1)
  for (const state of ['accepted', 'running', 'unknown']) {
    assert.equal(await next.reconcile(id, endpoint, async () => ({ state, requestId: 'provider-42' })), false)
  }
  const confirmed = async () => ({ state: 'cancelled', requestId: 'provider-42' })
  assert.equal(await next.reconcile(id, pool.endpoints[1], confirmed), false)
  assert.equal(await next.reconcile(id, endpoint, async () => ({ state: 'completed', requestId: 'wrong' })), false)
  await assert.rejects(next.acquire(pool.endpoints[1], payload, signal), /QUARANTINED/)
  await assert.rejects(Array.fromAsync(gateway.stream(endpoint, payload, signal)), /QUARANTINED/)
  assert.equal(sends, 1)
  assert.equal(await next.reconcile(id, endpoint, confirmed), true)
  assert.equal(await next.reconcile(id, endpoint, confirmed), false)
  assert.equal(next.stats().quarantined, 0)
  next.finish(await next.acquire(endpoint, payload, signal))
  assert.equal(sends, 1)
})

test('pending marker blocks another process before any response and disappears on terminal', async t => {
  const dir = await temp(t)
  const a = new Router(dir), b = new Router(dir)
  a.configure(pool); b.configure(pool)
  const p = await a.acquire(pool.endpoints[0], payload, signal)
  const competing = await b.acquire(pool.endpoints[1], payload, signal)
  a.dispatch(p)
  assert.throws(() => b.dispatch(competing), /QUARANTINED/)
  b.finish(competing)
  assert.equal(b.stats().dispatched, 0)
  assert.equal(b.stats().active, 0)
  await assert.rejects(b.acquire(pool.endpoints[0], payload, signal), /QUARANTINED/)
  a.packet(p, { choices: [{ delta: { content: 'ok' }, finish_reason: 'stop' }] })
  a.finish(p)
  b.finish(await b.acquire(pool.endpoints[0], payload, signal))
})

test('same process requires a confirmed terminal and releases its slot exactly once', async t => {
  const a = new Router(await temp(t))
  a.configure(pool)
  const endpoint = pool.endpoints[0]
  const p = await a.acquire(endpoint, payload, signal)
  a.dispatch(p)
  a.received(p, new Headers({ 'request-id': 'known' }))
  a.finish(p, new DOMException('cancel', 'AbortError'))
  assert.equal(await a.reconcile(p!.requestId!, endpoint, async () => ({ state: 'completed', requestId: 'known' })), true)
  assert.equal(a.stats().active, 0)
  assert.equal(a.stats().quarantined, 0)
})

test('nonstream budget exhaustion and reasoning-only stop are terminal but not healthy', async () => {
  for (const finish_reason of ['length', 'stop']) {
    const gateway = new Gateway(async () => 'test', async () => Response.json({
      choices: [{ message: { reasoning_content: 'thinking', content: finish_reason === 'length' ? 'partial' : '' }, finish_reason }],
      usage: { completion_tokens: 512 },
    }))
    gateway.configure(pool)
    const result = await gateway.complete(pool.endpoints[0], 'lead', [], signal, { maxTokens: 512 })
    assert.equal(result.finishReason, finish_reason)
    assert.equal(gateway.stats().routes[0].samples, 0)
    assert.equal(gateway.stats().quarantined, 0)
  }
})

// Selected transport assertions from Dot E3. These exercise real adapter paths,
// not the external host's scheduling, tool execution or cancellation API.
for (const sample of wireCases) test(sample.id + ' wire outcome and publication', async t => {
  const dir = await temp(t)
  let sends = 0, published = 0
  const gateway = new Gateway(async () => 'test', async () => {
    sends++
    let stream = ''
    for (const e of sample.events) {
      if (e.kind === 'mock_http_refusal') return new Response('', { status: e.httpStatus })
      if (e.kind === 'stream_fault') {
        if (e.fault === 'malformed_stream_after_finish') stream += 'data: {broken\n\n'
        if (e.fault === 'embedded_error_claim_http400') stream += 'data: {"error":{"status":400}}\n\n'
        break
      }
      const v = e.value
      const delta = typeof v === 'object'
        ? { tool_calls: [{ index: v.index, id: v.id, function: { name: v.name, arguments: v.arguments } }] }
        : e.deltaKind === 'reasoning' ? { reasoning_content: v } : { content: v }
      stream += 'data: ' + JSON.stringify({ choices: [{ delta, finish_reason: e.finishReason }] }) + '\n\n'
    }
    return new Response(stream)
  }, undefined, dir)
  gateway.configure(pool)
  const trace: TurnTrace = { session: sample.id, turn: 1, startedAt: Date.now(), attempts: [], signal, include: new Set() }
  const route = new LeadRoute(() => pool, gateway, { primaryRateLimit() {} } as any, () => trace)
  const run = async () => {
    for await (const c of route.stream({ provider: 'lmo', model: 'lmo', sessionId: sample.id, signal,
      messages: [{ role: 'user', content: [{ type: 'text', text: 'Extract ID: T91' }] }],
      tools: [{ name: 'read', parameters: {} }] })) {
      if (c.type === 'tool-call-delta' || c.blockType === 'tool-call') published++
    }
  }
  if (sample.id === 'E3-P01') await run()
  else await assert.rejects(run())
  if (sample.held) await assert.rejects(run(), /QUARANTINED/)
  assert.equal(sends, sample.sends)
  assert.equal(published, sample.published)
  assert.equal(gateway.stats().quarantined, Number(sample.held))
})

test('a headerless timeout cannot be cleared by asserting a client ID or by switching strategy', async t => {
  const dir = await temp(t)
  const a = new Router(dir)
  a.configure(pool)
  const p = await a.acquire(pool.endpoints[0], payload, signal)
  a.dispatch(p)
  a.finish(p, new DOMException('expired', 'TimeoutError'))
  const other = new Router(dir)
  other.configure(parsePool(base))
  const id = p!.requestId!
  assert.equal(await other.reconcile(id, pool.endpoints[0], async () => ({ state: 'cancelled', requestId: id })), false)
  await assert.rejects(other.acquire(pool.endpoints[1], payload, signal), /QUARANTINED/)
  let sent = 0
  const probe = new Gateway(async () => 'test', async () => { sent++; return new Response() }, undefined, dir)
  await assert.rejects(probe.complete(pool.endpoints[0], 'lead', [], signal), /QUARANTINED/)
  assert.equal(sent, 0)
})

test('a bare DONE without a finish reason cannot become a successful adaptive stream', async t => {
  let sends = 0
  const gateway = new Gateway(async () => 'test', async () => {
    sends++
    return new Response('data: [DONE]\n\n')
  }, undefined, await temp(t))
  gateway.configure(pool)
  await assert.rejects(Array.fromAsync(gateway.stream(pool.endpoints[0], payload, signal)), { code: 'LMO_UPSTREAM_UNKNOWN' })
  assert.equal(gateway.stats().quarantined, 1)
  assert.equal(sends, 1)
})
