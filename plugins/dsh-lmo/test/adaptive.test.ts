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

test('429 before commitment can fail over once to independent read worker. Credits persist', async t => {
  const dir = await temp(t)
  const policy = parsePool({ ...base, strategy: 'resilient', baselineTokens: 500000, baselineRequests: 50 })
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
  await assert.rejects(restarted.acquire(pool.endpoints[0], payload, signal), /TOKEN_LIMIT/)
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

test('resilient read can transfer only after the configured server bound, before first output', async t => {
  const dir = await temp(t)
  const policy = parsePool({ ...base, strategy: 'resilient', baselineTokens: 500000, baselineRequests: 50,
    endpoints: [{ ...base.endpoints[0], serverLimitMs: 1000 }, base.endpoints[1]] })
  const gateway = new Gateway(async () => 'test', async (_, init) => {
    if (JSON.parse(String(init?.body)).model === 'lead') return new Promise<Response>((_, reject) => {
      init!.signal!.addEventListener('abort', () => reject(init!.signal!.reason), { once: true })
    })
    return new Response('data: ' + JSON.stringify({ choices: [{ delta: { content: 'accepted' }, finish_reason: 'stop' }] }) + '\n\n')
  }, undefined, dir)
  gateway.configure(policy)
  gateway.beginTurn(policy, 'turn')
  const trace: TurnTrace = { session: 's', turn: 1, startedAt: Date.now(), attempts: [], signal, include: new Set() }
  const route = new LeadRoute(() => policy, gateway, {} as any, () => trace, undefined, undefined, dir)
  await Array.fromAsync(route.stream({ provider: 'lmo', model: 'lmo', sessionId: 's', messages: [], signal }))
  assert.deepEqual(trace.attempts.map(a => a.error), ['LMO_SERVER_LIMIT', undefined])
  assert.equal(trace.attempts[1].requestedModel, 'local')
})
