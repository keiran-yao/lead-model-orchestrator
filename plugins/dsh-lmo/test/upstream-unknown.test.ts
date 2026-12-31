import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import { setTimeout as wait } from 'node:timers/promises'
import { Gateway } from '../src/gateway.ts'
import { ModelActivity } from '../src/model-activity.ts'
import { meterWorkerCalls } from '../src/metering.ts'
import { parsePool, PROTOCOL } from '../src/config.ts'
import { Tasks } from '../src/tasks.ts'
import { streamDirect } from '../src/direct-route.ts'
import type { ModelAttempt, TurnTrace } from '../src/turn-history.ts'

// Entire file uses in-process mock fetch. No installed Harness/real provider involved.
// If a new path stops using the injected transport, fail closed rather than access the network.
globalThis.fetch = async () => { throw new Error('Unexpected network access in offline upstream test') }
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

const UNKNOWN = 'LMO_UPSTREAM_UNKNOWN'
const classic = parsePool({
  strategy: 'classic', autoRoute: false, parallel: 1,
  endpoints: [
    { id: 'lead-endpoint', name: 'Lead', baseURL: 'https://lead.invalid/v1', protocol: PROTOCOL },
    { id: 'worker-endpoint', name: 'Worker', baseURL: 'https://worker.invalid/v1', protocol: PROTOCOL, verified429Refusal: true },
  ],
  primary: { id: 'lead', endpoint: 'lead-endpoint' },
  workers: [
    { id: 'worker', endpoint: 'worker-endpoint', capabilities: ['read', 'analysis'] },
    { id: 'other-worker', endpoint: 'worker-endpoint', capabilities: ['read', 'analysis'] },
  ],
})
type Policy = typeof classic
type Fault = 'stall' | 'disconnect' | 'eof' | 'done-only' | 'ok' | 'refusal' | 'rate-refusal'
const terminal = () => packet({ content: 'mock result' }, 'stop') + 'data: [DONE]\n\n'
function packet(delta: object, finish?: string) {
  return 'data: ' + JSON.stringify({ choices: [{ delta, ...(finish ? { finish_reason: finish } : {}) }] }) + '\n\n'
}
function sse(body: string | ReadableStream<Uint8Array>) {
  return new Response(body, { headers: { 'content-type': 'text/event-stream' } })
}
function mockGateway(policy: Policy, fault: Fault) {
  const requests: string[] = []
  const observations: string[] = []
  const gateway = new Gateway(async () => 'synthetic-mock-only', async (url, init) => {
    assert.match(String(url), /^https:\/\/(lead|worker)\.invalid\/v1\/chat\/completions$/)
    assert.equal(init?.method, 'POST')
    requests.push(JSON.parse(String(init?.body)).model)
    // A replay would be visibly counted and would succeed, so tests detect it even
    // when a caller swallows the first error.
    if (requests.length > 1 || fault === 'ok') return sse(terminal())
    if (fault === 'refusal' || fault === 'rate-refusal') {
      observations.push('explicit-http-refusal')
      return new Response(null, { status: fault === 'refusal' ? 400 : 429 })
    }
    if (fault === 'stall') {
      return new Promise<Response>((_resolve, reject) => {
        const signal = init?.signal
        assert.ok(signal)
        const abort = () => {
          observations.push('post-dispatch-timeout:' + signal.reason?.name)
          reject(signal.reason)
        }
        if (signal.aborted) abort()
        else signal.addEventListener('abort', abort, { once: true })
      })
    }
    if (fault === 'disconnect') {
      return sse(new ReadableStream<Uint8Array>({
        start(controller) { controller.enqueue(new TextEncoder().encode(packet({ content: 'partial' }))) },
        async pull(controller) {
          await wait(10)
          observations.push('post-dispatch-socket-error')
          controller.error(new Error('synthetic disconnected stream'))
        },
      }))
    }
    observations.push(fault === 'eof' ? 'post-dispatch-eof' : 'post-dispatch-done-without-finish')
    return sse(packet({ content: 'partial' }) + (fault === 'done-only' ? 'data: [DONE]\n\n' : ''))
  })
  gateway.configure(policy)
  return { gateway, requests, observations }
}

// Speed up ONLY production idle timers (120s primary/worker, 15s direct). Timers remain real,
// including the AbortController's actual timeout event after fetch was invoked.
// Per-test process-local override is restored in finally; tests are serial.
async function fastIdle<T>(run: () => Promise<T>): Promise<T> {
  const original = globalThis.setTimeout
  globalThis.setTimeout = ((callback: (...args: any[]) => void, ms?: number, ...args: any[]) =>
    original(callback, ms === 120_000 || ms === 15_000 ? 25 : ms, ...args)) as typeof setTimeout
  const keepAlive = original(() => {}, 2_000)
  try { return await run() }
  finally { globalThis.setTimeout = original; clearTimeout(keepAlive) }
}
function trace(collected = false, input?: string): TurnTrace {
  return { session: 'mock-session', turn: 1, startedAt: Date.now(), attempts: [],
    signal: new AbortController().signal, include: new Set(), collected, ...(input === undefined ? {} : { input }) }
}
function leadStream(policy: Policy, gateway: Gateway, tasks: Tasks, state: TurnTrace) {
  const route = new LeadRoute(() => policy, gateway, tasks, () => state)
  const stream = route.stream({ provider: 'lmo', model: 'lmo', sessionId: state.session, signal: state.signal,
    tools: [], messages: [{ role: 'user', content: [{ type: 'text', text: 'Return a mock finding' }] }] })
  return { stream, retryPolicy: route.providerRetryPolicy() as any }
}
async function consume(stream: AsyncIterable<any>) {
  const events: any[] = []
  for await (const chunk of stream) events.push(chunk)
  return events
}
function observed(fault: Fault, observations: string[]) {
  assert.deepEqual(observations, [fault === 'stall' ? 'post-dispatch-timeout:TimeoutError'
    : fault === 'disconnect' ? 'post-dispatch-socket-error'
    : fault === 'eof' ? 'post-dispatch-eof' : 'post-dispatch-done-without-finish'])
}
function noUnknownRetry(retryPolicy: any) {
  // SDK mock returns the actual requested policy; this does not simulate a host that ignores it.
  assert.equal(retryPolicy.retryableCodes.includes(UNKNOWN), false)
}

for (const fault of ['stall', 'disconnect'] as const) {
  test('classic worker ' + fault + ': one real mock POST, no automatic task requeue', { timeout: 5000 }, async () => {
    const mock = mockGateway(classic, fault)
    const tasks = new Tasks(mock.gateway)
    const owner = trace()
    try {
      await fastIdle(async () => {
        const [queued] = tasks.dispatch(owner, 'single-worker-task', [{ kind: 'analysis', objective: 'Mock finding', input: 'Synthetic material' }], classic)!
        assert.ok(queued)
        const [result] = await tasks.collect(owner, [queued.id], owner.signal, true, false)
        assert.equal(result.error, UNKNOWN)
        assert.ok(['failed', 'expired'].includes(result.status))
        assert.equal(result.attempt, 1)
        assert.equal(result.output, null)
        // The earliest classic retry can start in 500–750 ms. Stay alive well past it.
        await wait(1000)
        assert.deepEqual(mock.requests, ['worker'])
        observed(fault, mock.observations)
        assert.equal(tasks.forCall('single-worker-task')[0].attempt, 1)
        assert.equal(tasks.forCall('single-worker-task')[0].error, UNKNOWN)
      })
    } finally { tasks.dispose() }
  })
  test('classic main ' + fault + ': after-collect cannot resume or allow host retry', { timeout: 5000 }, async () => {
    const mock = mockGateway(classic, fault)
    const tasks = new Tasks(mock.gateway)
    const state = trace(true)
    try {
      await fastIdle(async () => {
        const run = leadStream(classic, mock.gateway, tasks, state)
        noUnknownRetry(run.retryPolicy)
        await assert.rejects(consume(run.stream), { code: UNKNOWN })
        assert.deepEqual(mock.requests, ['lead'])
        observed(fault, mock.observations)
        assert.deepEqual(state.attempts.map(a => [a.phase, a.error, a.outcome]), [['after-collect', UNKNOWN, 'unknown']])
        if (fault === 'disconnect') assert.notEqual(state.attempts[0].firstTextMs, undefined)
        assert.equal(state.fallback, undefined)
      })
    } finally { tasks.dispose() }
  })
  test('classic direct ' + fault + ': no fallback to primary or other model', { timeout: 5000 }, async () => {
    const policy = { ...classic, autoRoute: true }
    const mock = mockGateway(policy, fault)
    const tasks = new Tasks(mock.gateway)
    const state = trace(false, 'Rewrite the following text: synthetic note.')
    try {
      await fastIdle(async () => {
        const run = leadStream(policy, mock.gateway, tasks, state)
        noUnknownRetry(run.retryPolicy)
        await assert.rejects(consume(run.stream), { code: UNKNOWN })
        assert.deepEqual(mock.requests, ['worker'])
        observed(fault, mock.observations)
        assert.deepEqual(state.attempts.map(a => [a.phase, a.error]), [['direct', UNKNOWN]])
        if (fault === 'disconnect') assert.notEqual(state.attempts[0].firstTextMs, undefined)
        assert.equal(state.fallback, undefined)
      })
    } finally { tasks.dispose() }
  })
  test('adaptive main ' + fault + ': route reports unknown, no automatic fallback', { timeout: 5000 }, async () => {
    const policy = parsePool({ ...classic, strategy: 'adaptive', autoRoute: false })
    const mock = mockGateway(policy, fault)
    const tasks = new Tasks(mock.gateway)
    const state = trace()
    try {
      await fastIdle(async () => {
        const run = leadStream(policy, mock.gateway, tasks, state)
        noUnknownRetry(run.retryPolicy)
        assert.equal(run.retryPolicy.maxRetries, 0)
        await assert.rejects(consume(run.stream), { code: UNKNOWN })
        assert.deepEqual(mock.requests, ['lead'])
        observed(fault, mock.observations)
        assert.deepEqual(state.attempts.map(a => [a.error, a.outcome]), [[UNKNOWN, 'unknown']])
        assert.equal(mock.gateway.stats().quarantined, 1)
      })
    } finally { tasks.dispose() }
  })
}

test('streamDirect with short real idle timeout reports unknown rather than returning TIMEOUT fallback', { timeout: 1000 }, async () => {
  const mock = mockGateway(classic, 'stall')
  const attempts: ModelAttempt[] = []
  const keepAlive = setTimeout(() => {}, 500)
  try {
    const stream = streamDirect(mock.gateway, classic.endpoints[1], classic.workers[0], 'mock input', 256,
      undefined, attempt => attempts.push(attempt), 20, 500)
    await assert.rejects(consume(stream), { code: UNKNOWN })
    assert.deepEqual(mock.requests, ['worker'])
    observed('stall', mock.observations)
    assert.equal(attempts[0].error, UNKNOWN)
  } finally { clearTimeout(keepAlive) }
})

for (const fault of ['eof', 'done-only'] as const) {
  test('classic gateway stream ' + fault + ': partial data without finish is unknown', async () => {
    const mock = mockGateway(classic, fault)
    const receipts: any[] = []
    const signal = new AbortController().signal
    const stream = mock.gateway.stream(classic.endpoints[0], { model: 'lead', messages: [] }, signal, undefined,
      undefined, undefined, undefined, undefined, receipt => receipts.push(receipt))
    await assert.rejects(consume(stream), { code: UNKNOWN })
    assert.deepEqual(mock.requests, ['lead'])
    observed(fault, mock.observations)
    assert.deepEqual(receipts.map(r => r.outcome), ['unknown'])
  })
}
test('classic complete non-stream actual timeout after dispatch: unknown', { timeout: 1000 }, async () => {
  const mock = mockGateway(classic, 'stall')
  const keepAlive = setTimeout(() => {}, 500)
  try {
    await assert.rejects(mock.gateway.complete(classic.endpoints[0], 'lead', [], AbortSignal.timeout(30)), { code: UNKNOWN })
    assert.deepEqual(mock.requests, ['lead'])
    observed('stall', mock.observations)
  } finally { clearTimeout(keepAlive) }
})

test('classic main normal stop control: successful terminal and one POST', async () => {
  const mock = mockGateway(classic, 'ok')
  const tasks = new Tasks(mock.gateway)
  const state = trace(true)
  try {
    const events = await consume(leadStream(classic, mock.gateway, tasks, state).stream)
    assert.equal(events.filter(event => event.type === 'finish').length, 1)
    assert.equal(events.find(event => event.type === 'finish').reason.kind, 'stop')
    assert.deepEqual(mock.requests, ['lead'])
    assert.deepEqual(state.attempts.map(a => [a.error, a.outcome]), [[undefined, 'terminal']])
  } finally { tasks.dispose() }
})
test('classic main explicit HTTP 400 refusal control: BAD_REQUEST is not an unknown failure', async () => {
  const mock = mockGateway(classic, 'refusal')
  const tasks = new Tasks(mock.gateway)
  const state = trace()
  try {
    await assert.rejects(consume(leadStream(classic, mock.gateway, tasks, state).stream), { code: 'BAD_REQUEST' })
    assert.deepEqual(mock.requests, ['lead'])
    assert.deepEqual(mock.observations, ['explicit-http-refusal'])
    assert.deepEqual(state.attempts.map(a => [a.error, a.outcome, a.httpStatus]), [['BAD_REQUEST', 'refused', 400]])
  } finally { tasks.dispose() }
})
test('classic worker normal stop control: succeeded with one POST', { timeout: 3000 }, async () => {
  const mock = mockGateway(classic, 'ok')
  const tasks = new Tasks(mock.gateway)
  const owner = trace()
  try {
    const [queued] = tasks.dispatch(owner, 'worker-success', [{ kind: 'analysis', objective: 'Mock finding', input: 'Synthetic material' }], classic)!
    assert.ok(queued)
    const [result] = await tasks.collect(owner, [queued.id], owner.signal, true, false)
    assert.equal(result.status, 'succeeded')
    assert.equal(result.output, 'mock result')
    assert.equal(result.attempt, 1)
    assert.deepEqual(mock.requests, ['worker'])
  } finally { tasks.dispose() }
})
test('classic direct explicitly verified 429 control: one allowed serial fallback after refusal', async () => {
  const policy = { ...classic, autoRoute: true }
  const mock = mockGateway(policy, 'rate-refusal')
  const tasks = new Tasks(mock.gateway)
  const state = trace(false, 'Rewrite the following text: synthetic note.')
  try {
    const events = await consume(leadStream(policy, mock.gateway, tasks, state).stream)
    assert.deepEqual(mock.observations, ['explicit-http-refusal'])
    assert.deepEqual(mock.requests, ['worker', 'lead'])
    assert.equal(state.fallback, 'RATE_LIMIT')
    assert.deepEqual(state.attempts.map(a => [a.phase, a.error]), [['direct', 'RATE_LIMIT'], ['primary', undefined]])
    assert.equal(state.attempts[1].outcome, 'terminal')
    assert.equal(events.filter(event => event.type === 'finish').length, 1)
  } finally { tasks.dispose() }
})

test('classic actual adapter updates passive model status while preserving one POST and no unknown retry', async () => {
  for (const [fault, expected] of [['ok','observed-ok'], ['eof','observed-unconfirmed'], ['refusal','observed-error']] as const) {
    const mock = mockGateway(classic, fault)
    const tasks = new Tasks(mock.gateway)
    const state = trace()
    const activity = new ModelActivity()
    const route = new LeadRoute(() => classic, mock.gateway, tasks, () => state, () => state.session, activity)
    try {
      const stream = route.stream({provider:'lmo',model:'lmo',sessionId:state.session,signal:state.signal,tools:[],
        messages:[{role:'user',content:[{type:'text',text:'Synthetic only'}]}]})
      if (fault === 'ok') await consume(stream)
      else await assert.rejects(consume(stream))
      assert.deepEqual(mock.requests,['lead'])
      assert.equal(activity.passiveHealth(state.session)[0].state,expected)
      assert.equal(activity.passiveHealth(state.session)[0].model,'lead')
    } finally { tasks.dispose() }
  }
})

test('classic metered worker captures non-stream terminal and refusal without extra sends', async () => {
  let requests = 0
  const gateway = new Gateway(async () => 'synthetic-mock-only', async () => {
    requests++
    if (requests === 2) return new Response(null,{status:429})
    return Response.json({choices:[{message:{role:'assistant',content:'synthetic'},finish_reason:'stop'}]})
  })
  gateway.configure(classic)
  const activity = new ModelActivity()
  const ctx = {llm:{}, async *waterfall(_s:unknown,_e:unknown,_o:unknown,next:()=>AsyncIterable<unknown>){yield* next()}}
  const complete = meterWorkerCalls(ctx,gateway,activity)
  const endpoint = classic.endpoints[1], model = classic.workers[0]
  await complete('parent',endpoint,model,[],AbortSignal.timeout(1000),{})
  assert.equal(activity.passiveHealth('parent')[0].state,'observed-ok')
  assert.equal(activity.passiveHealth('parent')[0].firstMs,undefined)
  await assert.rejects(complete('parent',endpoint,model,[],AbortSignal.timeout(1000),{}))
  assert.equal(activity.passiveHealth('parent')[0].state,'observed-busy')
  assert.equal(requests,2)
})
