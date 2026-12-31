import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { test } from 'node:test'
import { Gateway, type Tool, type WireMessage } from '../src/gateway.ts'
import { parsePool, PROTOCOL } from '../src/config.ts'
import { Tasks } from '../src/tasks.ts'
import { meterWorkerCalls } from '../src/metering.ts'
import { ModelActivity } from '../src/model-activity.ts'
import type { TurnTrace } from '../src/turn-history.ts'

// All responses are synthetic, not evidence of real gateway compatibility or tokenization.
globalThis.fetch = async () => { throw new Error('Unexpected network access in offline truncation test') }
const sdk = 'data:text/javascript,' + encodeURIComponent(`
  export class LlmAdapter {}
  export class LlmError extends Error {
    constructor(message, code, options = {}) { super(message); this.code = code; this.failure = Object.freeze({message, code, ...options}) }
  }
  export const resolveRetryPolicy = value => value
`)
const loader = registerHooks({ resolve(specifier, context, next) {
  return specifier === '@deepseek-ai/dsh-llm' ? { url: sdk, shortCircuit: true } : next(specifier, context)
} })
const { LeadRoute } = await import('../src/model-route.ts')
loader.deregister()

const QWEN = 'qwen-synthetic'
const TRUNCATED = 'LMO_OUTPUT_TRUNCATED'
const UNKNOWN = 'LMO_UPSTREAM_UNKNOWN'
const LIMIT = 512
const usage = (completion_tokens = LIMIT) => ({ prompt_tokens: 20, completion_tokens, total_tokens: 20 + completion_tokens })
const messages: WireMessage[] = [{ role: 'user', content: 'Reply with OK.' }]
const tool: Tool = { type: 'function', function: { name: 'read', description: 'Synthetic read', parameters: {} } }
const hostTools = [{ name: 'read', description: 'Synthetic read', parameters: {} }]
const part = (args = '{') => ({ index: 0, id: 'synthetic-read', function: { name: 'read', arguments: args } })
const jsonCall = (args: string) => ({ id: 'synthetic-read', type: 'function', function: { name: 'read', arguments: args } })
const packet = (delta: object, finish?: string, meter?: object) => 'data: ' + JSON.stringify({
  model: QWEN, choices: [{ delta, ...(finish ? { finish_reason: finish } : {}) }], ...(meter ? { usage: meter } : {}),
}) + '\n\n'
const usagePacket = (n = LIMIT) => 'data: ' + JSON.stringify({ model: QWEN, choices: [], usage: usage(n) }) + '\n\n'
const sse = (text: string) => new Response(text + 'data: [DONE]\n\n', { headers: { 'content-type': 'text/event-stream' } })
type Fault = 'text' | 'reasoning' | 'tool-same' | 'tool-earlier' | 'ok' | 'legal-tool'
function streamReply(fault: Fault) {
  if (fault === 'text') return sse(packet({ content: 'partial answer' }) + packet({ content: 'truncated tail' }, 'length') + usagePacket())
  if (fault === 'reasoning') return sse(packet({ reasoning_content: 'partial reasoning' }) + packet({}, 'length') + usagePacket())
  if (fault === 'tool-same') return sse(packet({ tool_calls: [part()] }, 'length', usage()))
  if (fault === 'tool-earlier') return sse(packet({ tool_calls: [part()] }) + packet({ tool_calls: [{ index: 0, function: { arguments: '"file":' } }] }, 'length') + usagePacket())
  if (fault === 'legal-tool') return sse(packet({ tool_calls: [part('{}')] }) + packet({}, 'tool_calls') + usagePacket(7))
  return sse(packet({ content: 'OK' }, 'stop') + usagePacket(7))
}
type Policy = ReturnType<typeof parsePool>
function policy(mode: 'classic-main' | 'direct' | 'adaptive-worker' = 'classic-main'): Policy {
  const worker = mode !== 'classic-main'
  return parsePool({ strategy: mode === 'adaptive-worker' ? 'adaptive' : 'classic', autoRoute: worker,
    endpoints: [
      { id: 'lead', name: 'Lead', baseURL: 'https://lead.invalid/v1', protocol: PROTOCOL },
      { id: 'worker', name: 'Worker', baseURL: 'https://worker.invalid/v1', protocol: PROTOCOL, independent: true },
    ],
    primary: { id: worker ? 'lead' : QWEN, endpoint: 'lead' },
    workers: [{ id: worker ? QWEN : 'other', endpoint: 'worker', capabilities: ['read', 'analysis'], verifiedToolHistory: true }],
    parallel: 1,
  })
}
function mock(p: Policy, reply: () => Response) {
  const sent: any[] = []
  const gateway = new Gateway(async () => 'synthetic', async (url, init) => {
    assert.match(String(url), /^https:\/\/(lead|worker)\.invalid\/v1\/chat\/completions$/)
    assert.equal(init?.method, 'POST')
    const body = JSON.parse(String(init?.body))
    sent.push(body)
    // Any unapproved replay is counted and would return a successful answer.
    return sent.length > 1 ? streamReply('ok') : reply()
  })
  gateway.configure(p)
  return { gateway, sent }
}
const signal = () => new AbortController().signal
function assertOne(sent: any[], streaming: boolean) {
  assert.equal(sent.length, 1)
  assert.equal(sent[0].model, QWEN)
  assert.equal(sent[0].max_tokens, LIMIT)
  assert.equal(!!sent[0].stream, streaming)
}
const finish = (chunks: any[]) => chunks.filter(c => c.type === 'finish')
const publications = (chunks: any[]) => chunks.filter(c => c.type === 'tool-call-delta' ||
  c.blockType === 'tool-call' || c.block?.type === 'tool-call')
function assertMeter(chunks: any[], n: number) {
  assert.deepEqual(chunks.filter(c => c.type === 'usage').map(c => c.usage.outputTokens), [n])
}
function assertNoHealthy(gateway: Gateway) {
  assert.equal(gateway.stats().quarantined, 0)
  assert.equal(gateway.stats().active, 0)
  assert.equal(gateway.stats().routes.filter(row => row.model === QWEN).reduce((sum, row) => sum + row.samples, 0), 0)
}

// Exact worker-configuration probe shape: JSON, max_tokens=512, thinking=false, no streaming.
test('JSON configuration probe at 512/512 length is not a successful connection probe', async () => {
  const p = policy()
  const m = mock(p, () => Response.json({ model: QWEN, choices: [{ message: { role: 'assistant', content: 'partial' }, finish_reason: 'length' }], usage: usage() }))
  const observed: any[] = []
  await assert.rejects(m.gateway.complete(p.endpoints[0], QWEN, messages, signal(), {
    maxTokens: LIMIT, thinking: false, onUsage: u => observed.push(u),
  }), { code: TRUNCATED })
  assertOne(m.sent, false)
  assert.equal(m.sent[0].chat_template_kwargs.enable_thinking, false)
  assert.deepEqual(observed, [usage()])
})
test('JSON configuration probe normal stop returns a complete response and usage', async () => {
  const p = policy()
  const m = mock(p, () => Response.json({ model: QWEN, choices: [{ message: { role: 'assistant', content: 'OK' }, finish_reason: 'stop' }], usage: usage(7) }))
  const r = await m.gateway.complete(p.endpoints[0], QWEN, messages, signal(), { maxTokens: LIMIT, thinking: false })
  assertOne(m.sent, false)
  assert.equal(r.finishReason, 'stop')
  assert.equal(r.message.content, 'OK')
  assert.deepEqual(r.usage, usage(7))
})
for (const fault of ['length', 'tool_calls'] as const) {
  test('JSON tool result ' + fault + ': only fully terminated legal tools may be returned', async () => {
    const p = policy()
    const m = mock(p, () => Response.json({ model: QWEN, choices: [{ message: {
      role: 'assistant', content: null, tool_calls: [jsonCall(fault === 'length' ? '{' : '{}')],
    }, finish_reason: fault }], usage: usage(fault === 'length' ? LIMIT : 7) }))
    const request = m.gateway.complete(p.endpoints[0], QWEN, messages, signal(), { maxTokens: LIMIT, tools: [tool] })
    if (fault === 'length') await assert.rejects(request, { code: TRUNCATED })
    else {
      const r = await request
      assert.equal(r.finishReason, 'tool_calls')
      assert.deepEqual(r.message.tool_calls, [jsonCall('{}')])
    }
    assertOne(m.sent, false)
  })
}

async function routeCase(mode: 'classic-main' | 'direct' | 'adaptive-worker', fault: Fault) {
  const p = policy(mode)
  const m = mock(p, () => streamReply(fault))
  const tasks = new Tasks(m.gateway)
  const trace: TurnTrace = { session: 'synthetic-session', turn: 1, startedAt: Date.now(), signal: signal(),
    include: new Set(), attempts: [], collected: mode === 'classic-main',
    ...(mode === 'direct' ? { input: 'Rewrite the following text: synthetic note.' } : {}) }
  const activity = new ModelActivity()
  activity.startTurn(trace.session, trace.turn)
  const route = new LeadRoute(() => p, m.gateway, tasks, () => trace, undefined, activity)
  if (mode === 'adaptive-worker') {
    // Use a real Router slow sample to select Qwen without any extra POST.
    const permit = await m.gateway.router.acquire(p.endpoints[0], { model: 'lead', messages: [], max_tokens: LIMIT }, trace.signal, 'read')
    m.gateway.router.dispatch(permit); permit!.started! -= 6000
    m.gateway.router.packet(permit, { choices: [{ delta: { content: 'sample' }, finish_reason: 'stop' }] }); m.gateway.router.finish(permit)
  }
  const tools = mode !== 'direct' && ['tool-earlier', 'tool-same', 'legal-tool'].includes(fault) ? hostTools : []
  const chunks: any[] = []
  const run = async () => {
    for await (const c of route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session,
      signal: trace.signal, tools, maxTokens: LIMIT, messages: [{ role: 'user', content: [{ type: 'text', text: 'Reply only OK' }] }] })) chunks.push(c)
  }
  try {
    const retry = route.providerRetryPolicy() as any
    assert.equal(retry.retryableCodes.includes(TRUNCATED), false)
    // The direct text adapter rejects an unsolicited tool before reading a later
    // length event: termination is UNKNOWN, not a known truncation.
    const earlyDirectTool = mode === 'direct' && fault === 'tool-earlier'
    if (fault === 'ok' || fault === 'legal-tool') {
      await run()
      assert.equal(finish(chunks).length, 1)
      assert.equal(finish(chunks)[0].reason.kind, fault === 'legal-tool' ? 'tool-calls' : 'stop')
      if (fault === 'legal-tool') {
        assert.equal(publications(chunks).filter(c => c.type === 'tool-call-delta').length, 1)
        assert.equal(chunks.find(c => c.block?.type === 'tool-call').block.arguments, '{}')
      } else assert.equal(chunks.filter(c => c.type === 'text-delta').map(c => c.text).join(''), 'OK')
      assert.equal(trace.attempts[0].error, undefined)
      assertMeter(chunks, 7)
      assert.equal(trace.attempts[0].usage?.outputTokens, 7)
    } else {
      await assert.rejects(run(), { code: earlyDirectTool ? UNKNOWN : TRUNCATED })
      assert.equal(finish(chunks).length, 0)
      assert.equal(publications(chunks).length, 0)
      assert.equal(trace.attempts[0].error, earlyDirectTool ? UNKNOWN : TRUNCATED)
      assert.equal(trace.fallback, undefined)
      if (fault === 'text') {
        assert.equal(chunks.filter(c => c.type === 'text-delta').map(c => c.text).join(''), 'partial answer')
      }
      if (fault === 'reasoning' && mode !== 'direct') {
        assert.equal(chunks.filter(c => c.type === 'reasoning-delta').map(c => c.text).join(''), 'partial reasoning')
      }
      if (!earlyDirectTool) {
        assert.equal(trace.attempts[0].usage?.outputTokens, LIMIT)
        if (mode !== 'direct') {
          assert.equal(trace.attempts[0].outcome, 'terminal')
          assertMeter(chunks, LIMIT)
        }
        if (mode === 'adaptive-worker') assertNoHealthy(m.gateway)
      }
    }
    assertOne(m.sent, true)
    assert.equal(trace.attempts.length, 1)
    assert.equal(trace.attempts[0].phase, mode === 'direct' ? 'direct' : mode === 'classic-main' ? 'after-collect' : 'read-route')
    assert.equal(activity.finishTurn(trace.session, trace.turn)[0].count, 1)
  } finally { tasks.dispose() }
}
for (const mode of ['classic-main', 'direct', 'adaptive-worker'] as const) {
  for (const fault of ['text', 'reasoning', 'tool-same', 'tool-earlier', 'ok', 'legal-tool'] as const) {
    if (mode === 'direct' && fault === 'legal-tool') continue // direct has no tool catalog by design
    test(mode + ' ' + fault + ': one Qwen call, no false complete or truncated tool publication', () => routeCase(mode, fault))
  }
}

for (const transport of ['SSE', 'JSON'] as const) {
  test('internal buffered ' + transport + ' text retains length and 512 usage for controlled recovery', async () => {
    const p = policy()
    const m = mock(p, () => transport === 'SSE' ? streamReply('text') : Response.json({
      model: QWEN, choices: [{ message: { role: 'assistant', content: 'partial answer' }, finish_reason: 'length' }], usage: usage(),
    }))
    const observed: any[] = []
    const r = await m.gateway.complete(p.endpoints[0], QWEN, messages, signal(), {
      maxTokens: LIMIT, onProgress: () => {}, onUsage: value => observed.push(value),
    })
    assertOne(m.sent, true)
    assert.equal(r.finishReason, 'length')
    assert.match(r.message.content!, /^partial answer/)
    assert.deepEqual(r.usage, usage())
    assert.deepEqual(observed, [usage()])
  })
}
test('internal buffered SSE truncated tool is rejected, retaining consumed usage but not a callable result', async () => {
  const p = policy()
  const m = mock(p, () => streamReply('tool-earlier'))
  const observed: any[] = []
  await assert.rejects(m.gateway.complete(p.endpoints[0], QWEN, messages, signal(), {
    maxTokens: LIMIT, tools: [tool], onProgress: () => {}, onUsage: value => observed.push(value),
  }), { code: TRUNCATED })
  assertOne(m.sent, true)
  assert.deepEqual(observed, [usage()])
})

for (const fault of ['text', 'ok', 'tool-earlier'] as const) {
  test('background metering ' + fault + ': actual hook emits max-tokens/stop only as appropriate', async () => {
    const p = policy()
    const m = mock(p, () => streamReply(fault))
    const activity = new ModelActivity()
    activity.startTurn('synthetic-meter', 1)
    const recorded: any[] = []
    const ctx = { llm: {}, waterfall: (_llm: unknown, event: string, opts: any, next: () => AsyncIterable<any>) => {
      assert.equal(event, 'llm/stream')
      assert.equal(opts.purpose, 'lmo-worker')
      assert.equal(opts.maxTokens, LIMIT)
      return (async function* () { for await (const c of next()) { recorded.push(c); yield c } })()
    } }
    const complete = meterWorkerCalls(ctx, m.gateway, activity)
    const request = complete('synthetic-meter', p.endpoints[0], p.primary, messages, signal(), {
      maxTokens: LIMIT, onProgress: () => {}, ...(fault === 'tool-earlier' ? { tools: [tool] } : {}),
    })
    if (fault === 'tool-earlier') {
      await assert.rejects(request, { code: TRUNCATED })
      assert.equal(finish(recorded).length, 0)
    } else {
      const r = await request
      assert.equal(r.finishReason, fault === 'text' ? 'length' : 'stop')
      assert.deepEqual(finish(recorded).map(c => c.reason.kind), [fault === 'text' ? 'max-tokens' : 'stop'])
    }
    assertOne(m.sent, true)
    assertMeter(recorded, fault === 'ok' ? 7 : LIMIT)
    assert.equal(publications(recorded).length, 0)
    assert.equal(activity.finishTurn('synthetic-meter', 1)[0].count, 1)
  })
}
