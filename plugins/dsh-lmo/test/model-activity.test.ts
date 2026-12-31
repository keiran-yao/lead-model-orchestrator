import assert from 'node:assert/strict'
import { test } from 'node:test'
import { usageFrom } from '../src/gateway.ts'
import { ModelActivity } from '../src/model-activity.ts'
import { eligibleTurnText } from '../src/direct-route.ts'

test('accepts a single unchanged user message alongside desktop host context', () => {
  const prompt = { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: '提取姓名：王明' }] }
  const hostRows = ['runtime-context', 'skill-catalog', 'time-context'].map(kind => ({ ...prompt, source: { kind } }))
  assert.equal(eligibleTurnText([prompt, ...hostRows], [{ ...prompt }, ...hostRows]), '提取姓名：王明')
  assert.equal(eligibleTurnText([prompt], [{ ...prompt, content: [{ type: 'text', text: 'other' }] }, ...hostRows]), undefined)
  assert.equal(eligibleTurnText([prompt], [prompt, { ...prompt, source: { kind: 'injected' } }]), undefined)
})

test('keeps unreported cache fields distinct from an explicit zero and uses disjoint token buckets', () => {
  assert.deepEqual(usageFrom({ prompt_tokens: 120, completion_tokens: 3 }),
    { inputTokens: 120, outputTokens: 3, totalTokens: 123 })
  assert.deepEqual(usageFrom({ prompt_tokens: 120, completion_tokens: 3, prompt_cache_hit_tokens: 0,
    prompt_cache_miss_tokens: 120 }), { inputTokens: 120, outputTokens: 3, cacheReadTokens: 0, totalTokens: 123 })
  assert.deepEqual(usageFrom({ prompt_tokens: 120, completion_tokens: 3, prompt_tokens_details: { cached_tokens: 75 },
    prompt_cache_write_tokens: 10 }), { inputTokens: 35, outputTokens: 3, cacheReadTokens: 75, cacheWriteTokens: 10, totalTokens: 123 })
})

test('streams per-session rate with an estimate until the gateway provides cumulative counts', () => {
  let now = 0
  const activity = new ModelActivity(() => now)
  const lead = activity.begin('a', 'lead', 'deepseek')
  const worker = activity.begin('a', 'worker', 'qwen')
  const other = activity.begin('b', 'standalone', 'qwen')
  lead.dispatched()
  worker.dispatched()
  other.dispatched()
  lead.observe({ choices: [{ delta: { reasoning_content: '首次输出' } }] })
  worker.observe({ usage: { prompt_tokens: 100, completion_tokens: 0 } })
  now = 1000
  lead.observe({ model: 'deepseek-actual', choices: [{ delta: { content: '新增正文' } }] })
  worker.observe({ usage: { prompt_tokens: 100, completion_tokens: 10, cached_tokens: 20 } })
  assert.deepEqual(activity.forSession('a'), [
    { role: 'lead', model: 'deepseek-actual', rate: 4, estimated: true },
    { role: 'worker', model: 'qwen', rate: 10, estimated: false },
  ])
  assert.equal(activity.forSession('b')[0].rate, undefined)
  assert.equal(worker.end()?.cacheReadTokens, 20)
  now = 4200
  assert.equal(activity.forSession('a')[0].rate, undefined)
  lead.end()
  other.end()
  assert.deepEqual(activity.forSession('a'), [])
})

test('counts only dispatched requests, preserves retries, and groups by the gateway model', () => {
  let now = 0
  const activity = new ModelActivity(() => now)
  activity.startTurn('session', 4)
  const neverSent = activity.begin('session', 'worker', 'reserved')
  neverSent.end()
  const failed = activity.begin('session', 'lead', 'deepseek')
  failed.dispatched()
  failed.dispatched()
  now = 400
  failed.end()
  activity.startTurn('session', 4)
  const retry = activity.begin('session', 'lead', 'deepseek')
  retry.dispatched()
  retry.observe({ model: 'deepseek' })
  now = 1000
  retry.end()
  const worker = activity.begin('session', 'worker', 'qwen-route')
  worker.dispatched()
  worker.observe({ model: 'qwen' })
  now = 1600
  assert.deepEqual(activity.finishTurn('session', 3), [])
  assert.deepEqual(activity.finishTurn('session', 4), [
    { model: 'deepseek', count: 2, requestMs: 1000 }, { model: 'qwen', count: 1, requestMs: 600 },
  ])
  assert.deepEqual(activity.finishTurn('session', 4), [])
  worker.end()
})

test('weights per-model speed by output time and keeps unmeasurable requests in the call count', () => {
  let now = 0
  const activity = new ModelActivity(() => now)
  activity.startTurn('session', 5)
  function begin(role: 'lead' | 'worker', model: string) {
    const request = activity.begin('session', role, model)
    request.dispatched()
    return request
  }
  const output = { choices: [{ delta: { content: '测试内容' } }] }
  const lead = begin('lead', 'deepseek')
  const worker = begin('worker', 'qwen')
  begin('worker', 'empty').end()
  now = 10_000
  lead.observe(output)
  worker.observe(output)
  now = 11_000
  lead.observe(output)
  worker.observe(output)
  lead.observe({ usage: { completion_tokens: 30 } })
  lead.end()
  worker.end()
  const retry = begin('lead', 'deepseek')
  now = 20_000
  retry.observe(output)
  now = 23_000
  retry.observe(output)
  now = 24_000
  retry.observe({ usage: { completion_tokens: 50 } })
  retry.end()
  assert.deepEqual(activity.finishTurn('session', 5), [
    { model: 'deepseek', count: 2, requestMs: 24_000, averageRate: 20, estimated: false },
    { model: 'qwen', count: 1, requestMs: 11_000, averageRate: 8, estimated: true },
    { model: 'empty', count: 1, requestMs: 0 },
  ])
})

test('recent completed calls remain visible without claiming live activity or sharing across sessions', () => {
  let now = 100
  const activity = new ModelActivity(() => now)
  activity.startTurn('a', 1)
  const request = activity.begin('a', 'lead', 'requested')
  request.dispatched()
  now = 200
  request.observe({ model: 'actual-lead', choices: [{ delta: { content: 'ok' } }] })
  request.end()
  assert.deepEqual(activity.forSession('a'), [])
  assert.deepEqual(activity.observedForSession('a'), [{ model: 'actual-lead', count: 1, requestMs: 100 }])
  assert.equal(activity.recentForSession('a').length, 0)
  activity.finishTurn('a', 1)
  assert.deepEqual(activity.observedForSession('a'), [])
  assert.deepEqual(activity.recentForSession('a'), [{ model: 'actual-lead', count: 1, requestMs: 100 }])
  assert.deepEqual(activity.recentForSession('b'), [])
  activity.startTurn('a', 2)
  assert.deepEqual(activity.recentForSession('a'), [{ model: 'actual-lead', count: 1, requestMs: 100 }])
  activity.discardTurn('a')
  assert.deepEqual(activity.recentForSession('a'), [])
})

test('completed calls retain exact measured rate only, and recent session cache is bounded', () => {
  let now = 0
  const activity = new ModelActivity(() => now)
  for (let i = 0; i < 129; i++) {
    const session = 's' + i
    activity.startTurn(session, 1)
    const request = activity.begin(session, 'lead', 'lead')
    request.dispatched()
    request.observe({ choices: [{ delta: { content: 'start' } }], usage: { prompt_tokens: 100, completion_tokens: 0 } })
    now += 1000
    request.observe({ choices: [{ delta: { content: 'end' } }], usage: { prompt_tokens: 100, completion_tokens: 12 } })
    request.end()
    activity.finishTurn(session, 1)
  }
  assert.deepEqual(activity.recentForSession('s0'), [])
  assert.deepEqual(activity.recentForSession('s128'), [{ model: 'lead', count: 1, requestMs: 1000, tokens: 112, rate: 12, estimated: false }])
})

test('passive status observes actual dispatch and terminal independently of strategy; retains separate model evidence', () => {
  let now = 0
  const activity = new ModelActivity(() => now)
  const unused = activity.begin('a', 'worker', 'qwen'); unused.end()
  assert.deepEqual(activity.passiveHealth('a'), [])
  const lead = activity.begin('a', 'lead', 'deepseek')
  lead.dispatched()
  assert.equal(activity.passiveHealth('a')[0].state, 'waiting')
  now = 200
  lead.observe({ model: 'server-alias', choices: [{ delta: { content: 'hello' } }] })
  assert.equal(activity.passiveHealth('a')[0].state, 'observing')
  now = 400
  lead.observe({ choices: [{ finish_reason: 'stop' }] })
  lead.observe({ choices: [], usage: { completion_tokens: 1 } })
  lead.end({ outcome: 'terminal' })
  assert.deepEqual(activity.passiveHealth('a'), [{ model: 'deepseek', state: 'observed-ok', firstMs: 200, ageMs: 0 }])
  assert.deepEqual(activity.passiveHealth('b'), [])
  const q = activity.begin('a', 'worker', 'qwen')
  q.dispatched()
  now = 5_500
  assert.equal(activity.passiveHealth('a').find(x => x.model === 'qwen')?.state, 'observed-slow')
  q.observe({ choices: [{ delta: { content: 'late' } }] })
  q.observe({ choices: [{ finish_reason: 'stop' }] })
  q.end()
  assert.equal(activity.passiveHealth('a').find(x => x.model === 'qwen')?.state, 'observed-slow')
  assert.equal(activity.passiveHealth('a').find(x => x.model === 'deepseek')?.state, 'observed-ok')
  now = 305_501
  assert.ok(activity.passiveHealth('a').every(x => x.state === 'stale'))
  activity.discardTurn('a')
  assert.deepEqual(activity.passiveHealth('a'), [])
})

test('passive evidence never reports success from missing or duplicate terminal, failed call, truncation or cancellation', () => {
  let now = 0
  const activity = new ModelActivity(() => now)
  const run = (evidence: {error?: string; outcome?: string}, stops: string[] = []) => {
    const call = activity.begin('a', 'lead', 'lead'); call.dispatched()
    now += 100; call.observe({choices:[{delta:{content:'x'}}]})
    for (const stop of stops) call.observe({choices:[{finish_reason:stop}]})
    call.end(evidence)
    return activity.passiveHealth('a')[0]?.state
  }
  assert.equal(run({}, []), 'observed-unconfirmed')
  assert.equal(run({}, ['stop','stop']), 'observed-unconfirmed')
  assert.equal(run({outcome:'unknown'}, ['stop']), 'observed-unconfirmed')
  assert.equal(run({error:'RATE_LIMIT',outcome:'refused'}), 'observed-busy')
  assert.equal(run({error:'BAD_OUTPUT'}, ['stop']), 'observed-error')
  assert.equal(run({error:'LMO_OUTPUT_TRUNCATED'}, ['length']), 'observed-truncated')
  assert.equal(run({}, ['stop']), 'observed-ok')
  assert.equal(run({error:'CANCELLED'}), 'observed-ok')
  const native = activity.begin('a','standalone','foreign')
  native.dispatched(); native.observe({choices:[{finish_reason:'stop'}]});native.end()
  assert.equal(activity.passiveHealth('a').length,1)
  const hold = activity.begin('a','lead','lead');hold.dispatched()
  now += 100;hold.observe({choices:[{delta:{content:'short'}}]})
  now += 6000
  assert.equal(activity.passiveHealth('a')[0].state,'observed-slow')
  hold.observe({choices:[{delta:{content:'late'}}]}); hold.observe({choices:[{finish_reason:'stop'}]}); hold.end()
  assert.equal(activity.passiveHealth('a')[0].state,'observed-slow')
})
