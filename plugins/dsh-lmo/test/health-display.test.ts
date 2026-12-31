import assert from 'node:assert/strict'
import { test } from 'node:test'
import { parsePool, PROTOCOL } from '../src/config.ts'
import { Router, GatewayError } from '../src/router.ts'

const pool = parsePool({ strategy: 'adaptive', parallel: 2,
  endpoints: [{ id: 'a', name: 'A', baseURL: 'https://a.example.invalid/v1', protocol: PROTOCOL, verified429Refusal: true },
    { id: 'b', name: 'B', baseURL: 'https://b.example.invalid/v1', protocol: PROTOCOL, independent: true }],
  primary: { id: 'lead', endpoint: 'a' }, workers: [{ id: 'worker', endpoint: 'b', capabilities: ['read'] }],
})
const signal = new AbortController().signal
const payload = { model: 'lead', messages: [], max_tokens: 16 }
const fixture = () => {
  let now = 100_000
  const router = new Router(undefined, () => now)
  router.configure(pool)
  const advance = (by: number) => { now += by }
  const success = async (first = 100, total = 200) => {
    const permit = await router.acquire(pool.endpoints[0], payload, signal, 'read')
    router.dispatch(permit)
    advance(first)
    router.packet(permit, { choices: [{ delta: { content: 'ok' }, finish_reason: 'stop' }] })
    advance(total - first)
    router.finish(permit)
  }
  const snapshot = () => router.healthSnapshot(pool)
  return { router, snapshot, advance, success }
}

test('no samples, insufficient samples and stale samples never imply healthy; each model is independent', async () => {
  const { router, snapshot, advance, success } = fixture()
  assert.deepEqual(snapshot().models.map(row => row.state), ['unknown', 'unknown'])
  for (let i = 0; i < 29; i++) await success()
  assert.equal(snapshot().models[0].state, 'unknown')
  await success()
  assert.deepEqual(snapshot().models.map(row => row.state), ['healthy', 'unknown'])
  assert.equal(snapshot().models[0].firstMs, 100)
  const before = router.stats()
  for (let i = 0; i < 5; i++) snapshot()
  assert.deepEqual(router.stats(), before)
  advance(30_000)
  assert.equal(snapshot().models[0].state, 'unknown')
  assert.equal(snapshot().models[0].firstMs, undefined)
  assert.equal(router.healthSnapshot({ ...pool, strategy: 'classic' }).models[0].state, 'unknown')
})

test('confirmed rate limit displays cooldown then reduced quota, without sending any new request', async () => {
  const { router, snapshot, advance } = fixture()
  const permit = await router.acquire(pool.endpoints[0], payload, signal, 'read')
  router.dispatch(permit)
  advance(100)
  router.finish(permit, new GatewayError('RATE_LIMIT', 429, 2500))
  assert.equal(snapshot().models[0].state, 'congested')
  advance(2500)
  assert.equal(snapshot().models[0].state, 'degraded')
  assert.equal(router.stats().dispatched, 1)
})

test('recent severe wait and quarantine take precedence; snapshot never releases pending', async () => {
  const { router, snapshot, success, advance } = fixture()
  await success(5000, 5100)
  assert.equal(snapshot().models[0].state, 'severe')
  const permit = await router.acquire(pool.endpoints[0], payload, signal, 'read')
  router.dispatch(permit)
  advance(50)
  router.finish(permit, new GatewayError('TIMEOUT'))
  const held = router.stats()
  assert.ok(held.quarantined > 0)
  assert.deepEqual(snapshot().models.map(row => row.state), ['quarantine', 'quarantine'])
  assert.ok(router.healthSnapshot().quarantined > 0)
  assert.deepEqual(router.stats(), held)
  assert.throws(() => router.checkPending(), /ROUTE_QUARANTINED/)
})

test('composer health slot renders six distinct labels, current strategy, actual calls and missing metrics', async t => {
  let renderHealth: any
  let current: any = null
  const nodes: any[] = []
  const host = globalThis as any
  const language = host.navigator.language
  const react = {
    createElement(type: any, props: any, ...children: any[]) {
      const node = { type, props, children }; nodes.push(node); return node
    },
    useEffect() {},
    useState() { return [current, () => {}] },
  }
  const slots = { inject: (_: any, apply: any) => apply(), register: (meta: any, fn: any) => {
    if (meta.id === 'lmo-health-status') renderHealth = fn
  } }
  host.window = { __ModuleLoader__: { load: (module: any) => module.factory(() => react).apply({ slots }) } }
  t.after(() => { delete host.window })
  await import('../src/client.ts')
  assert.equal(typeof renderHealth, 'function')
  const cases = [['healthy', '🟢', '健康', 'Healthy'], ['degraded', '🟡', '降级', 'Degraded'],
    ['congested', '🟠', '拥堵', 'Congested'], ['severe', '🔴', '严重', 'Severe'],
    ['unknown', '⚫', '未知', 'Unknown'], ['quarantine', '🔒', '隔离', 'Quarantine']]
  for (const [state, icon, zh, en] of cases) {
    current = { session: 'synthetic', health: { strategy: 'adaptive', quarantined: state === 'quarantine' ? 1 : 0,
      models: [{ model: 'lead', role: 'lead', state, samples: 0 }], queued: 0 }, actual: [{ model: 'worker' }] }
    nodes.length = 0
    renderHealth({ sessionId: 'synthetic' })
    const strings = nodes.flatMap(node => node.children.filter((child: any) => typeof child === 'string'))
    assert.ok(strings.includes(icon))
    assert.ok(strings.includes(language.startsWith('zh') ? zh : en))
    assert.ok(strings.some(s => s.includes('worker')))
    assert.ok(strings.some(s => s.includes('TPS —')))
    assert.ok(strings.some(s => s.includes(language.startsWith('zh') ? '动态' : 'Adaptive')))
  }
  nodes.length = 0
  renderHealth({ sessionId: 'different' })
  const strings = nodes.flatMap(node => node.children.filter((child: any) => typeof child === 'string'))
  assert.ok(strings.includes('⚫'))
  assert.ok(!strings.some(s => s.includes('worker')))
})


test('durable foreign pending is shown as quarantine even without configured models, without modifying the journal', async t => {
  const { mkdtemp, mkdir, writeFile, readFile, readdir, rm } = await import('node:fs/promises')
  const { join } = await import('node:path')
  const { tmpdir } = await import('node:os')
  const dir = await mkdtemp(join(tmpdir(), 'lmo-health-test-'))
  t.after(() => rm(dir, { recursive: true, force: true }))
  const pending = join(dir, 'routing-pending')
  await mkdir(pending)
  const filename = join(pending, 'synthetic.json')
  await writeFile(filename, '{"synthetic":true}')
  const router = new Router(dir)
  assert.equal(router.healthSnapshot().quarantined, 1)
  assert.deepEqual(router.healthSnapshot(pool).models.map(row => row.state), ['quarantine', 'quarantine'])
  assert.deepEqual(await readdir(pending), ['synthetic.json'])
  assert.equal(await readFile(filename, 'utf8'), '{"synthetic":true}')
  assert.throws(() => router.checkPending(), /ROUTE_QUARANTINED/)
})

test('health display polls only its own host GET and clears stale state on failure or cleanup', async t => {
  let renderHealth: any, effect: any, current: any = { session: 'old' }
  const calls: any[] = []
  let fail = false
  const host = globalThis as any
  const react = {
    createElement(type: any, props: any, ...children: any[]) { return { type, props, children } },
    useEffect(fn: any) { effect = fn },
    useState() { return [current, (value: any) => { current = value }] },
  }
  const slots = { inject: (_: any, apply: any) => apply(), register: (meta: any, fn: any) => {
    if (meta.id === 'lmo-health-status') renderHealth = fn
  } }
  host.window = { __ModuleLoader__: { load: (module: any) => module.factory(() => react).apply({ slots }) } }
  t.after(() => { delete host.window })
  t.mock.method(host, 'fetch', async (url: string, options: any) => {
    calls.push({ url, method: options.method, signal: options.signal, credentials: options.credentials })
    if (fail) throw new Error('synthetic failure')
    return { ok: true, json: async () => ({ health: { strategy: 'adaptive', models: [], quarantined: 0 }, actual: [] }) }
  })
  await import('../src/client.ts?health-poll-test')
  renderHealth({ sessionId: 'test-session' })
  const cleanup = effect()
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(current.session, 'test-session')
  assert.equal(calls.length, 1)
  assert.equal(calls[0].url, '/plugins/lmo/api?action=health&session=test-session')
  assert.equal(calls[0].method, undefined)
  assert.equal(calls[0].credentials, 'same-origin')
  cleanup()
  assert.equal(calls[0].signal.aborted, true)
  fail = true
  renderHealth({ sessionId: 'second-session' })
  const cleanup2 = effect()
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(current, null)
  assert.equal(calls.length, 2)
  cleanup2()
})
