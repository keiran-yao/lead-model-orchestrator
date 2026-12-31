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

test('upper composer health slot renders exactly two model indicators and one live rate with hover details', async t => {
  let renderHealth: any
  let current: any = null
  const nodes: any[] = []
  const registered: any[] = []
  const host = globalThis as any
  const zh = host.navigator.language.toLowerCase().startsWith('zh')
  const react = {
    createElement(type: any, props: any, ...children: any[]) {
      const node = { type, props, children }; nodes.push(node); return node
    },
    useEffect() {},
    useState() { return [current, () => {}] },
  }
  const slots = { inject: (_: any, apply: any) => apply(), register: (meta: any, fn: any) => {
    registered.push(meta)
    if (meta.id === 'lmo-health-status') renderHealth = fn
  } }
  host.window = { __ModuleLoader__: { load: (module: any) =>
    module.factory((key: string) => key === '@deepseek-ai/dsh-client-ui-primitives/client' ? { Tooltip: 'HostTooltip' } : react).apply({ slots }) } }
  t.after(() => { delete host.window })
  await import('../src/client.ts')
  assert.equal(typeof renderHealth, 'function')
  assert.equal(registered.find(row => row.id === 'lmo-health-status').name, 'conversation.input.dock')
  assert.ok(!registered.some(row => ['lmo-live-speed','lmo-active-models'].includes(row.id)))
  const cases = [['healthy', '#39c77e', '健康', 'Healthy'], ['degraded', '#e5c04b', '降级', 'Degraded'],
    ['congested', '#ff9c45', '拥堵', 'Congested'], ['severe', '#ff6269', '严重', 'Severe'],
    ['unknown', '#a3afbf', '未知', 'Unknown'], ['quarantine', '#d4a8ff', '隔离', 'Quarantine']]
  for (const [state, color, chinese, en] of cases) {
    current = { session: 'synthetic', health: { strategy: 'adaptive', quarantined: state === 'quarantine' ? 1 : 0,
      models: [{ model: 'DeepSeek-V4.1-Flash', role: 'lead', state, samples: 0 }, { model: 'qwen38-fp8', role: 'worker', state: 'unknown', samples: 0 }], queued: 0 },
      actual: [{ model: 'DeepSeek-V4.1-Flash', rate: 25, estimated: false }, { model: 'qwen38-fp8', rate: 46.2, estimated: true }] }
    nodes.length = 0
    const frame = renderHealth({ sessionId: 'synthetic' })
    assert.equal(frame.props['data-lmo-health-frame'], true)
    assert.equal(frame.props.style.paddingInline, 'var(--dsh-composer-side-clearance, 16px)')
    assert.equal(frame.props.style.boxSizing, 'border-box')
    assert.equal(frame.children.length, 1)
    const root = frame.children[0]
    assert.equal(root.props.style.maxWidth, 'var(--dsh-composer-card-max-width, 912px)')
    assert.equal(root.props.style.marginInline, 'auto')
    assert.equal(root.children.length, 3)
    assert.equal(root.props.style.justifyContent, 'flex-end')
    assert.equal(root.props.style.flexWrap, 'wrap')
    const strings = nodes.flatMap(node => node.children.filter((child: any) => typeof child === 'string'))
    assert.ok(nodes.some(n => n.props?.['data-lmo-health-state'] === state))
    assert.ok(nodes.some(n => n.props?.style?.color === color))
    if (state === 'quarantine') assert.ok(strings.includes('🔒'))
    else assert.ok(nodes.some(n => n.props?.style?.backgroundColor === color && n.props?.style?.width === 7))
    assert.equal(nodes.filter(n => n.props?.['data-lmo-model-icon']).length, 2)
    assert.ok(strings.includes(zh ? chinese : en))
    assert.ok(strings.includes('D') && strings.includes('Q'))
    assert.ok(strings.includes('71.2 tok/s'))
    assert.ok(!strings.includes('≈71.2 tok/s'))
    assert.ok(!strings.some(s => s.includes('DeepSeek-V4.1-Flash') || s.includes('qwen38-fp8')))
    const tip = nodes.filter(n => n.type === 'HostTooltip')
    assert.equal(tip.length, 3)
    assert.ok(tip.every(n => n.props.portal && n.props.side === 'top'))
    assert.ok(tip[0].props.label.includes('DeepSeek-V4.1-Flash'))
    assert.ok(tip[1].props.label.includes('qwen38-fp8'))
    assert.ok(tip[2].props.label.includes('≈71.2 tok/s'))
    assert.ok(tip[2].props.label.includes(zh ? '动态' : 'Adaptive'))
  }
  nodes.length = 0
  renderHealth({ sessionId: 'different' })
  assert.ok(nodes.some(n => n.props?.['data-lmo-health-state'] === 'unknown'))
  assert.ok(nodes.some(n => n.props?.['data-lmo-live-tps'] && n.children[0] === '— tok/s'))
  const noSessionTips = nodes.filter(n => n.type === 'HostTooltip')
  assert.ok(!noSessionTips.some(n => n.props.label.includes('qwen38-fp8')))
  current = { session: 'synthetic', health: { strategy: 'classic', quarantined: 0,
    models: [{ model: 'DeepSeek-V4.1-Flash', role: 'lead', state: 'unknown', samples: 0 },
      { model: 'qwen38-fp8', role: 'worker', state: 'unknown', samples: 0 }] }, actual: [], observed: [],
    last: [{ model: 'DeepSeek-V4.1-Flash', count: 1, requestMs: 13100, tokens: 22900, rate: 13.8 }] }
  nodes.length = 0
  renderHealth({ sessionId: 'synthetic' })
  const finished = nodes.filter(n => n.type === 'HostTooltip')
  assert.ok(finished[0].props.label.includes(zh ? '上次' : 'Last'))
  assert.ok(finished[0].props.label.includes('DeepSeek-V4.1-Flash'))
  assert.ok(finished[0].props.label.includes(zh ? '固定策略不采集' : 'Classic does not collect'))
  assert.ok(finished[0].props.label.includes('13.1 s'))
  assert.ok(finished[0].props.label.includes('22,900'))
  assert.ok(nodes.some(n => n.props?.['data-lmo-live-tps'] && n.children[0] === '— tok/s'))
  // The real health endpoint now provides independent passive observations.
  current.passive = [{ model: 'DeepSeek-V4.1-Flash', state: 'observed-ok', ageMs: 10, firstMs: 200 }]
  nodes.length = 0
  renderHealth({ sessionId: 'synthetic' })
  assert.ok(nodes.some(n => n.props?.['data-lmo-health-state'] === 'observed-ok'))
  assert.ok(nodes.some(n => n.props?.['data-lmo-health-state'] === 'unobserved'))
  assert.ok(nodes.some(n => n.type === 'HostTooltip' && n.props.label.includes('200 ms')))
  current.health.quarantined = 1
  nodes.length = 0
  renderHealth({ sessionId: 'synthetic' })
  assert.equal(nodes.filter(n => n.props?.['data-lmo-health-state'] === 'quarantine').length, 2)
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
