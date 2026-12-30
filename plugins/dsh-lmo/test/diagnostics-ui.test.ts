import { test } from 'node:test'
import assert from 'node:assert/strict'

test('settings button posts only the selected range and presents a copyable path', async t => {
  let settings: any, request: any, copied: any
  const state: any[] = []
  let index = 0
  const nodes: any[] = []
  const react = {
    createElement(type: any, props: any, ...children: any[]) {
      if (typeof type === 'function') return type()
      nodes.push({ type, props, children })
    },
    useEffect() {},
    useState(initial: any) {
      const key = index++
      if (!(key in state)) state[key] = initial
      return [state[key], (v: any) => { state[key] = v }]
    },
  }
  const slots = { inject: (_: any, apply: any) => apply(), register: (meta: any, fn: any) => {
    if (meta.id === 'lmo-settings') settings = fn
  } }
  const host = globalThis as any
  host.window = { __ModuleLoader__: { load: (m: any) => m.factory(() => react).apply({ slots }) } }
  Object.defineProperty(host.navigator, 'clipboard', { configurable: true, value: { writeText: (v: string) => { copied = v } } })
  t.after(() => { delete host.window; delete host.navigator.clipboard })
  t.mock.method(host, 'fetch', async (url: string, options: any) => {
    request = { url, method: options.method, data: JSON.parse(options.body) }
    return { ok: true, json: async () => ({ count: 1, path: 'local.json' }) }
  })
  await import('../src/client.ts')
  const render = () => { nodes.length = index = 0; settings() }
  render()
  const range = nodes.find(n => n.type === 'select' && n.props.value === 7)
  range.props.onChange({ target: { value: '30' } })
  render()
  await nodes.find(n => n.type === 'button' && /导出诊断日志|Export diagnostics/.test(n.children[0])).props.onClick()
  assert.deepEqual(request, { url: '/plugins/lmo/api?action=diagnostics', method: 'POST', data: { days: 30 } })
  render()
  await nodes.find(n => n.type === 'button' && /复制路径|Copy path/.test(n.children[0])).props.onClick()
  assert.equal(copied, 'local.json')
})
