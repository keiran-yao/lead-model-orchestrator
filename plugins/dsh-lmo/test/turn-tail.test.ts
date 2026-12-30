import assert from 'node:assert/strict'
import { test } from 'node:test'

test('turn tail loads every completed turn after an open tail and isolates sessions', async t => {
  let tail: any, inject: any, state: any, deps: any[], cleanup: any
  const seen: number[] = []
  const react = {
    createElement: (_type: any, _props: any, ...children: any[]) => children.join(''),
    useState: () => [state, (v: any) => { state = v }],
    useEffect(fn: any, next: any[]) {
      if (deps && next.every((v, i) => v === deps[i])) return
      cleanup?.()
      deps = next
      cleanup = fn()
    },
  }
  const slots = { inject: (_: string, cb: any) => cb(), register(meta: any, component: any) {
    if (meta.id === 'lmo-turn-model') { tail = component; inject = meta.inject }
  } }
  const host = globalThis as any
  host.window = { __ModuleLoader__: { load: (m: any) => m.factory(() => react).apply({ slots }) } }
  t.after(() => { cleanup?.(); delete host.window })
  t.mock.method(host, 'fetch', async (path: string) => {
    const turn = Number(new URL(path, 'http://localhost').searchParams.get('turn'))
    seen.push(turn)
    const modelCalls = [{ model: 'DeepSeek', count: 1, requestMs: 500 }]
    if (turn !== 2) modelCalls.push({ model: 'Qwen', count: 1, requestMs: 200 })
    return { ok: true, json: async () => ({ trace: { turn, modelCalls } }) }
  })
  await import('../src/client.ts')
  for (const turn of [1, 2, 3]) {
    const props = { ...inject('a'), seq: turn, turn: { turn, status: 'open' } }
    assert.equal(tail(props), null)
    assert.equal(seen.length, turn - 1)
    props.turn.status = 'closed'
    tail(props)
    await new Promise(resolve => setImmediate(resolve))
    const text = tail(props)
    assert.match(text, /DeepSeek/)
    assert.equal(text.includes('Qwen'), turn !== 2)
  }
  assert.deepEqual(seen, [1, 2, 3])
  assert.equal(tail({ ...inject('b'), turn: { turn: 3, status: 'closed' } }), null)
})
