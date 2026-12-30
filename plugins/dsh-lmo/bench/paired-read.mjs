// Run from the repository root with DSH_INSTALL_DIR and the existing local
// gateway profile. Synthetic fixtures only. No model-generated code is executed.
import { execFileSync } from 'node:child_process'
import { appendFileSync, mkdirSync } from 'node:fs'
import { setTimeout as sleep } from 'node:timers/promises'
import { Gateway } from '../src/gateway.ts'
import { parsePool, PROTOCOL } from '../src/config.ts'
import { LeadRoute } from '../src/model-route.ts'
import { Tasks } from '../src/tasks.ts'
import { directInput } from '../src/direct-route.ts'

const config = JSON.parse(execFileSync(process.env.LMO_PYTHON || '.venv/Scripts/python.exe', ['-X', 'utf8', '-c', `
from lmo.config import load_settings, model_credential
from pathlib import Path
import json
s=load_settings(Path('config/gateway.local.yaml'))
print(json.dumps([dict(model=m.model,url=str(m.base_url).rstrip('/'),key=model_credential(m)) for m in [s.primary,s.workers[0]]]))
`], { encoding: 'utf8', windowsHide: true }))
const endpoints = config.map(({ url }, i) => ({ id: 'api' + i, name: 'API ' + i, baseURL: url, protocol: PROTOCOL }))
const gateway = () => new Gateway(async e => config[Number(e.id.slice(3))].key)
const catalogs = new Map()
for (const [i, e] of endpoints.entries()) {
  if (!catalogs.has(e.baseURL)) catalogs.set(e.baseURL, await gateway().models(e, AbortSignal.timeout(30000)))
  if (!catalogs.get(e.baseURL).includes(config[i].model)) throw Error('Missing model')
}
const tool = { name: 'read', description: 'Read one synthetic fixture by path. No file access.',
  parameters: { type: 'object', properties: { path: { type: 'string' } }, required: ['path'], additionalProperties: false } }
const types = ['extract', 'code', 'log', 'tool', 'trace']
function sample(i, type) {
  const id = 'T' + (918 + i)
  const status = 'OK' + (31 + i)
  const file = id + '.json'
  const rows = Array.from({ length: 260 }, (_, j) => j === 160 + i ? j + ' ERROR decoder E' + (731 + i)
    : j + ' INFO scheduler completed code=0')
  const [prompt, expected] = {
    extract: ['提取编号仅输出编号：工单编号 ' + id + '，已完成。', id],
    code: ['C 代码审查：数组 a 仅含 n 个元素。1 int sum(const int* a, unsigned n){ 2 int s=' + i +
      '; 3 for(unsigned i=0;i<=n;i++){ 4 s+=a[i]; 5 } return s; } 定位循环条件错误，输出循环条件所在行号、应替换的关系运算符、触发越界的最小非负 n。仅输出三项，用英文逗号分隔。', '3,<,0'],
    log: ['找出日志中 ERROR 的模块和错误码，严格输出 模块:错误码，不要其他内容。\n' + rows.join('\n'), 'decoder:E' + (731 + i)],
    tool: ['必须调用 read 一次读取 ' + file + '，取到工具结果后只返回其中的status值，不要解释。', status],
    trace: ['日志各列为毫秒时间戳、请求ID、阶段。只考虑有 start 和 done 的请求，计算 first 减去 start 得到等待时间。返回首段等待最长的请求ID及其从 start 到 done 的总耗时毫秒，只输出二者，以英文逗号分隔，不带单位。\n0 R3 start\n3 R1 start\n8 R4 start\n9 R1 first\n11 R2 start\n14 R4 first\n24 R2 first\n' +
      (27 + i) + ' R2 done\n41 R3 first\n42 R4 done\n58 R1 done', 'R2,' + (16 + i)],
  }[type]
  return { prompt, expected, status, file }
}

// Separate the delivery SLO from the transport deadline. An already-dispatched
// response may drain past the SLO. Never retry it or overlap the next request.
const interval = 2500
const deliveryLimit = 60000
const transportLimit = 180000
const offset = Number(process.argv[3] ?? 0)
if (!Number.isInteger(offset) || offset < 0 || offset > 50) throw Error('Invalid offset')
const blocks = Number(process.argv[2] ?? 8)
if (!Number.isInteger(blocks) || blocks < 1 || blocks > 20) throw Error('Use 1–20 paired blocks')
const file = '.lmo/paired-' + Date.now() + '.jsonl'
mkdirSync('.lmo', { recursive: true })
console.log(file)
const modes = ['classic', 'adaptive'].map(strategy => {
  const pool = parsePool({ strategy, deadlineMs: transportLimit, endpoints, primary: { id: config[0].model, endpoint: endpoints[0].id },
    workers: [{ id: config[1].model, endpoint: endpoints[1].id, capabilities: ['read', 'analysis', 'code'] }] })
  const gw = gateway()
  gw.configure(pool)
  const tasks = new Tasks(gw)
  let trace
  const route = new LeadRoute(() => pool, gw, tasks, () => trace)
  return { strategy, route, tasks, bind: value => { trace = value } }
})
async function run(mode, pair, task, due) {
  const start = performance.now()
  const { prompt, expected, status, file } = sample(pair, task)
  const queue = Math.max(0, Math.round(start - due))
  const signal = AbortSignal.timeout(Math.max(1, transportLimit - queue))
  const trace = { session: mode.strategy + pair + task, turn: 1, startedAt: Date.now() - queue, signal,
    input: directInput(prompt), attempts: [], include: new Set() }
  mode.bind(trace)
  const messages = [{ role: 'user', content: [{ type: 'text', text: prompt }] }]
  const row = { strategy: mode.strategy, pair, task, time: new Date().toISOString(), queue, ok: false }
  try {
    if (queue >= deliveryLimit) {
      row.error = 'NOT_DISPATCHED'
      row.ms = queue
      row.attempts = []
      return row
    }
    for (let j = 0; j < (task === 'tool' ? 2 : 1); j++) {
      if (performance.now() - due >= deliveryLimit) { row.error = 'TIMEOUT'; break }
      const content = []
      let finish
      for await (const part of mode.route.stream({ provider: 'lmo', model: 'lmo', sessionId: trace.session,
        messages, tools: task === 'tool' ? [tool] : [], signal, temperature: 0, maxTokens: 1024 })) {
        if (part.type === 'block-end') content.push(part.block)
        if (part.type === 'finish') finish = part.reason.kind
      }
      const calls = content.filter(b => b.type === 'tool-call')
      if (task === 'tool' && !j) {
        if (finish !== 'tool-calls' || calls.length !== 1 || calls[0].name !== 'read'
          || JSON.parse(calls[0].arguments).path !== file) { row.error = 'INVALID_CALL'; break }
        messages.push({ role: 'assistant', content }, { role: 'tool', toolCallId: calls[0].id,
          content: [{ type: 'text', text: JSON.stringify({ status }) }] })
      } else {
        const result = content.filter(b => b.type === 'text').map(b => b.text).join('').trim().replace(/\s*,\s*/g, ',')
        row.ok = finish === 'stop' && !calls.length && result === expected
        if (!row.ok) row.error = 'ANSWER_MISMATCH'
      }
    }
  } catch (e) { row.error = signal.aborted ? 'TIMEOUT' : e.code ?? e.name }
  row.ms = Math.round(performance.now() - due)
  if (row.ms > deliveryLimit) { row.ok = false; row.error = 'TIMEOUT' }
  if (signal.aborted) row.error = 'TRANSPORT_TIMEOUT'
  row.attempts = trace.attempts.map(({ phase, step, thinking, responseModel, requestedModel, firstReasoningMs,
    firstTextMs, elapsedMs, usage, error }) => ({ phase, step, thinking, responseModel, requestedModel, firstReasoningMs,
    firstTextMs, elapsedMs, usage, error }))
  return row
}
for (let i = offset; i < blocks + offset; i++) {
  for (const mode of (i % 2 ? [...modes].reverse() : modes)) {
    const origin = performance.now()
    for (let n = 0; n < types.length; n++) {
      const due = origin + interval * n
      if (performance.now() < due) await sleep(due - performance.now())
      const task = types[(i + n) % types.length]
      const row = await run(mode, i, task, due)
      appendFileSync(file, JSON.stringify(row) + '\n')
      console.log(i, mode.strategy, row.task, row.ms, row.error ?? 'ok')
      if (['TRANSPORT_TIMEOUT', 'RATE_LIMIT', 'AUTH', 'TRANSPORT', 'ROUTE_QUARANTINED'].includes(row.error)) {
        throw Error('Stopped for safety. Keep incomplete blocks separate.')
      }
    }
    await sleep(1000)
  }
}
for (const mode of modes) mode.tasks.dispose()
