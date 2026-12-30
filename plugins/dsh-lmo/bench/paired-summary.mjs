import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

function quantile(xs, p) {
  return xs.sort((a, b) => a - b)[Math.ceil(p * xs.length) - 1]
}

export function summarizeTrial(rows) {
  const strategies = ['classic', 'adaptive']
  const blocks = [...new Set(rows.map(r => r.pair))].map(pair =>
    strategies.map(strategy => rows.filter(r => r.pair === pair && r.strategy === strategy)))
  if (!blocks.length || blocks.some(([a, b]) => a.length !== 5 || b.length !== 5 ||
    new Set(a.map(r => r.task)).size !== 5 || a.some((r, i) => r.task !== b[i].task))) {
    throw Error('Incomplete or mismatched blocks. Report separately.')
  }
  const successTime = r => r.ok ? r.ms : Infinity
  const p95 = list => quantile(list.map(successTime), .95)
  const fraction = list => list.filter(r => r.ok).length / list.length
  const describe = list => {
    const attempts = list.flatMap(r => r.attempts)
    const tools = list.filter(r => r.task === 'tool')
    const tails = tools.map(r => r.ok && r.attempts.length === 2 ? r.attempts[1].elapsedMs : Infinity)
    const worker = a => /qwen/i.test(a.responseModel ?? a.requestedModel)
    const tokens = attempts.map(a => a.usage?.totalTokens ?? a.usage?.inputTokens + a.usage?.outputTokens)
    return {
      scheduled: list.length, accepted: list.filter(r => r.ok).length,
      timeout: list.filter(r => r.error === 'TIMEOUT').length,
      skipped: list.filter(r => r.error === 'NOT_DISPATCHED').length,
      calls: attempts.length, qwen: attempts.filter(worker).length,
      tokens: tokens.every(Number.isFinite) ? tokens.reduce((s, t) => s + t, 0) : null,
      p50: quantile(list.map(successTime), .5), p95: p95(list), p99: quantile(list.map(successTime), .99),
      cappedMean: list.reduce((s, r) => s + Math.min(60000, successTime(r)), 0) / list.length,
      toolTailP50: quantile([...tails], .5), toolTailP95: quantile([...tails], .95),
      toolTailQwen: tools.filter(r => r.attempts[1] && worker(r.attempts[1])).length,
      byTask: Object.fromEntries([...new Set(list.map(r => r.task))].map(task => {
        const subset = list.filter(r => r.task === task)
        const service = subset.map(r => r.ok ? Math.max(0, r.ms - r.queue) : Infinity)
        return [task, { passed: subset.filter(r => r.ok).length, p95: p95(subset),
          serviceP50: quantile(service, .5), serviceP95: quantile(service, .95) }]
      })),
    }
  }
  const classic = describe(blocks.flatMap(b => b[0])), adaptive = describe(blocks.flatMap(b => b[1]))
  // Matched completed tasks are a secondary diagnostic only. Keep the
  // all-arrival denominator for qualification and tail metrics.
  const matched = blocks.flatMap(([a, b]) => a.map((r, i) => [r, b[i]]))
    .filter(pair => pair.every(r => r.ok))
  const subset = (pairs, duration) => strategies.map((strategy, i) => {
    const tasks = pairs.map(pair => pair[i])
    const times = tasks.map(duration)
    const tokens = tasks.flatMap(r => r.attempts.map(a => a.usage?.totalTokens ?? a.usage?.inputTokens + a.usage?.outputTokens))
    return { strategy, n: tasks.length, p50: quantile([...times], .5) ?? null,
      p95: quantile([...times], .95) ?? null,
      tokens: tokens.every(Number.isFinite) ? tokens.reduce((s, t) => s + t, 0) : null }
  })
  const matchedSuccess = subset(matched, r => r.ms)
  const matchedTool = subset(matched.filter(pair => pair.every(r => r.task === 'tool' && r.attempts.length === 2)),
    r => r.attempts[1].elapsedMs)
  let seed = 150
  const ratios = [], quality = []
  for (let k = 0; k < 5000; k++) {
    const sample = blocks.map(() => {
      seed = (Math.imul(1664525, seed) + 1013904223) >>> 0
      return blocks[Math.floor(seed / 4294967296 * blocks.length)]
    })
    const a = sample.flatMap(b => b[0]), b = sample.flatMap(b => b[1])
    ratios.push(Number.isFinite(p95(a)) && p95(a) > 0 ? p95(b) / p95(a) : Infinity)
    quality.push(fraction(b) - fraction(a))
  }
  return { classic, adaptive, matchedSuccess, matchedTool, ratioUpper95: quantile(ratios, .95), qualityDeltaLower95: quantile(quality, .05),
    pairedP95: blocks.map(([a, b]) => [a[0].pair, p95(a), p95(b)]) }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const rows = readFileSync(process.argv[2], 'utf8').trim().split(/\r?\n/).map(line => JSON.parse(line))
  console.log(JSON.stringify(summarizeTrial(rows), (_, v) => v === Infinity ? 'unreachable' : v, 2))
}
