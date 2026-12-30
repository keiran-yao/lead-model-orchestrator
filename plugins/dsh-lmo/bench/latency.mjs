// Compare isolated DSH profiles on the same scheduled arrivals.
// Never print task text, paths, credentials, tool output or conversation IDs.
import { createRequire } from 'node:module'
import { readFile } from 'node:fs/promises'
import { resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { runCell } from './concurrent.mjs'

function quantile(values, p) {
  return values.sort((a, b) => a - b)[Math.ceil(p * values.length) - 1]
}

export function observation(row, cap) {
  const { attempts = [], workers = [] } = row.trace
  const calls = [...attempts, ...workers]
  const complete = row.accepted && row.elapsedMs <= cap
  let tokens = 0
  for (const { usage } of calls) {
    const n = usage?.totalTokens ?? usage?.inputTokens + usage?.outputTokens
    if (!Number.isSafeInteger(n) || n < 0) { tokens = null; break }
    tokens += n
  }
  return { accepted: complete, elapsed: complete ? row.elapsedMs : null,
    timeout: !!row.timedOut || row.elapsedMs > cap || (!complete && calls.some(c => /TIMEOUT|DEADLINE/.test(c.error ?? ''))),
    tokens: calls.length ? tokens : null, extra: attempts.filter(a => ['read-failover', 'read-hedge'].includes(a.phase)).length }
}

export function summary(rows, cap) {
  if (!rows.length) throw new Error('No arrivals')
  const times = rows.map(r => r.elapsed ?? Infinity)
  const pct = p => {
    const value = quantile([...times], p)
    return Number.isFinite(value) ? value : null
  }
  return { arrivals: rows.length, accepted: rows.filter(r => r.accepted).length,
    timeouts: rows.filter(r => r.timeout).length, p95Ms: pct(.95), p99Ms: pct(.99),
    restrictedMeanMs: times.reduce((a, t) => a + Math.min(t, cap), 0) / rows.length,
    extra: rows.reduce((a, r) => a + r.extra, 0),
    tokens: rows.some(r => r.tokens === null) ? null : rows.reduce((a, r) => a + r.tokens, 0) }
}

export async function compare(Harness, config, samples) {
  const { modes, blocks = 4, intervalMs = 1000, deadlineMs = 90000, concurrency = 2, ...options } = config
  if (![blocks, intervalMs, deadlineMs, concurrency].every(n => Number.isSafeInteger(n) && n > 0)
      || !Array.isArray(samples) || !samples.length || samples.some(s => !s.id || !s.prompt || !s.expected)
      || concurrency > 16 || !modes?.classic?.stateDirectory) throw new Error('Invalid latency trial')
  const names = Object.keys(modes)
  if (names.length !== 2 || names.some(n => !['classic', 'adaptive', 'resilient', 'advanced'].includes(n))
      || new Set(names.map(n => resolve(modes[n].stateDirectory))).size !== 2) throw new Error('Use two distinct profiles')
  const pairs = []
  for (let i = 0; i < blocks; i++) {
    const pair = {}
    const order = Math.random() < .5 ? names : [...names].reverse()
    for (const name of order) {
      const cell = await runCell(Harness, options, modes[name], samples, concurrency, intervalMs)
      if (cell.results.some(row => row.trace.strategy !== name)) throw new Error('Unexpected profile strategy: ' + name)
      pair[name] = cell.results.map(row => observation(row, deadlineMs))
    }
    pairs.push(pair)
  }
  const candidate = names.find(n => n !== 'classic')
  const aggregate = (list, name) => summary(list.flatMap(pair => pair[name]), deadlineMs)
  const a = aggregate(pairs, 'classic'), b = aggregate(pairs, candidate)
  const ratios = [], quality = []
  for (let k = 0; k < 1000; k++) {
    const draw = pairs.map(() => pairs[Math.floor(Math.random() * pairs.length)])
    const x = aggregate(draw, 'classic'), y = aggregate(draw, candidate)
    ratios.push(x.p95Ms && y.p95Ms !== null ? y.p95Ms / x.p95Ms : Infinity)
    quality.push((y.accepted - x.accepted) / x.arrivals)
  }
  const upper = quantile(ratios, .95)
  return { candidate, blocks, intervalMs, deadlineMs, classic: a, experiment: b,
    improvement: a.p95Ms && b.p95Ms !== null ? 1 - b.p95Ms / a.p95Ms : null,
    ratioUpper95: Number.isFinite(upper) ? upper : null, qualityDeltaLower95: quantile(quality, .05),
    tokenRatio: a.tokens && b.tokens !== null ? b.tokens / a.tokens : null, pairs }
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const { sdkEntry, ...config } = JSON.parse(await readFile(process.argv[2], 'utf8'))
  const sdk = sdkEntry ? resolve(sdkEntry) : createRequire(resolve(config.dshBin)).resolve('@deepseek-ai/dsh-sdk-client')
  const { DeepSeekHarness } = await import(pathToFileURL(sdk).href)
  const samples = JSON.parse(await readFile(process.argv[3] ?? new URL('./concurrent-samples.json', import.meta.url), 'utf8'))
  console.log(JSON.stringify(await compare(DeepSeekHarness, config, samples), null, 2))
}
