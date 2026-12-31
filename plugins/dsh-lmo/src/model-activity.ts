import { modelIdFrom, usageFrom } from './gateway.ts'

export type ModelUsage = NonNullable<ReturnType<typeof usageFrom>>
export type ModelCallCount = { model: string; count: number; requestMs?: number; averageRate?: number; estimated?: boolean }
type Role = 'lead' | 'worker' | 'standalone'
type DisplayCall = { model: string; count: number; requestMs: number; rate?: number; estimated?: boolean; tokens?: number }

const windowMs = 3000
const displayFreshMs = 300_000
const displaySlowFirstMs = 5_000
type PassiveState = 'observed-ok' | 'observed-slow' | 'observed-busy' | 'observed-error' | 'observed-truncated' | 'observed-unconfirmed' | 'waiting' | 'observing' | 'stale'
type PassiveCall = { model: string; state: PassiveState; at: number; firstMs?: number }
type EndEvidence = { error?: string; outcome?: string; finishReason?: string }

class ModelStream {
  private gatewayCount?: number
  private firstCounterAt?: number
  private lastCounterAt?: number
  private firstOutputAt?: number
  private terminalReason?: string
  private terminalCount = 0
  private lastOutputAt?: number
  private longestOutputGap = 0
  private estimatedTokens = 0
  private gatewaySamples: { time: number; count: number }[] = []
  private estimates: { time: number; count: number }[] = []
  dispatchedAt?: number
  endedAt?: number
  model: string
  usage?: ModelUsage

  constructor(readonly role: Role, readonly requestedModel: string) { this.model = requestedModel }

  observe(packet: any, time: number) {
    this.trim(time)
    this.model = modelIdFrom(packet?.model) ?? this.model
    this.usage = usageFrom(packet?.usage) ?? this.usage
    const output = packet?.usage?.completion_tokens
    if (Number.isSafeInteger(output) && output >= 0 && (this.gatewayCount === undefined || output > this.gatewayCount)) {
      this.firstCounterAt ??= time
      this.lastCounterAt = time
      if (this.gatewayCount !== undefined) this.gatewaySamples.push({ time, count: output - this.gatewayCount })
      else this.gatewaySamples.push({ time, count: 0 })
      this.gatewayCount = output
    }
    const choices = packet?.choices
    if (Array.isArray(choices)) for (const choice of choices) {
      if (typeof choice?.finish_reason === 'string' && choice.finish_reason) {
        this.terminalReason = choice.finish_reason
        this.terminalCount++
      }
    }
    const delta = packet?.choices?.[0]?.delta
    if (!delta) return
    const text = [delta.content, delta.reasoning_content ?? delta.reasoning,
      ...(Array.isArray(delta.tool_calls) ? delta.tool_calls.map((call: any) => call.function?.arguments) : [])]
      .filter(value => typeof value === 'string').join('')
    if (!text) return
    let units = 0
    for (const char of text) units += char.length > 1 || char.charCodeAt(0) >= 0x2e80 ? 1 : 0.25
    this.firstOutputAt ??= time
    if (this.lastOutputAt !== undefined) this.longestOutputGap = Math.max(this.longestOutputGap, time - this.lastOutputAt)
    this.lastOutputAt = time
    this.estimatedTokens += units
    this.estimates.push({ time, count: units })
  }

  passive(now: number, evidence?: EndEvidence): PassiveCall {
    const firstMs = this.firstOutputAt === undefined || this.dispatchedAt === undefined ? undefined
      : Math.max(0, this.firstOutputAt - this.dispatchedAt)
    let state: PassiveState
    const buffered = this.terminalCount === 0 && firstMs === undefined && evidence?.finishReason !== undefined
    const terminal = buffered ? evidence?.finishReason : this.terminalReason
    const slow = Math.max(firstMs ?? 0, this.longestOutputGap, this.lastOutputAt === undefined ? 0 : now - this.lastOutputAt,
      buffered ? now - (this.dispatchedAt ?? now) : 0) >= displaySlowFirstMs
    if (evidence === undefined) {
      state = slow || (firstMs === undefined && now - (this.dispatchedAt ?? now) >= displaySlowFirstMs)
        ? 'observed-slow' : firstMs === undefined ? 'waiting' : 'observing'
    } else if (evidence.outcome === 'unknown' || ['LMO_UPSTREAM_UNKNOWN', 'UNCONFIRMED'].includes(evidence.error ?? '')) state = 'observed-unconfirmed'
    else if (evidence.error === 'RATE_LIMIT' || evidence.error === 'HTTP_429') state = 'observed-busy'
    else if (terminal === 'length' || /TRUNCATED/.test(evidence.error ?? '')) state = 'observed-truncated'
    else if (evidence.error) state = 'observed-error'
    else if ((!buffered && (this.terminalCount !== 1 || firstMs === undefined)) || !['stop', 'tool_calls'].includes(terminal ?? '')) state = 'observed-unconfirmed'
    else state = slow ? 'observed-slow' : 'observed-ok'
    return { model: this.requestedModel, state, at: now, ...(firstMs === undefined ? {} : { firstMs }) }
  }

  generation() {
    const start = this.firstOutputAt ?? this.firstCounterAt
    const end = this.lastOutputAt ?? this.lastCounterAt
    if (start === undefined || end === undefined || end - start < 500) return undefined
    const reported = (this.lastCounterAt ?? -Infinity) >= end ? this.gatewayCount : undefined
    return { ms: end - start, tokens: reported ?? this.estimatedTokens, estimated: reported === undefined }
  }

  private trim(now: number) {
    this.gatewaySamples = this.gatewaySamples.filter(sample => now - sample.time <= windowMs)
    this.estimates = this.estimates.filter(sample => now - sample.time <= windowMs)
  }

  snapshot(now: number) {
    this.trim(now)
    const exact = this.gatewaySamples.length > 1
    const samples = exact ? this.gatewaySamples : this.estimates
    const span = now - (samples[0]?.time ?? now)
    const rate = samples.length > 1 && span >= 500
      ? samples.slice(1).reduce((sum, point) => sum + point.count, 0) / (span / 1000) : undefined
    return { role: this.role, model: this.model, rate, estimated: !exact }
  }
}

export class ModelActivity {
  private readonly sessions = new Map<string, Set<ModelStream>>()
  private readonly turns = new Map<string, { turn: number; requests: ModelStream[] }>()
  private readonly completed = new Map<string, DisplayCall[]>()
  private readonly passiveCompleted = new Map<string, Map<string, PassiveCall>>()

  constructor(private readonly now: () => number = () => performance.now()) {}

  startTurn(session: string, turn: number) {
    if (this.turns.get(session)?.turn === turn) return
    this.turns.set(session, { turn, requests: [] })
  }

  finishTurn(session: string, turn: number): ModelCallCount[] {
    const ledger = this.turns.get(session)
    if (!ledger || ledger.turn !== turn) return []
    this.turns.delete(session)
    const endedAt = this.now()
    const totals = new Map<string, { count: number; requestMs: number; ms: number; tokens: number; estimated: boolean }>()
    for (const stream of ledger.requests) {
      const total = totals.get(stream.model) ?? { count: 0, requestMs: 0, ms: 0, tokens: 0, estimated: false }
      total.count++
      total.requestMs += Math.max(0, (stream.endedAt ?? endedAt) - stream.dispatchedAt!)
      const sample = stream.generation()
      if (sample) {
        total.ms += sample.ms
        total.tokens += sample.tokens
        total.estimated ||= sample.estimated
      }
      totals.set(stream.model, total)
    }
    const calls = [...totals].map(([model, { count, requestMs, ms, tokens, estimated }]) =>
      ({ model, count, requestMs, ...(ms > 0 ? { averageRate: tokens * 1000 / ms, estimated } : {}) }))
    // Only completed LMO turn call metadata, bounded per live process; never
    // retain conversation or tool text and never make it a routing signal.
    if (calls.length) {
      this.completed.delete(session)
      this.completed.set(session, this.displayCalls(ledger.requests, endedAt, calls))
      while (this.completed.size > 128) this.completed.delete(this.completed.keys().next().value!)
    }
    return calls
  }

  discardTurn(session: string) {
    this.turns.delete(session)
    this.completed.delete(session)
    this.passiveCompleted.delete(session)
  }

  private displayCalls(requests: ModelStream[], now: number, completed?: ModelCallCount[]): DisplayCall[] {
    const totals = new Map<string, { count: number; requestMs: number; tokens: number; known: boolean }>()
    for (const stream of requests) {
      const row = totals.get(stream.model) ?? { count: 0, requestMs: 0, tokens: 0, known: true }
      row.count++
      row.requestMs += Math.max(0, (stream.endedAt ?? now) - stream.dispatchedAt!)
      const tokens = stream.usage?.totalTokens
      if (typeof tokens === 'number' && Number.isSafeInteger(tokens) && tokens >= 0) row.tokens += tokens
      else row.known = false
      totals.set(stream.model, row)
    }
    return [...totals].map(([model, row]) => {
      const call = completed?.find(item => item.model === model)
      return { model, count: row.count, requestMs: row.requestMs, ...(row.known ? { tokens: row.tokens } : {}),
        ...(call?.averageRate !== undefined && Number.isFinite(call.averageRate) && call.averageRate > 0
          ? { rate: call.averageRate, estimated: !!call.estimated } : {}) }
    })
  }

  recentForSession(session: string) {
    return (this.completed.get(session) ?? []).map(row => ({ ...row }))
  }

  observedForSession(session: string) {
    return this.displayCalls(this.turns.get(session)?.requests ?? [], this.now())
  }

  begin(session: string | undefined, role: Role, model: string) {
    const stream = new ModelStream(role, model)
    const ledger = session && role !== 'standalone' ? this.turns.get(session) : undefined
    let current: Set<ModelStream> | undefined
    return {
      dispatched: () => {
        if (!session || current) return
        current = this.sessions.get(session) ?? new Set<ModelStream>()
        current.add(stream)
        this.sessions.set(session, current)
        stream.dispatchedAt = this.now()
        ledger?.requests.push(stream)
      },
      observe: (packet: unknown) => stream.observe(packet, this.now()),
      end: (evidence: EndEvidence = {}) => {
        if (session && current && stream.endedAt === undefined) {
          stream.endedAt = this.now()
          // Display only: the normal routing, usage and isolation paths are unchanged.
          // Cancellation is not a new model health observation.
          if (role !== 'standalone' && (evidence.outcome === 'unknown' || !['CANCELLED', 'LMO_REPORT_REPLACED'].includes(evidence.error ?? ''))) {
            const rows = this.passiveCompleted.get(session) ?? new Map<string, PassiveCall>()
            const row = stream.passive(stream.endedAt, evidence)
            rows.delete(model)
            rows.set(model, row)
            while (rows.size > 16) rows.delete(rows.keys().next().value!)
            this.passiveCompleted.delete(session)
            this.passiveCompleted.set(session, rows)
            while (this.passiveCompleted.size > 128) this.passiveCompleted.delete(this.passiveCompleted.keys().next().value!)
          }
        }
        current?.delete(stream)
        if (session && current?.size === 0 && this.sessions.get(session) === current) this.sessions.delete(session)
        return stream.usage
      },
    }
  }

  passiveHealth(session: string) {
    const now = this.now()
    const result = new Map<string, PassiveCall>()
    for (const row of this.passiveCompleted.get(session)?.values() ?? []) {
      result.set(row.model, { ...row, state: now - row.at > displayFreshMs ? 'stale' : row.state })
    }
    for (const stream of this.sessions.get(session) ?? []) {
      if (stream.role === 'standalone' || stream.endedAt !== undefined) continue
      const row = stream.passive(now)
      const previous = result.get(row.model)
      if (previous?.state === 'observed-slow' && previous.at === now) continue
      result.set(row.model, row)
    }
    return [...result.values()].map(({ at, ...row }) => ({ ...row, ageMs: Math.max(0, now - at) }))
  }

  forSession(session: string) {
    return [...(this.sessions.get(session) ?? [])].map(stream => stream.snapshot(this.now()))
  }
}
