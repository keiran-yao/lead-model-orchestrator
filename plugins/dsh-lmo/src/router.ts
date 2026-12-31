import { randomUUID } from 'node:crypto'
import { readdirSync, closeSync, existsSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import { ROUTING_DEFAULTS, type Capability, type Endpoint, type Model, type Pool } from './config.ts'
import { identity } from './scheduling.ts'

export function terminalReason(reason: unknown) {
  return typeof reason === 'string' && ['stop', 'length', 'tool_calls', 'content_filter', 'function_call'].includes(reason)
}

export function refused(endpoint: Endpoint, status?: number) {
  return status === 400 || status === 401 || status === 403 || (status === 429 && endpoint.verified429Refusal === true)
}

export class GatewayError extends Error {
  constructor(readonly code: string, readonly status?: number, readonly retryAfter?: number, readonly detail?: string) {
    super(status ? `${code} (HTTP ${status})` : code)
  }
  get retryable() { return ['RATE_LIMIT', 'UPSTREAM', 'TRANSPORT', 'TIMEOUT', 'OUTPUT_TRUNCATED', 'OUTPUT_FORMAT'].includes(this.code) }
}

type Payload = { model?: string; messages?: unknown[]; tools?: unknown[]; max_tokens?: number; remainingMs?: number }

// A deliberately conservative cost proxy when an endpoint does not expose its tokenizer.
export function prefillCost(input: object) {
  const { messages = [], tools } = input as Payload
  return Buffer.byteLength(JSON.stringify({ messages, tools })) + 256 + 16 * messages.length
}

type Ledger = { balance: number; turns: string[] }
class TokenBank {
  private memory: Ledger = { balance: 0, turns: [] }
  constructor(private readonly directory?: string) {}

  // Reserve before sending. If the process exits, the outstanding upper bound stays charged.
  adjust(delta: number, turn?: string) {
    const update = (state: Ledger) => {
      if (!Array.isArray(state.turns) || !Number.isSafeInteger(state.balance)) throw new GatewayError('INVALID_LEDGER')
      if (turn && state.turns.includes(turn)) return
      if (state.balance + delta < 0 && delta < 0) throw new GatewayError('TOKEN_LIMIT')
      if (turn) state.turns = [...state.turns.slice(-4095), turn]
      state.balance += delta
    }
    if (!this.directory) return update(this.memory)
    mkdirSync(this.directory, { recursive: true })
    const file = join(this.directory, 'routing-tokens.json')
    const lock = file + '.lock'
    const fd = openSync(lock, 'wx')
    try {
      const state = existsSync(file) ? JSON.parse(readFileSync(file, 'utf8')) : { balance: 0, turns: [] }
      update(state)
      writeFileSync(file + '.tmp', JSON.stringify(state), { mode: 0o600, flush: true })
      renameSync(file + '.tmp', file)
    } finally {
      closeSync(fd)
      unlinkSync(lock)
    }
  }
}

type Sample = { at: number; first: number; elapsed: number; failed: boolean }
type Profile = { model: string; samples: Sample[]; fast: number; slow: number; streak: number }
type Group = {
  id: string; active: number; cap: number; until: number; prefill: number; quarantined: number
  successes: number; limit: number
}
type Permit = {
  groups: Group[]; cost: number; reserved: number; endpoint: Endpoint; profile: Profile
  requestId?: string; upstreamHash?: string; acceptedFinish?: boolean; answer?: boolean
  started?: number; first?: number; usage?: number; terminal?: boolean
}
const enabled = (pool?: Pool) => !!pool?.strategy && pool.strategy !== 'classic'
const same = (a: Model, b: Model) => a.id === b.id && a.endpoint === b.endpoint
const target = (pool: Pool, model: Model) => pool.endpoints.find(e => e.id === model.endpoint)!
const quantile = (values: number[], p: number) => values.sort((a, b) => a - b)[Math.ceil(p * values.length) - 1] ?? Infinity

export class Router {
  private pool?: Pool
  private readonly bank: TokenBank
  private readonly groups = new Map<string, Group>()
  private readonly routes = new Map<string, Profile>()
  private readonly waiters = new Set<() => void>()
  private active = 0
  private prefill = 0
  private quarantined = 0
  private dispatched = 0
  private switches = 0
  private throttles = 0
  private decisions = 0
  private hedgeAt = -Infinity

  private readonly live = new Set<string>()
  private readonly held = new Map<string, () => void>()
  private readonly journal?: string

  // Write before dispatch. Foreign live requests and process crashes both fail closed.
  // A shared state directory is the isolation boundary for non-classic traffic.
  private pendingCount() {
    return this.journal && existsSync(this.journal)
      ? readdirSync(this.journal).filter(file => file.endsWith('.json') && !this.live.has(file.slice(0, -5))).length : 0
  }

  checkPending() {
    if (this.quarantined || this.pendingCount())
      throw new GatewayError('ROUTE_QUARANTINED')
  }

  private persist(id: string, endpoint: Endpoint, upstreamHash?: string) {
    if (!this.journal) return
    mkdirSync(this.journal, { recursive: true })
    const file = join(this.journal, id + '.json')
    const data = JSON.stringify({ id, endpoint: identity(endpoint.baseURL), upstreamHash })
    if (!upstreamHash) writeFileSync(file, data, { flag: 'wx', mode: 0o600, flush: true })
    else {
      writeFileSync(file + '.tmp', data, { flag: 'wx', mode: 0o600, flush: true })
      renameSync(file + '.tmp', file)
    }
  }

  received(permit: Permit | undefined, headers: Headers) {
    const upstream = headers.get('x-request-id') || headers.get('request-id')
    if (permit?.requestId && upstream && upstream.length <= 256) {
      permit.upstreamHash = identity(upstream)
      this.persist(permit.requestId, permit.endpoint, permit.upstreamHash)
    }
  }

  // Only a trusted backend adapter can supply authoritative status. Never infer it
  // from elapsed time, client cancellation or an acknowledgement of receipt.
  async reconcile(id: string, endpoint: Endpoint, lookup: (localId: string) => Promise<{
    requestId: string; state: string
  }>) {
    if (!this.journal || !/^[a-f0-9-]{36}$/.test(id) || this.live.has(id)) return false
    const file = join(this.journal, id + '.json')
    if (!existsSync(file)) return false
    const record = JSON.parse(readFileSync(file, 'utf8'))
    if (record.id !== id || record.endpoint !== identity(endpoint.baseURL) || !record.upstreamHash) return false
    const result = await lookup(id)
    if (!result.requestId || identity(result.requestId) !== record.upstreamHash ||
      !['cancelled', 'completed', 'failed'].includes(result.state) || !existsSync(file)) return false
    unlinkSync(file)
    this.held.get(id)?.()
    this.held.delete(id)
    return true
  }

  constructor(directory?: string, private readonly now = () => performance.now()) {
    this.bank = new TokenBank(directory)
    if (directory) this.journal = join(directory, 'routing-pending')
  }

  configure(pool: Pool) { this.pool = pool }

  beginTurn(pool: Pool, id: string) {
    if (enabled(pool) && pool.baselineTokens) this.bank.adjust(Math.floor(pool.baselineTokens * 105 / 100), identity(id))
  }

  private resources(pool: Pool, endpoint: Endpoint) {
    const origin = new URL(endpoint.baseURL).origin
    const domains = [endpoint.gatewayGroup ?? origin, endpoint.computeGroup ?? (endpoint.independent ? origin : 'shared')]
    return domains.map((domain, i) => {
      const id = (i ? 'compute-' : 'gateway-') + identity(domain).slice(0, 16)
      const limit = endpoint.independent ? 1 : Math.min(2, pool.parallel)
      let group = this.groups.get(id)
      if (!group) {
        group = { id, active: 0, cap: limit, until: 0, prefill: 0, quarantined: 0, successes: 0, limit }
        this.groups.set(id, group)
      } else if (group.limit !== limit) {
        group.cap = Math.min(group.cap, limit)
        group.limit = limit
      }
      return group
    })
  }

  private profileKey(endpoint: Endpoint, model: string, kind: string, cost: number) {
    return identity(endpoint.baseURL, model, kind, String(cost < 4096 ? 0 : cost < 16384 ? 1 : 2))
  }

  private profile(endpoint: Endpoint, model: string, kind: string, cost: number) {
    const key = this.profileKey(endpoint, model, kind, cost)
    let route = this.routes.get(key)
    const cutoff = this.now() - 1_800_000
    if (!route || !route.samples.length || route.samples.at(-1)!.at < cutoff) {
      if (!route || route.samples.length) {
        route = { model, samples: [], fast: 0, slow: 0, streak: 0 }
        this.routes.set(key, route)
      }
    }
    route.samples = route.samples.filter(s => s.at >= cutoff)
    return route
  }

  select(pool: Pool, input: object, kind: Capability, excluded: Model[] = [], workerInput?: object) {
    const payload = input as Payload
    const primary = kind === 'read'
    const anchor = primary ? pool.primary : pool.workers[0]
    if (!enabled(pool)) return anchor
    const remaining = payload.remainingMs ?? pool.deadlineMs ?? ROUTING_DEFAULTS.deadlineMs
    if (remaining <= 0) throw new GatewayError('TIMEOUT')
    const choices = (primary ? [pool.primary, ...pool.workers] : pool.workers)
      .filter(model => !excluded.some(other => same(other, model)))
      .filter(model => primary && same(pool.primary, model) || (
        (!primary || pool.mode !== 'primary') &&
        (model.capabilities?.includes(kind) ?? !primary)))
      .map(model => ({ model, cost: prefillCost(primary && !same(pool.primary, model) && workerInput ? workerInput : input) }))
      .filter(({ model, cost }) => cost + (payload.max_tokens ?? 0) <= model.contextWindow)
      .map(({ model, cost }) => {
        const endpoint = target(pool, model)
        const groups = this.resources(pool, endpoint)
        const route = this.profile(endpoint, model.id, kind, cost)
        const blocked = groups.some(g => g.until > this.now() || g.active >= g.cap ||
          g.prefill + cost > (pool.prefillLimit ?? ROUTING_DEFAULTS.prefillLimit))
        const degraded = groups.some(g => g.cap < g.limit)
        const n = route.samples.length
        const enough = n >= 30
        const onTime = enough ? route.samples.filter(s => !s.failed && s.elapsed <= remaining).length / n : 0
        const p90 = enough ? quantile(route.samples.map(s => s.failed ? Infinity : s.elapsed), 0.9) : Infinity
        const failed = route.samples.at(-1)?.failed && this.now() - route.samples.at(-1)!.at < 30_000
        // A recent severe wait for an equal-or-smaller input is relevant to a
        // growing read continuation. Do not extrapolate a large-input prefill
        // stall to a smaller request, or carry this signal indefinitely.
        const comparable = primary ? [0, 4096, 16384].filter(bucket => bucket <= cost)
          .map(bucket => this.routes.get(this.profileKey(endpoint, model.id, kind, bucket))?.samples.at(-1))
          .filter((s): s is Sample => !!s && this.now() - s.at < 30_000) : []
        const last = comparable.reduce<Sample | undefined>((latest, next) => !latest || next.at > latest.at ? next : latest, route.samples.at(-1))
        const stalled = !!last && (last.first >= 5000 || last.elapsed >= 15000) && this.now() - last.at < 30_000
        return { model, blocked, degraded, failed: !!failed, stalled, enough, p90, onTime }
      })
    if (!choices.length) throw new GatewayError('NO_ELIGIBLE_MODEL')
    // Keep the healthy primary on ordinary reads. Exploration remains confined
    // to independent worker jobs, never as a quota for primary/worker traffic.
    const explore = !primary && ++this.decisions % 50 === 0 && !payload.tools?.length && remaining > 30_000
      ? choices.find(c => !same(c.model, choices[0].model) && !c.enough && !c.blocked && !c.degraded && !c.failed && !c.stalled)
      : undefined
    const best = explore ?? choices.reduce((a, b) => {
      if (a.blocked !== b.blocked) return a.blocked ? b : a
      if (a.degraded !== b.degraded) return a.degraded ? b : a
      if (a.failed !== b.failed) return a.failed ? b : a
      if (a.stalled !== b.stalled) return a.stalled ? b : a
      if (!a.enough || !b.enough) return a
      if (b.onTime >= a.onTime + 0.05 || (b.onTime >= a.onTime && b.p90 + 2000 < a.p90 && b.p90 < 0.85 * a.p90)) return b
      return a
    })
    if (!same(anchor, best.model)) this.switches++
    return best.model
  }

  hedgeDelay(pool: Pool, primary: Model, backup: Model, input: object, remainingMs: number) {
    if (pool.strategy !== 'advanced' || this.now() - this.hedgeAt < 30_000) return
    const a = target(pool, primary), b = target(pool, backup)
    if (a.independent || !b.independent || !a.cancelSafe || !b.cancelSafe || !backup.capabilities?.includes('read')) return
    const source = this.resources(pool, a), dest = this.resources(pool, b)
    if (source.some(g => g.cap < g.limit || g.until > this.now() || g.quarantined) ||
      dest.some(g => source.includes(g) || g.active || g.until > this.now())) return
    const cost = prefillCost(input)
    const base = this.profile(a, primary.id, 'read', cost).samples.filter(s => !s.failed)
    const alt = this.profile(b, backup.id, 'read', cost).samples
    if (base.length < 100 || alt.length < 100 || alt.at(-1)?.failed) return
    const h = quantile(base.map(s => s.first), 0.95)
    const delay = Math.floor(Math.min(h + Math.max(1000, h * 0.1), remainingMs - quantile(alt.map(s => s.failed ? Infinity : s.elapsed), 0.9) - 1000))
    if (delay <= 0) return
    const slow = base.filter(s => s.first >= delay)
    if (slow.length < 5) return
    const p = slow.filter(s => s.elapsed <= remainingMs).length / slow.length
    if (alt.filter(s => !s.failed && s.elapsed + delay <= remainingMs).length / alt.length >= p + 0.05) return delay
  }

  canHedge(pool: Pool, primary: Model, backup: Model, input: object, remainingMs: number) {
    if (this.hedgeDelay(pool, primary, backup, input, remainingMs) === undefined) return false
    this.hedgeAt = this.now()
    return true
  }

  async acquire(endpoint: Endpoint, input: object, signal: AbortSignal, kind?: Capability): Promise<Permit | undefined> {
    const pool = this.pool
    this.checkPending()
    if (!pool || !enabled(pool)) return
    const payload = input as Payload
    const cost = prefillCost(input)
    const maxCost = pool.prefillLimit ?? ROUTING_DEFAULTS.prefillLimit
    if (cost > maxCost) throw new GatewayError('PREFILL_LIMIT')
    const model = payload.model ?? ''
    const registered = [pool.primary, ...pool.workers].find(m => m.endpoint === endpoint.id && m.id === model)
    if (registered && cost + (payload.max_tokens ?? 0) > registered.contextWindow) throw new GatewayError('CONTEXT_LIMIT')
    const lead = model === pool.primary.id && endpoint.id === pool.primary.endpoint
    const role = kind ?? (payload.tools?.length ? (lead ? 'lead' : 'code') : lead ? 'read' : 'analysis')
    const groups = this.resources(pool, endpoint)
    const deadline = this.now() + (pool.deadlineMs ?? ROUTING_DEFAULTS.deadlineMs)
    for (;;) {
      signal.throwIfAborted()
      const now = this.now()
      this.checkPending()
      if (now >= deadline) throw new GatewayError('TIMEOUT')
      if (groups.every(g => g.active < g.cap && g.prefill + cost <= maxCost && g.until <= now)) break
      if (groups.some(g => g.quarantined >= g.cap)) throw new GatewayError('ROUTE_QUARANTINED')
      if (this.waiters.size >= 128) throw new GatewayError('QUEUE_LIMIT')
      const wakeAt = Math.max(...groups.map(g => g.until))
      await new Promise<void>(resolve => {
        const wake = () => {
          this.waiters.delete(wake)
          signal.removeEventListener('abort', wake)
          clearTimeout(timer)
          resolve()
        }
        const timer = setTimeout(wake, Math.ceil((wakeAt > now ? Math.min(wakeAt, deadline) : deadline) - now))
        this.waiters.add(wake)
        signal.addEventListener('abort', wake, { once: true })
      })
    }
    const reserved = pool.baselineTokens ? cost + (payload.max_tokens ?? 1024) : 0
    signal.throwIfAborted()
    if (reserved) this.bank.adjust(-reserved)
    for (const group of groups) {
      group.active++
      group.prefill += cost
    }
    this.active++
    this.prefill += cost
    return { groups, cost, reserved, endpoint, profile: this.profile(endpoint, model, role, cost) }
  }

  dispatch(permit?: Permit) {
    if (!permit) return
    this.checkPending()
    const id = randomUUID()
    this.persist(id, permit.endpoint)
    this.live.add(id)
    // Two processes may both have passed the first check. Publish our marker
    // first, then inspect the directory again before either can reach fetch.
    try { this.checkPending() }
    catch (error) {
      this.live.delete(id)
      if (this.journal) unlinkSync(join(this.journal, id + '.json'))
      throw error
    }
    permit.requestId = id
    this.dispatched++
    permit.started = this.now()
  }

  packet(permit: Permit | undefined, packet: any) {
    if (!permit) return
    const choice = packet?.choices?.[0]
    const part = choice?.delta ?? choice?.message
    if (part?.content?.trim?.() || part?.reasoning?.trim?.() || part?.reasoning_content?.trim?.() || part?.tool_calls?.length) {
      permit.first ??= this.now()
    }
    if (part?.content?.trim?.() || part?.tool_calls?.length) permit.answer = true
    if (choice?.finish_reason) {
      permit.terminal = terminalReason(choice.finish_reason)
      permit.acceptedFinish = ['stop', 'tool_calls'].includes(choice.finish_reason)
    }
    const usage = packet?.usage
    if (Number.isSafeInteger(usage?.prompt_tokens) && Number.isSafeInteger(usage?.completion_tokens)
      && usage.prompt_tokens >= 0 && usage.completion_tokens >= 0) permit.usage = usage.prompt_tokens + usage.completion_tokens
  }

  finish(permit: Permit | undefined, error?: unknown) {
    if (!permit) return
    const { groups, cost, reserved, endpoint, started, profile } = permit
    const at = this.now()
    const failure = error instanceof GatewayError ? error : undefined
    const rejected = refused(endpoint, failure?.status)
    const uncertain = started !== undefined && !permit.terminal && !rejected
    const healthy = !error && permit.acceptedFinish && permit.answer && permit.first !== undefined
    if (permit.requestId) this.live.delete(permit.requestId)
    if (started !== undefined) {
      const first = (permit.first ?? at) - started
      if (healthy) {
        profile.fast = profile.fast ? profile.fast * 0.7 + first * 0.3 : first
        profile.slow = profile.slow || first
        profile.streak = profile.fast > profile.slow * 1.5 ? profile.streak + 1 : 0
        if (!profile.streak) profile.slow = profile.slow * 0.95 + first * 0.05
      }
      if (healthy || failure || (error instanceof Error && error.name === 'TimeoutError')) {
        profile.samples.push({ at, first, elapsed: at - started, failed: !healthy })
        if (profile.samples.length > 200) profile.samples.shift()
      }
      const limited = failure?.code === 'RATE_LIMIT'
      const slow = healthy && profile.streak >= 3
      if (limited || slow || failure?.code === 'TIMEOUT' || (error instanceof Error && error.name === 'TimeoutError')) {
        this.throttles++
        for (const g of groups) {
          g.cap = Math.max(1, Math.floor(g.cap / 2))
          g.successes = 0
          if (limited) g.until = Math.max(g.until, at + (failure.retryAfter ?? 2500))
        }
      } else if (healthy) {
        for (const g of groups) {
          if (at >= g.until && g.cap < g.limit && !profile.streak && ++g.successes >= 10) {
            g.cap++
            g.successes = 0
          }
        }
      }
    }
    const release = () => {
      this.active--
      this.prefill -= cost
      if (uncertain) this.quarantined--
      for (const g of groups) {
        g.active--
        g.prefill -= cost
        if (uncertain) g.quarantined--
      }
      this.waiters.forEach(wake => wake())
    }
    if (uncertain) {
      this.quarantined++
      for (const g of groups) g.quarantined++
      this.waiters.forEach(wake => wake())
      if (this.journal && permit.requestId) this.held.set(permit.requestId, release)
    } else {
      release()
      if (this.journal && permit.requestId) unlinkSync(join(this.journal, permit.requestId + '.json'))
    }
    if (reserved && !uncertain) {
      const charged = started === undefined || rejected ? 0 : permit.usage ?? reserved
      if (charged !== reserved) this.bank.adjust(reserved - charged)
    }
  }

  // Presentation-only snapshot. Never acquire resources, mutate a profile,
  // read journal contents, probe a gateway, or influence routing decisions.
  healthSnapshot(pool?: Pool) {
    const now = this.now()
    const quarantined = Math.max(this.quarantined, this.pendingCount())
    const strategy = pool?.strategy ?? (pool ? 'classic' : undefined)
    return {
      strategy, quarantined, queued: this.waiters.size, active: this.active,
      models: (pool ? [pool.primary, ...pool.workers] : []).map((model, index) => {
        const endpoint = target(pool!, model)
        const origin = new URL(endpoint.baseURL).origin
        const domains = [endpoint.gatewayGroup ?? origin, endpoint.computeGroup ?? (endpoint.independent ? origin : 'shared')]
        const groups = domains.map((domain, i) => this.groups.get((i ? 'compute-' : 'gateway-') + identity(domain).slice(0, 16)))
          .filter((group): group is Group => !!group)
        const profiles = ['read', 'lead', 'analysis', 'code', 'direct'].flatMap(kind => [0, 4096, 16384].map(cost =>
          this.routes.get(this.profileKey(endpoint, model.id, kind, cost)))).filter((profile): profile is Profile => !!profile)
        const buckets = profiles.map(profile => profile.samples.filter(sample => sample.at > now - 1_800_000 && sample.at <= now))
        const fresh = buckets.flatMap(samples => samples.slice(-1)).filter(sample => now - sample.at < 30_000)
        const last = fresh.filter(sample => !sample.failed).sort((a, b) => b.at - a.at)[0]
        const samples = Math.max(0, ...buckets.map(bucket => bucket.length))
        const enough = buckets.some(bucket => bucket.length >= 30 && bucket.at(-1) &&
          !bucket.at(-1)!.failed && now - bucket.at(-1)!.at < 30_000)
        const state = quarantined ? 'quarantine'
          : strategy === 'classic' ? 'unknown'
          : fresh.some(sample => sample.first >= 5000 || sample.elapsed >= 15000) ? 'severe'
          : groups.some(group => group.until > now) ? 'congested'
          : groups.some(group => group.cap < group.limit) || fresh.some(sample => sample.failed) ? 'degraded'
          : enough ? 'healthy' : 'unknown'
        return { model: model.id, role: index === 0 ? 'lead' : 'worker', state, samples: strategy === 'classic' ? 0 : samples,
          ...(strategy !== 'classic' && last && Number.isFinite(last.first) && last.first >= 0 ? { firstMs: Math.round(last.first) } : {}) }
      }),
    }
  }


  stats() {
    const now = this.now()
    return { active: this.active, queued: this.waiters.size, quarantined: Math.max(this.quarantined, this.pendingCount()), prefill: this.prefill,
      dispatched: this.dispatched, switches: this.switches, throttles: this.throttles,
      groups: [...this.groups.values()].map(g => ({ id: g.id, active: g.active, cap: g.cap, prefill: g.prefill,
        quarantined: g.quarantined, cooldownMs: Math.ceil(Math.max(0, g.until - now)) })),
      routes: [...this.routes.values()].map(p => {
        const samples = p.samples.filter(s => s.at > now - 1_800_000 && !s.failed)
        return { model: p.model, samples: samples.length, firstMs: Math.round(p.fast),
          elapsedMs: samples.length ? Math.round(quantile(samples.map(s => s.elapsed), 0.9)) : 0 }
      }) }
  }
}
