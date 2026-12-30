import { createHash } from 'node:crypto'
import { closeSync, existsSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import type { Endpoint, Pool } from './config.ts'
import type { WireMessage } from './gateway.ts'
import type { TurnTrace } from './turn-history.ts'

export const routed = (pool?: Pool) => !!pool?.strategy && pool.strategy !== 'classic'
export const readTools = new Set(['read', 'grep', 'glob', 'list_directory', 'lmo_inspect_source'])

export function portable(messages: WireMessage[], tools?: { function: { name: string } }[]) {
  if (tools?.some(t => !readTools.has(t.function.name))) return false
  const pending = new Set<string>()
  const seen = new Set<string>()
  for (const m of messages) {
    // Never transfer private reasoning, dangling calls or write history across models.
    if (m.reasoning_content) return false
    if (m.role === 'tool') {
      if (!m.tool_call_id || !pending.delete(m.tool_call_id)) return false
      continue
    }
    if (pending.size) return false
    for (const call of m.tool_calls ?? []) {
      if (!call.id || seen.has(call.id) || !readTools.has(call.function.name)) return false
      pending.add(call.id)
      seen.add(call.id)
    }
  }
  return !pending.size
}

export function separate(primary: Endpoint, backup: Endpoint) {
  return !primary.independent && !!backup.independent
    && new URL(primary.baseURL).origin !== new URL(backup.baseURL).origin
    && !(primary.gatewayGroup && primary.gatewayGroup === backup.gatewayGroup)
    && !(primary.computeGroup && primary.computeGroup === backup.computeGroup)
}

type Account = { requests: number; tokens: number; turns: Record<string, 'ready' | 'spent'> }

// One durable bucket for serial retries AND hedges. Never refill on repeated steps,
// never refund an unobserved loser. A missing or damaged store disables speculation.
export class ExtraAttempts {
  private readonly seen = new WeakSet<TurnTrace>()
  constructor(private readonly directory?: string) {}

  private update(change: (ledger: Account) => boolean) {
    if (!this.directory) return false
    const path = join(this.directory, 'extra-attempts.json')
    let fd: number | undefined
    try {
      mkdirSync(this.directory, { recursive: true })
      fd = openSync(path + '.lock', 'wx', 0o600)
      const ledger: Account = existsSync(path) ? JSON.parse(readFileSync(path, 'utf8'))
        : { requests: 0, tokens: 0, turns: {} }
      if (![ledger.requests, ledger.tokens].every(v => Number.isSafeInteger(v) && v >= 0)
        || ledger.requests > 50 || !ledger.turns || !change(ledger)) return false
      writeFileSync(path + '.tmp', JSON.stringify(ledger), { mode: 0o600, flush: true })
      renameSync(path + '.tmp', path)
      return true
    } catch { return false }
    finally {
      if (fd !== undefined) {
        try { closeSync(fd); unlinkSync(path + '.lock') } catch { /* fail closed */ }
      }
    }
  }

  private key(turn: TurnTrace) {
    return createHash('sha256').update(JSON.stringify([turn.session, turn.turn])).digest('hex')
  }

  begin(pool: Pool, turn: TurnTrace) {
    if (!pool.baselineTokens || !pool.baselineRequests || this.seen.has(turn)
      || !['resilient', 'advanced'].includes(pool.strategy ?? '')) return
    this.seen.add(turn)
    const key = this.key(turn)
    this.update(account => {
      if (account.turns[key]) return false
      account.turns[key] = 'ready'
      account.requests = Math.min(50, account.requests + pool.baselineRequests!)
      account.tokens += Math.floor(pool.baselineTokens! / 20)
      return true
    })
  }

  reserve(turn: TurnTrace, upperBound: number) {
    if (!this.seen.has(turn) || !Number.isSafeInteger(upperBound) || upperBound < 1) return false
    const key = this.key(turn)
    return this.update(account => {
      if (account.turns[key] !== 'ready' || account.requests < 50 || account.tokens < upperBound) return false
      account.requests = 0
      account.tokens -= upperBound
      account.turns[key] = 'spent'
      return true
    })
  }
}

type Branch<T> = (signal: AbortSignal) => AsyncGenerator<T>

// Only the owning generator can yield to DSH. The original streams normally until
// its first event. Once two attempts overlap both must finish and validate privately.
export async function* guardedRead<T>(parent: AbortSignal, first: Branch<T>,
  fallback: (cause: unknown) => Branch<T> | undefined, hedge?: { delay: number; open: () => Branch<T> | undefined }) {
  parent.throwIfAborted()
  const lead = new AbortController()
  const other = new AbortController()
  const primary = first(AbortSignal.any([parent, lead.signal]))
  let timer: ReturnType<typeof setTimeout> | undefined
  let racing = false
  const drain = async (pending: Promise<IteratorResult<T>>, stream: AsyncGenerator<T>, loser: AbortController) => {
    const chunks: T[] = []
    for (let event = await pending; !event.done; event = await stream.next()) {
      parent.throwIfAborted()
      if (chunks.length >= 100_000) { await stream.return(undefined); throw new Error('LMO_STREAM_LIMIT') }
      chunks.push(event.value)
    }
    if (!chunks.length) throw new Error('Empty branch')
    return { chunks, loser }
  }
  try {
    const pending = primary.next()
    const wake = hedge && new Promise<null>(resolve => { timer = setTimeout(() => resolve(null), hedge.delay) })
    let item: IteratorResult<T> | null
    try {
      item = wake ? await Promise.race([pending, wake]) : await pending
      clearTimeout(timer)
      parent.throwIfAborted()
      if (!item) {
        const launch = hedge!.open()
        if (launch) {
          racing = true
          const backup = launch(AbortSignal.any([parent, other.signal]))
          const winner = await Promise.any([drain(pending, primary, other), drain(backup.next(), backup, lead)])
          parent.throwIfAborted()
          winner.loser.abort()
          for (const chunk of winner.chunks) { parent.throwIfAborted(); yield chunk }
          return
        }
        item = await pending
      }
    } catch (error) {
      parent.throwIfAborted()
      if (racing) throw error instanceof AggregateError ? error.errors[0] : error
      const retry = fallback(error)
      if (!retry) throw error
      lead.abort()
      yield* retry(AbortSignal.any([parent, other.signal]))
      return
    }
    // Committed. Never invoke fallback after this boundary, even for reasoning.
    parent.throwIfAborted()
    if (!item.done) { yield item.value; yield* primary }
  } finally {
    clearTimeout(timer)
    lead.abort()
    other.abort()
    if (!racing) await primary.return(undefined)
  }
}
