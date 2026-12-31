import { GatewayError, Router, refused, terminalReason } from './router.ts'
export { GatewayError } from './router.ts'
import type { Capability, Pool, Model } from './config.ts'
import { PROTOCOL, type Endpoint } from './config.ts'

export type WireCall = { id: string; type: 'function'; function: { name: string; arguments: string } }
export type WireMessage = {
  role: 'system' | 'user' | 'assistant' | 'tool'
  content: string | null
  tool_call_id?: string
  reasoning_content?: string
  tool_calls?: WireCall[]
}
export type Tool = { type: 'function'; function: { name: string; description: string; parameters: object } }
export type Credentials = (endpoint: Endpoint) => Promise<string>
export type ModelPacketObserver = (packet: unknown) => void

// A length stop confirms termination, but cannot certify a complete answer.
function checkQwenFinish(model: string, reason: unknown) {
  if (reason === 'length' && /qwen/i.test(model)) throw new GatewayError('LMO_OUTPUT_TRUNCATED')
}

// Classic requests have no router permit. Track dispatch independently so a
// local abort or broken response cannot be mistaken for a safe retry.
function dispatchFailure(endpoint: Endpoint, sent: boolean, terminal: boolean, error: unknown) {
  const status = error instanceof GatewayError ? error.status : undefined
  return sent && !terminal && !refused(endpoint, status)
    ? new GatewayError('LMO_UPSTREAM_UNKNOWN', status,
      error instanceof GatewayError ? error.retryAfter : undefined,
      error instanceof GatewayError ? error.detail : undefined)
    : error
}

// Slow reasoning can still be healthy. Measure inactivity separately from total request time.
export function progressBudget(parent?: AbortSignal, idleMs = 120_000, totalMs = 900_000) {
  const idle = new AbortController()
  const total = AbortSignal.timeout(totalMs)
  const signal = AbortSignal.any(parent ? [parent, idle.signal, total] : [idle.signal, total])
  let timer: ReturnType<typeof setTimeout> | undefined
  const close = () => clearTimeout(timer)
  const progress = () => {
    close()
    if (!signal.aborted) {
      timer = setTimeout(() => idle.abort(new DOMException('No stream data received', 'TimeoutError')), idleMs)
      timer.unref()
    }
  }
  progress()
  return { signal, progress, close, expired: () => total.aborted, timedOut: () => idle.signal.aborted || total.aborted }
}

// Never pass through a provider's error text, parameters, headers or prompt.
async function refusalKind(reply: Response) {
  const reader = reply.body?.getReader()
  if (!reader) return 'UNKNOWN'
  const timeout = AbortSignal.timeout(200)
  const cancel = () => { void reader.cancel().catch(() => {}) }
  timeout.addEventListener('abort', cancel, { once: true })
  try {
    const decoder = new TextDecoder()
    let bytes = 0, text = ''
    while (!timeout.aborted) {
      const { value, done } = await reader.read()
      if (done) break
      bytes += value.byteLength
      if (bytes > 8192) return 'UNKNOWN'
      text += decoder.decode(value, { stream: true })
    }
    if (timeout.aborted) return 'UNKNOWN'
    const error = JSON.parse(text + decoder.decode())?.error
    for (const code of [error?.code, error?.type]) {
      if (['invalid_request_error', 'unsupported_parameter', 'invalid_tool_calls',
        'invalid_tool_call_id', 'context_length_exceeded', 'invalid_request'].includes(code)) return code
    }
  } catch { /* Diagnostic failure cannot change the HTTP refusal. */ }
  finally { timeout.removeEventListener('abort', cancel); cancel() }
  return 'UNKNOWN'
}

export class Gateway {
  readonly router: Router
  configure(pool: Pool) { this.router.configure(pool) }
  beginTurn(pool: Pool, id: string) { this.router.beginTurn(pool, id) }
  stats() { return this.router.stats() }
  select(pool: Pool, payload: object, kind: Capability, excluded?: Model[], workerPayload?: object) {
    return this.router.select(pool, payload, kind, excluded, workerPayload)
  }

  constructor(private readonly credential: Credentials, private readonly fetcher: typeof fetch = fetch,
    private readonly attribution: () => Record<string, string> = () => ({}), directory?: string) { this.router = new Router(directory) }

  async request(endpoint: Endpoint, route: string, signal: AbortSignal, payload?: object, draftKey?: string, onDispatch?: () => void,
    permit?: Awaited<ReturnType<Router['acquire']>>) {
    if (endpoint.protocol !== PROTOCOL) throw new GatewayError('UNSUPPORTED_PROTOCOL')
    const key = draftKey || await this.credential(endpoint)
    if (!key) throw new GatewayError('MISSING_CREDENTIAL')
    signal.throwIfAborted()
    const body = payload ? JSON.stringify(payload) : undefined
    let reply: Response
    try {
      if (payload && !permit) this.router.checkPending()
      onDispatch?.()
      reply = await this.fetcher(endpoint.baseURL + route, {
        method: payload ? 'POST' : 'GET', redirect: 'error', signal,
        headers: { ...this.attribution(), ...(permit?.requestId ? { 'X-Client-Request-Id': permit.requestId } : {}), Authorization: `Bearer ${key}`, ...(payload ? { 'Content-Type': 'application/json' } : {}) },
        body,
      })
    } catch (error) {
      if (error instanceof GatewayError) throw error
      signal.throwIfAborted()
      throw new GatewayError('TRANSPORT')
    }
    this.router.received(permit, reply.headers)
    if (reply.ok) return reply
    const detail = reply.status === 400 && permit ? await refusalKind(reply) : undefined
    if (!detail) void reply.body?.cancel().catch(() => {})
    const status = reply.status
    const seconds = Number(reply.headers.get('retry-after'))
    throw new GatewayError(status === 429 ? 'RATE_LIMIT' : status === 401 || status === 403 ? 'AUTH'
      : status === 408 ? 'TIMEOUT' : status >= 500 ? 'UPSTREAM' : 'BAD_REQUEST',
    status, Number.isFinite(seconds) && seconds > 0 ? seconds * 1000 : undefined, detail)
  }

  async models(endpoint: Endpoint, signal: AbortSignal, key?: string): Promise<string[]> {
    const reply = await this.request(endpoint, '/models', signal, undefined, key)
    const body = await reply.json()
    if (!Array.isArray(body?.data)) throw new GatewayError('BAD_OUTPUT')
    return [...new Set<string>(body.data.map((row: any) => row?.id)
      .filter((id: unknown) => typeof id === 'string' && id.length > 0 && id.length <= 200))].slice(0, 500)
  }

  async complete(endpoint: Endpoint, model: string, messages: WireMessage[], signal: AbortSignal, options: {
    tools?: Tool[]; maxTokens?: number; key?: string; toolChoice?: object; thinking?: boolean
    onUsage?: (usage: unknown, responseModel?: string) => void
    onProgress?: () => void
    onPacket?: ModelPacketObserver
    onDispatch?: () => void
  } = {}): Promise<{ message: WireMessage; usage?: any; finishReason?: string; responseModel?: string }> {
    const payload = {
      model, messages, max_tokens: options.maxTokens ?? 1024,
      ...(options.tools?.length ? { tools: options.tools } : {}),
      ...(options.toolChoice ? { tool_choice: options.toolChoice } : {}),
      ...(options.thinking === undefined ? {} : { chat_template_kwargs: { enable_thinking: options.thinking } }),
      ...(options.onProgress ? { stream: true, stream_options: { include_usage: true } } : {}),
    }
    const permit = await this.router.acquire(endpoint, payload, signal)
    let sent = false, terminal = false
    let failure: unknown
    try {
      const reply = await this.request(endpoint, '/chat/completions', signal, payload, options.key, () => {
        this.router.dispatch(permit)
        options.onDispatch?.()
        sent = true
      }, permit)
      if (options.onProgress && reply.headers.get('content-type')?.includes('text/event-stream')) {
        let content = '', reasoning = '', finishReason: string | undefined, usage: unknown, responseModel: string | undefined
        const calls = new Map<number, WireCall>()
        try {
          for await (const packet of this.packets(reply, permit)) {
            this.router.packet(permit, packet)
            terminal ||= terminalReason(packet.choices?.[0]?.finish_reason)
            options.onPacket?.(packet)
            responseModel = modelIdFrom(packet.model) ?? responseModel
            usage = packet.usage ?? usage
            const choice = packet.choices?.[0]
            const delta = choice?.delta
            if (choice?.finish_reason) finishReason = choice.finish_reason
            if (!delta) continue
            const text = delta.content
            const thought = delta.reasoning_content ?? delta.reasoning
            if (typeof text === 'string') content += text
            if (typeof thought === 'string') reasoning += thought
            if (text || thought || delta.tool_calls?.length) options.onProgress()
            for (const part of delta.tool_calls ?? []) {
              const index = part.index ?? 0
              let call = calls.get(index)
              if (!call) {
                call = { id: '', type: 'function', function: { name: '', arguments: '' } }
                calls.set(index, call)
              }
              if (typeof part.id === 'string' && part.id) call.id = part.id
              if (typeof part.function?.name === 'string') call.function.name += part.function.name
              if (typeof part.function?.arguments === 'string') call.function.arguments += part.function.arguments
            }
          }
        } finally { options.onUsage?.(usage, responseModel) }
        const tool_calls = [...calls].sort(([a], [b]) => a - b).map(([, call]) => call)
        if (!terminal || (permit && !permit.terminal)) throw new GatewayError('TRANSPORT')
        // Buffered text callers inspect finishReason for their bounded recovery.
        // A partial tool call must never reach those callers.
        if (tool_calls.length) checkQwenFinish(model, finishReason)
        if (tool_calls.some(call => !call.id || !call.function.name)) throw new GatewayError('BAD_OUTPUT')
        return { message: { role: 'assistant', content: content || null,
          ...(reasoning ? { reasoning_content: reasoning } : {}), ...(tool_calls.length ? { tool_calls } : {}) },
        usage, finishReason, responseModel }
      }
      const body = await reply.json()
      this.router.packet(permit, body)
      terminal = terminalReason(body?.choices?.[0]?.finish_reason)
      if (permit && !permit.terminal) throw new GatewayError('BAD_OUTPUT')
      options.onPacket?.({ model: body?.model, usage: body?.usage })
      const responseModel = modelIdFrom(body?.model)
      options.onUsage?.(body?.usage, responseModel)
      const choice = body?.choices?.[0]
      const message = choice?.message
      if (!options.onProgress || message?.tool_calls?.length || typeof message?.content !== 'string') {
        checkQwenFinish(model, choice?.finish_reason)
      }
      if (!message || (typeof message.content !== 'string' && !Array.isArray(message.tool_calls))) {
        throw new GatewayError('BAD_OUTPUT')
      }
      return { message, usage: body.usage, finishReason: choice.finish_reason, responseModel }
    } catch (error) {
      failure = error
      throw dispatchFailure(endpoint, sent, permit?.terminal ?? terminal, error)
    }
    finally { this.router.finish(permit, failure) }
  }

  async *stream(endpoint: Endpoint, payload: object, signal: AbortSignal, key?: string, onDispatch?: () => void, kind?: Capability,
    validateTerminal?: () => void, adapterRejection?: () => unknown,
    receipt?: (info: { requestId?: string; upstreamHash?: string; outcome: string; httpStatus?: number }) => void) {
    const permit = await this.router.acquire(endpoint, payload, signal, kind)
    const model = (payload as { model?: string }).model ?? ''
    let truncated = false
    const qwen = /qwen/i.test(model)
    let sent = false, terminal = false
    let failure: unknown
    try {
      const reply = await this.request(endpoint, '/chat/completions', signal,
        { ...payload, stream: true, stream_options: { include_usage: true } }, key, () => {
          this.router.dispatch(permit)
          onDispatch?.()
          sent = true
        }, permit)
      for await (const packet of this.packets(reply, permit)) {
        this.router.packet(permit, packet)
        terminal ||= terminalReason(packet.choices?.[0]?.finish_reason)
        truncated ||= packet.choices?.[0]?.finish_reason === 'length'
        // Drain usage and any malformed tail before classifying the terminal.
        // Never publish a tool fragment from the truncating packet.
        if (qwen && truncated && packet.choices?.length) {
          if (packet.usage) yield { ...packet, choices: [] }
          continue
        }
        yield packet
      }
      if (!terminal || (permit && !permit.terminal)) throw new GatewayError('TRANSPORT')
      if (truncated) checkQwenFinish(model, 'length')
      // A wire-level terminal can still be rejected by the routed adapter.
      // Validate while the permit is live, so a rejected result cannot train healthy latency.
      validateTerminal?.()
    } catch (error) {
      failure = error
      throw dispatchFailure(endpoint, sent, permit?.terminal ?? terminal, error)
    }
    finally {
      const error = failure ?? adapterRejection?.()
      this.router.finish(permit, error)
      if (sent) {
        const httpStatus = error instanceof GatewayError ? error.status : undefined
        receipt?.({ requestId: permit?.requestId, upstreamHash: permit?.upstreamHash, httpStatus,
          outcome: (permit?.terminal ?? terminal) ? 'terminal' : refused(endpoint, httpStatus) ? 'refused' : 'unknown' })
      }
    }
  }

  private async *packets(reply: Response, permit?: Awaited<ReturnType<Router['acquire']>>) {
    if (!reply.body) throw new GatewayError('BAD_OUTPUT')
    const reader = reply.body.getReader()
    const decoder = new TextDecoder()
    let buffer = ''
    let finished = false
    try {
      while (true) {
        const { done, value } = await reader.read().catch(() => {
          if (finished && !permit) return { done: true, value: undefined }
          throw new GatewayError('TRANSPORT', undefined, undefined, 'STREAM_READ_FAILED')
        })
        buffer += done ? decoder.decode() + '\n' : decoder.decode(value, { stream: true })
        if (buffer.length > 1_048_576) throw new GatewayError('BAD_OUTPUT')
        let newline
        while ((newline = buffer.indexOf('\n')) >= 0) {
          const line = buffer.slice(0, newline).trim()
          buffer = buffer.slice(newline + 1)
          if (!line.startsWith('data:')) continue
          const content = line.slice(5).trim()
          if (content === '[DONE]') return
          if (!content) continue
          let packet
          try { packet = JSON.parse(content) } catch { throw new GatewayError('BAD_OUTPUT') }
          if (packet.error) throw new GatewayError('UPSTREAM')
          if (permit && finished && packet.choices?.length) throw new GatewayError('BAD_OUTPUT')
          if (packet.choices?.some((choice: any) => choice.finish_reason)) finished = true
          yield packet
        }
        if (done) break
      }
      if (!finished) throw new GatewayError('TRANSPORT', undefined, undefined, 'STREAM_ENDED_WITHOUT_TERMINAL')
    } catch (error) {
      // A malformed tail is not a validated end of stream, even after finish_reason.
      if (permit) permit.terminal = false
      throw error
    } finally {
      await reader.cancel().catch(() => {})
      reader.releaseLock()
    }
  }
}

export async function probePrimary(gateway: Gateway, endpoint: Endpoint, model: string, signal: AbortSignal, key?: string) {
  const tools: Tool[] = [{ type: 'function', function: {
    name: 'lmo_probe', description: 'Call this tool to verify the connection.',
    parameters: { type: 'object', properties: { value: { type: 'string' } }, required: ['value'] },
  } }]
  const prompt: WireMessage = { role: 'user', content: 'Call lmo_probe now. After the tool responds, reply with OK.' }
  const probe = await gateway.complete(endpoint, model, [prompt], signal, { tools, key, maxTokens: 1024 })
  const call = probe.message.tool_calls?.[0]
  if (!call || call.function.name !== 'lmo_probe') throw new GatewayError('TOOL_UNSUPPORTED')
  let text = ''
  for await (const packet of gateway.stream(endpoint, {
    model, messages: [prompt, probe.message, { role: 'tool', tool_call_id: call.id, content: 'Connection verified.' }],
    tools, max_tokens: 1024,
  }, signal, key)) {
    text += packet.choices?.[0]?.delta?.content ?? ''
  }
  if (!text.trim()) throw new GatewayError('STREAM_UNSUPPORTED')
}

const count = (value: unknown): number | undefined => typeof value === 'number'
  && Number.isSafeInteger(value) && value >= 0 ? value : undefined

export function modelIdFrom(value: unknown) {
  if (typeof value !== 'string' || !value.trim() || value.length > 200 || /[\x00-\x1f]/.test(value)) return undefined
  return value.trim()
}

export function usageFrom(body: any) {
  const prompt = count(body?.prompt_tokens)
  const output = count(body?.completion_tokens)
  if (prompt === undefined || output === undefined) return undefined
  const hit = count(body.prompt_cache_hit_tokens) ?? count(body.prompt_tokens_details?.cached_tokens)
    ?? count(body.cached_tokens) ?? count(body.cache_read_input_tokens)
  const write = count(body.prompt_tokens_details?.cache_write_tokens) ?? count(body.prompt_cache_write_tokens)
    ?? count(body.cache_creation_input_tokens)
  const input = (hit !== undefined ? count(body.prompt_cache_miss_tokens) : undefined)
    ?? Math.max(0, prompt - (hit ?? 0) - (write ?? 0))
  const total = input + (hit ?? 0) + (write ?? 0) + output
  return {
    inputTokens: input, outputTokens: output,
    ...(hit === undefined ? {} : { cacheReadTokens: hit }),
    ...(write === undefined ? {} : { cacheWriteTokens: write }),
    // Chat Completions includes reasoning in completion_tokens. The meter prices output as a whole.
    ...(Number.isSafeInteger(total) ? { totalTokens: total } : {}),
  }
}
