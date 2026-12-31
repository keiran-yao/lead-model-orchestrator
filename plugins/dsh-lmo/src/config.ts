import manifest from '../package.json' with { type: 'json' }

export const ROUTE = 'lmo'
export const MODEL = 'lmo'
export const MODEL_LABEL = `LMO-${manifest.version.split('.').slice(0, 2).join('.')}`
export const ENDPOINT_LIMIT = 8
export const PROTOCOL = 'openai-completions'

export const CAPABILITIES = ['read', 'analysis', 'code'] as const
export type Capability = typeof CAPABILITIES[number]
export type Strategy = 'classic' | 'adaptive' | 'resilient' | 'advanced'
export const ROUTING_DEFAULTS = { strategy: 'classic', prefillLimit: 64_000, deadlineMs: 900_000,
  baselineTokens: 0, baselineRequests: 0 } as const
export type Model = { id: string; endpoint: string; contextWindow: number; verifiedToolHistory?: boolean; capabilities?: Capability[] }
export type Endpoint = { id: string; name: string; baseURL: string; protocol: typeof PROTOCOL; provider?: string
  gatewayGroup?: string; computeGroup?: string; independent?: boolean; cancelSafe?: boolean; verified429Refusal?: boolean; serverLimitMs?: number }
export const CODE_TIMEOUT_MINUTES = 15
export const PRIMARY_MAX_TOKENS = 16_384
export type Mode = 'balanced' | 'proactive' | 'conservative' | 'primary'
export type Pool = { mode: Mode; endpoints: Endpoint[]; primary: Model; workers: Model[]; parallel: number; adaptive: boolean; autoRoute: boolean
  codeTimeoutMinutes: number; primaryMaxTokens: number; strategy?: Strategy; prefillLimit?: number; deadlineMs?: number
  baselineTokens?: number; baselineRequests?: number }

function integer(value: unknown, name: string, min: number, max: number) {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error(`Invalid ${name}. Use ${min} to ${max}.`)
  }
  return value
}

function group(value: unknown) {
  const name = bounded(value, 64, 'resource group').toLowerCase()
  if (!/^[a-z0-9][a-z0-9._-]*$/.test(name)) throw new Error('Invalid resource group')
  return name
}

export function asObject(input: unknown): Record<string, unknown> {
  if (!input || typeof input !== 'object' || Array.isArray(input)) throw new Error('Expected an object')
  return input as Record<string, unknown>
}

export function bounded(value: unknown, maximum: number, field: string): string {
  if (typeof value !== 'string' || !value.trim() || value.length > maximum || /[\x00-\x1f]/.test(value)) {
    throw new Error(`Invalid ${field}`)
  }
  return value.trim()
}

export function apiBase(value: unknown): string {
  const url = new URL(bounded(value, 2048, 'API address'))
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
    throw new Error('Use an HTTP or HTTPS API base without embedded credentials')
  }
  return url.href.replace(/\/$/, '')
}

export function endpointId(value: unknown): string {
  const id = bounded(value, 32, 'endpoint ID')
  if (!/^[a-z][a-z0-9-]*$/.test(id)) throw new Error('Invalid endpoint ID')
  return id
}

export function parsePool(input: unknown): Pool {
  const value = asObject(input)
  if (!Array.isArray(value.endpoints) || !value.endpoints.length || value.endpoints.length > ENDPOINT_LIMIT) {
    throw new Error('Configure between one and eight API endpoints')
  }
  const endpoints = value.endpoints.map(row => {
    const entry = asObject(row)
    if (entry.protocol !== PROTOCOL) throw new Error('Select OpenAI Chat Completions')
    for (const field of ['independent', 'cancelSafe', 'verified429Refusal']) {
      if (entry[field] !== undefined && typeof entry[field] !== 'boolean') throw new Error(`Invalid ${field}`)
    }
    return {
      id: endpointId(entry.id), name: bounded(entry.name, 80, 'endpoint name'),
      baseURL: apiBase(entry.baseURL), protocol: PROTOCOL,
      ...(entry.provider === undefined ? {} : { provider: bounded(entry.provider, 100, 'provider') }),
      ...(entry.gatewayGroup === undefined ? {} : { gatewayGroup: group(entry.gatewayGroup) }),
      ...(entry.computeGroup === undefined ? {} : { computeGroup: group(entry.computeGroup) }),
      ...(entry.independent === undefined ? {} : { independent: entry.independent }),
      ...(entry.cancelSafe === undefined ? {} : { cancelSafe: entry.cancelSafe }),
      ...(entry.verified429Refusal === true ? { verified429Refusal: true } : {}),
      ...(entry.serverLimitMs === undefined ? {} : { serverLimitMs: integer(entry.serverLimitMs, 'serverLimitMs', 1000, 86_400_000) }),
    } as Endpoint
  })
  const endpointIds = new Set(endpoints.map(entry => entry.id))
  if (endpointIds.size !== endpoints.length) throw new Error('Duplicate endpoint ID')
  for (const endpoint of endpoints) {
    if (endpoint.independent && endpoints.some(other => !other.independent &&
      new URL(other.baseURL).origin === new URL(endpoint.baseURL).origin)) {
      throw new Error('Independent and shared APIs cannot use the same origin')
    }
  }
  for (const endpoint of endpoints) {
    if (endpoints.some(other => new URL(other.baseURL).origin === new URL(endpoint.baseURL).origin
        && other.gatewayGroup !== endpoint.gatewayGroup)) throw new Error('Same origin requires a single gateway group')
  }
  const model = (raw: unknown): Model => {
    const entry = asObject(raw)
    const endpoint = endpointId(entry.endpoint)
    if (!endpointIds.has(endpoint)) throw new Error('Model endpoint is not configured')
    const contextWindow = entry.contextWindow ?? 64_000
    if (typeof contextWindow !== 'number' || !Number.isSafeInteger(contextWindow) || contextWindow < 4096) {
      throw new Error('Invalid model context window')
    }
    if (entry.verifiedToolHistory !== undefined && typeof entry.verifiedToolHistory !== 'boolean')
      throw new Error('Invalid verifiedToolHistory')
    const caps = entry.capabilities
    if (caps !== undefined && (!Array.isArray(caps) || caps.some(cap => !CAPABILITIES.includes(cap)) ||
      new Set(caps).size !== caps.length)) throw new Error('Invalid model capabilities')
    return { endpoint, id: bounded(entry.id, 200, 'model ID'), contextWindow,
      ...(entry.verifiedToolHistory === true ? { verifiedToolHistory: true } : {}),
      ...(caps === undefined ? {} : { capabilities: [...caps as Capability[]] }) }
  }
  if (!Array.isArray(value.workers) || !value.workers.length || value.workers.length > 16) {
    throw new Error('Select one primary and at least one secondary model')
  }
  const primary = model(value.primary)
  const workers = value.workers.map(model)
  const identities = new Set([primary, ...workers].map(row => `${row.endpoint}/${row.id}`))
  if (identities.size !== 1 + workers.length) throw new Error('Use distinct primary and secondary model routes')
  const parallel = value.parallel ?? 2
  if (typeof parallel !== 'number' || !Number.isInteger(parallel) || parallel < 1 || parallel > 4) {
    throw new Error('Concurrency must be between 1 and 4')
  }
  const mode = value.mode ?? 'balanced'
  if (mode !== 'balanced' && mode !== 'proactive' && mode !== 'conservative' && mode !== 'primary') {
    throw new Error('Invalid collaboration mode')
  }
  const autoRoute = value.autoRoute ?? true
  if (typeof autoRoute !== 'boolean') throw new Error('Invalid automatic routing setting')
  const adaptive = value.adaptive ?? true
  if (typeof adaptive !== 'boolean') throw new Error('Invalid adaptive scheduling setting')
  const codeTimeoutMinutes = value.codeTimeoutMinutes ?? CODE_TIMEOUT_MINUTES
  if (typeof codeTimeoutMinutes !== 'number' || !Number.isInteger(codeTimeoutMinutes) || codeTimeoutMinutes < 3 || codeTimeoutMinutes > 60) {
    throw new Error('Invalid code task timeout. Use 3 to 60 minutes.')
  }
  const primaryMaxTokens = value.primaryMaxTokens ?? PRIMARY_MAX_TOKENS
  if (typeof primaryMaxTokens !== 'number' || !Number.isInteger(primaryMaxTokens) || primaryMaxTokens < 1024 || primaryMaxTokens > 32_768) {
    throw new Error('Invalid primary output token limit. Use 1024 to 32768.')
  }
  const policy = { ...ROUTING_DEFAULTS, ...value }
  const strategy = policy.strategy
  if (!['classic', 'adaptive', 'resilient', 'advanced'].includes(strategy)) throw new Error('Invalid routing strategy')
  return { mode, endpoints, primary, workers, parallel, adaptive, autoRoute, codeTimeoutMinutes, primaryMaxTokens,
    strategy, prefillLimit: integer(policy.prefillLimit, 'prefillLimit', 1, 100_000_000),
    deadlineMs: integer(policy.deadlineMs, 'deadlineMs', 1, 86_400_000),
    baselineTokens: integer(policy.baselineTokens, 'baselineTokens', 0, 1_000_000_000),
    baselineRequests: integer(policy.baselineRequests, 'baselineRequests', 0, 1_000_000) }
}

export function importableProvider(id: string, displayName: string, value: unknown) {
  const profile = asObject(value)
  if (profile.api !== PROTOCOL || typeof profile.apiKeyEnv !== 'string' || !Array.isArray(profile.models)) return undefined
  const baseURL = apiBase(profile.baseURL)
  const models = profile.models.flatMap(value => {
    const row = asObject(value)
    if (typeof row.id !== 'string' || !row.id.trim() || row.id.length > 200 || /[\x00-\x1f]/.test(row.id)) return []
    return [{ id: row.id, name: typeof row.name === 'string' ? row.name : row.id,
      contextWindow: Number.isSafeInteger(row.contextWindow) && Number(row.contextWindow) >= 4096
        ? Number(row.contextWindow) : 64_000 }]
  })
  if (!models.length) return undefined
  return { id: bounded(id, 100, 'provider'), name: bounded(displayName, 80, 'provider name'), baseURL,
    ref: profile.apiKeyEnv, models: [...new Map(models.map(row => [row.id, row])).values()] }
}
