import { mkdir, readFile, readdir, stat, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { randomUUID } from 'node:crypto'

function fields(row: any, keys: string) {
  return Object.fromEntries(keys.split(' ').filter(key => ['number', 'boolean', 'string'].includes(typeof row?.[key]))
    .map(key => [key, row[key]]))
}

function project(t: any, session: string) {
  const r = t.routing
  const usage = (row: any) => row.usage && Object.fromEntries(Object.entries(row.usage)
    .filter(([key, value]) => /Tokens$/.test(key) && typeof value === 'number'))
  return {
    session, ...fields(t, 'version strategy startedAt turn elapsedMs collectWaitMs workerLeadOverlapMs firstTextMs fallback'),
    routing: {
      ...fields(r, 'mode autoRoute parallel adaptive steps entry primary sameEndpoint buffered savedChars compactedRows'),
      workers: r.workers?.filter((w: unknown) => typeof w === 'string'),
      skipped: Object.fromEntries(Object.entries(r.skipped ?? {}).filter(([, value]) => typeof value === 'number')),
      events: (r.events ?? []).map((e: any) => fields(e, 'step tool chars reason id delivery deliveredStep items firstStep inputChars draftChars')),
    },
    modelCalls: (t.modelCalls ?? []).map((m: any) => fields(m, 'model count requestMs averageRate estimated')),
    attempts: t.attempts.map((a: any) => ({
      ...fields(a, 'phase step thinking requestedModel responseModel startedAt elapsedMs firstReasoningMs firstTextMs error retryAfter'),
      usage: usage(a),
    })),
    workers: (t.workers ?? []).map((w: any) => ({
      ...fields(w, 'id kind model status queuedAt startedAt finishedAt queueMs executionMs error attempt rateLimits timeouts'),
      usage: usage(w), spans: w.spans?.filter((s: any) => Array.isArray(s) && s.length === 2 && s.every(Number.isFinite)),
    })),
  }
}

export async function exportDiagnostics(directory: string, days: number) {
  if (![1, 7, 30].includes(days)) throw new Error('LMO_INVALID_RANGE')
  const root = join(directory, 'turns')
  const cutoff = Date.now() - days * 86400000
  const turns: ReturnType<typeof project>[] = []
  let unreadable = 0
  const sessions = await readdir(root, { withFileTypes: true }).catch(error => {
    if (error.code === 'ENOENT') return []
    throw error
  })
  for (const session of sessions) {
    if (!session.isDirectory() || !/^[a-f0-9]{64}$/.test(session.name)) continue
    const folder = join(root, session.name)
    const files = await readdir(folder, { withFileTypes: true }).catch(() => { unreadable++; return [] })
    for (const file of files) {
      if (!file.isFile() || !/^\d+\.json$/.test(file.name)) continue
      try {
        const path = join(folder, file.name)
        if ((await stat(path)).mtimeMs < cutoff) continue
        const t = JSON.parse(await readFile(path, 'utf8'))
        if (/^1\.4\.\d+$/.test(t.version) && t.routing) turns.push(project(t, session.name))
      } catch { unreadable++ }
    }
  }
  const info = { schema: 1, days, unreadable, count: turns.length }
  if (!turns.length) return { ...info, path: null }
  turns.sort((a, b) => a.startedAt - b.startedAt)
  const folder = join(directory, 'exports')
  await mkdir(folder, { recursive: true, mode: 0o700 })
  const path = join(folder, 'LMO-diagnostics-' + new Date().toISOString().replace(/[:.]/g, '-') + '-' + randomUUID().slice(0, 8) + '.json')
  await writeFile(path, JSON.stringify({ ...info, turns }), { flag: 'wx', mode: 0o600 })
  return { ...info, path }
}
