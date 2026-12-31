import { CAPABILITIES, CODE_TIMEOUT_MINUTES, MODEL_LABEL, PRIMARY_MAX_TOKENS, PROTOCOL, ROUTING_DEFAULTS } from './config.ts'
import type { ModelCallCount } from './model-activity.ts'
import type { ReportAudit } from './report-quality.ts'

const API = '/plugins/lmo/api'
const stroke = '0.5px solid var(--dsw-alias-border-l3, currentColor)'
const foreground = 'var(--dsw-alias-label-primary, inherit)'
const box = { border: stroke, borderRadius: 'var(--dsw-radius-lg, 12px)', padding: 12, margin: '8px 0' }
const flow = { display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 8 }
const field = { boxSizing: 'border-box', maxWidth: '100%', minWidth: 0, minHeight: 32,
  background: 'var(--dsw-alias-bg-layer-1, transparent)', color: foreground, border: stroke,
  borderRadius: 'var(--dsw-radius-md, 8px)', padding: '4px 10px', font: 'inherit' }
const button = { ...field, background: 'transparent', minHeight: 36, padding: '0 12px', cursor: 'pointer' }
const accent = { ...button, background: 'var(--dsw-alias-button-primary-fill, #315da9)', borderColor: 'transparent',
  color: 'var(--dsw-alias-label-primary-foreground, #fff)', padding: '0 14px' }
const subtle = { color: 'var(--dsw-alias-label-secondary, inherit)', margin: '3px 0', fontSize: 12, lineHeight: '18px' }
const header = { ...flow, justifyContent: 'space-between' }
const section = { display: 'grid', gap: 10, minWidth: 0, margin: 0, padding: '12px 14px', border: 0,
  borderRadius: 'var(--dsw-radius-lg, 12px)', background: 'var(--dsw-alias-bg-module-platform, transparent)' }
const groupTitle = { fontSize: 14, fontWeight: 500 }
const modelLine = { ...flow, padding: '7px 0', borderBottom: stroke }

declare const window: Window & { __ModuleLoader__: { load(definition: object): void } }

window.__ModuleLoader__.load({
  id: '@local/dsh-lmo',
  factory(require: (key: string) => any) {
    const { createElement: h, useEffect, useState } = require('react')
    let HostTooltip: any
    try { HostTooltip = require('@deepseek-ai/dsh-client-ui-primitives/client').Tooltip } catch { /* native title fallback */ }
    const zh = navigator.language.toLowerCase().startsWith('zh')
    const t = (chinese: string, english: string) => zh ? chinese : english
    const label: Record<string, string> = {
      queued: t('排队中', 'Queued'), running: t('执行中', 'Running'), retrying: t('正在重试', 'Retrying'),
      succeeded: t('已产出', 'Produced'), failed: t('失败', 'Failed'), cancelled: t('已取消', 'Cancelled'),
      expired: t('超时', 'Timed out'), interrupted: t('已中断', 'Interrupted'),
    }
    const phase: Record<string, string> = { review: t('等待主模型审查', 'Awaiting lead review'),
      applied: t('补丁已应用', 'Patch applied'), reverted: t('补丁已回退', 'Patch reverted'), takeover: t('主模型已接管', 'Lead takeover') }

    async function api(action: string, params: { call?: string; session?: string; turn?: number; data?: unknown; signal?: AbortSignal } = {}) {
      const query = new URLSearchParams({ action, ...(params.call ? { call: params.call } : {}),
        ...(params.session ? { session: params.session } : {}),
        ...(params.turn === undefined ? {} : { turn: String(params.turn) }) })
      const response = await fetch(`${API}?${query}`, {
        credentials: 'same-origin', cache: 'no-store', signal: params.signal,
        ...(params.data === undefined ? {} : { method: 'POST', headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(params.data) }),
      })
      const result = await response.json()
      if (!response.ok) throw new Error(result.error ?? 'LMO_REQUEST_FAILED')
      return result
    }

    const endpoint = (id: string) => ({ id, name: id, baseURL: '', protocol: PROTOCOL, key: '', found: [] })
    const modelRow = (endpoint: string, master = false) => ({ endpoint, id: '', contextWindow: 64_000, master })

    function Diagnostics() {
      const [days, setDays] = useState(7)
      const [pending, setPending] = useState(false)
      const [result, setResult] = useState(null as any)
      const [notice, setNotice] = useState('')
      async function generate() {
        setPending(true)
        setNotice('')
        setResult(null)
        try {
          setResult(await api('diagnostics', { data: { days } }))
        } catch {
          setNotice(t('导出失败，请检查插件状态目录的读写权限和可用空间。', 'Export failed. Check permissions and free space.'))
        } finally { setPending(false) }
      }
      async function copyPath() {
        try {
          await navigator.clipboard.writeText(result.path)
          setNotice(t('路径已复制。', 'Path copied.'))
        } catch { setNotice(t('请选中文件路径并手动复制。', 'Select the file path and copy it manually.')) }
      }
      return h('div', { style: section },
        h('div', { style: header },
          h('span', { style: groupTitle }, t('诊断日志', 'Diagnostics')),
          h('div', { style: flow },
            h('select', { style: field, value: days, disabled: pending, 'aria-label': t('日志范围', 'Date range'),
              onChange: (e: any) => { setDays(Number(e.target.value)); setResult(null); setNotice('') } },
              ...[1, 7, 30].map(n => h('option', { key: n, value: n }, t('最近 ' + n + ' 天', 'Last ' + n + ' days')))),
            h('button', { type: 'button', style: button, disabled: pending, onClick: generate },
              pending ? t('导出中…', 'Exporting…') : t('导出诊断日志', 'Export diagnostics')))),
        h('div', { style: subtle }, t('导出已结束轮次的模型、工具名、分流原因和耗时。文件保存在本机，不含对话和工具正文，分享前请检查。',
          'Exports completed turns locally with model and tool names, routing decisions and timings. Excludes chat and tool text. Review before sharing.')),
        result && h('div', { role: 'status' },
          result.count ? t('已导出 ' + result.count + ' 轮。', 'Exported ' + result.count + ' turns.')
            : t('没有符合条件的已结束轮次。请确认使用 LMO 1.4.x 或扩大范围。', 'No completed LMO 1.4.x turns. Try a wider range.'),
          result.unreadable > 0 && t('读取失败 ' + result.unreadable + ' 项。', ' Unreadable entries: ' + result.unreadable)),
        result?.path && h('div', { style: flow },
          h('input', { style: { ...field, flex: '1 1 220px' }, readOnly: true, value: result.path,
            'aria-label': t('文件路径', 'File path'), onFocus: (e: any) => e.target.select() }),
          h('button', { type: 'button', style: button, onClick: copyPath }, t('复制路径', 'Copy path'))),
        notice && h('div', { role: 'status' }, notice))
    }

    function RouterStatus() {
      const [stats, update] = useState(null as any)
      const [pending, loading] = useState(false)
      const [error, setError] = useState(false)
      async function refresh() {
        loading(true)
        setError(false)
        try { update((await api('router')).router) }
        catch { update(null); setError(true) }
        finally { loading(false) }
      }
      return h('div', { style: section },
        h('div', { style: header },
          h('span', { style: groupTitle }, t('运行中的调度器', 'Running scheduler')),
          h('button', { type: 'button', style: button, disabled: pending, onClick: refresh },
            t('刷新运行快照', 'Refresh snapshot'))),
        error && h('span', { role: 'alert' }, t('快照暂不可用', 'Snapshot unavailable')),
        stats && h('div', { role: 'status', style: subtle },
          `${t('在途', 'Active')} ${stats.active} · ${t('等待', 'Waiting')} ${stats.queued} · ${t('隔离', 'Quarantined')} ${stats.quarantined} · ${t('切换', 'Switches')} ${stats.switches}`,
          ...stats.groups.map((g: any) => h('div', { key: 'group-' + g.id },
            `${g.id} · ${g.active}/${g.cap} · ${g.prefill} tokens · ${t('冷却', 'Cooldown')} ${Math.ceil(g.cooldownMs / 1000)}s`)),
          ...stats.routes.map((r: any, i: number) => h('div', { key: 'route-' + i },
            `${r.model} · n=${r.samples} · ${t('首段', 'First')} ${Math.round(r.firstMs)} ms · ${t('总计', 'Total')} ${Math.round(r.elapsedMs)} ms`))))
    }

    function Settings() {
      const [endpoints, setEndpoints] = useState([endpoint('internal')])
      const [models, setModels] = useState([modelRow('internal', true), modelRow('internal')])
      const [parallel, setParallel] = useState(2)
      const [adaptive, setAdaptive] = useState(true)
      const [mode, setMode] = useState('balanced')
      const [autoRoute, setAutoRoute] = useState(true)
      const [codeTimeoutMinutes, setCodeTimeoutMinutes] = useState(CODE_TIMEOUT_MINUTES)
      const [primaryMaxTokens, setPrimaryMaxTokens] = useState(PRIMARY_MAX_TOKENS)
      const [policy, setPolicy] = useState(ROUTING_DEFAULTS)
      const [knownKeys, setKnownKeys] = useState({})
      const [imports, setImports] = useState([])
      const [selectedImport, selectImport] = useState('')
      const [loading, setLoading] = useState(true)
      const [busy, setBusy] = useState('')
      const [message, setMessage] = useState('')
      const [error, setError] = useState('')

      useEffect(() => {
        const active = new AbortController()
        api('settings', { signal: active.signal }).then(view => {
          setImports(view.imports ?? [])
          selectImport(view.imports?.find((item: any) => item.id === 'local-model')?.id ?? view.imports?.[0]?.id ?? '')
          if (view.pool) {
            setEndpoints(view.pool.endpoints.map((value: any) => ({ ...value, key: '', found: [] })))
            setModels([{ ...view.pool.primary, master: true }, ...view.pool.workers.map((row: any) => ({ ...row, master: false }))])
            setParallel(view.pool.parallel)
            setAdaptive(view.pool.adaptive !== false)
            setMode(view.pool.mode ?? 'balanced')
            setAutoRoute(view.pool.autoRoute !== false)
            setCodeTimeoutMinutes(view.pool.codeTimeoutMinutes ?? CODE_TIMEOUT_MINUTES)
            setPrimaryMaxTokens(view.pool.primaryMaxTokens ?? PRIMARY_MAX_TOKENS)
            setPolicy(Object.fromEntries(Object.entries(ROUTING_DEFAULTS).map(([k, fallback]) => [k, view.pool[k] ?? fallback])))
            setKnownKeys(Object.fromEntries(view.pool.endpoints.map((row: any) => [
              row.id, view.credentials[row.id] ? row.baseURL : null,
            ])))
          }
        }).catch(err => { if (!active.signal.aborted) setError(err.message) })
          .finally(() => { if (!active.signal.aborted) setLoading(false) })
        return () => active.abort()
      }, [])

      const editEndpoint = (id: string, patch: object) => setEndpoints((list: any[]) =>
        list.map(row => row.id === id ? { ...row, ...patch } : row))
      const editModel = (index: number, patch: object) => setModels((list: any[]) =>
        list.map((row, number) => number === index ? { ...row, ...patch,
          ...('id' in patch || 'endpoint' in patch ? { capabilities: undefined } : {}) } : row))
      const input = (caption: string, attrs: object) => h('label', { style: { display: 'grid', gap: 4, minWidth: 0 } },
        h('span', { style: subtle }, caption), h('input', { style: field, ...attrs }))
      const action = (caption: string, callback: () => void, disabled = false) =>
        h('button', { type: 'button', style: button, onClick: callback, disabled: disabled || !!busy || loading }, caption)
      const toggle = (title: string, hint: string, checked: boolean, update: (value: boolean) => void) =>
        h('label', { style: { ...header, flexWrap: 'nowrap', cursor: 'pointer' } },
          h('span', null, h('span', { style: groupTitle }, title), h('span', { style: { ...subtle, display: 'block' } }, hint)),
          h('input', { type: 'checkbox', role: 'switch', 'aria-label': title, checked,
            onChange: (e: any) => update(e.target.checked) }))

      function policyNumber(caption: string, key: string, min = 0) {
        return input(caption, { type: 'number', min, step: 1, value: policy[key], 'aria-label': caption,
          onChange: (e: any) => setPolicy({ ...policy, [key]: Number(e.target.value) }) })
      }
      function resourceSettings(row: any) {
        const groupField = (caption: string, key: string) => input(caption, {
          value: row[key] ?? '', maxLength: 64, placeholder: t('自动', 'Auto'),
          onChange: (e: any) => editEndpoint(row.id, { [key]: e.target.value || undefined }),
        })
        return h('details', null,
          h('summary', { style: { ...groupTitle, cursor: 'pointer' } }, row.independent
            ? t('资源分组 · 独立', 'Resources · independent') : t('资源分组 · 共享', 'Resources · shared')),
          h('p', { style: subtle }, t('同一网关或同一组 GPU 应分别填写相同组名。未知时留空，按共享资源限流。',
            'Use matching group names for shared gateways and GPUs. Leave unknown groups blank for shared limits.')),
          h('div', { style: flow }, groupField(t('网关组', 'Gateway group'), 'gatewayGroup'),
            groupField(t('算力组', 'Compute group'), 'computeGroup'),
            input(t('服务端硬上限（毫秒）', 'Server hard limit (ms)'), { type: 'number', min: 1000,
              max: 86_400_000, value: row.serverLimitMs ?? '', placeholder: t('未知留空', 'Unknown'),
              onChange: (e: any) => editEndpoint(row.id, { serverLimitMs: e.target.value ? Number(e.target.value) : undefined }) })),
          h('p', { style: subtle }, t('仅填写服务端保证的排队与执行总时限。客户端超时不能证明服务端已停止。',
            'Only enter a guaranteed server limit including queue and execution. A client timeout does not confirm cancellation.')),
          toggle(t('已确认资源独立', 'Verified independent resources'),
            t('仅限确认网关、配额与算力均独立的节点。', 'Only for verified separate gateways, quotas and compute.'),
            !!row.independent, independent => editEndpoint(row.id, { independent })),
          toggle(t('已确认取消可靠', 'Verified cancellation'),
            t('仅在网关保证取消后停止计算时开启。', 'Enable only if cancellation reliably stops inference.'),
            !!row.cancelSafe, cancelSafe => editEndpoint(row.id, { cancelSafe })))
      }
      function addExisting() {
        const source = imports.find((row: any) => row.id === selectedImport)
        if (!source) return
        const matching = endpoints.find((row: any) => row.provider === source.id)
          ?? endpoints.find((row: any) => !row.provider && !row.key && row.baseURL.replace(/\/$/, '') === source.baseURL
            && models.filter((model: any) => model.endpoint === row.id && model.id)
              .every((model: any) => source.models.some((item: any) => item.id === model.id)))
        const keep = endpoints.filter((row: any) => row.baseURL || row.key || models.some((model: any) => model.endpoint === row.id && model.id))
        if (!matching && keep.length >= 8) { setError(t('最多配置 8 个 API。', 'Up to eight APIs are supported.')); return }
        const sameSource = matching?.baseURL === source.baseURL
        const linked = { ...(sameSource ? matching : {}), ...endpoint(matching?.id ?? 'api-' + crypto.randomUUID().slice(0, 8)),
          provider: source.id, name: source.name, baseURL: source.baseURL }
        const retained = models.filter((row: any) => row.endpoint === linked.id
          ? source.models.some((item: any) => item.id === row.id)
          : row.id || keep.some((api: any) => api.id === row.endpoint))
          .map((row: any) => row.endpoint === linked.id
            ? { ...row, capabilities: sameSource ? row.capabilities : undefined,
                contextWindow: source.models.find((item: any) => item.id === row.id).contextWindow } : row)
        const added = source.models.filter((item: any) => !retained.some((row: any) => row.endpoint === linked.id && row.id === item.id))
          .slice(0, Math.max(0, 17 - retained.length))
          .map((row: any) => ({ ...modelRow(linked.id), id: row.id, contextWindow: row.contextWindow }))
        const next = [...retained, ...added]
        if (!next.some((row: any) => row.master) && next.length) next[0] = { ...next[0], master: true }
        setEndpoints(matching ? keep.map((row: any) => row.id === linked.id ? linked : row) : [...keep, linked])
        setModels(next)
        setError('')
        setMessage(t('已导入提供商。选择主模型，移除不需要的模型，再保存。', 'Provider imported. Choose the lead, remove unused models, then save.'))
      }
      async function discover(row: any) {
        setMessage(''); setError(''); setBusy(row.id)
        try {
          const { key, found: _found, ...endpoint } = row
          const response = await api('models', { data: { endpoint, key } })
          editEndpoint(row.id, { found: response.models })
          setMessage(t('已获取模型列表', 'Model catalog loaded') + ` (${response.models.length})`)
        } catch (err: any) { setError(err.message) } finally { setBusy('') }
      }
      async function save() {
        setMessage(''); setError(''); setBusy('save')
        try {
          const { master, ...primary } = models.find((row: any) => row.master) ?? {}
          const workers = models.filter((row: any) => !row.master).map(({ master, ...row }: any) => row)
          const keys = Object.fromEntries(endpoints.filter((row: any) => row.key).map((row: any) => [row.id, row.key]))
          const pool = { endpoints: endpoints.map(({ key, found, ...row }: any) => row), primary, workers, parallel,
            adaptive, mode, autoRoute, codeTimeoutMinutes, primaryMaxTokens, ...policy }
          const result = await api('save', { data: { pool, keys } })
          setKnownKeys(Object.fromEntries(result.pool.endpoints.map((row: any) => [row.id, row.baseURL])))
          setEndpoints((rows: any[]) => rows.map(row => ({ ...row, key: '' })))
          setMessage(t(`已保存。在聊天框的模型选择器里选择 ${MODEL_LABEL}。`,
            `Saved. Select ${MODEL_LABEL} in the conversation model picker.`))
        } catch (err: any) { setError(err.message) } finally { setBusy('') }
      }
      return h('details', { style: { ...box, margin: 0, borderRadius: 'var(--dsw-radius-xl, 16px)',
        padding: '12px 14px', background: 'var(--dsw-alias-settings-card-fill, transparent)', color: foreground,
        font: 'inherit', fontSize: 14, lineHeight: '22px' }, 'aria-label': t('LMO 模型协作', 'LMO model collaboration') },
        h('summary', { style: { ...groupTitle, cursor: 'pointer' } }, t('LMO · 模型协作', 'LMO · Model collaboration')),
        h('div', { style: { display: 'grid', gap: 10, marginTop: 12 } },
          h('div', { style: section },
            h('div', { style: groupTitle }, 'Language Model Orchestrator'),
            h('label', null, t('路由策略 ', 'Routing strategy '),
              h('select', { style: field, value: policy.strategy,
                onChange: (e: any) => setPolicy({ ...policy, strategy: e.target.value }) },
                h('option', { value: 'classic' }, t('A · 固定主次（默认）', 'A · Classic (default)')),
                h('option', { value: 'adaptive' }, t('B · 动态单发', 'B · Adaptive')),
                h('option', { value: 'resilient' }, t('C · 动态单发与故障接管', 'C · Resilient')),
                h('option', { value: 'advanced' }, t('D · 受限跨池竞速', 'D · Advanced')))),
            policy.strategy !== 'classic' && h('div', { style: flow },
              policyNumber(t('在途预填充上限（Token）', 'Prefill budget (tokens)'), 'prefillLimit', 1),
              policyNumber(t('任务时限（毫秒）', 'Task deadline (ms)'), 'deadlineMs', 1)),
            policy.strategy !== 'classic' && h('div', null,
              h('p', { style: subtle }, t('填写 A 组每任务基线。Token 为 0 时不启用总量控制。任一为 0 时禁用额外尝试。竞速仅用于独立节点上的无工具任务。',
                'Enter per-task A baselines. Zero tokens disables the total cap. Either zero disables extra attempts. Hedging requires an independent node and a tool-free task.')),
              h('div', { style: flow },
                policyNumber(t('基线请求数', 'Baseline requests'), 'baselineRequests'),
                policyNumber(t('基线 Token 总量', 'Baseline tokens'), 'baselineTokens')))),
          h('div', { style: section },
            h('div', { style: groupTitle }, t('导入已有提供商', 'Import a provider')),
            h('div', { style: flow },
              h('select', { 'aria-label': t('现有提供商', 'Existing provider'), style: { ...field, flex: '1 1 240px' },
                value: selectedImport, disabled: loading || !imports.length,
                onChange: (event: any) => selectImport(event.target.value) },
                !imports.length && h('option', { value: '' }, t('暂无可导入的 Chat Completions 提供商', 'No compatible Chat Completions providers')),
                ...imports.map((source: any) => h('option', { key: source.id, value: source.id },
                  `${source.name}${source.name === source.id ? '' : ` (${source.id})`} · ${source.models.length} ${t('个模型', 'models')}`))),
              action(t('导入模型', 'Import models'), addExisting, !selectedImport))),
          ...endpoints.map((row: any) => h('fieldset', { key: row.id, style: section },
            h('legend', { style: { ...groupTitle, padding: '0 4px' } }, row.name || row.id),
            row.provider ? h('div', { style: header },
              h('span', { style: subtle }, imports.find((source: any) => source.id === row.provider && source.baseURL === row.baseURL)?.configured
                ? t('使用 Harness 凭据', 'Using Harness credential')
                : t('检查来源和凭据；地址有变更时请重新导入。', 'Check the source and credential; re-import after an address change.')),
              action(t('移除提供商', 'Remove provider'), () => {
                setEndpoints((list: any[]) => list.filter(value => value.id !== row.id))
                const remaining = models.filter((model: any) => model.endpoint !== row.id)
                if (remaining.length && !remaining.some((model: any) => model.master)) remaining[0] = { ...remaining[0], master: true }
                setModels(remaining)
              })) : h('div', null, h('div', { style: flow },
              input(t('名称', 'Name'), { value: row.name, onChange: (e: any) => editEndpoint(row.id, { name: e.target.value }) }),
              input(t('API 地址', 'API URL'), { value: row.baseURL, size: 40, placeholder: 'http://gateway:4000/v1',
                onChange: (e: any) => {
                  editEndpoint(row.id, { baseURL: e.target.value, found: [], key: '', gatewayGroup: undefined,
                    computeGroup: undefined, independent: false, cancelSafe: false, serverLimitMs: undefined })
                  setModels((list: any[]) => list.map(m => m.endpoint === row.id ? { ...m, capabilities: undefined } : m))
                } }),
              h('label', null, t('API 协议 ', 'API protocol '),
                h('select', { style: field, value: PROTOCOL, onChange: () => {} },
                  h('option', { value: PROTOCOL }, 'OpenAI Chat Completions'))),
              input(t('API 密钥', 'API key'), { type: 'password', value: row.key, autoComplete: 'new-password',
                placeholder: knownKeys[row.id] === row.baseURL ? t('已保存', 'Saved') : '',
                onChange: (e: any) => editEndpoint(row.id, { key: e.target.value }) })),
            h('div', { style: flow },
              action(t('获取模型', 'Get models'), () => void discover(row), !row.baseURL),
              action(t('删除 API', 'Remove API'), () => setEndpoints((list: any[]) => list.filter(value => value.id !== row.id)),
                endpoints.length < 2 || models.some((model: any) => model.endpoint === row.id)))),
            policy.strategy !== 'classic' && resourceSettings(row))),
          action(t('手动添加 API', 'Add API manually'), () => setEndpoints((list: any[]) => [...list, endpoint('api-' + crypto.randomUUID().slice(0, 8))]),
            endpoints.length >= 8),
          h('div', { style: section },
            h('div', { style: groupTitle }, t('主次模型', 'Model roles')),
            h('p', { style: subtle }, t('选一个主模型。其余保留的模型作为次模型。', 'Select one lead. The other retained models are workers.')),
            policy.strategy !== 'classic' && h('p', { style: subtle },
              t('仅为通过验收的次模型勾选能力。只读步骤可能包含读取、检索等工具及会话上下文，请确认节点有权处理这些数据。',
                'Enable only validated capabilities. Read-only steps can include file reads, search tools and chat history. Verify data access first.')),
            ...models.map((row: any, index: number) => h('div', { key: index, style: modelLine },
              h('label', null, h('input', { type: 'radio', name: 'lmo-primary', checked: row.master,
                'aria-label': `${t('设为主模型', 'Set as lead')} ${row.id}`,
                onChange: () => setModels((list: any[]) => list.map((value, number) => ({ ...value, master: number === index }))) }),
                row.master ? t('主模型', 'Lead') : t('次模型', 'Worker')),
              endpoints.length > 1 && h('select', { 'aria-label': t('API', 'Endpoint'), style: field, value: row.endpoint,
                onChange: (e: any) => editModel(index, { endpoint: e.target.value, id: '' }) },
                ...endpoints.map((value: any) => h('option', { key: value.id, value: value.id }, value.name))),
              endpoints.find((item: any) => item.id === row.endpoint)?.provider
                ? h('select', { style: { ...field, flex: '1 1 150px' }, value: row.id, 'aria-label': t('模型 ID', 'Model ID'),
                  onChange: (event: any) => {
                    const found = imports.find((source: any) => source.id === endpoints.find((item: any) => item.id === row.endpoint)?.provider)
                      ?.models.find((item: any) => item.id === event.target.value)
                    editModel(index, { id: event.target.value, ...(found && { contextWindow: found.contextWindow }) })
                  } },
                  h('option', { value: '' }, t('选择模型', 'Choose model')),
                  ...(() => {
                    const provider = endpoints.find((item: any) => item.id === row.endpoint)?.provider
                    const catalog = imports.find((source: any) => source.id === provider)?.models ?? []
                    const options = catalog.some((item: any) => item.id === row.id) || !row.id ? catalog : [{ id: row.id, name: row.id }, ...catalog]
                    return options.map((item: any) => h('option', { key: item.id, value: item.id }, item.name))
                  })()) : input(t('模型 ID', 'Model ID'), { list: 'lmo-models-' + index, value: row.id,
                onChange: (e: any) => editModel(index, { id: e.target.value }) }),
              h('datalist', { id: 'lmo-models-' + index },
                ...(endpoints.find((value: any) => value.id === row.endpoint)?.found ?? [])
                  .map((id: string) => h('option', { key: id, value: id }))),
              endpoints.some((item: any) => item.id === row.endpoint && item.provider)
                ? h('span', { style: subtle }, `${Math.round(row.contextWindow / 1000)}K ${t('上下文', 'context')}`)
                : input(t('上下文', 'Context'), { type: 'number', min: 4096, value: row.contextWindow,
                  onChange: (e: any) => editModel(index, { contextWindow: Number(e.target.value) }) }),
              policy.strategy !== 'classic' && !row.master && h('div', { style: flow }, ...CAPABILITIES.map(cap => {
                const caps = row.capabilities ?? ['analysis', 'code']
                const caption = { read: t('只读步骤', 'Read-only steps'), analysis: t('分析', 'Analysis'), code: t('补丁', 'Patch') }[cap]
                return h('label', { key: cap }, h('input', { type: 'checkbox', checked: caps.includes(cap),
                  'aria-label': `${row.id} ${caption}`, onChange: (e: any) => editModel(index, {
                    capabilities: e.target.checked ? [...caps, cap] : caps.filter((c: string) => c !== cap),
                  }) }), caption)
              })),
              action(t('删除', 'Remove'), () => setModels((list: any[]) => list.filter((_, number) => number !== index)),
                models.length <= 2 || row.master))),
            action(t('添加模型', 'Add model'), () => setModels((list: any[]) => [...list, modelRow(endpoints[0].id, !list.length)]),
              models.length >= 17 || !endpoints.length)),
          h('div', { style: section },
            h('label', null, t('协作模式', 'Collaboration mode'),
              h('select', { style: field, value: mode, onChange: (e: any) => setMode(e.target.value) },
                h('option', { value: 'balanced' }, t('均衡（默认）', 'Balanced (default)')),
                h('option', { value: 'proactive' }, t('积极', 'Proactive')),
                h('option', { value: 'conservative' }, t('保守', 'Conservative')),
                h('option', { value: 'primary' }, t('仅主模型', 'Primary only')))),
            toggle(t('常规任务自动分流', 'Automatic routing'),
              t('均衡和积极模式会合并同类短输出，交给同端点次模型并行分析，并折叠重复命令结果和进度行。',
                'Balanced and proactive modes batch short outputs for same-endpoint workers and fold duplicate command results and progress lines.'), autoRoute, setAutoRoute),
            toggle(t('自适应调度', 'Adaptive scheduling'),
              t('按负载与限流情况调整次模型并发。', 'Adjust worker concurrency based on load and rate limits.'), adaptive, setAdaptive)),
          h('div', { style: header },
            input(t('次模型并发上限', 'Worker concurrency limit'), { type: 'number', min: 1, max: 4, value: parallel,
              onChange: (e: any) => setParallel(Number(e.target.value)) }),
            input(t('次模型代码任务最长时间（分钟）', 'Worker code task time limit (minutes)'),
              { type: 'number', min: 3, max: 60, step: 1, value: codeTimeoutMinutes,
                onChange: (e: any) => setCodeTimeoutMinutes(Number(e.target.value)) }),
            input(t('主模型单次输出上限（Token）', 'Primary output limit (tokens)'),
              { type: 'number', min: 1024, max: 32768, step: 1, value: primaryMaxTokens,
                onChange: (e: any) => setPrimaryMaxTokens(Number(e.target.value)) }),
            h('button', { type: 'button', style: accent, onClick: () => void save(),
              disabled: !!busy || loading || models.length < 2 || models.some((row: any) => !row.id)
                || !Number.isInteger(codeTimeoutMinutes) || codeTimeoutMinutes < 3 || codeTimeoutMinutes > 60
                || !Number.isInteger(primaryMaxTokens) || primaryMaxTokens < 1024 || primaryMaxTokens > 32768 },
              busy === 'save' ? t('检查连接中…', 'Checking connection…') : t('测试并保存', 'Test and save'))),
          h(RouterStatus),
          h(Diagnostics),
          message && h('p', { role: 'status' }, message),
          error && h('p', { role: 'alert' }, ({
            LMO_IMPORT_REFRESH_REQUIRED: t('提供商地址已变更或来源不可用。请重新导入。', 'The source moved or is unavailable. Import it again.'),
            LMO_IMPORT_MODEL_UNAVAILABLE: t('来源已移除此模型。请重新导入或选择其他模型。', 'The source removed this model. Import again or select another model.'),
            MISSING_CREDENTIAL: t('请先在提供商设置中配置 API 密钥。', 'Set the API key in the provider settings first.'),
          } as Record<string, string>)[error] ?? error)))
    }

    function ReportAuditDetails({ audit }: { audit: ReportAudit }) {
      if (!audit.evidence.length && !audit.claims.length) return null
      const matches = audit.evidence.filter(row => row.status !== 'missing').length
      const status = {
        matched: t('已匹配', 'Matched'),
        inconsistent: t('判据与原文不符', 'Criterion conflicts with the source'),
        corrected: t('本地已修正判据', 'Criterion corrected locally'),
        repaired: t('补写已匹配', 'Matched after repair'),
        missing: t('未找到对应判据', 'Criteria not found'),
      }
      return h('details', { style: { ...subtle, overflowWrap: 'anywhere' } },
        h('summary', { style: { cursor: 'pointer' } },
          t('本地验收检查', 'Local acceptance check'),
          audit.evidence.length ? ` · ${matches}/${audit.evidence.length}` : '',
          audit.claims.length ? ` · ${t('待核实表述', 'Claims to verify')} ${audit.claims.length}` : ''),
        audit.evidence.length ? h('ul', null, audit.evidence.map(row => h('li', { key: row.key },
          `${row.key} · ${t('模块', 'Module')} ${row.module} · ${row.source} · ${status[row.status]}`,
          row.reason ? h('div', null, row.reason) : null,
          row.excerpt ? h('div', null, row.excerpt) : null))) : null,
        audit.claims.length ? h('div', null,
          t('以下表述措辞较强，请对照原文核实。', 'Verify these strongly worded claims against the source.'),
          h('ul', null, audit.claims.map(claim => h('li', { key: claim }, claim)))) : null)
    }

    function TurnModel({ sessionId, turn, seq }: any) {
      const [trace, setTrace] = useState<any>(null)
      const number = turn?.turn
      // DSH mounts the tail while a turn is still running. History is published on turn/end.
      const open = turn?.status === 'open' && !turn?.end
      const closingSeq = open ? undefined : turn?.end?.seq ?? seq
      useEffect(() => {
        setTrace(null)
        if (open || !sessionId || !Number.isSafeInteger(number)) return
        const abort = new AbortController()
        let retry: ReturnType<typeof setTimeout> | undefined
        const load = async (remaining: number) => {
          try {
            const result = await api('turn', { session: sessionId, turn: number, signal: abort.signal })
            if (abort.signal.aborted) return
            if (result.trace) { setTrace({ ...result.trace, sessionId }); return }
          } catch { /* A transient host error can coincide with turn completion. */ }
          if (!abort.signal.aborted && remaining > 0) retry = setTimeout(() => void load(remaining - 1), 750)
        }
        void load(4)
        return () => { abort.abort(); clearTimeout(retry) }
      }, [sessionId, number, open, closingSeq])
      if (open || !trace || trace.sessionId !== sessionId || trace.turn !== number) return null
      const attempt = trace.attempts?.findLast((row: any) => !['report-prep', 'report-hedge'].includes(row.phase))
      const hit = attempt?.usage?.cacheReadTokens
      const prompt = (attempt?.usage?.inputTokens ?? 0) + (hit ?? 0) + (attempt?.usage?.cacheWriteTokens ?? 0)
      const cache = hit === undefined ? t('缓存命中未上报', 'Cache hit unreported')
        : t('缓存命中', 'Cache hit') + ' ' + hit.toLocaleString() + '/' + prompt.toLocaleString()
      const reportStatus = ({
        LMO_REPORT_BODY_TIMEOUT: t('报告正文等待超时', 'Timed out waiting for report text'),
        LMO_REPORT_WORKER_COMPLETED: t('备用模型完成，主模型未复核', 'Completed by backup model without lead review'),
        LMO_REPORT_WORKER_PARTIAL: t('备用模型交付部分结果', 'Partial report from backup model'),
        LMO_REPORT_EVIDENCE_ONLY: t('报告未完成，已保留原始材料', 'Report incomplete, source material retained'),
      } as Record<string, string>)[trace.fallback]
      const remaining = trace.reportQuality?.remaining
      const qualityStatus = remaining > 0 ? ` · ${t('待完成验收项', 'Pending acceptance items')} ${remaining}` : ''
      const calls: ModelCallCount[] = trace.modelCalls ?? []
      if (calls.length) {
        const totalCalls = calls.reduce((sum, row) => sum + row.count, 0)
        const totalMs = calls.reduce((sum, row) => sum + (row.requestMs ?? NaN), 0)
        const percent = new Intl.NumberFormat(navigator.language, { style: 'percent', maximumFractionDigits: 1 })
        const speed = new Intl.NumberFormat(navigator.language, { minimumFractionDigits: 1, maximumFractionDigits: 1 })
        const share = calls.map(({ model, count, requestMs, averageRate, estimated }) => {
          const time = requestMs !== undefined && totalMs > 0 ? percent.format(requestMs / totalMs) : '—'
          const duration = requestMs === undefined ? '' : `, ${speed.format(requestMs / 1000)} s`
          const rate = averageRate === undefined ? '—' : (estimated ? '≈' : '') + speed.format(averageRate) + ' tok/s'
          return `${model} ${time} (${count}/${totalCalls}${duration}, ${t('平均', 'avg')} ${rate})`
        })
        return h('div', null, h('span', { style: subtle, 'aria-label': t('本轮模型耗时占比、次数和平均速率', 'Model time share, calls and average speed this turn'),
          title: t('按请求发出至结束的累计时间计算，并行请求分别计时。a/b 为该模型请求次数/总请求次数。≈ 表示速率估算，— 表示缺少数据。',
            'Time share uses dispatch-to-end time and counts concurrent requests separately. a/b is model calls / total calls. ≈ means estimated and — means unavailable.') },
          t('模型耗时占比', 'Model time share'), ' · ', share.join(' · '), ' · ', cache,
          reportStatus ? ' · ' + reportStatus : '', qualityStatus),
          trace.reportQuality?.audit ? h(ReportAuditDetails, { audit: trace.reportQuality.audit }) : null)
      }
      if (!attempt) return null
      const why: Record<string, string> = {
        NO_DIRECT_SLOT: t('次模型无可用路线', 'No eligible worker route'),
        RATE_LIMIT: t('次模型限流后切换', 'Switched after worker rate limit'),
        TIMEOUT: t('次模型超时后切换', 'Switched after worker timeout'),
        UPSTREAM: t('次模型服务异常后切换', 'Switched after worker service error'),
        TRANSPORT: t('次模型连接中断后切换', 'Switched after worker connection failure'),
        UNEXPECTED_TOOL: t('次模型返回工具请求后切换', 'Switched after unexpected worker tool request'),
      }
      const model = attempt.responseModel ?? attempt.requestedModel
      const workerModels = [...new Set<string>((trace.workers ?? [])
        .filter((worker: any) => worker.status === 'succeeded' && worker.model).map((worker: any) => worker.model))]
      const auxiliary = (trace.attempts ?? []).filter((row: any) => ['report-prep', 'report-hedge', 'direct'].includes(row.phase))
      const tried = [...new Set<string>([...auxiliary.filter((row: any) => row !== attempt)
        .map((row: any) => row.responseModel ?? row.requestedModel), ...(trace.workers ?? [])
        .filter((row: any) => row.attempt > 0 && row.model && row.status !== 'succeeded').map((row: any) => row.model)])]
        .filter(id => id !== trace.reportOutcome?.model && !workerModels.includes(id))
      return h('span', { style: subtle, 'aria-label': t('LMO 本轮模型', 'LMO turn model') },
        attempt.phase === 'direct' ? t('次模型直答', 'Worker direct') : t('主模型', 'Lead model'), ' · ',
        attempt.responseModel ? model : t('请求模型', 'Requested model') + ' ' + model,
        trace.reportOutcome?.model ? ' · ' + t('次模型提炼', 'Worker evidence') + ' ' + trace.reportOutcome.model : '',
        workerModels.length ? ' · ' + t('次模型参与', 'Worker participation') + ' ' + workerModels.join('、') : '',
        tried.length ? ' · ' + t('次模型尝试未采用', 'Worker attempted, result not used') + ' ' + tried.join('、') : '',
        attempt.phase !== 'direct' && !trace.reportOutcome?.model && !workerModels.length && !tried.length
          ? ' · ' + t('本轮未调用次模型', 'No worker called') : '',
        attempt.phase !== 'direct' && why[trace.fallback] ? ' · ' + why[trace.fallback] : '',
        attempt.error ? ' · ' + (attempt.error === 'CANCELLED' ? t('已取消', 'Cancelled') : t('已中断', 'Interrupted')) : '',
        ' · ', cache, reportStatus ? ' · ' + reportStatus : '', qualityStatus)
    }

    function HealthStatus({ sessionId }: any) {
      const [snapshot, setSnapshot] = useState<any>(null)
      useEffect(() => {
        setSnapshot(null)
        if (!sessionId) return
        const abort = new AbortController()
        let timer: ReturnType<typeof setTimeout>
        async function refresh() {
          let running = false
          try {
            const result = await api('health', { session: sessionId, signal: AbortSignal.any([abort.signal, AbortSignal.timeout(2000)]) })
            if (!abort.signal.aborted) {
              running = !!result.turnStrategy
              setSnapshot({ session: sessionId, ...result })
            }
          } catch {
            if (!abort.signal.aborted) setSnapshot(null)
          }
          if (!abort.signal.aborted) timer = setTimeout(refresh, running ? 1000 : 3000)
        }
        void refresh()
        return () => { abort.abort(); clearTimeout(timer) }
      }, [sessionId])
      if (!sessionId) return null
      const view = snapshot?.session === sessionId ? snapshot : null
      const health = view?.health
      const statuses: Record<string, [string, string, string]> = {
        healthy: ['#39c77e', t('健康', 'Healthy'), t('近期样本充足，未观察到拥堵信号', 'Sufficient recent samples; no observed congestion')],
        degraded: ['#e5c04b', t('降级', 'Degraded'), t('观察到失败或并发额度降低', 'Observed failure or reduced concurrency')],
        congested: ['#ff9c45', t('拥堵', 'Congested'), t('当前资源冷却中', 'Resource cooldown active')],
        severe: ['#ff6269', t('严重', 'Severe'), t('近期存在严重等待', 'Recent severe wait observed')],
        unknown: ['#a3afbf', t('未知', 'Unknown'), t('没有足够新鲜的观测数据', 'Insufficient fresh observations')],
        'observed-ok': ['#39c77e', t('正常', 'Normal'), t('本会话最近一次请求正常结束，不代表长期健康', 'Latest call in this session completed normally; not a long-term health verdict')],
        'observed-slow': ['#e5c04b', t('较慢', 'Slow'), t('首段等待、输出停顿或整包响应至少 5 秒', 'Observed first segment wait, output gap or buffered response of at least 5 s')],
        'observed-busy': ['#ff9c45', t('拥堵', 'Busy'), t('最近一次请求被限流', 'Latest call was rate limited')],
        'observed-error': ['#ff6269', t('异常', 'Error'), t('最近一次实际调用发生错误', 'Latest observed call failed')],
        'observed-truncated': ['#e5c04b', t('截断', 'Truncated'), t('最近一次输出触达长度上限', 'Latest output reached its length limit')],
        'observed-unconfirmed': ['#ff6269', t('未确认', 'Unconfirmed'), t('最近一次调用未取得可信正常终态', 'Latest call has no confirmed normal terminal')],
        waiting: ['#a3afbf', t('等待', 'Waiting'), t('请求已发出，尚未取得首段', 'Dispatched; awaiting first segment')],
        observing: ['#39c77e', t('生成中', 'Generating'), t('实际请求正在输出', 'Observed active output')],
        stale: ['#a3afbf', t('已过期', 'Stale'), t('最近一次观测已超过 5 分钟', 'Last observation is older than 5 minutes')],
        unobserved: ['#a3afbf', t('未观测', 'Unobserved'), t('本会话未观测该模型；没有主动探测', 'No model call observed in this session; no active probe')],
        quarantine: ['#d4a8ff', t('隔离', 'Quarantine'), t('有未确认终态或其他进程在途记录，新请求受阻', 'Unconfirmed or foreign in-flight record; new requests blocked')],
      }
      const strategyLabels: Record<string, string> = { classic: t('固定', 'Classic'), adaptive: t('动态', 'Adaptive'),
        resilient: t('韧性', 'Resilient'), advanced: t('高级', 'Advanced') }
      const currentStrategy = view?.turnStrategy ?? health?.strategy
      const strategy = strategyLabels[currentStrategy] ?? '—'
      type CallRow = { model: string; rate?: number; estimated?: boolean; count?: number; requestMs?: number; tokens?: number }
      type ModelRow = { model: string; role: string; state: string; firstMs?: number; samples?: number }
      const actual: CallRow[] = Array.isArray(view?.actual) ? view.actual : []
      const observed: CallRow[] = Array.isArray(view?.observed) ? view.observed : []
      const last: CallRow[] = Array.isArray(view?.last) ? view.last : []
      const models: ModelRow[] = Array.isArray(health?.models) ? health.models : []
      const fallback = (role: string): ModelRow => ({ model: '', role, state: 'unknown' })
      const rows = [models[0] ?? fallback('lead'), models[1] ?? fallback('worker')]
      type PassiveRow = { model: string; state: string; ageMs: number; firstMs?: number }
      const passive: PassiveRow[] | undefined = Array.isArray(view?.passive) ? view.passive : undefined
      const stateOf = (row: ModelRow) => {
        if (health?.quarantined > 0 || row.state === 'quarantine') return 'quarantine'
        if (['severe', 'congested', 'degraded'].includes(row.state)) return row.state
        const evidence = passive?.find(call => call.model === row.model)
        if (evidence && statuses[evidence.state]) return evidence.state
        if (row.state === 'healthy') return 'healthy'
        return passive && row.model ? 'unobserved' : statuses[row.state] ? row.state : 'unknown'
      }
      const value = (x: unknown) => typeof x === 'number' && Number.isFinite(x) && x >= 0
      const number = (x: unknown, digits = 0) => value(x) ? Number(x).toLocaleString(navigator.language, { maximumFractionDigits: digits, minimumFractionDigits: digits }) : '—'
      const rateText = (rate?: number, estimated = false) => value(rate) && Number(rate) > 0 ? (estimated ? '≈' : '') + number(rate, 1) + ' tok/s' : '— tok/s'
      const metrics = (row: CallRow, prefix: string) => prefix + ' · ' + t('次数', 'Calls') + ' ' + number(row.count)
        + ' · ' + t('请求耗时', 'Request time') + ' ' + (value(row.requestMs) ? number(Number(row.requestMs) / 1000, 1) + ' s' : '—')
        + ' · Token ' + number(row.tokens) + (row.rate !== undefined ? ' · ' + t('平均', 'Avg') + ' ' + rateText(row.rate, row.estimated) : '')
      const labelFor = (row: ModelRow) => row.model || t('未配置', 'Not configured')
      const monogram = (row: ModelRow, i: number) => /^deepseek/i.test(row.model) ? ['D', '#60a5fa', '#213758']
        : /^qwen/i.test(row.model) ? ['Q', '#c0aaff', '#3a2c58']
        : [row.model ? Array.from(row.model)[0].toUpperCase() : String(i + 1), '#cbd5e1', '#344052']
      const icon = (row: ModelRow, i: number) => {
        const [letter, color, fill] = monogram(row, i)
        return h('span', { 'data-lmo-model-icon': true, 'aria-hidden': true,
          style: { display: 'inline-flex', alignItems: 'center', justifyContent: 'center', width: 19, height: 19, borderRadius: 6,
            background: fill, color, fontSize: 12, fontWeight: 700, flexShrink: 0 } }, letter)
      }
      const indicator = (state: string, color: string) => state === 'quarantine' ? h('span', { 'aria-hidden': true, style: { flexShrink: 0 } }, '🔒')
        : h('span', { 'aria-hidden': true, style: { backgroundColor: color, width: 7, height: 7, borderRadius: '50%',
          display: 'inline-block', flexShrink: 0, boxShadow: '0 0 0 1px rgba(255,255,255,.22)' } })
      const itemStyle = { display: 'inline-flex', alignItems: 'center', gap: 5, flexShrink: 0, minWidth: 0,
        whiteSpace: 'nowrap', color: foreground, fontSize: 'calc(var(--dsh-content-font-size-secondary, 13px))',
        fontVariantNumeric: 'tabular-nums', padding: '2px 4px', cursor: 'default' }
      // Use the host's own body-ported tooltip when available. Title is an
      // accessible native fallback for hosts that do not expose the primitive.
      const hover = (content: any, text: string) => HostTooltip ? h(HostTooltip,
        { label: text, side: 'top', align: 'end', portal: true, delayMs: 200, focusDelayMs: 0, maxWidth: 360, openOnClick: true }, content)
        : h('span', { title: text, style: { display: 'inline-flex', minWidth: 0 }, tabIndex: 0 }, content)
      const chip = (row: ModelRow, i: number) => {
        const state = stateOf(row), [color, label, reason] = statuses[state]
        const live = actual.filter(call => call.model === row.model)
        const activeTurn = observed.find(call => call.model === row.model)
        const recent = last.find(call => call.model === row.model)
        const evidence = passive?.find(call => call.model === row.model)
        const info = [
          labelFor(row) + ' · ' + (row.role === 'lead' ? t('主模型', 'Lead') : t('次模型', 'Worker')),
          label + ' · ' + (currentStrategy === 'classic' && state === 'unknown' ? t('固定策略不采集自适应健康样本', 'Classic does not collect adaptive health samples') : reason),
          t('策略', 'Strategy') + ' ' + strategy,
          t('首段', 'First segment') + ' ' + (value(row.firstMs) ? number(row.firstMs) + ' ms' : '—') + ' · n=' + number(row.samples),
          evidence ? t('本会话观测', 'Session observation') + ' · ' + t('首段', 'First segment') + ' ' + (value(evidence.firstMs) ? number(evidence.firstMs) + ' ms' : '—') + ' · ' + number(evidence.ageMs / 1000, 1) + ' s ' + t('前', 'ago') : '',
          live.length ? t('正在调用', 'Live call') + ' · ' + live.map(call => rateText(call.rate, call.estimated)).join(' / ') : '',
          activeTurn ? metrics(activeTurn, t('本轮', 'This turn')) : '',
          recent ? metrics(recent, t('上次', 'Last')) : '',
          !live.length && !activeTurn && !recent ? t('暂无本会话调用记录', 'No call observed in this session') : '',
        ].filter(Boolean).join('\n')
        return h('span', { key: i, style: { display: 'inline-flex', flexShrink: 0 }, 'data-lmo-model-slot': i + 1 },
          hover(h('span', { 'data-lmo-health-state': state, 'aria-label': labelFor(row) + ' ' + label,
            tabIndex: 0, style: itemStyle }, icon(row, i), indicator(state, color),
          h('span', { style: { color, fontWeight: 500 } }, label)), info))
      }
      const measurements = actual.filter(call => value(call.rate) && Number(call.rate) > 0)
      const rate = measurements.reduce((sum, call) => sum + Number(call.rate), 0)
      const estimated = measurements.length < actual.length || measurements.some(call => call.estimated)
      const speed = rateText(rate)
      const stats = [
        t('当前实时输出速率', 'Current live output rate') + ' ' + rateText(rate, estimated),
        t('策略', 'Strategy') + ' ' + strategy,
        t('调度等待', 'Waiting') + ' ' + number(health?.queued) + ' · ' + t('隔离', 'Quarantined') + ' ' + number(health?.quarantined),
        ...actual.map(call => call.model + ' · ' + rateText(call.rate, call.estimated)),
        ...observed.map(call => call.model + ' · ' + metrics(call, t('本轮', 'This turn'))),
        ...last.map(call => call.model + ' · ' + metrics(call, t('上次', 'Last'))),
      ].join('\n')
      // Mirror the host InputBar root clearance and card cap; the input.dock slot itself spans the whole composer seat.
      return h('div', { 'data-lmo-health-frame': true, style: { width: '100%', boxSizing: 'border-box', paddingInline: 'var(--dsh-composer-side-clearance, 16px)' } },
        h('div', { 'data-lmo-health': true, style: { display: 'flex', justifyContent: 'flex-end', alignItems: 'center', width: '100%', maxWidth: 'var(--dsh-composer-card-max-width, 912px)', marginInline: 'auto',
        minWidth: 0, gap: '2px 9px', flexWrap: 'wrap', whiteSpace: 'nowrap', padding: '2px 2px 0', boxSizing: 'border-box' } },
        ...rows.map(chip),
        hover(h('span', { 'data-lmo-live-tps': true, tabIndex: 0, 'aria-label': t('实时输出速率', 'Live output rate') + ' ' + speed,
          style: { ...itemStyle, color: 'var(--dsw-alias-label-secondary, #b9c9dc)', fontWeight: 500 } }, speed), stats)))
    }

    function Activity({ callId, phase: toolPhase }: any) {
      const [rows, setRows] = useState([])
      useEffect(() => {
        if (!callId || toolPhase === 'preparing') return
        const signal = new AbortController()
        let timer: ReturnType<typeof setTimeout>
        async function refresh() {
          let live = false
          try {
            const response = await api('activity', { call: callId, signal: signal.signal })
            if (signal.signal.aborted) return
            setRows(response.tasks)
            live = response.tasks.length === 0 || response.tasks.some((row: any) =>
              ['queued', 'running', 'retrying'].includes(row.status))
          } catch {
            // The conversation and normal tool result remain available while reconnecting.
          }
          if (!signal.signal.aborted) timer = setTimeout(refresh, live ? 650 : 4000)
        }
        void refresh()
        return () => { signal.abort(); clearTimeout(timer) }
      }, [callId, toolPhase])
      const count = rows.filter((row: any) => ['queued', 'running', 'retrying'].includes(row.status)).length
      return h('details', { style: box, 'aria-label': t('LMO 次模型活动', 'LMO worker activity') },
        h('summary', { 'aria-live': 'polite' }, 'LMO · ', t('次模型活动', 'Worker activity'),
          rows.length ? ` · ${rows.length - count}/${rows.length} ${t('已结束', 'settled')}` : ''),
        h('ul', { style: { margin: '6px 0', paddingInlineStart: 18 } },
          ...rows.map((row: any) => h('li', { key: row.id },
            row.title && h('div', null, row.title),
            h('strong', null, row.model || t('待分配', 'Awaiting assignment')),
            ` · ${label[row.status] ?? row.status}`,
            row.attempt ? ` · ${t('尝试', 'Attempt')} ${row.attempt}` : '',
            row.queueMs === undefined ? '' : ` · ${t('首次排队', 'Initial queue')} ${(row.queueMs / 1000).toFixed(1)} s`,
            row.parallelLimit === undefined ? '' : ` · ${t('并发上限', 'Concurrency limit')} ${row.parallelLimit}`,
            row.progressAt === undefined ? '' : ` · ${t('最近进展', 'Last progress')} ${new Date(row.progressAt).toLocaleTimeString()} `,
            row.progress === 'preparing' ? t('准备执行', 'Preparing')
              : row.progress === 'model' ? t('模型响应', 'Model response')
              : row.progress === 'file' ? t('完成文件操作', 'File operation finished') : '',
            row.elapsedMs === undefined ? '' : ` · ${(row.elapsedMs / 1000).toFixed(1)} s`,
            row.usage?.totalTokens === undefined ? '' : ` · ${row.usage.totalTokens.toLocaleString()} tok`,
            row.phase ? ' · ' + phase[row.phase] : '', row.error ? ' · ' + row.error : '',
            row.files?.length ? h('div', null, row.files.join(', ')) : null,
            row.rollbackId && row.phase === 'applied' ? h('div', { style: subtle },
              `${t('回退 ID', 'Rollback ID')} · ${row.rollbackId}`) : null))))
    }

    return {
      inject: ['slots'],
      apply(ctx: any) {
        ctx.slots.inject('settings.models.footer', () => ctx.slots.register({
          name: 'settings.models.footer', id: 'lmo-settings', order: 30,
        }, Settings))
        ctx.slots.inject('conversation.chat.turnTail', () => ctx.slots.register({
          name: 'conversation.chat.turnTail', id: 'lmo-turn-model', inject: (sessionId: string) => ({ sessionId }),
        }, TurnModel))
        ctx.slots.inject('conversation.input.dock', () => ctx.slots.register({
          name: 'conversation.input.dock', id: 'lmo-health-status', order: 100,
        }, HealthStatus))
        ctx.slots.inject('tool.call.toolview', () => ctx.slots.register({
          name: 'tool.call.toolview', key: 'lmo_dispatch',
        }, Activity))
      },
    }
  },
})
