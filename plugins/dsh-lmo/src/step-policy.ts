import { directInput } from './direct-route.ts'
import type { WireMessage } from './gateway.ts'
import { portable, readTools } from './read-safety.ts'

export type ReadStep = 'extract' | 'tool-field' | 'tool-analysis' | 'analysis' | 'review' | 'general'

// Classify only the user's request. A tool result cannot opt itself into fast mode.
export function classifyRead(messages: WireMessage[]): ReadStep {
  messages = messages.filter(m => m.role !== 'system')
  const query = messages.findLast(m => m.role === 'user')?.content?.trim() ?? ''
  const after = messages.at(-1)?.role === 'tool'
  const instruction = query.split(/[\r\n]/, 1)[0]
  const complex = /推算|计算|时序|最长|最短|耗时|统计|关联|分组|分析|原因|比较|排序|修复|审查|诊断|calculate|correlat|compar|review|debug|duration|latency|longest|shortest|count\b/i.test(instruction)
  // Read qualification alone does not establish code-review quality.
  if (/审查|代码评审|修复|\breview\b|\bdebug\b|\bfix\b/i.test(instruction)) return 'review'
  if (after) {
    const single = messages.at(-2)?.role === 'assistant' && messages.at(-2)?.tool_calls?.length === 1
    return single && !complex && /(?:只|仅)(?:返回|输出)(?:其中的|其)?[\w.-]+(?:字段)?(?:的)?值|return only (?:the )?[\w.-]+ (?:field|value)/i.test(instruction)
      ? 'tool-field' : 'tool-analysis'
  }
  if (complex) return 'analysis'
  if (directInput(query) || /^(?:只输出|仅输出|reply (?:with )?only)\s*[\w.-]{1,32}[。.,，!！\s]*(?:不要解释[。.]?)?$/i.test(query)
    || /^(?:找出|提取|列出).{0,40}(?:错误码|编号|字段|ID|邮箱|名称)/i.test(instruction)) return 'extract'
  return 'general'
}

export function thinkingFor(model: string, step: ReadStep) {
  if (!/qwen/i.test(model)) return undefined
  return step !== 'extract' && step !== 'tool-field'
}

// Preserve original messages for the lead. Strip private reasoning only on the
// paired read calls in a portable post-tool snapshot, never on arbitrary history.
export function readSnapshot(messages: WireMessage[], tools?: { function: { name: string } }[],
  context?: ReadonlySet<WireMessage>) {
  // DSH can append a trusted runtime/time context after the tool result. It
  // remains in the sent history, but is not a new user request or a tool action.
  const logical = messages.filter(m => m.role !== 'system' && !context?.has(m))
  if (logical.at(-1)?.role !== 'tool') return portable(messages, tools) ? messages : undefined
  const snapshot = messages.map(m => {
    if (m.role !== 'assistant' || !m.tool_calls?.length || !m.tool_calls.every(c => readTools.has(c.function.name))) return m
    const { reasoning_content, ...publicMessage } = m
    return publicMessage
  })
  return portable(snapshot, tools) ? snapshot : undefined
}
