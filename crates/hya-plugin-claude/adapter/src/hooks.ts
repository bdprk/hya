import { isRecord } from "./protocol"
import type { HookName as WireHookName, HookRegistration } from "./wire.gen"

export type { HookRegistration }
export type DeclaredHookPoint = `${string}/${string}:${string}`
export type ClaudeHookCommand = { readonly command: string; readonly timeoutSeconds: number }
export type ClaudeHookGroup = { readonly matcher: string; readonly commands: readonly ClaudeHookCommand[] }
export type CompiledHookGroup = ClaudeHookGroup & { readonly matches: (tool: string) => boolean }
export type ClaudeHooks = { readonly groups: Readonly<Record<string, readonly CompiledHookGroup[]>>; readonly eventNames?: Readonly<Record<string, string>> }

const CC_TO_HYA: Readonly<Record<string, WireHookName>> = { PreToolUse: "tool.execute.before", PostToolUse: "tool.execute.after", UserPromptSubmit: "message.user.before", PreCompact: "compaction.before", SessionStart: "session.start", SessionEnd: "session.end" }
const HYA_TO_CC: Readonly<Record<string, string>> = Object.fromEntries(Object.entries(CC_TO_HYA).map(([k, v]) => [v, k]))
const CLAUDE_TOOLS: Readonly<Record<string, string>> = { read: "Read", bash: "Bash", write: "Write", edit: "Edit", glob: "Glob", grep: "Grep" }
const CORE_KEYS = ["event", "command.execute.before", "message.user.before", "tool.execute.before", "tool.execute.after", "compaction.before", "session.start", "session.end"]

export const claudeToolName = (n: string): string => CLAUDE_TOOLS[n] ?? n, isDeclaredHookPoint = (v: unknown): v is DeclaredHookPoint => typeof v === "string" && /^[^/:][^:]*\/[^:]*[^/:]:[\s\S]+$/.test(v)
export const readHookAliases = (doc: unknown): Record<string, DeclaredHookPoint> => isRecord(doc) && isRecord(doc.hook_aliases) ? Object.fromEntries(Object.entries(doc.hook_aliases).filter(([k, v]) => k.length > 0 && isDeclaredHookPoint(v))) as Record<string, DeclaredHookPoint> : {}

export function parseClaudeHooks(doc: unknown, aliases?: Readonly<Record<string, DeclaredHookPoint>>): ClaudeHooks {
  const groups: Record<string, CompiledHookGroup[]> = Object.fromEntries(CORE_KEYS.map((k) => [k, []])), eventNames: Record<string, string> = {}
  if (!isRecord(doc)) return { groups, eventNames }
  const resolved = { ...readHookAliases(doc), ...aliases }
  for (const [ev, raw] of Object.entries(isRecord(doc.hooks) ? doc.hooks : doc)) {
    if (ev === "hook_aliases" || !Array.isArray(raw)) continue
    const hya = CC_TO_HYA[ev] ?? resolved[ev]; if (!hya) continue
    if (!CC_TO_HYA[ev]) eventNames[hya] = ev
    const bucket = (groups[hya] ??= [])
    for (const g of raw) {
      if (!isRecord(g)) continue
      const commands = (Array.isArray(g.hooks) ? g.hooks : []).filter((c): c is Record<string, unknown> => isRecord(c) && c.type === "command" && typeof c.command === "string" && c.command.length > 0)
        .map((c) => ({ command: c.command as string, timeoutSeconds: typeof c.timeout === "number" && c.timeout > 0 ? c.timeout : 60 }))
      if (!commands.length) continue
      const matcher = typeof g.matcher === "string" ? g.matcher : ""
      bucket.push({ matcher, commands, matches: compileHookMatcher(ev, matcher) })
    }
  }
  return { groups, eventNames }
}

export function hookRegistrationsFrom(hooks: ClaudeHooks): readonly HookRegistration[] {
  return Object.keys(hooks.groups).filter((n) => (hooks.groups[n]?.length ?? 0) > 0).sort().map((name) => {
    const reg = { name: name as WireHookName }, gs = hooks.groups[name] ?? []
    if ((name !== "tool.execute.before" && name !== "tool.execute.after") || gs.some(({ matcher }) => !matcher.trim() || matcher.trim() === "*" || !EXACT_LIST.test(matcher))) return reg
    const names = new Set(gs.flatMap(({ matcher }) => exactNames(matcher)))
    if (names.size === 0 || [...names].some((n) => !/^[-a-zA-Z0-9_.:/]+$/.test(n))) return reg
    for (const [native, claude] of Object.entries(CLAUDE_TOOLS)) if (names.has(claude)) names.add(native)
    return { ...reg, matcher: [...names].join("|") }
  })
}

// Claude Code matcher semantics: "" or "*" match all, a name list split on "|" or "," matches exactly, anything else is an unanchored RegExp.
const EXACT_LIST = /^[A-Za-z0-9_\- ,|]*$/
const exactNames = (m: string): string[] => m.split(/[|,]/).map((p) => p.trim()).filter(Boolean)
function matcherTest(m: string): (tool: string) => boolean {
  const t = m.trim()
  if (!t || t === "*") return () => true
  if (EXACT_LIST.test(t)) { const names = exactNames(t); return (tool) => names.includes(tool) }
  const re = new RegExp(t); return (tool) => re.test(tool)
}
export function compileHookMatcher(event: string, matcher: string): (tool: string) => boolean {
  try { return matcherTest(matcher) } catch (e) {
    throw new Error(`${HYA_TO_CC[event] ?? event} matcher ${JSON.stringify(matcher)} is not a valid regular expression: ${String(e)}`)
  }
}
export const claudeHookPayload = (hookName: string, p: { session?: string; cwd?: string; tool?: string; input?: unknown; result?: unknown; eventName?: string }) => ({
  session_id: p.session ?? "", transcript_path: "", cwd: p.cwd ?? process.cwd(), hook_event_name: p.eventName ?? HYA_TO_CC[hookName] ?? hookName,
  ...(hookName === "tool.execute.before" || hookName === "tool.execute.after" ? { tool_name: p.tool ?? "", tool_input: p.input ?? {} } : {}),
  ...(hookName === "tool.execute.after" ? { tool_response: p.result ?? null } : {}),
})

export async function runClaudeHookCommand(hook: ClaudeHookCommand, payload: unknown, root?: string): Promise<{ readonly stdout: string }> {
  const proc = Bun.spawn(["sh", "-c", root === undefined ? hook.command : hook.command.replaceAll("${CLAUDE_PLUGIN_ROOT}", root)], { ...(root === undefined ? {} : { cwd: root }), env: root === undefined ? process.env : { ...process.env, CLAUDE_PLUGIN_ROOT: root }, stdin: new Blob([JSON.stringify(payload)]), stdout: "pipe", stderr: "pipe" })
  const timer = setTimeout(() => proc.kill(), hook.timeoutSeconds * 1000)
  try { const [stdout, stderr, code] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited]); if (code !== 0) throw new Error(`Claude hook exited ${code}: ${stderr}`); return { stdout } } finally { clearTimeout(timer) }
}

// Parse the object that opens at the first "{", found with one string-aware brace scan.
export function firstJsonObject(stdout: string): Record<string, unknown> | undefined {
  const start = stdout.indexOf("{"); if (start < 0) return undefined
  let depth = 0, inString = false
  for (let i = start; i < stdout.length; i++) {
    const c = stdout[i]
    if (inString) { if (c === "\\") i++; else if (c === '"') inString = false }
    else if (c === '"') inString = true
    else if (c === "{") depth++
    else if (c === "}" && --depth === 0) { try { const v: unknown = JSON.parse(stdout.slice(start, i + 1)); return isRecord(v) ? v : undefined } catch { return undefined } }
  }
}

export function toolDecisionFromClaudeStdout(stdout: string): { readonly outcome: "continue" } | { readonly outcome: "veto"; readonly reason: string } | undefined {
  const decide = (o: Record<string, unknown>) => {
    const reason = typeof o.reason === "string" ? o.reason : typeof o.permissionDecisionReason === "string" ? o.permissionDecisionReason : "blocked by Claude Code hook"
    if (o.decision === "block" || o.permissionDecision === "deny" || o.permissionDecision === "ask") return { outcome: "veto" as const, reason }
    if (o.decision === "approve" || o.permissionDecision === "allow") return { outcome: "continue" as const }
  }
  const p = firstJsonObject(stdout)
  return p ? decide(p) ?? (isRecord(p.hookSpecificOutput) ? decide(p.hookSpecificOutput) : undefined) : undefined
}
