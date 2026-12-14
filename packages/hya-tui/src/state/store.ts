import { AsyncLocalStorage } from "node:async_hooks"
import { batch, createMemo, createSignal, type Accessor, type Setter } from "solid-js"
import { stripTerminalControls, type WebInfo } from "../cli"
import { HttpError, type AgentModelState, type BackgroundJob, type AgentSummary, type ApprovalScope, type AttachmentPart, type Bootstrap, type BundleSummary, type CatalogDiagnostic, type CommandSummary, type ForkSource, type Interaction, type McpServerStatus, type MessageError, type MessageInfo, type MessagePart, type ModelSummary, type PermissionGroupMember, type ProjectInfo, type PromptAttachment, type ProviderSummary, type RevertedFile, type SavedRule, type ServerGenerationAvailable, type SessionInfo, type SkillDiagnostic, type SkillListing, type SkillSummary, type StreamEvent, type TodoItem, type TokenUsage, type ToolCallPart, type UpdateProgress, type VcsStatus, type SessionPlacement, type SessionRevert } from "../client"
import { apiOperationNames, operations, type CompletionContext } from "../commands"
import { formatBytes, type VimMode } from "../composer/input"
import { builtinPreset, type StatusSegment, type TuiStructure } from "../config/tuiConfig"
import { extensionManager, type ExtensionInfo } from "../extensions/manager"
import { isShiftTab, type KeyLike } from "../keys"
import type { ActiveView } from "../views/views"
import { defaultPaneLayout, normalizePaneFocus, paneLeaves, paneNodes, toggledProjectsSidebar, toggledSidebar, visiblePaneRoot, type PaneKind, type PaneLayout, type SidebarMode, type VisiblePaneOptions } from "./panes"

export { stripTerminalControls }
export const errorLine = (error: unknown) => (error instanceof HttpError ? error.detail : error instanceof TypeError ? `unavailable: ${error.message}` : error instanceof Error ? error.message : String(error)).split(/\r?\n/).map((p) => stripTerminalControls(p).trim()).find(Boolean) ?? "unknown error"

export interface PickerRow { id: string; label: string; shortcut?: string; name?: string; detail?: string; tag?: string; current?: boolean }
export interface PickerAction { id: string; key: string; ctrl?: boolean; label: string; prompt: "value" | "confirm" | "none"; confirmText?: string; disabled?: (row: PickerRow) => string | undefined }
export interface PickerState { title: string; description?: string; rows: PickerRow[]; query: string; index: number; hint?: string; actions?: readonly PickerAction[]; maxRows?: number; detailPane?: boolean; columns?: { shortcut: string; label: string; tag: string }; contextMenu?: { x: number; y: number }; mode?: "list" | "rename" | "confirm"; actionRow?: string; actionId?: string; editValue?: string; confirmText?: string }
export type PickerOutcome = { type: "none" | "close" } | { type: "update"; state: PickerState } | { type: "select"; row: PickerRow } | { type: "commit"; id: string; row: PickerRow; value?: string }
export interface PickerCallbacks { onSelect(row: PickerRow): void | Promise<void>; onAction?(id: string, row: PickerRow, value?: string): void | Promise<void>; onHighlight?(row: PickerRow): void; onCancel?(): void }
export type PickerSpec = Omit<PickerState, "query" | "index" | "mode" | "actionRow" | "actionId" | "editValue" | "confirmText"> & PickerCallbacks
export type ActivePicker = PickerState & PickerCallbacks
export const defaultPickerHint = "↑↓ select · Enter chooses · Esc closes · type to filter", pickerMaxRows = 10
const currentIdx = (rows: PickerRow[]) => Math.max(0, rows.findIndex((r) => r.current)), isEnter = (k: KeyLike) => k.name === "return" || k.name === "enter" || k.name === "kpenter"
export const createPicker = (o: Omit<PickerSpec, keyof PickerCallbacks>): PickerState => ({ ...o, query: "", index: currentIdx(o.rows), mode: "list" })
export const pickerMatches = (rows: PickerRow[], query: string) => { const ws = query.toLowerCase().split(/\s+/).filter(Boolean); return ws.length ? rows.filter((r) => { const h = `${r.label}\n${r.id}\n${r.tag ?? ""}\n${r.shortcut ?? ""}\n${r.detail ?? ""}`.toLowerCase(); return ws.every((w) => h.includes(w)) }) : rows }
export const pickerRows = (s: PickerState) => pickerMatches(s.rows, s.query), pickerHighlighted = (s: PickerState) => pickerRows(s)[s.index]
export const pickerWindow = (count: number, index: number, height: number) => { if (count <= height) return { start: 0, end: count }; const start = Math.min(Math.max(0, index - height + 1), count - height); return { start, end: start + height } }
const toList = (s: PickerState): PickerState => ({ ...s, mode: "list", actionRow: undefined, actionId: undefined, editValue: undefined, confirmText: undefined })
const withQuery = (s: PickerState, query: string): PickerState => ({ ...s, query, index: query ? 0 : currentIdx(s.rows) })
const printable = (k: KeyLike) => !k.ctrl && !k.meta && k.sequence.length === 1 && k.sequence >= " " && k.sequence !== "\x7f"
export function pickerKey(state: PickerState, key: KeyLike): PickerOutcome {
  if (state.mode === "rename" || state.mode === "confirm") {
    if (key.name === "escape") return { type: "update", state: toList(state) }
    if (isEnter(key)) { const row = state.rows.find((c) => c.id === state.actionRow); return row ? { type: "commit", id: state.actionId ?? "", row, ...(state.mode === "rename" ? { value: state.editValue ?? "" } : {}) } : { type: "update", state: toList(state) } }
    if (state.mode === "rename") return key.name === "backspace" ? { type: "update", state: { ...state, editValue: (state.editValue ?? "").slice(0, -1) } } : printable(key) ? { type: "update", state: { ...state, editValue: (state.editValue ?? "") + key.sequence } } : { type: "none" }
    return { type: "none" }
  }
  const rows = pickerRows(state), action = !key.meta && !key.shift ? (state.actions ?? []).find((a) => a.key === key.name && Boolean(a.ctrl) === Boolean(key.ctrl)) : undefined
  if (action) {
    const row = rows[state.index]; if (action.prompt === "none") return { type: "commit", id: action.id, row: row ?? { id: "", label: "" } }; if (!row) return { type: "none" }
    const disabled = action.disabled?.(row); if (disabled) return { type: "update", state: { ...state, hint: disabled } }
    return action.prompt === "value" ? { type: "update", state: { ...state, mode: "rename", actionRow: row.id, actionId: action.id, editValue: row.name ?? row.label } } : { type: "update", state: { ...state, mode: "confirm", actionRow: row.id, actionId: action.id, confirmText: (action.confirmText ?? 'Delete "{label}"? Enter confirms · Esc cancels').replace("{label}", row.name ?? row.label) } }
  }
  if (key.name === "escape") return { type: "close" }
  if (isEnter(key)) { const r = rows[state.index]; return r ? { type: "select", row: r } : { type: "none" } }
  if (key.ctrl || key.meta) return key.ctrl && !key.meta && key.name === "u" ? { type: "update", state: withQuery(state, "") } : { type: "none" }
  if (key.name === "up" || (key.name === "tab" && key.shift)) return rows.length ? { type: "update", state: { ...state, index: (state.index - 1 + rows.length) % rows.length } } : { type: "none" }
  if (key.name === "down" || key.name === "tab") return rows.length ? { type: "update", state: { ...state, index: (state.index + 1) % rows.length } } : { type: "none" }
  if (state.description) return { type: "none" }
  return key.name === "backspace" ? (state.query ? { type: "update", state: withQuery(state, state.query.slice(0, -1)) } : { type: "none" }) : printable(key) ? { type: "update", state: withQuery(state, state.query + key.sequence) } : { type: "none" }
}

export interface PermissionModeInfo { id: string; title?: string; description?: string; source?: string }
export const defaultMode = "default", bypassConfirmText = "Enable bypass? Tools can run without permission prompts · Enter confirms · Esc cancels"
export const builtinModes: readonly PermissionModeInfo[] = [
  { id: defaultMode, title: "Default", description: "Allow workspace reads and ask for other actions.", source: "builtin" },
  { id: "accept_edits", title: "Accept edits", description: "Allow workspace reads, edits, and writes.", source: "builtin" },
  { id: "plan", title: "Plan", description: "Allow read-only analysis and require approval for mutations.", source: "builtin" },
  { id: "dont_ask", title: "Don't ask", description: "Reject actions that require prompting.", source: "builtin" },
  { id: "bypass", title: "Bypass", description: "Skip permission prompts. Policy controls explicit denials.", source: "builtin" },
]
export const canonicalMode = (m: string) => !m || m === "manual" ? defaultMode : m === "yolo" ? "bypass" : m
export const effectiveMode = (s: { selected?: { permissionMode?: string }; pendingMode?: string }) => (s.selected ? s.selected.permissionMode : s.pendingMode) || defaultMode
const listedModes = (l: readonly PermissionModeInfo[]) => !l.length ? builtinModes : [...builtinModes.flatMap((m) => l.find((r) => r.id === m.id) ?? l.find((r) => canonicalMode(r.id) === m.id) ?? []), ...l.filter((r) => r.id && !builtinModes.some((b) => b.id === canonicalMode(r.id)))]
export const modeCycle = (l: readonly PermissionModeInfo[]) => [...new Set(listedModes(l).map((m) => m.id))]
export const nextMode = (cur: string, cycle: readonly string[]) => { const at = cycle.findIndex((m) => canonicalMode(m) === canonicalMode(cur)); return cycle[at < 0 ? 0 : (at + 1) % cycle.length] ?? defaultMode }
export interface ModeConfirm { target: string; from: string }
export const requestMode = (target: string, cur: string, confirmed: boolean): { type: "same" } | { type: "confirm"; confirm: ModeConfirm } | { type: "apply"; mode: string } => canonicalMode(target) === canonicalMode(cur) ? { type: "same" } : canonicalMode(target) === "bypass" && !confirmed ? { type: "confirm", confirm: { target, from: cur || defaultMode } } : { type: "apply", mode: target }
export { isShiftTab }
export const confirmKey = (k: KeyLike, c: ModeConfirm, cycle: readonly string[]): { type: "confirm" | "cancel" | "pass" } | { type: "advance"; mode: string } => !k.ctrl && !k.meta && !k.shift && isEnter(k) ? { type: "confirm" } : k.name === "escape" ? { type: "cancel" } : isShiftTab(k) ? (() => { const n = nextMode(c.target, cycle); return canonicalMode(n) === canonicalMode(c.from) ? { type: "cancel" } : { type: "advance", mode: n } })() : { type: "pass" }
export const modeDisplay = (mode: string, l: readonly PermissionModeInfo[]): { text: string; tone: "normal" | "error" | "accent" } => { const id = canonicalMode(mode); return id === defaultMode ? { text: defaultMode, tone: "normal" } : id === "bypass" ? { text: "⚠ bypass", tone: "error" } : { text: l.find((r) => r.id === id)?.title || builtinModes.find((r) => r.id === id)?.title || id, tone: "accent" } }
export const modeNotice = (mode: string, l: readonly PermissionModeInfo[]) => { const id = canonicalMode(mode), t = l.find((r) => r.id === id)?.title; return `Permission mode → ${id !== defaultMode && id !== "bypass" && t && t !== id ? `${t} (${id})` : id}` }
export const modeRows = (l: readonly PermissionModeInfo[], cur: string): PickerRow[] => { const eff = canonicalMode(cur); return listedModes(l).map((m) => ({ id: m.id, label: m.title || m.id, tag: m.source || "", detail: m.description ?? "", current: canonicalMode(m.id) === eff })) }

export const noProjectStatus = "No project is open · choose a project or start a temporary session"
const trimSlashes = (p: string) => p.length > 1 ? p.replace(/\/+$/, "") || "/" : p
export const pathInside = (p: string, root: string) => { const b = trimSlashes(root), t = trimSlashes(p); return b === "/" ? t.startsWith("/") : t === b || t.startsWith(`${b}/`) }
export const projectContains = (project: ProjectInfo, p: string) => project.roots.some((r) => pathInside(p, r))
export const activeProject = (s: { projects: readonly ProjectInfo[]; activeProjectId: string | undefined }) => s.activeProjectId ? s.projects.find((p) => p.id === s.activeProjectId) : undefined
export const projectScope = (project: ProjectInfo, dir: string, remote: boolean) => !remote && projectContains(project, dir) ? dir : project.roots[0] ?? (remote ? "" : dir)
export const sessionPlacement = (i: { project: ProjectInfo | undefined; directory: string; remote: boolean; temporary?: boolean }): SessionPlacement | undefined => i.temporary ? { temporary: true } : i.project ? (!i.remote && projectContains(i.project, i.directory) ? { projectId: i.project.id, workdir: i.directory } : { projectId: i.project.id }) : i.remote ? undefined : { workdir: i.directory }
export function sessionsInScope(sessions: readonly SessionInfo[], activeProjectId: string | undefined, allProjects: boolean): SessionInfo[] {
  if (allProjects || !activeProjectId) return [...sessions]
  const kept = new Set<string>(), queue: string[] = []
  for (let i = 0; i < sessions.length; i++) {
    const s = sessions[i]!
    if (!s.parent && (s.kind === "SESSION_KIND_TEMPORARY" || s.projectId === activeProjectId)) { kept.add(s.id); queue.push(s.id) }
  }
  const byParent = childrenByParent(sessions)
  for (let i = 0; i < queue.length; i++) {
    const kids = byParent.get(queue[i]!); if (!kids) continue
    for (let j = 0; j < kids.length; j++) { const id = kids[j]!.id; if (!kept.has(id)) { kept.add(id); queue.push(id) } }
  }
  return sessions.filter((s) => kept.has(s.id))
}
export const newestTopLevelSession = (sessions: readonly SessionInfo[], projectId: string, opts: { includeArchived?: boolean } = {}) => sessions.filter((s) => !s.parent && (opts.includeArchived || !s.archived) && s.projectId === projectId).reduce<SessionInfo | undefined>((b, s) => !b || (Date.parse(s.timeUpdated ?? "") || 0) > (Date.parse(b.timeUpdated ?? "") || 0) ? s : b, undefined)

export const forkHeadId = "__head__", revertIndicatorId = "revert-pending"
const plural = (n: number, w: string) => `${n} ${w}${n === 1 ? "" : "s"}`
export function revertSummary(files: readonly RevertedFile[] | undefined, { undone, workdir }: { undone: boolean; workdir: string }): string {
  const head = undone ? "Restored" : "Reverted", rows = files ?? []; if (!rows.length) return head
  const root = workdir.replace(/\/+$/, ""), rel = (p: string) => root && p.startsWith(`${root}/`) ? p.slice(root.length + 1) : p, c = (a: string) => rows.filter((f) => f.action === a).length
  return [head, c("restored") ? `${plural(c("restored"), "file")} restored` : "", c("deleted") ? `${c("deleted")} deleted` : "", c("unchanged") ? `${c("unchanged")} unchanged` : "", ...["skipped", "failed"].flatMap((a) => rows.filter((r) => r.action === a).map((f) => `${a} ${rel(f.path)}${f.reason ? ` (${f.reason})` : ""}`))].filter(Boolean).join(" · ")
}
export const revertIndicator = (r: SessionRevert) => { const n = r.hiddenMessages ?? 0; return `↶ ${n > 0 ? plural(n, "message") : "messages"} reverted · /redo restores ${n === 1 ? "it" : "them"} · the next prompt makes it permanent` }
export const forkRows = (views: readonly MessageView[]): PickerRow[] => [{ id: forkHeadId, label: "Fork at the latest message", detail: "copies every message", current: true }, ...views.filter((v) => v.role === "user" && !v.queued).map((v, i): PickerRow => ({ id: v.id, label: v.blocks.map((b) => b.kind === "text" ? b.text : "").join(" ").replace(/\s+/g, " ").trim() || "(empty prompt)", tag: `#${i + 1}`, detail: "copies the messages before it" })).reverse()]
export const forkSourceText = (src: ForkSource | undefined, sessions: readonly SessionInfo[]) => src?.session ? `forked from ${sessions.find((c) => c.id === src.session)?.title || src.session}` : undefined
export function sessionRow(current: SessionInfo, row: SessionInfo): SessionInfo {
  if (current.lastSeq && row.lastSeq && BigInt(row.lastSeq) < BigInt(current.lastSeq)) return current
  // Full ProtoJSON session snapshots omit booleans when false.
  const merged: SessionInfo = { ...current, ...row, busy: row.busy ?? false }; if (!row.revert) delete merged.revert; if (!row.forkedFrom) delete merged.forkedFrom; if (!row.bundlesOutdated) delete merged.bundlesOutdated; if (!row.reloadPending) delete merged.reloadPending; if (!row.serverUpdateAvailable) delete merged.serverUpdateAvailable; if (!row.pinnedServerInstance) delete merged.pinnedServerInstance; if (!row.ownCost) delete merged.ownCost; if (!row.totalCost) delete merged.totalCost; if (row.instructions === undefined) delete merged.instructions; return merged
}
export const isSessionPinnedToOlderGeneration = (s: SessionInfo | undefined): boolean => Boolean(s && (s.reloadPending || s.bundlesOutdated || (s.runtimeGeneration && s.latestGeneration && s.runtimeGeneration !== s.latestGeneration)))

type GroupResponse = { decision: "PERMISSION_GROUP_DECISION_ALLOW"; scope: ApprovalScope } | { decision: "PERMISSION_GROUP_DECISION_DENY_GROUP" } | { decision: "PERMISSION_GROUP_DECISION_SPLIT_INDIVIDUAL" }
export type PromptChoice = { kind: "group"; response: GroupResponse } | { kind: "allowOnce" | "allowAlways" | "deny" | "other" | "reject" } | { kind: "answer"; answer: string }
export interface PromptOption { label: string; digit?: number; detail?: string; choice: PromptChoice }
export interface PromptView { id: string; kind: "permission" | "question"; session: string; title: string; header?: string; headline: string; summary?: string; tool?: string; asker: string; child: boolean; body: ToolLine[]; group?: { pattern: string; effect: string; count: number; subjectsLabel: string }; options: PromptOption[]; position: number; total: number; step?: { index: number; count: number } }
export interface PromptContext { selected: SessionInfo | undefined; sessions: readonly SessionInfo[]; messages: readonly MessageInfo[]; descendantIds?: readonly string[]; questionAnswers?: QuestionAnswers }
/** Answers to the leading questions of each pending multi-question ask. */
export type QuestionAnswers = Record<string, string[]>
export type RespondBody = { permissionGroup: GroupResponse } | { permission: { allowed: boolean; persist: boolean } } | { question: { answer: string } | { rejected: true; unsupportedReason?: string } } | { questionBatch: { answers: { labels: string[] }[] } }
export interface PromptMemberPage { id: string; members: PermissionGroupMember[]; offset: number; next?: string; loading: boolean }
export const promptBodyLines = 8
const rec = (v: unknown): Record<string, unknown> => v && typeof v === "object" && !Array.isArray(v) ? v as Record<string, unknown> : {}, str = (v: unknown) => typeof v === "string" ? v : undefined
export const isQuestion = (i: Interaction) => i.type?.includes("QUESTION") ?? false
export const questionsOf = (i: Interaction): unknown[] => { const qs = i.payload?.questions; return Array.isArray(qs) ? qs : [] }
const optionLabels = (v: unknown) => (Array.isArray(v) ? v : []).map((o) => typeof o === "string" ? o : str(rec(o).label)).filter((x): x is string => Boolean(x))
export const requiredQuestionOptions = (question: unknown) => { const q = rec(question); return q.custom === true ? [] : optionLabels(q.options) }
const clipBody = (lines: ToolLine[], max = promptBodyLines): ToolLine[] => { if (lines.length <= max) return lines; const tail = Math.ceil((max - 1) / 2), head = max - 1 - tail, hidden = lines.slice(head, lines.length - tail).reduce((n, l) => { const m = l.tone === "muted" ? /^… (\d+) lines hidden$/.exec(l.text) : null; return n + (m ? Number(m[1]) : 1) }, 0); return [...lines.slice(0, head), { text: `… ${hidden} lines hidden`, tone: "muted" }, ...lines.slice(lines.length - tail)] }
const partChildIdsCache = new WeakMap<MessagePart, { raw: string; ids: readonly string[] }>()
const emptyIds: readonly string[] = []
function extractPartChildIds(part: MessagePart): readonly string[] {
  const raw = part.toolCall?.outputJson
  if (!raw) return emptyIds
  const cached = partChildIdsCache.get(part)
  if (cached && cached.raw === raw) return cached.ids
  if (!raw.includes("child_session_id") && !raw.includes("members") && !raw.includes("children")) {
    partChildIdsCache.set(part, { raw, ids: emptyIds })
    return emptyIds
  }
  const ids: string[] = []
  const add = (v: unknown) => { const id = str(v)?.trim(); if (id) ids.push(id) }
  const addList = (v: unknown) => { if (Array.isArray(v)) for (const e of v) { if (typeof e === "string") add(e); else { const r = rec(e); add(r.child); add(r.sessionId); add(r.session) } } }
  try { const j = rec(JSON.parse(raw)), meta = rec(j.metadata); add(j.child_session_id); add(meta.child_session_id); addList(meta.members); addList(meta.children) } catch {}
  const result = ids.length ? ids : emptyIds
  partChildIdsCache.set(part, { raw, ids: result })
  return result
}
export function observedChildIds(messages: readonly MessageInfo[], selected?: SessionInfo): string[] {
  const ids = new Set<string>(), selId = selected?.id, add = (v: unknown) => { const id = str(v)?.trim(); if (id && id !== selId) ids.add(id) }
  const addList = (v: unknown) => { if (Array.isArray(v)) for (const e of v) { if (typeof e === "string") add(e); else { const r = rec(e); add(r.child); add(r.sessionId); add(r.session) } } }
  for (let i = 0; i < messages.length; i++) {
    const parts = messages[i]!.parts; if (!parts) continue
    for (let j = 0; j < parts.length; j++) {
      const partIds = extractPartChildIds(parts[j]!)
      for (let k = 0; k < partIds.length; k++) { const id = partIds[k]!; if (id !== selId) ids.add(id) }
    }
  }
  for (const slice of Object.values(rec(selected?.extensions))) { const st = rec(slice); addList(st.members); addList(st.children); for (const e of Object.values(rec(st.roster))) { const r = rec(e); add(r.session); add(r.sessionId) } }
  return [...ids]
}
const sessionChildrenCache = new WeakMap<readonly SessionInfo[], Map<string, SessionInfo[]>>()
function childrenByParent(sessions: readonly SessionInfo[]): Map<string, SessionInfo[]> {
  let map = sessionChildrenCache.get(sessions)
  if (!map) {
    map = new Map()
    for (let i = 0; i < sessions.length; i++) {
      const s = sessions[i]!; if (!s.parent || s.parent === s.id) continue
      let list = map.get(s.parent); if (!list) { list = []; map.set(s.parent, list) }; list.push(s)
    }
    sessionChildrenCache.set(sessions, map)
  }
  return map
}
export function treeSessionIds(root: string, sessions: readonly SessionInfo[], direct: Iterable<string> = []): Set<string> {
  const tree = new Set<string>([root]), queue: string[] = [root]
  for (const d of direct) if (d && !tree.has(d)) { tree.add(d); queue.push(d) }
  const byParent = childrenByParent(sessions)
  for (let i = 0; i < queue.length; i++) {
    const kids = byParent.get(queue[i]!); if (!kids) continue
    for (let j = 0; j < kids.length; j++) { const id = kids[j]!.id; if (!tree.has(id)) { tree.add(id); queue.push(id) } }
  }
  return tree
}
export const hasBusyDescendant = (s: { selected: SessionInfo | undefined; sessions: readonly SessionInfo[] }) => {
  const root = s.selected?.id; if (!root) return false
  const byParent = childrenByParent(s.sessions), visited = new Set<string>([root]), queue: string[] = [root]
  for (let i = 0; i < queue.length; i++) {
    const kids = byParent.get(queue[i]!); if (!kids) continue
    for (let j = 0; j < kids.length; j++) {
      const kid = kids[j]!; if (visited.has(kid.id)) continue
      if (!kid.archived && kid.busy === true) return true
      visited.add(kid.id); queue.push(kid.id)
    }
  }
  return false
}
const ctxTreeIds = (ctx: PromptContext) => ctx.selected ? treeSessionIds(ctx.selected.id, ctx.sessions, [...observedChildIds(ctx.messages, ctx.selected), ...(ctx.descendantIds ?? [])]) : new Set<string>()
export const promptQueue = (interactions: readonly Interaction[], ctx: PromptContext) => !ctx.selected || !interactions.length ? [] : (() => { const tree = ctxTreeIds(ctx); return interactions.filter((i) => i.session !== undefined && tree.has(i.session)) })()
export const waitingKind = (interactions: readonly Interaction[], session: string): "approval" | "answer" | undefined => { if (!interactions.length) return undefined; const asks = interactions.filter((i) => i.session === session); return !asks.length ? undefined : asks.some((i) => !isQuestion(i)) ? "approval" : "answer" }
export const mergeInteractions = (listed: readonly Interaction[], known: ReadonlyMap<string, Interaction>, resolved: ReadonlySet<string>) => listed.filter((r) => !resolved.has(r.id)).map((r) => { const live = known.get(r.id); return !live ? r : { ...r, ...(!r.options?.length && live.options?.length ? { options: live.options } : {}), ...(!r.detail && live.detail ? { detail: live.detail } : {}), ...(!r.payload && live.payload ? { payload: live.payload } : {}) } })
const groupSubjects = (ms: readonly PermissionGroupMember[]): ToolLine[] => [...new Set(ms.map((m) => (m.action === "external_directory" ? str(m.input?.path) : undefined) || m.resource).filter((x): x is string => Boolean(x)))].map((text) => ({ text, tone: "fg" }))
const groupDeny: PromptChoice = { kind: "group", response: { decision: "PERMISSION_GROUP_DECISION_DENY_GROUP" } }
const groupScopes = [["APPROVAL_SCOPE_STEP", "Allow for this step"], ["APPROVAL_SCOPE_TURN", "Allow for this turn"], ["APPROVAL_SCOPE_SESSION", "Allow for this session"], ["APPROVAL_SCOPE_ALWAYS", "Always allow"]] as const

export function promptView(interaction: Interaction, ctx: PromptContext, position: number, total: number): PromptView {
  const session = interaction.session ?? "", sel = ctx.selected, listed = ctx.sessions.find((r) => r.id === session), isRoot = Boolean(sel && session === sel.id && !sel.parent)
  const label = ["child session", listed?.agent || (session === sel?.id ? sel.agent : "")].filter(Boolean).join(" ")
  const base = { id: interaction.id, session, asker: isRoot ? (sel!.agent || "agent") : (listed?.title ? `${label} · ${listed.title}` : label), child: !isRoot, position, total }
  if (isQuestion(interaction)) {
    const qs = questionsOf(interaction), step = ctx.questionAnswers?.[interaction.id]?.length ?? 0, question = qs[step], q = step ? rec(question) : undefined
    let fb: { header?: string; options: string[] } | undefined
    if (!q && !interaction.options?.length) outer: for (let i = ctx.messages.length - 1; i >= 0; i--) for (const p of ctx.messages[i]!.parts ?? []) {
      const c = p.toolCall; if (!c || c.tool !== "ask_user" || c.state === "TOOL_EXECUTION_STATE_OK" || c.state === "TOOL_EXECUTION_STATE_ERROR") continue
      try { const q = rec((rec(JSON.parse(c.inputJson ?? "")).questions as unknown[] | undefined)?.[0]); if (str(q.question) === interaction.title) { fb = { ...(str(q.header) ? { header: str(q.header) } : {}), options: optionLabels(q.options) }; break outer } } catch {}
    }
    const required = requiredQuestionOptions(question)
    const labels = required.length ? required : q ? optionLabels(q.options) : interaction.options?.length ? interaction.options : fb?.options ?? [], header = q ? str(q.header) : interaction.detail || fb?.header, title = (q ? str(q.question) : interaction.title) || "Question"
    const options = labels.map((l): PromptOption => ({ label: l, choice: { kind: "answer", answer: l } }))
    if (!required.length) options.push({ label: "Other…", detail: "type the answer in the input, Enter sends", choice: { kind: "other" } })
    options.push({ label: "Reject", choice: { kind: "reject" } })
    return { ...base, ...(qs.length > 1 ? { step: { index: step, count: qs.length } } : {}), kind: "question", title, headline: header ? `${header}: ${title}` : title, ...(header ? { header } : {}), body: [], options }
  }
  const payload = rec(interaction.payload), action = str(payload.action) ?? "", resource = str(payload.resource) ?? "", tool = str(payload.tool), title = interaction.title || [action, resource].filter(Boolean).join(" ") || "permission"
  if (interaction.group) {
    const g = interaction.group, first = g.sampleMembers?.[0], options: PromptOption[] = []
    groupScopes.forEach(([scope, l], i) => { if (g.availableScopes.includes(scope)) options.push({ digit: i + 1, label: l, choice: { kind: "group", response: { decision: "PERMISSION_GROUP_DECISION_ALLOW", scope } } }) })
    options.push({ digit: 5, label: "Deny group", choice: groupDeny }, { digit: 6, label: "Review individually", choice: { kind: "group", response: { decision: "PERMISSION_GROUP_DECISION_SPLIT_INDIVIDUAL" } } })
    return { ...base, kind: "permission", title, headline: `${tool || first?.tool || first?.action || action} · ${g.memberCount} ${g.memberCount === 1 ? "call" : "calls"}`, group: { pattern: g.groupPattern ?? "", effect: g.effectClass, count: g.memberCount, subjectsLabel: "Sample subjects" }, body: groupSubjects(g.sampleMembers ?? []), options }
  }
  const card = tool ? toolCard({ tool, state: "TOOL_EXECUTION_STATE_RUNNING", ...(payload.input !== undefined ? { inputJson: JSON.stringify(rec(payload.input)) } : {}) }) : undefined
  const body = card ? (card.body.length ? card.body : card.summary ? [{ text: card.summary, tone: "fg" as const }] : []) : resource ? [{ text: resource, tone: "fg" as const }] : []
  const covers = (Array.isArray(payload.always) ? payload.always : []).filter((x): x is string => typeof x === "string" && x !== "").join(", ")
  return { ...base, kind: "permission", title, headline: tool && card?.summary ? `${tool}  ${card.summary}` : title, ...(card?.summary ? { summary: card.summary } : {}), ...(tool ? { tool } : {}), body: clipBody(body), options: [{ label: "Allow once", choice: { kind: "allowOnce" } }, ...(covers ? [{ label: "Always allow", detail: action ? `${action}: ${covers}` : covers, choice: { kind: "allowAlways" as const } }] : []), { label: "Deny", choice: { kind: "deny" } }] }
}
/** How long a prompt is on screen before a digit or Enter answers it, so a key meant for the composer does not. */
const promptArmEnv = Number(process.env.HYA_TUI_PROMPT_ARM_MS)
export const promptArmMs = Number.isFinite(promptArmEnv) && promptArmEnv > 0 ? Math.floor(promptArmEnv) : 400
export function promptKey(view: PromptView, { index, draft, armed }: { index: number; draft: string; armed: boolean }, key: KeyLike): { type: "none" } | { type: "blocked" } | { type: "move"; index: number } | { type: "subjects"; action: "toggle" | "next" } | { type: "choose"; choice: PromptChoice } {
  if (key.ctrl || key.meta || key.shift) return { type: "none" }
  const text = draft.trim(), enter = isEnter(key)
  if (enter && !armed) return text ? { type: "blocked" } : { type: "none" }
  if (text) return view.kind === "question" && enter && !text.startsWith("/") ? { type: "choose", choice: { kind: "answer", answer: text } } : { type: "none" }
  if (view.group) { if (key.name === "space" || key.sequence === " ") return { type: "subjects", action: "toggle" }; if (key.sequence === "x") return { type: "subjects", action: "next" } }
  const count = view.options.length, digit = /^[1-9]$/.test(key.sequence) ? Number(key.sequence) : /^[1-9]$/.test(key.name) ? Number(key.name) : undefined
  if (!armed && digit !== undefined) return { type: "none" }
  if (digit !== undefined) { const opt = view.group ? view.options.find((r) => r.digit === digit) : view.options[digit - 1]; return view.group && !opt && digit <= 6 ? { type: "move", index } : opt ? { type: "choose", choice: opt.choice } : { type: "none" } }
  const up = key.name === "up" || (view.group && key.sequence === "k"), down = key.name === "down" || (view.group && key.sequence === "j")
  if (up || down) return { type: "move", index: (((index + (up ? -1 : 1)) % count) + count) % count }
  if (enter) { const opt = view.options[Math.min(Math.max(0, index), count - 1)]; return opt ? { type: "choose", choice: opt.choice } : { type: "none" } }
  return key.name === "escape" ? { type: "choose", choice: view.group ? groupDeny : view.kind === "question" ? { kind: "reject" } : { kind: "deny" } } : { type: "none" }
}
export const respondBody = (c: PromptChoice, prior: readonly string[] = []): RespondBody | undefined => c.kind === "group" ? { permissionGroup: c.response } : c.kind === "allowOnce" ? { permission: { allowed: true, persist: false } } : c.kind === "allowAlways" ? { permission: { allowed: true, persist: true } } : c.kind === "deny" ? { permission: { allowed: false, persist: false } } : c.kind === "answer" ? (prior.length ? { questionBatch: { answers: [...prior, c.answer].map((a) => ({ labels: [a] })) } } : { question: { answer: c.answer } }) : c.kind === "reject" ? { question: { rejected: true } } : undefined
export function currentPrompt(state: PromptContext & { interactions: readonly Interaction[]; promptMemberPage?: PromptMemberPage }): { interaction: Interaction; view: PromptView } | undefined {
  const queue = promptQueue(state.interactions, state), interaction = queue[0]; if (!interaction) return undefined
  const view = promptView(interaction, state, 0, queue.length), page = state.promptMemberPage
  if (view.group && page?.id === interaction.id) { if (page.members.length) view.body = groupSubjects(page.members); const a = page.offset + 1, b = page.offset + page.members.length; view.group.subjectsLabel = page.loading ? "Loading subjects…" : a === b ? `Member ${a} of ${view.group.count}` : `Members ${a}–${b} of ${view.group.count}` }
  return { interaction, view }
}
export const askFrameRoute = (e: StreamEvent, sid: string): "own" | "descendantAsk" | "ignore" => !e.session || e.session === sid ? "own" : (e.permissionRequested || e.questionRequested || e.interactionResolved) ? "descendantAsk" : "ignore"
export const globalAskRoute = (e: StreamEvent, ctx: PromptContext): "tree" | "other" | "ignore" => !e.permissionRequested && !e.questionRequested && !e.interactionResolved ? "ignore" : (() => { const a = e.session || e.permissionRequested?.interaction?.session || e.questionRequested?.interaction?.session; return !ctx.selected || !a ? "other" : ctxTreeIds(ctx).has(a) ? "tree" : "other" })()

export const modelBaseReference = (s: SessionInfo) => s.model?.providerId && s.model.modelId ? `${s.model.providerId}/${s.model.modelId}` : ""
export const modelReference = (s: SessionInfo) => { const b = modelBaseReference(s); return b ? `${b}${s.model?.variant ? `#${s.model.variant}` : ""}` : "" }
export const thinkingEffortLabel = (s: SessionInfo | undefined) => { if (!s?.effectiveEffort) return "default"; const src = s.effortSource?.replace(/^EFFORT_SOURCE_/, "").toLowerCase(); return src && src !== "unspecified" && src !== "none" ? `${s.effectiveEffort} (${src === "preference" ? "pref" : src.replace("_", " ")})` : s.effectiveEffort }
export const modelEffortLabel = (s: SessionInfo, short = false) => s.model?.providerId && s.model.modelId ? `${short ? s.model.modelId : `${s.model.providerId}/${s.model.modelId}`}:${s.effectiveEffort || "default"}` : ""
export const currentModel = (s: Pick<AppState, "selected" | "models">) => { const ref = s.selected ? modelBaseReference(s.selected) : ""; return ref ? s.models.find((m) => m.id === ref) : undefined }
export const truncate = (text: string, width?: number) => width === undefined || text.length <= width ? text : width <= 1 ? "…".slice(0, width) : `${text.slice(0, width - 1)}…`
export const truncateStart = (text: string, width: number) => text.length <= width ? text : `…${text.slice(text.length - width + 1)}`
export const shownServer = (s: AppState, fb: string) => s.serverLabel || s.serverUrl || fb
export function sessionTree(sessions: readonly SessionInfo[]) {
  const ids = new Set<string>(), children = new Map<string, SessionInfo[]>(), createdTs = new Map<string, number>()
  for (let i = 0; i < sessions.length; i++) { const s = sessions[i]!; ids.add(s.id); createdTs.set(s.id, s.timeCreated ? Date.parse(s.timeCreated) || 0 : 0) }
  const stable = (a: SessionInfo, b: SessionInfo) => (createdTs.get(a.id) ?? 0) - (createdTs.get(b.id) ?? 0) || a.id.localeCompare(b.id)
  for (let i = 0; i < sessions.length; i++) {
    const s = sessions[i]!
    if (s.parent && ids.has(s.parent) && s.parent !== s.id) { let g = children.get(s.parent); if (!g) { g = []; children.set(s.parent, g) }; g.push(s) }
  }
  for (const g of children.values()) g.sort(stable)
  const rows: { session: SessionInfo; depth: number; number: string }[] = [], seen = new Set<string>()
  let rootCount = 0; const nextRoot = () => String(++rootCount)
  const visit = (s: SessionInfo, depth: number, num: string) => { if (seen.has(s.id)) return; seen.add(s.id); rows.push({ session: s, depth, number: num }); const kids = children.get(s.id); if (kids) for (let i = 0; i < kids.length; i++) visit(kids[i]!, depth + 1, `${num}.${i + 1}`) }
  for (const s of sessions.filter((x) => !(x.parent && ids.has(x.parent))).sort(stable)) visit(s, 0, nextRoot())
  for (const s of sessions) if (!seen.has(s.id)) visit(s, 0, nextRoot())
  return rows
}
export const webTabBackgroundNotice = "Close the tab to leave this session running"
export const sessionNumbers = (sessions: readonly SessionInfo[], activeProjectId: string | undefined) => new Map(sessionTree(sessionsInScope(sessions, activeProjectId, false)).map((r) => [r.session.id, r.number]))
export const askSessionLabel = (sid: string, sessions: readonly SessionInfo[], pid: string | undefined) => { const s = sessions.find((r) => r.id === sid); if (!s) return sid; const n = sessionNumbers(sessions, pid).get(sid); return n === undefined ? s.title || s.id : `${n}. ${s.title || s.id}` }
export const pendingLines = (s: AppState, width?: number) => { if (!s.interactions.length) return []; const pr = new Set(promptQueue(s.interactions, s).map((i) => i.id)); return s.interactions.filter((i) => !pr.has(i.id)).map((i) => { const l = i.session ? askSessionLabel(i.session, s.sessions, s.activeProjectId) : undefined; return truncate(`${i.type?.includes("QUESTION") ? "?" : "!"} ${i.title}${l ? ` · ${l === i.session ? "saved session" : l}` : ""}`, width) }) }
export const otherAskNotice = (i: Interaction, ss: readonly SessionInfo[], pid: string | undefined) => { const sid = i.session ?? "", l = askSessionLabel(sid, ss, pid); return `${i.type?.includes("QUESTION") ? "Question" : "Permission needed"} in ${l === sid ? "a saved session" : l} · /pending to review` }
export const webLabel = (w: WebInfo | undefined) => !w ? undefined : w.url ? `WebUI ${w.url.replace(/\/$/, "")}` : "WebUI unavailable"
export const webNotice = (w: WebInfo | undefined) => !w || w.url || w.error === undefined ? undefined : `WebUI unavailable: ${w.error} · hya --port <N>`
export const todoStatusText = (s: string) => s.replace(/^[A-Z_]*STATUS_/, "").toLowerCase() || "pending"
export const todoGlyphs: Record<string, string> = { pending: "○", in_progress: "◐", blocked: "✗", completed: "✓" }
const stratNames: Record<string, string> = { native: "native", local_summarizer: "local summary", snap_compact: "snapshot", handoff: "handoff", rewrite: "rewrite" }
export const strategyText = (s: string | undefined) => (s && stratNames[s]) || s || "unknown"
export const compactionText = (p: { untilSeq?: string; strategy?: string; foldedCount?: number | string; manual?: boolean }) => { const c = Number(p.foldedCount ?? 0); return `── context compacted${c > 0 ? ` · ${c} message${c === 1 ? "" : "s"}` : ""}${p.manual ? " · manual" : ""} · ${strategyText(p.strategy)} ──` }
export const historyCompactionText = "── context compacted ──"
const cnt = (v: string | number | undefined) => Number(v ?? 0) || 0
export const formatTokens = (v: string | number) => { const n = cnt(v); return n < 1000 ? String(n) : n < 100_000 ? `${(Math.floor(n / 100) / 10).toFixed(1).replace(/\.0$/, "")}k` : n < 1_000_000 ? `${Math.floor(n / 1000)}k` : `${(Math.floor(n / 100_000) / 10).toFixed(1).replace(/\.0$/, "")}M` }
export const promptTokens = (u: TokenUsage | undefined) => cnt(u?.input) + cnt(u?.cacheRead) + cnt(u?.cacheWrite)
export const sessionTokens = (u: TokenUsage | undefined) => { const t = promptTokens(u) + cnt(u?.output); return t > 0 ? t : undefined }
export function sessionCostText(cost: SessionInfo["totalCost"]): string | undefined {
  if (!cost) return undefined
  const amount = cost.amount ?? 0
  const usd = amount > 0 && amount < 0.000001 ? "<$0.000001" : `$${amount.toFixed(amount > 0 && amount < 0.01 ? 6 : 2).replace(/(\.\d{2}.*?)0+$/, "$1")}`
  return `${usd}${cost.partial ? " (partial)" : ""}`
}
export function contextUsage(s: Pick<AppState, "liveRound" | "mergedTranscript" | "models"> & Partial<Pick<AppState, "messages">>) {
  let round = s.liveRound
  if (!round) {
    const tr = s.messages !== undefined ? s.messages : s.mergedTranscript
    for (let i = tr.length - 1; i >= 0; i--) { const c = tr[i]!; if (c.role === "ROLE_ASSISTANT" && c.roundUsage) { round = { message: c.id, model: c.model ?? "", usage: c.roundUsage }; break } }
  }
  if (!round) return undefined; const limit = cnt(s.models.find((m) => m.id === round.model)?.contextLimit), tokens = promptTokens(round.usage)
  return limit && tokens ? { percent: Math.round((tokens * 100) / limit), tokens, limit } : undefined
}
export const todosText = (items: { content: string; status: string }[]) => items.length ? items.map((i) => `${todoGlyphs[todoStatusText(i.status)] ?? "·"} ${i.content}`).join("\n") : "No todos for this session."
export const runningJobs = (jobs: readonly BackgroundJob[]) => jobs.filter((j) => (j.status ?? "running") === "running").length
export const mergeJob = (jobs: readonly BackgroundJob[], j: BackgroundJob): BackgroundJob[] => { const i = jobs.findIndex((r) => r.id === j.id); if (i < 0) return [...jobs, j]; const next = [...jobs]; next[i] = { ...jobs[i], ...Object.fromEntries(Object.entries(j).filter(([, v]) => v !== undefined && v !== "")) } as BackgroundJob; return next }
const jobElapsed = (j: BackgroundJob, now: number) => { const a = Date.parse(j.startedAt ?? ""), b = j.finishedAt ? Date.parse(j.finishedAt) : now; if (!Number.isFinite(a) || !Number.isFinite(b)) return ""; const t = Math.max(0, Math.round((b - a) / 1000)); return t < 60 ? `${t}s` : t < 3600 ? `${Math.floor(t / 60)}m${String(t % 60).padStart(2, "0")}s` : `${Math.floor(t / 3600)}h${String(Math.floor((t % 3600) / 60)).padStart(2, "0")}m` }
export const jobsText = (jobs: readonly BackgroundJob[], now = Date.now()) => jobs.length ? jobs.map((j) => { const st = j.status ?? "running", res = st === "exited" && j.exitCode !== undefined ? `exited ${j.exitCode}` : st; const tags = [j.service ? "service" : "", j.tty ? "tty" : "", j.notify ? `notify /${j.notify}/` : ""].filter(Boolean).join(" · "); return `${st === "running" ? "●" : "○"} ${j.id}  ${res}  ${jobElapsed(j, now)}  ${(j.command ?? "").split("\n")[0]}\n    ${j.outputPath ?? ""}${tags ? `  [${tags}]` : ""}` }).join("\n") : "No background jobs in this session."
export const mainTitle = (v: View) => ({ chat: "Chat", models: "Models", interactions: "Interactions", api: "API commands", todos: "Todos", jobs: "Background jobs", status: "Status", config: "TUI config" })[v]
export const mainContent = (s: AppState, view: View = s.view) => !s.ready ? "" : view === "chat" ? (s.mergedTranscript.length || s.queued.length ? "" : "No messages yet. Type a prompt below.") : view === "models" ? (s.models.length ? s.models.map((m) => `${m.id}  ${m.displayName ?? ""}  ${m.auth ?? ""}`).join("\n") : "No models returned by server.") : view === "interactions" ? (s.interactions.length ? s.interactions.map((i) => `${i.type} · ${i.id}\n${i.title}\n${i.detail ?? ""}\n${(i.options ?? []).join(" | ")}`).join("\n\n") : "No pending interactions.") : view === "api" ? s.apiOutput : view === "todos" ? todosText(s.todos) : view === "jobs" ? jobsText(s.jobs) : s.statusText
export const secretMask = (len: number) => len ? `${"•".repeat(Math.min(len, 32))}${len > 32 ? "…" : ""}  ${len} character${len === 1 ? "" : "s"}` : " "

export const modelRows = (models: readonly ModelSummary[], current: string): PickerRow[] => { const base = current.split("#", 1)[0]; return models.map((m) => ({ id: m.id, label: m.displayName || m.modelId || m.id, tag: m.providerId || m.id.split("/")[0] || "", detail: m.contextLimit && m.contextLimit !== "0" ? `${Math.round(Number(m.contextLimit) / 1000)}k ctx` : "", current: m.id === base })) }
export const effortChoices = (m: ModelSummary | undefined) => m?.reasoning === false ? ["none"] : ["none", ...(m?.reasoningVariants ?? []).filter((v) => v !== "none")]
export const isKnownEffort = (m: ModelSummary | undefined, e: string) => e === "default" || !m || effortChoices(m).includes(e)
export const effortRows = (m: ModelSummary | undefined, explicit: string | undefined, eff: string): PickerRow[] => [{ id: "default", label: "default", tag: "default", detail: explicit || eff === "default" ? "no explicit effort" : `effective ${eff}`, current: explicit === undefined }, ...effortChoices(m).map((e) => ({ id: e, label: e, tag: e === "none" ? "off" : "thinking", detail: e === "none" ? "explicitly disable reasoning" : "model effort", current: explicit === e }))]
export const relativeTime = (time: string | undefined, now = Date.now()) => { const then = time ? Date.parse(time) : NaN; if (Number.isNaN(then)) return ""; const sec = Math.max(0, Math.floor((now - then) / 1000)); return sec < 60 ? `${sec}s` : sec < 3600 ? `${Math.floor(sec / 60)}m` : sec < 86400 ? `${Math.floor(sec / 3600)}h` : `${Math.floor(sec / 86400)}d` }
const sessionDetail = (s: SessionInfo, now: number) => [s.agent, modelReference(s) || "default", relativeTime(s.timeUpdated, now) || undefined, s.busy ? "● running" : undefined].filter(Boolean).join(" · ")
export const sessionRows = (sessions: readonly SessionInfo[], current: string | undefined, now = Date.now(), scope: { activeProjectId?: string; allProjects?: boolean; numbered?: readonly SessionInfo[] } = {}): PickerRow[] => {
  const nums = sessionNumbers(scope.numbered ?? sessions, scope.activeProjectId)
  return [{ id: "__new__", label: "New session", tag: "new", detail: "Create a session with the current agent and model" }, ...sessionTree(sessionsInScope(sessions, scope.activeProjectId, scope.allProjects ?? false)).map(({ session: s, depth }): PickerRow => { const n = nums.get(s.id), name = s.title || s.id; return { id: s.id, label: depth ? `${"  ".repeat(depth - 1)}↳ ${n === undefined ? "" : `${n} `}${name}` : n === undefined ? name : `${n}. ${name}`, name, tag: depth ? "subagent" : s.archived ? "archived" : "", detail: sessionDetail(s, now), current: s.id === current } })]
}
export const resumeRows = (sessions: readonly SessionInfo[], pid: string | undefined, current: string | undefined, now = Date.now()): PickerRow[] => sessions.filter((s) => !s.parent && (!pid || s.projectId === pid)).sort((a, b) => (Date.parse(b.timeUpdated ?? "") || 0) - (Date.parse(a.timeUpdated ?? "") || 0)).map((s) => ({ id: s.id, label: s.title || s.id, tag: s.archived ? "archived" : "", detail: sessionDetail(s, now), current: s.id === current }))

export type SegmentTone = "muted" | "fg" | "accent" | "warning" | "error"
export interface StatusPart { id: StatusSegment; text: string; tone: SegmentTone }
export const contextWarnPercent = 80, contextAlarmPercent = 95, contextBarCells = 5, separator = " · ", elisionOrder: readonly StatusSegment[] = ["session", "tokens", "git", "cwd", "agent", "jobs"]
const tildeHome = (p: string, env: Record<string, string | undefined>) => { const d = env.HOME?.replace(/\/+$/, ""); return d && (p === d || p.startsWith(`${d}/`)) ? `~${p.slice(d.length)}` : p }
export const contextBar = (pct: number, cells = contextBarCells) => { const c = Math.max(0, Math.min(100, pct)), f = c === 0 ? 0 : Math.max(1, Math.round((c / 100) * cells)); return "━".repeat(Math.min(cells, f)) + "─".repeat(Math.max(0, cells - f)) }
export function statusPart(s: AppState, id: StatusSegment, env: Record<string, string | undefined> = process.env): StatusPart | undefined {
  const ses = s.selected
  if (id === "model") return !ses ? undefined : { id, text: ses.model?.modelId ? (ses.effectiveEffort && ses.effectiveEffort !== "default" ? `${ses.model.modelId} · ${ses.effectiveEffort}` : ses.model.modelId) : "default model", tone: "fg" }
  if (id === "mode") { const m = modeDisplay(effectiveMode(s), s.permissionModes); return { id, text: m.text, tone: m.tone === "error" ? "error" : m.tone === "accent" ? "accent" : "muted" } }
  if (id === "ctx") {
    const u = ses ? contextUsage(s) : undefined, cost = sessionCostText(ses?.totalCost)
    if (!u && !cost) return undefined
    return { id, text: [u && `ctx ${contextBar(u.percent)} ${u.percent}%`, cost].filter(Boolean).join(separator), tone: u && u.percent >= contextAlarmPercent ? "error" : u && u.percent >= contextWarnPercent ? "warning" : "muted" }
  }
  if (id === "connection") return s.backendStopped ? { id, text: "backend stopped", tone: "error" } : s.connected || !s.ready ? undefined : { id, text: "reconnecting", tone: "warning" }
  if (id === "agent") return ses?.agent ? { id, text: ses.agent, tone: "muted" } : undefined
  if (id === "cwd") { const p = s.projects.find((r) => r.id === s.activeProjectId); return p?.name ? { id, text: p.name, tone: "muted" } : ses?.workdir ? { id, text: truncateStart(tildeHome(ses.workdir, env), 24), tone: "muted" } : undefined }
  if (id === "git") return s.gitBranch ? { id, text: `⎇ ${s.gitBranch}`, tone: "muted" } : undefined
  if (id === "tokens") { const t = ses ? sessionTokens(ses.usage) : undefined; return t === undefined ? undefined : { id, text: `${formatTokens(t)} tok`, tone: "muted" } }
  if (id === "jobs") { const n = ses ? runningJobs(s.jobs) : 0; return n ? { id, text: `${n} bg ${n === 1 ? "job" : "jobs"}`, tone: "accent" } : undefined }
  return ses ? { id, text: ses.title || ses.id, tone: "muted" } : undefined
}
export function fitStatusLine(parts: readonly StatusPart[], cols: number): { left: StatusPart[]; right?: StatusPart } {
  let left = parts.filter((p) => p.id !== "session"), right = parts.find((p) => p.id === "session")
  const sw = (t: string) => Bun.stringWidth(t), total = () => left.reduce((sum, p, i) => sum + sw(p.text) + (i ? separator.length : 0), 0) + (right ? sw(right.text) + 2 : 0)
  for (const id of elisionOrder) { if (total() <= cols) break; if (id === "session") right = undefined; else left = left.filter((p) => p.id !== id) }
  const over = total() - cols; if (over > 0) left = left.map((p) => p.id === "model" ? { ...p, text: truncate(p.text, Math.max(1, sw(p.text) - over)) } : p)
  return right ? { left, right } : { left }
}
export const statusLine = (s: AppState, segs: readonly StatusSegment[], cols: number, env: Record<string, string | undefined> = process.env) => fitStatusLine(segs.flatMap((id) => statusPart(s, id, env) ?? []), cols)
export const statusLineText = (line: { left: StatusPart[]; right?: StatusPart }, cols: number) => { const l = line.left.map((p) => p.text).join(separator); return line.right ? l + " ".repeat(Math.max(2, cols - Bun.stringWidth(l) - Bun.stringWidth(line.right.text))) + line.right.text : l }
export const borderInfoText = (s: AppState, segs: readonly StatusSegment[], cols: number, env: Record<string, string | undefined> = process.env) => { const t = segs.flatMap((id) => statusPart(s, id, env) ?? []).map((p) => p.text).join(separator); return t ? truncate(` ${t} `, Math.max(0, cols)) : "" }
const isPaneVisible = (s: AppState, cols: number, kind: PaneKind, opts: VisiblePaneOptions = extensionManager.visiblePaneOptions()) => s.structure.sidebar.enabled && paneLeaves(visiblePaneRoot(s.paneLayout.root, cols, s.sidebar, s.projectsSidebar, opts)).some((p) => p.kind === kind)
export const statusLineShown = (s: AppState, cols: number, placement: "below" | "band" = "below", opts: VisiblePaneOptions = extensionManager.visiblePaneOptions()) => s.structure.statusline.enabled && (s.structure.statusline.placement === "band" && s.structure.composer.style === "band" ? "band" : "below") === placement && !isPaneVisible(s, cols, "context", opts)
export const bandRule = (s: AppState, cols: number, env: Record<string, string | undefined> = process.env) => { const info = borderInfoText(s, s.structure.composer.border_info, Math.max(0, cols - 4), env); return "─".repeat(Math.max(0, cols - Bun.stringWidth(info) - (info ? 1 : 0))) + info + (info ? "─" : "") }

export interface DockRow { glyph: string; text: string; tone: "activity" | "muted" | "warning" | "success" }
export const maxChildRows = 3
export function todoDockRows(s: AppState, cols: number): DockRow[] {
  const cfg = s.structure.todos; if (!cfg.enabled || isPaneVisible(s, cols, "todos")) return []
  const open = s.todos.map((i) => ({ ...i, status: todoStatusText(i.status) })).filter((i) => i.status !== "completed"); if (!open.length) return []
  const done = s.todos.length - open.length, ord = (st: string) => st === "in_progress" ? 0 : st === "pending" ? 1 : 2
  const sorted = [...open].sort((a, b) => ord(a.status) - ord(b.status)), fits = sorted.length <= cfg.max_rows ? sorted : sorted.slice(0, cfg.max_rows - 1)
  const rows = fits.map((i): DockRow => ({ glyph: todoGlyphs[i.status] ?? "·", text: i.content, tone: i.status === "in_progress" ? "activity" : i.status === "blocked" ? "warning" : i.status === "completed" ? "success" : "muted" }))
  if (sorted.length > fits.length) rows.push({ glyph: "…", text: `+${sorted.length - fits.length} more${done ? ` · ${done} done` : ""} · /todos`, tone: "muted" })
  else if (done) rows[rows.length - 1] = { ...rows[rows.length - 1]!, text: `${rows[rows.length - 1]!.text}  (${done} done)` }
  return rows
}
export function childDockRows(s: AppState): DockRow[] {
  const root = s.selected?.id; if (!root || !s.structure["subagents"].enabled) return []
  const byParent = childrenByParent(s.sessions)
  if (!byParent.has(root)) return []
  const waitingSessions = s.interactions.length ? new Set(s.interactions.map((i) => i.session).filter((id): id is string => Boolean(id))) : undefined
  const visited = new Set<string>([root]), queue: string[] = [root], live: { label: string; waiting: boolean }[] = []
  for (let i = 0; i < queue.length; i++) {
    const kids = byParent.get(queue[i]!); if (!kids) continue
    for (let j = 0; j < kids.length; j++) {
      const x = kids[j]!; if (visited.has(x.id)) continue
      visited.add(x.id); queue.push(x.id)
      if (x.archived) continue
      const waiting = waitingSessions ? waitingSessions.has(x.id) : false
      if (waiting || x.busy) live.push({ label: x.title || x.agent || x.id, waiting })
    }
  }
  if (!live.length) return []
  const rows = live.slice(0, live.length > maxChildRows ? maxChildRows - 1 : maxChildRows).map((r): DockRow => ({ glyph: "↳", text: `${r.label}${r.waiting ? " · waiting for an answer" : ""}`, tone: r.waiting ? "warning" : "activity" }))
  if (live.length > rows.length) rows.push({ glyph: "…", text: `+${live.length - rows.length} more`, tone: "muted" }); return rows
}
export const dockRowCount = (s: AppState, cols: number) => todoDockRows(s, cols).length + childDockRows(s).length

export type StartupSectionId = "context" | "skills" | "commands" | "mcp" | "bundles" | "extensions"
export interface StartupInput { notices: readonly string[]; contextFiles?: readonly { path: string; scope?: string; bytes?: string | number }[]; skills?: readonly SkillSummary[]; skillDiagnostics?: readonly CatalogDiagnostic[]; commands?: readonly CommandSummary[]; commandDiagnostics?: readonly CatalogDiagnostic[]; shadowedCommands?: readonly CommandSummary[]; mcp?: readonly McpServerStatus[]; bundles?: readonly BundleSummary[]; extensions?: readonly ExtensionInfo[]; extensionsError?: string }
export type LineTone = "heading" | "muted" | "warning"
const dirOf = (p: string) => p.replace(/\/[^/]*$/, "") || "/"
export const skillGroup = (sk: SkillSummary, env: Record<string, string | undefined> = process.env) => sk.bundleId ? `bundle ${sk.bundleId}` : !sk.location || sk.location.startsWith("<") ? sk.source || "builtin" : `${sk.source && sk.source !== "builtin" ? sk.source : env.HOME && sk.location.startsWith(`${env.HOME}/`) ? "user" : "project"} ${tildeHome(dirOf(dirOf(sk.location)), env)}`
export function compactLine(title: string, names: readonly string[], width: number): string {
  if (!names.length) return `${title} none`; let line = title
  for (const [i, name] of names.entries()) { const rest = names.length - i - 1, piece = `${i ? "," : ""} ${name}`; if (Bun.stringWidth(line + piece + (rest ? `, +${rest}` : "")) > width) return i > 0 ? `${line}, +${names.length - i}` : `${title} +${names.length}`; line += piece }
  return line
}
export function startupLines(input: StartupInput, opts: { resources: "compact" | "full"; sections: readonly StartupSectionId[]; quiet: boolean }, width: number, env: Record<string, string | undefined> = process.env): { text: string; tone: LineTone; label?: string }[] {
  type Item = { name: string; group: string; detail?: string; note?: string }
  const ms = (s: McpServerStatus) => (s.state ?? "").replace(/^MCP_SERVER_STATE_/, "").toLowerCase()
  const sec: Record<StartupSectionId, { title: string; items: Item[]; problems: string[] } | undefined> = {
    context: input.contextFiles ? { title: "[Context]", items: input.contextFiles.map((f) => ({ name: tildeHome(f.path, env), group: f.scope || "context", ...(Number(f.bytes) > 0 ? { detail: formatBytes(Number(f.bytes)) } : {}) })), problems: [] } : undefined,
    skills: input.skills ? { title: "[Skills]", items: input.skills.map((sk) => ({ name: sk.name, group: skillGroup(sk, env) })), problems: (input.skillDiagnostics ?? []).map((d) => `${tildeHome(d.message, env)} · /skills`) } : undefined,
    commands: input.commands ? { title: "[Slash commands]", items: input.commands.filter((c) => (c.source ?? "command") === "command").map((c) => ({ name: `/${c.name.replace(/^\//, "")}`, group: c.scope && c.scope !== "builtin" ? `${c.scope} commands` : "commands", detail: c.description })), problems: [...(input.commandDiagnostics ?? []).map((d) => tildeHome(d.message, env)), ...(input.shadowedCommands ?? []).map((c) => `/${c.name}: the TUI's own /${c.name} hides this ${c.scope ? `${c.scope} ` : ""}command; rename its file to run it`)] } : undefined,
    mcp: input.mcp ? { title: "[MCP]", items: input.mcp.map((s) => ({ name: s.name, group: "servers", detail: [ms(s), s.tools?.length ? `${s.tools.length} tools` : ""].filter(Boolean).join(" · "), ...(ms(s) === "desired" ? { note: "(connecting)" } : ms(s) === "disconnected" ? { note: "(disconnected)" } : {}) })), problems: input.mcp.flatMap((s) => s.authRequired ? [`${s.name}: needs login · /mcp to connect`] : ms(s) === "failed" ? [`${s.name}: failed${s.error ? `: ${s.error}` : ""} · /mcp to fix`] : []) } : undefined,
    bundles: input.bundles ? { title: "[Bundles]", items: input.bundles.filter((b) => b.state !== "unreadable").map((b) => ({ name: b.id, group: b.scope ?? "bundles", detail: [b.version, b.state].filter(Boolean).join(" · "), ...(b.state === "disabled" || b.enabled === false ? { note: "(disabled)" } : b.state === "shadowed" ? { note: "(shadowed)" } : b.state === "inactive" ? { note: "(inactive)" } : {}) })), problems: input.bundles.flatMap((b) => b.state === "unreadable" ? [`${b.id}: unreadable${b.error ? `: ${b.error}` : ""} · /bundles`] : b.state === "inactive" ? [`${b.id}: inactive${b.error ? ` (${b.error})` : ""} · /bundles`] : []) } : undefined,
    extensions: input.extensions || input.extensionsError ? { title: "[Extensions]", items: (input.extensions ?? []).filter((e) => e.state !== "failed" && e.state !== "blocked").map((e) => ({ name: e.id, group: "extensions", detail: [e.version, e.state].filter(Boolean).join(" · "), ...(e.state === "disabled" ? { note: "(disabled)" } : e.state === "starting" ? { note: "(starting)" } : {}) })), problems: [...(input.extensionsError ? [input.extensionsError] : []), ...(input.extensions ?? []).flatMap((e) => e.state === "failed" || e.state === "blocked" ? [`${e.id}: ${e.state}${e.reason ? `: ${e.reason}` : ""} · /extensions`] : e.warnings.map((w) => `${e.id}: ${w}`))] } : undefined,
  }
  const lines: { text: string; tone: LineTone; label?: string }[] = input.notices.map((text) => ({ text, tone: "warning" }))
  for (const id of opts.sections) {
    const s = sec[id]; if (!s) continue; const items = [...s.items].sort((a, b) => a.name.localeCompare(b.name))
    if (!opts.quiet) {
      if (opts.resources === "full") {
        lines.push({ text: s.title, tone: "heading" }); const groups = new Map<string, Item[]>()
        for (const it of items) groups.set(it.group, [...(groups.get(it.group) ?? []), it])
        if (!items.length) lines.push({ text: "  none", tone: "muted" })
        for (const [g, mems] of groups) if (mems.every((m) => !m.detail)) lines.push({ text: `  ${g}: ${mems.map((m) => m.name + (m.note ? ` ${m.note}` : "")).join(", ")}`, tone: "muted" }); else { lines.push({ text: `  ${g}`, tone: "muted" }); for (const m of mems) lines.push({ text: `    ${m.name}${m.detail ? ` · ${m.detail}` : ""}`, tone: "muted" }) }
      } else if (items.length) lines.push({ text: compactLine(s.title, items.map((m) => m.name + (m.note ? ` ${m.note}` : "")), width), tone: "muted", label: s.title })
    }
    for (const p of s.problems) lines.push({ text: `${opts.quiet ? `${s.title} ` : "  "}${p}`, tone: "warning" })
  }
  return lines
}

export const reloadTargets = ["config", "keybindings", "theme", "extensions", "bundles", "mcp", "commands", "skills", "context", "layout", "server", "tui"] as const
export type ReloadTarget = (typeof reloadTargets)[number]
export const reloadAllTargets: readonly ReloadTarget[] = ["config", "keybindings", "theme", "bundles", "extensions", "mcp", "commands", "skills", "context"]
export const reloadTargetDescriptions: Record<ReloadTarget, string> = {
  config: "Reload tui.toml (the same as /config reload)", keybindings: "Reload the custom keybindings from tui.toml and tui-state.json",
  theme: "Reload the theme from tui.toml and tui-state.json (auto follows the terminal background)", extensions: "Reload every bundle TUI extension of the scope",
  bundles: "Refresh bundles, plugins, MCP declarations, and the Project's bundles on the backend (RefreshBundles)", mcp: "Refresh the MCP declarations and show each server's state",
  commands: "Re-read the command catalog (custom commands and /skill:* entries)", skills: "Re-read the skill catalog and re-record the open session's skill index at its next turn",
  context: "Re-record the open session's AGENTS.md, environment, and skill index at its next turn", layout: "Reload the saved pane layout (the same as /layout reload)",
  server: "Reload server config, providers, MCP, and bundles in-process (or --binary to hand off to an updated binary)",
  tui: "Restart this TUI from its files on disk, on the open session with the unsent draft",
}
export interface ReloadOutcome { target: ReloadTarget; ok: boolean; text: string }
export const reloadSummary = (outcomes: readonly ReloadOutcome[]) => { const done = outcomes.filter((o) => o.ok).map((o) => o.text), fail = outcomes.filter((o) => !o.ok).map((o) => `Failed: ${o.text}`); return [done.length ? `Reloaded ${done.join(", ")}` : fail.length ? "Reloaded nothing" : "", ...fail].filter(Boolean).join("\n") }

interface OverlayPart { id: string; kind: "text" | "reasoning" | "tool_call" | "attachment"; text: string; tool?: ToolCallPart; attachment?: AttachmentPart; durable: boolean; liveLost: boolean; view?: MessagePart }
interface OverlayMessage { id: string; role: string | undefined; finish?: string; cause?: string; error?: MessageError; parts: Map<string, OverlayPart>; dirtyParts: Set<string>; deletedParts?: Set<string>; published?: { projection: MessageInfo | undefined; parts: MessagePart[]; projected: Map<string, MessagePart>; indices: Map<string, number> }; view?: MessageInfo }
export interface FinishedInfo { message: string; role: string | undefined; finish: string | undefined; cause?: string }
export interface OverlayEffect { changed: boolean; durable: boolean; foldedPartMessage?: string; finished?: FinishedInfo }
export const assistantRole = "ROLE_ASSISTANT", toolCallsFinish = "FINISH_REASON_TOOL_CALLS"
const emptyProjection: MessageInfo[] = [], noneEffect: OverlayEffect = { changed: false, durable: false }, toolRank: Record<string, number> = { TOOL_EXECUTION_STATE_PENDING: 0, TOOL_EXECUTION_STATE_RUNNING: 1, TOOL_EXECUTION_STATE_OK: 2, TOOL_EXECUTION_STATE_ERROR: 2 }

const toPart = (p: OverlayPart): MessagePart => p.kind === "tool_call" ? { id: p.id, toolCall: { ...(p.tool ?? { tool: "" }), inputJson: p.tool?.inputJson ?? p.text } } : p.kind === "attachment" ? { id: p.id, attachment: p.attachment } : p.kind === "text" ? { id: p.id, text: { text: p.text } } : { id: p.id, reasoning: { text: p.text } }
const mergeTool = (proj: ToolCallPart, live: ToolCallPart): ToolCallPart => proj.state === "TOOL_EXECUTION_STATE_PENDING" && live.state === "TOOL_EXECUTION_STATE_PENDING" && !proj.inputJson && live.inputJson ? { ...proj, inputJson: live.inputJson } : (toolRank[live.state ?? ""] ?? 0) <= (toolRank[proj.state ?? ""] ?? 0) ? proj : { ...proj, ...Object.fromEntries(Object.entries(live).filter(([, v]) => v !== undefined && v !== "")) }
const mergePart = (proj: MessagePart, live: MessagePart): MessagePart => proj.toolCall && live.toolCall ? (() => { const t = mergeTool(proj.toolCall, live.toolCall); return t === proj.toolCall ? proj : { ...proj, toolCall: t } })() : (() => { const text = live.text?.text ?? live.reasoning?.text; return text === undefined || text === (proj.text?.text ?? proj.reasoning?.text) ? proj : proj.text ? { ...proj, text: { ...proj.text, text } } : proj.reasoning ? { ...proj, reasoning: { ...proj.reasoning, text } } : proj })()
function publishMessage(m: OverlayMessage, proj: MessageInfo | undefined): MessageInfo {
  let pub = m.published
  if (!pub || pub.projection !== proj) { pub = { projection: proj, parts: [], projected: new Map(), indices: new Map() }; for (const p of proj?.parts ?? []) if (!m.deletedParts?.has(p.id)) { pub.projected.set(p.id, p); pub.indices.set(p.id, pub.parts.length); pub.parts.push(p) }; m.published = pub; m.view = undefined; m.dirtyParts = new Set(m.parts.keys()) }
  for (const id of m.dirtyParts) { const part = m.parts.get(id); if (!part) continue; const live = part.view ??= toPart(part), projected = pub.projected.get(id); let i = pub.indices.get(id); if (i === undefined) { i = pub.parts.length; pub.indices.set(id, i) }; pub.parts[i] = projected ? mergePart(projected, live) : live }
  m.dirtyParts.clear(); const finish = m.finish ?? proj?.finish, error = m.error ?? proj?.error
  return m.view ??= { id: m.id, role: m.role ?? assistantRole, ...proj, parts: pub.parts, ...(finish ? { finish } : {}), ...(error ? { error } : {}) }
}

export class TranscriptOverlay {
  private seq: bigint; private readonly byId = new Map<string, OverlayMessage>()
  constructor(lastSeq = "0") { this.seq = BigInt(lastSeq || "0") }
  get lastSeq() { return this.seq.toString() }
  reset(lastSeq = "0") { this.byId.clear(); this.seq = BigInt(lastSeq || "0") }
  knows = (id: string) => this.byId.has(id); role = (id: string) => this.byId.get(id)?.role; error = (id: string) => this.byId.get(id)?.error
  apply(e: StreamEvent): OverlayEffect {
    const durable = Boolean(e.seq && e.seq !== "0"); if (durable) { const seq = BigInt(e.seq!); if (seq <= this.seq) return noneEffect; this.seq = seq }
    const base: OverlayEffect = { changed: false, durable }
    if (e.messageStarted) { const m = this.msg(e.messageStarted.message, e.messageStarted.role); if (e.messageStarted.role && m.role !== e.messageStarted.role) { m.role = e.messageStarted.role; m.view = undefined }; return { ...base, changed: true } }
    if (e.messageFinished) { const { message: id, finish, cause } = e.messageFinished, m = this.byId.get(id); if (m) { m.finish = finish; m.cause = cause; m.view = undefined }; return { ...base, changed: Boolean(m), finished: { message: id, role: m?.role, finish, ...(cause ? { cause } : {}) } } }
    if (e.partStarted) { const { message: id, part: pid, kind, tool, callId } = e.partStarted; if (kind !== "text" && kind !== "reasoning" && kind !== "tool_call") return base; const m = this.msg(id, durable ? undefined : assistantRole); if (m.parts.has(pid)) return { ...base, foldedPartMessage: id }; m.parts.set(pid, { id: pid, kind, text: "", durable: false, liveLost: false, ...(kind === "tool_call" ? { tool: { tool: tool ?? "", ...(callId ? { callId } : {}), state: "TOOL_EXECUTION_STATE_PENDING" } } : {}) }); m.dirtyParts.add(pid); m.view = undefined; return { ...base, changed: true, foldedPartMessage: id } }
    if (e.partAppended) { const { message: id, part: pid, textDelta } = e.partAppended, f = this.part(id, pid); if (!f || !textDelta || (!durable && (f.part.durable || f.part.liveLost))) return base; f.part.text += textDelta; f.part.view = undefined; f.m.dirtyParts.add(pid); f.m.view = undefined; return { ...base, changed: true } }
    if (e.toolStateChanged) {
      const tc = e.toolStateChanged, id = tc.message, pid = tc.part
      let f = this.part(id, pid)
      if (!f) { const m = this.msg(id, assistantRole), part: OverlayPart = { id: pid, kind: "tool_call", text: "", durable: true, liveLost: false, tool: { tool: "" } }; m.parts.set(pid, part); f = { m, part } }
      const next: ToolCallPart = { ...(f.part.tool ?? { tool: "" }) }
      if (tc.tool) next.tool = tc.tool
      if (tc.state) next.state = tc.state
      if (tc.callId) next.callId = tc.callId
      if (tc.inputJson) next.inputJson = tc.inputJson
      if (tc.outputJson) next.outputJson = tc.outputJson
      if (tc.durationMs) next.durationMs = tc.durationMs
      if (tc.errorCode) next.errorCode = tc.errorCode
      if (tc.errorMessage) next.errorMessage = tc.errorMessage
      f.part.tool = next; f.part.view = undefined; f.m.dirtyParts.add(pid); f.m.view = undefined; return { ...base, changed: true, foldedPartMessage: id }
    }
    if (e.partDeleted) { const m = this.msg(e.partDeleted.message, undefined); (m.deletedParts ??= new Set()).add(e.partDeleted.part); m.parts.delete(e.partDeleted.part); m.published = undefined; m.view = undefined; return { ...base, changed: true } }
    if (e.partReplaced) { const f = this.part(e.partReplaced.message, e.partReplaced.part); if (!f) return base; f.part.text = e.partReplaced.text ?? ""; f.part.view = undefined; f.m.dirtyParts.add(e.partReplaced.part); if (durable) { f.part.durable = true; f.part.liveLost = false }; f.m.view = undefined; return { ...base, changed: true } }
    if (e.partsAdded) { const m = this.msg(e.partsAdded.message, durable ? undefined : assistantRole); let ch = false; for (const p of e.partsAdded.parts ?? []) if (p.attachment && !m.parts.has(p.id)) { m.parts.set(p.id, { id: p.id, kind: "attachment", text: "", attachment: p.attachment, durable: true, liveLost: false }); m.dirtyParts.add(p.id); ch = true }; if (ch) m.view = undefined; return { ...base, changed: ch } }
    if (e.errorReported?.message) { const m = this.msg(e.errorReported.message, assistantRole); m.error = { code: e.errorReported.code ?? "", message: e.errorReported.errorMessage ?? "" }; m.view = undefined; return { ...base, changed: true } }
    return base
  }
  markLiveLost() { for (const m of this.byId.values()) for (const p of m.parts.values()) if (!p.durable) p.liveLost = true }
  turnEnd(userMessage: string): FinishedInfo | undefined { let after = false; for (const m of this.byId.values()) { if (m.id === userMessage) { after = true; continue }; if (after && m.role === assistantRole && m.finish && m.finish !== toolCallsFinish) return { message: m.id, role: m.role, finish: m.finish, ...(m.cause ? { cause: m.cause } : {}) } } }
  prune(projection: MessageInfo[]) { for (const m of projection) if (m.finish) this.byId.delete(m.id) }
  messages(projection = emptyProjection): MessageInfo[] { if (!this.byId.size) return projection; const out = projection.map((r) => { const live = this.byId.get(r.id); return live && !r.finish ? publishMessage(live, r) : r }), ids = new Set(projection.map((r) => r.id)); for (const [id, live] of this.byId) if (!ids.has(id)) out.push(publishMessage(live, undefined)); return out }
  lastMessageId(projection: MessageInfo[]) { const ids = new Set(projection.map((m) => m.id)); let last = projection.at(-1)?.id ?? ""; for (const id of this.byId.keys()) if (!ids.has(id)) last = id; return last }
  private msg(id: string, role: string | undefined) { let m = this.byId.get(id); if (!m) { m = { id, role, parts: new Map(), dirtyParts: new Set() }; this.byId.set(id, m) }; return m }
  private part(mid: string, pid: string) { const m = this.byId.get(mid), part = m?.parts.get(pid); return m && part ? { m, part } : undefined }
}

const builtinTools = new Set(["bash", "job", "read", "edit", "write", "apply_patch", "grep", "glob", "ls", "lsp", "webfetch", "websearch", "skill", "ask_user", "todo__update_content", "todo", "todo__read", "todo__write", "todo__update", "todo__update_status", "todo__replace", "todo__add", "todo__remove", "todo__clear"])
export type ToolStatus = "pending" | "running" | "done" | "failed"
export type Tone = "fg" | "muted" | "add" | "remove" | "hunk" | "error"
export interface ToolLine { text: string; tone: Tone }
export interface ToolCardView { tool: string; status: ToolStatus; summary: string; displayArgs?: string; args?: string; duration?: string; error?: string; body: ToolLine[]; output?: ToolLine[]; resultJson?: string; command?: string }
export const toolBodyLines = 12
const toolCardParsedArgs = new WeakMap<ToolCardView, { has: boolean; value: unknown }>()
export const parsedToolCardArgs = (card: ToolCardView): { has: boolean; value: unknown } | undefined => toolCardParsedArgs.get(card)
const parseJson = (t?: string) => { if (!t) return undefined; try { return JSON.parse(t) as unknown } catch { return undefined } }
const num = (v: unknown) => typeof v === "number" && Number.isFinite(v) ? v : undefined
const pluralCh = (n: number, w: string) => `${n} ${w}${n === 1 ? "" : w.endsWith("ch") ? "es" : "s"}`, splitLines = (t: string) => t.replace(/\n$/, "").split("\n")
const textLines = (t: string, tone: Tone = "muted"): ToolLine[] => { const s = t.replace(/\s+$/, ""); return s ? s.split("\n").map((text) => ({ text, tone })) : [] }
function clippedTextLines(t: string, max = toolBodyLines, tone: Tone = "muted"): ToolLine[] {
  const s = t.replace(/\s+$/, ""); if (!s) return []
  if (s.length <= 2048) return clipLines(s.split("\n").map((text) => ({ text, tone })), max)
  const tailCount = Math.ceil((max - 1) / 2), headCount = max - 1 - tailCount
  const head: ToolLine[] = []; let pos = 0, nl = -1
  for (let i = 0; i < headCount; i++) {
    nl = s.indexOf("\n", pos)
    if (nl < 0) return s.split("\n").map((text) => ({ text, tone }))
    head.push({ text: s.slice(pos, nl), tone }); pos = nl + 1
  }
  const tail: ToolLine[] = []; let end = s.length
  for (let i = 0; i < tailCount; i++) {
    const prev = s.lastIndexOf("\n", end - 1)
    if (prev < pos - 1) return clipLines(s.split("\n").map((text) => ({ text, tone })), max)
    tail.push({ text: s.slice(prev + 1, end), tone }); end = prev
  }
  tail.reverse()
  let hidden = 1; for (let i = pos; i < end; i++) if (s.charCodeAt(i) === 10) hidden++
  return [...head, { text: `… ${hidden} lines hidden`, tone: "muted" }, ...tail]
}
export const toolStatus = (s?: string): ToolStatus => s === "TOOL_EXECUTION_STATE_RUNNING" ? "running" : s === "TOOL_EXECUTION_STATE_OK" ? "done" : s === "TOOL_EXECUTION_STATE_ERROR" ? "failed" : "pending"
export const formatDuration = (ms: number) => ms < 1000 ? `${Math.round(ms)}ms` : ms < 10_000 ? `${(ms / 1000).toFixed(1)}s` : ms < 60_000 ? `${Math.round(ms / 1000)}s` : `${Math.floor(Math.round(ms / 1000) / 60)}m ${Math.round(ms / 1000) % 60}s`
export const clipLines = (lines: ToolLine[], max = toolBodyLines): ToolLine[] => { if (lines.length <= max) return lines; const tail = Math.ceil((max - 1) / 2), head = max - 1 - tail; return [...lines.slice(0, head), { text: `… ${lines.length - head - tail} lines hidden`, tone: "muted" }, ...lines.slice(lines.length - tail)] }
const partialFieldCache = new Map<string, RegExp>()
export const partialField = (text: string, key: string) => { let re = partialFieldCache.get(key); if (!re) { re = new RegExp(`"${key}"\\s*:\\s*"((?:[^"\\\\]|\\\\.)*)`); partialFieldCache.set(key, re) }; const m = re.exec(text); if (!m) return undefined; const raw = m[1]!.replace(/\\$/, ""); try { return JSON.parse(`"${raw}"`) as string } catch { return raw } }
const outputText = (v: unknown) => {
  if (v == null) return ""
  if (typeof v === "string") return extensionManager.format(v, v)
  const o = rec(v)
  const raw = typeof o.output === "string" ? o.output : typeof o.stdout === "string" ? o.stdout : typeof o.text === "string" ? o.text : typeof o.content === "string" ? o.content : JSON.stringify(v, null, 2)
  return extensionManager.format(v, raw)
}
const diffLine = (l: string): ToolLine => l.startsWith("@@") ? { text: l, tone: "hunk" } : l.startsWith("+") ? { text: `+ ${l.slice(1)}`, tone: "add" } : l.startsWith("-") ? { text: `- ${l.slice(1)}`, tone: "remove" } : l.startsWith("\\") ? { text: l, tone: "muted" } : { text: `  ${l.startsWith(" ") ? l.slice(1) : l}`, tone: "muted" }
export const diffLines = (diff: string): ToolLine[] => diff.replace(/\n$/, "").split("\n").filter((l) => !/^(?:\+\+\+|---|diff |index )/.test(l)).map(diffLine)
const counted = (lines: ToolLine[]) => `+${lines.filter((l) => l.tone === "add").length} -${lines.filter((l) => l.tone === "remove").length}`
function patchLines(patch: string) { const files: string[] = [], lines: ToolLine[] = []; for (const l of patch.replace(/\r\n?/g, "\n").split("\n")) { const h = /^\*\*\* (Add|Update|Delete) File: (.+)$/.exec(l.trim()), mv = /^\*\*\* Move to: (.+)$/.exec(l.trim()); if (h) { files.push(h[2]!); lines.push({ text: h[1] === "Update" ? h[2]! : `${h[2]} (${h[1] === "Add" ? "new" : "deleted"})`, tone: "hunk" }) } else if (mv) lines.push({ text: `→ ${mv[1]}`, tone: "hunk" }); else if (l && !l.startsWith("***")) lines.push(diffLine(l)) }; return { files, lines } }
const argPairs = (input: Record<string, unknown>) => Object.entries(input).map(([k, v]) => `${k}: ${typeof v === "string" ? v : JSON.stringify(v)}`)
// The output line most likely to say why a command failed: the last that mentions an error, else the last; never the backend's `exit code: N` footer.
const failureLine = (lines: ToolLine[]) => { const ts = lines.map((l) => l.text.trim()).filter((t) => t && !/^\[?exit code: -?\d+\]?$/.test(t)); return ts.findLast((t) => /error|fail|denied|not found|no such|refused|panic|exception/i.test(t)) ?? ts.at(-1) }
const cardTodoGlyphs: Record<string, string> = { pending: "☐", in_progress: "▸", blocked: "!", completed: "✓", cancelled: "✗" }, scopeText = (pat?: string, p?: string, q = false) => [pat === undefined ? "" : q ? `"${pat}"` : pat, p && p !== "." ? `in ${p}` : ""].filter(Boolean).join(" "), streamingFields = ["command", "path", "filePath", "pattern", "url", "query", "name", "description"]

function describeTool(tool: string, input: Record<string, unknown>, output: unknown, raw: string, shellCommand?: string): { summary: string; body: ToolLine[]; command?: string; failure?: string } {
  const out = rec(output), meta = rec(out.metadata), path = str(input.path) ?? str(input.filePath) ?? str(input.file_path) ?? ""
  let cachedText: string | undefined
  const getText = () => cachedText ??= outputText(output)
  if (tool === "bash") { const text = getText(), cmd = str(input.command) ?? shellCommand ?? "", exit = num(meta.exit), bg = meta.background === true ? str(meta.jobId) : undefined, flags = [exit !== undefined && exit !== 0 ? `exit ${exit}` : "", meta.timedOut === true ? "timed out" : ""].filter(Boolean), lines = flags.length ? textLines(text) : clippedTextLines(text, toolBodyLines - (cmd ? 1 : 0)), body: ToolLine[] = cmd ? [{ text: `$ ${cmd}`, tone: "fg" }] : []; body.push(...(flags.length ? clipLines(lines, toolBodyLines - body.length) : lines)); return { summary: `${cmd.split("\n")[0] ?? ""}${cmd.includes("\n") ? " …" : ""}${bg ? ` · background ${bg}` : ""}`, body, ...(cmd ? { command: cmd } : {}), ...(flags.length ? { failure: [...flags, failureLine(lines)].filter(Boolean).join(" · ") } : {}) } }
  if (tool === "read") { const d = rec(meta.display), s = num(d.lineStart), e = num(d.lineEnd), t = num(d.totalLines), o = num(input.offset), lim = num(input.limit), range = s !== undefined && e !== undefined ? `lines ${s}-${e}${t !== undefined ? ` of ${t}` : ""}` : o !== undefined && lim !== undefined ? `lines ${o}-${o + lim - 1}` : o !== undefined ? `from line ${o}` : "", c = str(d.text) ?? str(out.content); return { summary: [path, range].filter(Boolean).join(" · "), body: c !== undefined && d.type !== "directory" ? clipLines((() => { const rows = splitLines(c), f = s ?? 1, w = String(f + rows.length - 1).length; return rows.map((r, i): ToolLine => ({ text: `${String(f + i).padStart(w)}  ${r}`, tone: "muted" })) })()) : clippedTextLines(c ?? getText()) } }
  if (tool === "edit") { const diff = str(meta.diff), ls = diff ? diffLines(diff) : (Array.isArray(input.edits) ? input.edits.map(rec) : [input]).flatMap((e) => Array.isArray(e.lines) ? e.lines.map((l): ToolLine => ({ text: `+ ${String(l)}`, tone: "add" })) : []); return { summary: [path, ls.length ? counted(ls) : ""].filter(Boolean).join(" · "), body: clipLines(ls) } }
  if (tool === "write") { const c = str(input.content), ls = c === undefined ? [] : splitLines(c).map((l): ToolLine => ({ text: `+ ${l}`, tone: "add" })); return { summary: [path, c === undefined ? "" : pluralCh(ls.length, "line")].filter(Boolean).join(" · "), body: clipLines(ls) } }
  if (tool === "apply_patch") { const { files, lines } = patchLines(str(input.patchText) ?? str(input.patch) ?? ""); return { summary: [files.join(", "), lines.length ? counted(lines) : ""].filter(Boolean).join(" · "), body: clipLines(lines) } }
  if (tool === "grep") { const ms = Array.isArray(out.matches) ? out.matches.map(rec) : [], count = num(meta.matches) ?? num(out.total) ?? (output === undefined ? undefined : ms.length); return { summary: [scopeText(str(input.pattern), str(input.path), true) + (str(input.glob) ? ` (${str(input.glob)})` : ""), count === undefined ? "" : pluralCh(count, "match")].filter(Boolean).join(" · "), body: ms.length ? clipLines(ms.map((m): ToolLine => ({ text: `${str(m.file) ?? ""}:${num(m.line) ?? ""}: ${str(m.text) ?? ""}`, tone: "muted" }))) : clippedTextLines(getText()) } }
  if (tool === "glob") { const ps = Array.isArray(out.paths) ? out.paths.map((x) => typeof x === "string" ? x : str(rec(x).path) ?? "") : [], count = num(meta.count) ?? num(out.total) ?? (output === undefined ? undefined : ps.length); return { summary: [scopeText(str(input.pattern), str(input.path)), count === undefined ? "" : pluralCh(count, "file")].filter(Boolean).join(" · "), body: ps.length ? clipLines(ps.map((p): ToolLine => ({ text: p, tone: "muted" }))) : clippedTextLines(getText()) } }
  if (tool === "ls") { const body = textLines(getText()); return { summary: [str(input.path) ?? ".", output === undefined ? "" : pluralCh(body.length, "entry").replace("entrys", "entries")].filter(Boolean).join(" · "), body: clipLines(body) } }
  if (tool === "lsp") return { summary: [str(input.operation), [str(input.filePath) ?? str(input.path), num(input.line), num(input.character)].filter((p) => p !== undefined).join(":"), str(input.query) ? `"${str(input.query)}"` : ""].filter(Boolean).join(" "), body: clippedTextLines(getText()) }
  if (tool === "webfetch" || tool === "websearch" || tool === "skill") return { summary: tool === "webfetch" ? str(input.url) ?? "" : tool === "skill" ? str(input.name) ?? "" : str(input.query) !== undefined ? `"${str(input.query)}"` : "", body: tool === "skill" ? [] : clippedTextLines(getText()) }
  if (tool === "ask_user") { const q = rec(Array.isArray(input.questions) ? input.questions[0] : undefined); return { summary: [str(q.header), str(q.question)].filter(Boolean).join(": "), body: clippedTextLines(getText()) } }
  if (tool === "todo" && typeof output === "string") { const text = getText(); return { summary: text.split("\n", 1)[0] ?? "", body: clippedTextLines(text, toolBodyLines, "fg") } }
  if (tool.startsWith("todo")) { const items = [meta.todos, out.todos, input.todos].find(Array.isArray) as unknown[] | undefined, done = items?.map(rec).filter((x) => /completed/i.test(str(x.status) ?? "")).length ?? 0; return { summary: items ? `${pluralCh(items.length, "todo")} · ${done} done` : "", body: clipLines((items ?? []).map(rec).map((x): ToolLine => { const st = (str(x.status) ?? "pending").replace(/^[A-Z_]*STATUS_/, "").toLowerCase(); return { text: `${cardTodoGlyphs[st] ?? "·"} ${str(x.content) ?? ""}`, tone: st === "completed" ? "muted" : "fg" } })) } }
  const args = Object.keys(input).length ? argPairs(input).join(" · ") : raw; return { summary: args.length > 160 ? `${args.slice(0, 159)}…` : args, body: clippedTextLines(getText()) }
}
export function toolCard(call: ToolCallPart, options: { command?: string } = {}): ToolCardView {
  const ms = call.durationMs === undefined ? undefined : Number(call.durationMs), tool = call.tool || "tool", status = toolStatus(call.state), raw = call.inputJson ?? "", parsedArgs = parseJson(raw)
  const input = parsedArgs === undefined && raw ? Object.fromEntries(streamingFields.map((k) => [k, partialField(raw, k)]).filter(([, v]) => v !== undefined)) : rec(parsedArgs)
  const d = describeTool(tool, input, call.outputJson ? parseJson(call.outputJson) ?? call.outputJson : undefined, raw, options.command), args = raw || (d.command ? JSON.stringify({ command: d.command }) : Object.keys(input).length ? JSON.stringify(input) : "")
  const displayArgs = builtinTools.has(tool) ? (d.summary && !d.summary.startsWith("{") ? d.summary : argPairs(input).join("\n") || raw) : parsedArgs !== undefined ? JSON.stringify(parsedArgs, null, 2) : raw
  // A call that ran but reports failure (a command's non-zero exit) shows failed, with the reason.
  const failed = status === "failed" || d.failure !== undefined
  const view: ToolCardView = { tool, status: failed ? "failed" : status, summary: d.summary, ...(displayArgs ? { displayArgs } : {}), args, body: d.body, output: d.command && d.body[0]?.text === `$ ${d.command}` ? d.body.slice(1) : d.body, ...(call.outputJson !== undefined ? { resultJson: call.outputJson } : {}), ...((status === "done" || status === "failed") && ms !== undefined && Number.isFinite(ms) ? { duration: formatDuration(ms) } : {}), ...(failed ? { error: d.failure ?? (call.errorMessage || "failed") } : {}), ...(d.command !== undefined ? { command: d.command } : {}) }
  if (parsedArgs !== undefined) toolCardParsedArgs.set(view, { has: true, value: parsedArgs })
  else if (!raw && d.command) toolCardParsedArgs.set(view, { has: true, value: { command: d.command } })
  else if (!raw && Object.keys(input).length) toolCardParsedArgs.set(view, { has: true, value: input })
  else toolCardParsedArgs.set(view, { has: Boolean(args), value: args || undefined })
  return view
}

export interface SkillBlock { name: string; location: string; content: string; request?: string }
const unesc = (v: string) => v.replace(/&(quot|lt|gt|amp);/g, (_, e: string) => ({ quot: "\"", lt: "<", gt: ">", amp: "&" })[e]!)
export const parseSkillBlock = (text: string): SkillBlock | undefined => { const m = text.startsWith('<skill name="') ? /^<skill name="([^"]*)" location="([^"]*)">\n([\s\S]*)\n<\/skill>(?:\n\n([\s\S]+))?$/.exec(text) : null; if (!m) return undefined; const req = m[4]?.trim(); return { name: unesc(m[1]!), location: unesc(m[2]!), content: m[3]!, ...(req ? { request: req } : {}) } }
export const skillBlockLabel = (b: SkillBlock, unfolded: boolean) => { const n = b.content.split("\n").length; return `${unfolded ? "▾" : "▸"} /skill:${b.name} · ${n} line${n === 1 ? "" : "s"}` }
export const atBottom = ({ scrollTop, scrollHeight, viewportHeight }: { scrollTop: number; scrollHeight: number; viewportHeight: number }) => scrollTop >= Math.max(0, scrollHeight - viewportHeight) - 1, pageStep = (vh: number) => Math.max(1, vh - 2)
export class ScrollFollow {
  private following = true; private top: number | undefined; private height = 0; private unseen = false
  observe(m: { scrollTop: number; scrollHeight: number; viewportHeight: number }) { const bottom = atBottom(m); if (bottom) this.unseen = false; else if (!this.following && m.scrollHeight > this.height) this.unseen = true; this.following = bottom || (this.following && m.scrollTop === this.top); this.top = m.scrollTop; this.height = m.scrollHeight; return { atBottom: bottom, unseen: this.unseen } }
  reset() { this.following = true; this.top = undefined; this.height = 0; this.unseen = false }
}

export const compactedMarker = "HYA_COMPACTED_CONTEXT", shellMarker = "The following tool was executed by the user", transcriptLimit = 200
export type Role = "user" | "assistant" | "system" | "tool" | "unknown" | "divider"
export type Block = { kind: "text"; id: string; text: string } | { kind: "reasoning"; id: string; text: string; words: number; active: boolean } | { kind: "tool"; id: string; callId?: string; card: ToolCardView; shell?: boolean } | { kind: "attachment"; id: string; name: string; mime?: string; size?: string }
export interface MessageView { id: string; role: Role; agent: string; model: string; blocks: Block[]; notice?: { kind: "error" | "cancelled" | "length" | "refusal"; text: string }; streaming: boolean; queued: boolean; compaction?: true; handoffGeneration?: string; tone?: "warning" }
const roleMap: Record<string, Role> = { ROLE_USER: "user", ROLE_ASSISTANT: "assistant", ROLE_SYSTEM: "system", ROLE_TOOL: "tool" }
const toolBlocks = new WeakMap<MessagePart, Block>(), viewsCache = new WeakMap<MessageInfo, { key: string; view: MessageView }>(), userWrapCache = new WeakMap<MessageView, { key: string; view: MessageView }>(), queuedViews = new WeakMap<QueuedPrompt, MessageView>()

export const finishNotice = (m: MessageInfo) => m.error ? { kind: "error" as const, text: `✗ ${m.error.code ? `${m.error.code}: ` : ""}${m.error.message}` } : m.finish === "FINISH_REASON_ERROR" ? { kind: "error" as const, text: "✗ Turn failed" } : m.finish === "FINISH_REASON_CANCELLED" ? { kind: "cancelled" as const, text: "! Cancelled" } : m.finish === "FINISH_REASON_LENGTH" ? { kind: "length" as const, text: "! Reply stopped at the output length limit" } : m.finish === "FINISH_REASON_REFUSAL" ? { kind: "refusal" as const, text: "! The model refused to answer" } : undefined
function countWords(text: string): number {
  let words = 0, inWord = false
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i), ws = c <= 32 || c === 160
    if (ws) inWord = false
    else if (!inWord) { inWord = true; words++ }
  }
  return words
}
function toBlock(p: MessagePart, active: boolean, shell: string | undefined, shellTurn: boolean, role?: Role): Block | undefined {
  if (p.text) return !p.text.text ? undefined : role === "tool" ? (() => { const body = [{ text: p.text.text, tone: "fg" as const }]; return { kind: "tool", id: p.id, card: { tool: "msg received", status: "done", summary: "", body, output: body } } })() : { kind: "text", id: p.id, text: p.text.text }
  if (p.reasoning) { const text = p.reasoning.text ?? ""; return { kind: "reasoning", id: p.id, text, words: countWords(text), active } }
  if (p.toolCall) { const ok = !shellTurn && shell === undefined; if (ok && toolBlocks.has(p)) return toolBlocks.get(p)!; const v: Block = { kind: "tool", id: p.id, ...(p.toolCall.callId ? { callId: p.toolCall.callId } : {}), card: toolCard(p.toolCall, shell !== undefined ? { command: shell } : {}), ...(shellTurn ? { shell: true } : {}) }; if (ok) toolBlocks.set(p, v); return v }
  return p.attachment ? { kind: "attachment", id: p.id, name: p.attachment.name, ...(p.attachment.mime ? { mime: p.attachment.mime } : {}), ...(p.attachment.size ? { size: p.attachment.size } : {}) } : undefined
}
export function messageView(m: MessageInfo, fallback: { agent: string; model: string }, shell?: string, shellTurn = shell !== undefined): MessageView {
  const key = `${fallback.agent}\0${fallback.model}\0${shell ?? "\x01"}\0${shellTurn}`, cached = viewsCache.get(m); if (cached?.key === key) return cached.view
  const role = roleMap[m.role] ?? "unknown", streaming = role === "assistant" && !m.finish, parts = m.parts ?? [], lastIdx = parts.length - 1
  const blocks: Block[] = []
  let handoffGeneration: string | undefined, compaction = false
  for (let i = 0; i < parts.length; i++) {
    const p = parts[i]!
    if (role === "system" && p.text?.text) {
      if (handoffGeneration === undefined) { const hm = p.text.text.match(/^HYA_COMPACTED_CONTEXT\nPRIOR HANDOFF \(generation (\d+)\)(?:\n|$)/); if (hm) handoffGeneration = hm[1] }
      if (!compaction && p.text.text.startsWith(compactedMarker)) compaction = true
    }
    const b = toBlock(p, streaming && i === lastIdx, shell, shellTurn, role)
    if (!b) continue
    blocks.push(role === "system" && b.kind === "text" && b.text.startsWith(compactedMarker) ? { ...b, text: b.text.slice(compactedMarker.length).replace(/^\s*\n/, "") } : b)
  }
  const notice = finishNotice(m)
  if (handoffGeneration !== undefined) compaction = false
  const view: MessageView = { id: m.id, role, agent: m.agent || fallback.agent, model: m.model || fallback.model, blocks, ...(notice ? { notice } : {}), streaming, queued: false, ...(compaction ? { compaction: true as const } : {}), ...(handoffGeneration !== undefined ? { handoffGeneration } : {}) }
  viewsCache.set(m, { key, view }); return view
}
export const queuedView = (item: QueuedPrompt): MessageView => { let v = queuedViews.get(item); if (!v) { const id = `queued-${item.id}`; queuedViews.set(item, (v = { id, role: "user", agent: "", model: "", blocks: [{ kind: "text", id, text: item.shell ? `!${item.text}` : item.text }], streaming: false, queued: true })) }; return v }
export const dividerView = (d: { id: string; text: string }): MessageView => ({ id: d.id, role: "divider", agent: "", model: "", blocks: [{ kind: "text", id: d.id, text: d.text }], streaming: false, queued: false })
export const lastReplyText = (views: readonly MessageView[]) => { for (let i = views.length - 1; i >= 0; i--) if (views[i]!.role === "assistant") { const t = views[i]!.blocks.flatMap((b) => b.kind === "text" && b.text ? [b.text] : []); if (t.length) return t.join("\n\n") } }
export const speakerLabel = (v: MessageView) => v.role !== "assistant" ? v.role : v.model ? `${v.agent || "assistant"} · ${v.model}` : v.agent || "assistant"
/** Whether `next` continues `view`'s run: both model output with the same `agent · model` label. */
export const sameRun = (view: MessageView, next: MessageView) => { const out = (r: Role) => r !== "user" && r !== "system" && r !== "divider"; return out(view.role) && out(next.role) && speakerLabel(view) === speakerLabel(next) }
export function transcriptViews(state: AppState): MessageView[] {
  const session = state.selected, fallback = { agent: session?.agent ?? "", model: session ? modelReference(session) : "" }
  const messages = state.mergedTranscript
  const hasShell = state.shellCommands.size > 0 || state.pendingShell !== undefined, hasCmdDisplay = state.commandDisplay.size > 0
  const commands = hasShell ? new Map(state.shellCommands) : state.shellCommands
  let pendingUser = -1
  if (state.pendingShell !== undefined) { const last = messages.findLastIndex((m) => roleMap[m.role] === "user"), reply = messages[last + 1]; if (messages[last]?.parts?.map((p) => p.text?.text ?? "").join("") === shellMarker && !(reply && commands.has(reply.id))) { pendingUser = last; if (reply) (commands as Map<string, string>).set(reply.id, state.pendingShell) } }
  const markerAt = (i: number) => { const m = messages[i]; return m !== undefined && roleMap[m.role] === "user" && m.parts?.map((p) => p.text?.text ?? "").join("") === shellMarker }
  const views = new Array<MessageView>(messages.length)
  let hasHistoryMarker = false, hasUser = false
  for (let i = 0; i < messages.length; i++) {
    const m = messages[i]!, v = messageView(m, fallback, hasShell ? commands.get(m.id) : undefined, hasShell ? (commands.has(m.id) || markerAt(i - 1)) : markerAt(i - 1))
    views[i] = v
    if (v.role === "user") hasUser = true
    else if (v.compaction || v.handoffGeneration !== undefined) hasHistoryMarker = true
  }
  const shown = hasUser && (hasShell || hasCmdDisplay || messages.some((m) => roleMap[m.role] === "user" && m.parts?.[0]?.text?.text === shellMarker)) ? views.map((v, i) => {
    if (v.role !== "user") return v
    const inv = state.commandDisplay.get(v.id), next = messages[i + 1], known = i === pendingUser ? state.pendingShell : next ? commands.get(next.id) : undefined
    const text = v.blocks.length === 1 && v.blocks[0]!.kind === "text" ? v.blocks[0]!.text : undefined, nextTool = views[i + 1]?.role === "assistant" ? views[i + 1]!.blocks.find((b) => b.kind === "tool") : undefined
    const replace = inv ?? ((known ?? (text === shellMarker && nextTool?.kind === "tool" ? nextTool.card.command : undefined)) !== undefined ? `!${known ?? (nextTool as Extract<Block, { kind: "tool" }>).card.command}` : undefined)
    if (replace === undefined) return v; const c = userWrapCache.get(v); if (c?.key === replace) return c.view
    const r = { ...v, blocks: [{ kind: "text" as const, id: v.blocks[0]?.id ?? v.id, text: replace }] }; userWrapCache.set(v, { key: replace, view: r }); return r
  }) : views
  if (!hasHistoryMarker && !state.dividers.length && !session?.revert && !state.queued.length) return shown
  const anchored = state.dividers.length ? new Set(state.dividers.flatMap((d) => d.beforeMessageId ? [d.beforeMessageId] : [])) : emptySet
  const history = hasHistoryMarker ? shown.filter((v) => (v.compaction || v.handoffGeneration !== undefined) && !anchored.has(v.id)).map((v) => ({ id: `${v.compaction ? "compaction" : "handoff"}-${v.id}`, text: v.handoffGeneration !== undefined ? `resumed from handoff (generation ${v.handoffGeneration})` : historyCompactionText, beforeMessageId: v.id })) : []
  const divs: readonly { id: string; text: string; afterMessageId?: string; beforeMessageId?: string }[] = history.length ? [...history, ...state.dividers] : state.dividers
  const result = divs.length ? [...shown] : shown, after = new Map<unknown, string>(); let leading = 0
  for (const d of divs) { const dv = dividerView(d), before = d.beforeMessageId ? result.findIndex((c) => c.id === d.beforeMessageId) : -1; if (before >= 0) result.splice(before, 0, dv); else if (d.afterMessageId === "") result.splice(leading++, 0, dv); else { let at = d.afterMessageId ? result.findIndex((c) => c.id === d.afterMessageId) : -1; if (at < 0) { result.push(dv); continue }; while (after.get(result[at + 1]) === d.afterMessageId) at++; after.set(dv, d.afterMessageId!); result.splice(at + 1, 0, dv) } }
  return [...result, ...(session?.revert ? [{ ...dividerView({ id: revertIndicatorId, text: revertIndicator(session.revert) }), tone: "warning" as const }] : []), ...state.queued.filter((q) => q.state === "queued").map(queuedView)]
}
export const toolExpanded = (s: Pick<AppState, "tools" | "toolToggles">, b: Extract<Block, { kind: "tool" }>, def = false) => s.toolToggles.get(b.id) ?? s.tools ?? (def || b.shell === true)
export const reasoningExpanded = (s: Pick<AppState, "thinking" | "reasoningToggles">, id: string) => s.reasoningToggles.get(id) ?? s.thinking
export const reasoningLabel = (b: Extract<Block, { kind: "reasoning" }>, expanded: boolean) => `${expanded ? "▾" : "▸"} Thinking${b.active ? "…" : ""} · ${b.words} word${b.words === 1 ? "" : "s"}`
/** The opening line of reasoning, its Markdown markers dropped, for a collapsed Thinking line. */
export const reasoningPreview = (text: string) => {
  let pos = 0, line = ""
  while (pos < text.length) {
    const nl = text.indexOf("\n", pos), end = nl < 0 ? text.length : nl
    const slice = text.slice(pos, end)
    if (slice.trim()) { line = slice; break }
    if (nl < 0) break
    pos = nl + 1
  }
  return line.replace(/^\s*(?:#+|[-*+]|\d+[.)]|>)\s+/, "").replace(/\*\*|__|`/g, "").replace(/\s+/g, " ").trim()
}
export const formatElapsed = (ms: number) => { const t = Math.max(0, Math.floor(ms / 1000)), h = Math.floor(t / 3600), m = Math.floor((t % 3600) / 60), p = (n: number) => String(n).padStart(2, "0"); return h > 0 ? `${h}:${p(m)}:${p(t % 60)}` : `${m}:${p(t % 60)}` }
export function activityText(state: AppState): string | undefined {
  const prompt = currentPrompt(state); if (prompt) return prompt.view.kind === "question" ? "Waiting for an answer" : "Waiting for approval"
  if (!state.selected) return undefined
  const tr = state.mergedTranscript
  let lastPart: MessagePart | undefined
  for (let i = tr.length - 1; i >= 0; i--) {
    const m = tr[i]!
    if (m.role !== assistantRole || m.finish) continue
    const parts = m.parts
    if (parts?.length) {
      for (let j = parts.length - 1; j >= 0; j--) {
        const p = parts[j]!
        if (p.toolCall || p.reasoning || (p.text && p.text.text) || p.attachment) { lastPart = p; break }
      }
    }
    break
  }
  if (lastPart?.toolCall) {
    const b = toBlock(lastPart, true, state.shellCommands.get(tr[tr.length - 1]?.id ?? ""), false, "assistant")
    if (b?.kind === "tool") return b.card.status === "running" || b.card.status === "pending" ? `Running ${b.card.tool}${b.card.summary ? ` ${b.card.summary}` : ""}` : "Thinking…"
  }
  return lastPart?.reasoning ? "Thinking…" : lastPart?.text ? "Writing…" : "Thinking…"
}
/** A turn runs in the open session: one this client started, or one the projection reports busy (another client, or before a reopen). */
export const turnActive = (s: Pick<AppState, "running" | "selected">) => s.running || s.selected?.busy === true
export function formatUpdateProgress(p: UpdateProgress): string {
  const pct = typeof p.percent === "number" && Number.isFinite(p.percent) ? ` ${Math.max(0, Math.min(100, Math.round(p.percent)))}%` : ""
  const ver = p.version ? ` (${stripTerminalControls(p.version)})` : ""
  if (p.error) return `Update failed${ver}: ${stripTerminalControls(p.error)}`
  const phase = p.phase ? stripTerminalControls(p.phase) : "updating"
  const detail = p.detail ? ` · ${stripTerminalControls(p.detail)}` : ""
  if (p.done) return `Update complete${ver}${detail}`
  return `Updating hya${ver} · ${phase}${pct}${detail}`
}
export function sessionUpdateBanner(s: Pick<AppState, "running" | "selected" | "sessions" | "pendingServerUpdate" | "updateProgress">): string | undefined {
  if (s.updateProgress && !s.updateProgress.done) {
    return formatUpdateProgress(s.updateProgress)
  }
  const sel = s.selected, busy = turnActive(s) || hasBusyDescendant(s)
  if (s.pendingServerUpdate || sel?.serverUpdateAvailable) {
    const ver = s.pendingServerUpdate?.version
    const label = ver ? `hya ${ver} ready` : "new hya server ready"
    return busy ? `${label} · /reload or interrupt+restart to switch` : `${label} · /reload to switch`
  }
  if (sel && isSessionPinnedToOlderGeneration(sel)) {
    return busy ? "update available · /reload or interrupt+restart to apply" : "newer bundles installed · /reload to use them"
  }
  return undefined
}
export const workingLineText = (s: AppState, now: number) => { if (s.compacting) return "Compacting context…"; if (!turnActive(s)) return undefined; const act = activityText(s); if (!act) return undefined; const q = s.queued.filter((x) => x.state === "queued").length; return `${formatElapsed(now - (s.turnStartedAt ?? now))} · ${act}${q ? ` · Queued ${q}` : ""} · Esc to interrupt` }

export type View = "chat" | "models" | "interactions" | "api" | "todos" | "jobs" | "status" | "config"
export interface QueuedPrompt { id: number; session: string; text: string; shell?: boolean; attachments?: PromptAttachment[]; state: "queued" | "sending" }
export interface LiveRound { message: string; model: string; usage: TokenUsage }
export interface BackendInfo { pid?: number; db?: string; startedAt?: number; explicit?: boolean; remoteBridge?: boolean }
export interface SecretEntryState { title: string; length: number; hint: string }
export interface Divider { id: string; text: string; afterMessageId?: string; beforeMessageId?: string }
export interface Catalog { sessions: SessionInfo[]; interactions: Interaction[]; models: ModelSummary[]; agents?: AgentSummary[]; providers: ProviderSummary[]; commands: CommandSummary[]; permissionModes?: PermissionModeInfo[]; projects?: ProjectInfo[] }
export const startupStatus = "Enter prompt · /help commands · /refresh · Ctrl+C quit"

const initialState = () => ({
  ready: false, sessions: [] as SessionInfo[], messages: [] as MessageInfo[], hasOlderMessages: false, olderMessagesCursor: undefined as string | undefined,
  interactions: [] as Interaction[], descendantIds: [] as readonly string[], agents: [] as AgentSummary[], models: [] as ModelSummary[], providers: [] as ProviderSummary[], backendCommands: [] as CommandSummary[],
  selected: undefined as SessionInfo | undefined, queued: [] as QueuedPrompt[], running: false, compacting: undefined as { manual: boolean } | undefined, turnId: "", turnStartedAt: undefined as number | undefined, cursor: "0",
  view: "chat" as View, paneLayout: defaultPaneLayout() as PaneLayout, structure: builtinPreset("workspace") as TuiStructure, startupNotices: [] as readonly string[],
  skills: [] as readonly SkillSummary[], skillDiagnostics: [] as readonly SkillDiagnostic[], commandDiagnostics: [] as readonly CatalogDiagnostic[],
  contextFiles: undefined as NonNullable<Bootstrap["contextFiles"]> | undefined, startupReady: false,
  apiOutput: "Use /api METHOD /v2/path [JSON object] to call any HTTP/JSON endpoint.\n\n" + operations(), status: startupStatus,
  activeView: undefined as ActiveView | undefined, bundles: [] as BundleSummary[], mcpServers: [] as McpServerStatus[], savedRules: [] as SavedRule[], agentModelRows: [] as AgentModelState[],
  sidebar: "auto" as SidebarMode, columns: 80, thinking: false, vim: false, vimMode: "insert" as VimMode, vimPending: "", notifications: true, focused: true, unseenOutcome: undefined as "finished" | "failed" | undefined,
  reasoningToggles: new Map<string, boolean>() as ReadonlyMap<string, boolean>, tools: undefined as boolean | undefined, toolToggles: new Map<string, boolean>() as ReadonlyMap<string, boolean>, followTick: 0,
  shellCommands: new Map<string, string>() as ReadonlyMap<string, string>, pendingShell: undefined as string | undefined, commandDisplay: new Map<string, string>() as ReadonlyMap<string, string>,
  serverVersion: "", serverPid: undefined as number | undefined, serverUrl: "", serverLabel: undefined as string | undefined, secretEntry: undefined as SecretEntryState | undefined,
  serverGeneration: "", serverInstanceId: "", serverDraining: false, tuiBuildId: "", tuiWebBuildId: "", pendingServerUpdate: undefined as ServerGenerationAvailable | undefined, updateProgress: undefined as UpdateProgress | undefined, updateProgressSeq: 0,
  todos: [] as TodoItem[], jobs: [] as BackgroundJob[], statusText: "", promptMemberPage: undefined as PromptMemberPage | undefined, promptSelection: undefined as { id: string; index: number } | undefined, questionAnswers: {} as QuestionAnswers, draft: false,
  gitBranch: "", vcs: undefined as VcsStatus | undefined, connected: true, backendStopped: false, dividers: [] as readonly Divider[],
  permissionModes: [] as PermissionModeInfo[], pendingMode: undefined as string | undefined, pendingModel: undefined as string | undefined, pendingAgent: undefined as string | undefined,
  modeConfirm: undefined as ModeConfirm | undefined, picker: undefined as ActivePicker | undefined, liveRound: undefined as LiveRound | undefined,
  backend: undefined as BackendInfo | undefined, web: undefined as WebInfo | undefined, projects: [] as ProjectInfo[], projectsError: undefined as string | undefined,
  activeProjectId: undefined as string | undefined, projectsSidebar: "auto" as SidebarMode, remote: false, projectsFocus: false,
  extensionOverlay: undefined as string | undefined, sessionsPickerAllProjects: false, webTab: false,
})
type StateFields = ReturnType<typeof initialState>
export type AppState = Readonly<StateFields & { mergedTranscript: MessageInfo[] }>
type Signals = { [K in keyof StateFields]: [Accessor<StateFields[K]>, Setter<StateFields[K]>] }

const parseModelRef = (ref: string): SessionInfo["model"] | undefined => { const [providerId, rest] = ref.split(/\/(.+)/, 2); if (!providerId || !rest) return undefined; const [modelId, variant] = rest.split("#", 2); return { providerId, modelId, ...(variant ? { variant } : {}) } }

const sameToolCall = (a: ToolCallPart | undefined, b: ToolCallPart | undefined) => a === b || (Boolean(a && b) && a!.tool === b!.tool && a!.state === b!.state && a!.callId === b!.callId && a!.inputJson === b!.inputJson && a!.outputJson === b!.outputJson && a!.durationMs === b!.durationMs && a!.errorCode === b!.errorCode && a!.errorMessage === b!.errorMessage)
const sameAttachment = (a: AttachmentPart | undefined, b: AttachmentPart | undefined) => a === b || (Boolean(a && b) && a!.name === b!.name && a!.mime === b!.mime && a!.path === b!.path && a!.size === b!.size)
const samePart = (a: MessagePart, b: MessagePart) => a === b || (a.id === b.id && a.text?.text === b.text?.text && a.reasoning?.text === b.reasoning?.text && sameToolCall(a.toolCall, b.toolCall) && sameAttachment(a.attachment, b.attachment))
const sameUsage = (a: TokenUsage | undefined, b: TokenUsage | undefined) => a === b || (Boolean(a && b) && a!.input === b!.input && a!.output === b!.output && a!.reasoning === b!.reasoning && a!.cacheRead === b!.cacheRead && a!.cacheWrite === b!.cacheWrite && a!.reasoningUnknown === b!.reasoningUnknown)
function reconcileMessage(prev: MessageInfo | undefined, next: MessageInfo): MessageInfo {
  if (!prev) return next
  if (prev === next) return prev
  const pp = prev.parts ?? [], np = next.parts ?? []
  let partsSame = pp.length === np.length, anyReused = false
  let sharedParts: MessagePart[] | undefined
  if (pp.length && np.length) {
    let prevPartsById: Map<string, MessagePart> | undefined
    sharedParts = new Array<MessagePart>(np.length)
    for (let i = 0; i < np.length; i++) {
      const n = np[i]!, p = i < pp.length && pp[i]!.id === n.id ? pp[i]! : (prevPartsById ??= new Map(pp.map((x) => [x.id, x]))).get(n.id)
      if (p && samePart(p, n)) { sharedParts[i] = p; anyReused = true }
      else { sharedParts[i] = n; partsSame = false }
    }
  }
  const scalarSame = prev.role === next.role && prev.agent === next.agent && prev.model === next.model && prev.finish === next.finish && prev.finishCause === next.finishCause && prev.error?.code === next.error?.code && prev.error?.message === next.error?.message && sameUsage(prev.usage, next.usage) && sameUsage(prev.roundUsage, next.roundUsage)
  if (scalarSame && partsSame) return prev
  return anyReused && sharedParts ? { ...next, parts: sharedParts } : next
}
function reconcileMessages(prev: readonly MessageInfo[], next: MessageInfo[]): { rows: MessageInfo[]; changed: boolean } {
  if (!prev.length) return { rows: next, changed: next.length > 0 }
  const prevById = new Map<string, MessageInfo>()
  for (let i = 0; i < prev.length; i++) prevById.set(prev[i]!.id, prev[i]!)
  let changed = prev.length !== next.length
  const out = new Array<MessageInfo>(next.length)
  for (let i = 0; i < next.length; i++) {
    const n = next[i]!, r = reconcileMessage(prevById.get(n.id), n)
    out[i] = r
    if (!changed && prev[i] !== r) changed = true
  }
  return changed ? { rows: out, changed: true } : { rows: prev as MessageInfo[], changed: false }
}
const emptySet: ReadonlySet<string> = new Set()
export type SessionMetaPatch = { title?: string; agent?: string; model?: string; permissionMode?: string; busy?: boolean }

type WriteSink = (k: keyof StateFields, v: unknown) => void
const writeSinks = new AsyncLocalStorage<WriteSink>()

export function createAppStore() {
  const initial = initialState(), signals = Object.fromEntries(Object.entries(initial).map(([k, v]) => [k, createSignal(v, { equals: (a, b) => (a === null || typeof a !== "object") && Object.is(a, b) })])) as unknown as Signals
  const fold = new TranscriptOverlay(), [overlayRev, setOverlayRev] = createSignal(0)
  const set = <K extends keyof StateFields>(k: K, v: StateFields[K]) => { writeSinks.getStore()?.(k, v); (signals[k][1] as (val: StateFields[K]) => void)(v) }
  const flushOverlay = () => batch(() => { set("cursor", fold.lastSeq); setOverlayRev((r) => r + 1) })
  const mergedTranscript = createMemo(() => { overlayRev(); return fold.messages(signals.messages[0]()) }), finishedMessages = createMemo(() => new Set(signals.messages[0]().filter((m) => m.finish).map((m) => m.id)))
  const waitingCallIds = createMemo<ReadonlySet<string>>(() => {
    const list = signals.interactions[0]()
    if (!list.length) return emptySet
    const ids = new Set<string>()
    for (let i = 0; i < list.length; i++) { const cid = list[i]!.payload?.callId; if (typeof cid === "string" && cid) ids.add(cid) }
    return ids.size ? ids : emptySet
  })
  const selectedId = createMemo(() => signals.selected[0]()?.id)
  const selectedTreeIds = createMemo<ReadonlySet<string>>(() => {
    const id = selectedId()
    if (!id) return emptySet
    return treeSessionIds(id, signals.sessions[0]())
  })
  const state = Object.defineProperties({} as AppState, {
    ...Object.fromEntries(Object.keys(initial).map((k) => [k, { enumerable: true, get: () => k === "projectsFocus" ? paneLeaves(signals.paneLayout[0]().root).some((p) => p.id === signals.paneLayout[0]().active && p.kind === "projects") : signals[k as keyof StateFields][0]() }])),
    mergedTranscript: { enumerable: true, get: mergedTranscript },
  })
  let queueIds = 0, noticedMode = defaultMode, noticeIds = 0
  // A snapshot can only replace interaction state if no newer snapshot or live update has applied.
  let interactionRevision = 0, appliedInteractionRevision = 0
  const beginInteractionSnapshot = () => ++interactionRevision
  const liveAsks = new Map<string, Interaction>(), answered = new Set<string>(), responding = new Map<string, number>()
  const mapRow = (sid: string, fn: (r: SessionInfo) => SessionInfo) => { if (!state.sessions.some((r) => r.id === sid)) return false; set("sessions", state.sessions.map((r) => r.id === sid ? fn(r) : r)); return true }
  const upsertAsk = (i: Interaction) => { if (!i.id || answered.has(i.id)) return; appliedInteractionRevision = ++interactionRevision; liveAsks.set(i.id, i); const rs = state.interactions, at = rs.findIndex((r) => r.id === i.id); set("interactions", at < 0 ? [...rs, i] : rs.map((r, idx) => idx === at ? { ...r, ...i } : r)) }
  const hideAsk = (id: string) => { if (state.interactions.some((r) => r.id === id)) set("interactions", state.interactions.filter((r) => r.id !== id)) }
  const clearQuestionDraft = (id: string) => {
    if (state.questionAnswers[id]) { const drafts = { ...state.questionAnswers }; delete drafts[id]; set("questionAnswers", drafts) }
  }
  const dropAsk = (id: string) => batch(() => {
    liveAsks.delete(id); responding.delete(id); hideAsk(id); clearQuestionDraft(id)
  })
  const resolveInteraction = (id: string) => {
    appliedInteractionRevision = ++interactionRevision
    dropAsk(id)
  }
  const setInteractions = (rows: Interaction[], revision = beginInteractionSnapshot()) => batch(() => {
    if (revision < appliedInteractionRevision) return
    appliedInteractionRevision = revision
    set("interactions", mergeInteractions(rows, liveAsks, answered))
    const drafts = Object.keys(state.questionAnswers)
    if (!drafts.length) return
    const pending = new Set(rows.map((r) => r.id))
    for (const id of drafts) if (!pending.has(id)) dropAsk(id)
  })
  const addNotice = (text: string, id: string, beforeMessageId?: string) => { if (!state.dividers.some((d) => d.id === id)) set("dividers", [...state.dividers, { id, text, afterMessageId: fold.lastMessageId(state.messages), ...(beforeMessageId ? { beforeMessageId } : {}) }]) }
  const applyPermissionMode = (mode: string) => { const sel = state.selected; if (sel && mode) batch(() => { if (sel.permissionMode !== mode) set("selected", { ...sel, permissionMode: mode }); if (mode !== noticedMode) { noticedMode = mode; addNotice(modeNotice(mode, state.permissionModes), `mode-${++noticeIds}`) } }) }
  const metaChanges = (p: SessionMetaPatch): Partial<SessionInfo> => ({ ...(p.title !== undefined ? { title: p.title } : {}), ...(p.agent !== undefined ? { agent: p.agent } : {}), ...(p.model !== undefined && parseModelRef(p.model) ? { model: parseModelRef(p.model) } : {}), ...(p.permissionMode !== undefined ? { permissionMode: p.permissionMode } : {}), ...(p.busy !== undefined ? { busy: p.busy } : {}) })
  const applyArchived = (sid: string, archived: boolean) => batch(() => { const open = state.selected?.id === sid; if (archived && !open) set("sessions", state.sessions.filter((r) => r.id !== sid)); else mapRow(sid, (r) => ({ ...r, archived })); if (open) set("selected", { ...state.selected!, archived }) })
  const patchSessionRows = (patches: ReadonlyMap<string, SessionMetaPatch>) => {
    if (!patches.size) return { unknown: false }
    const rows = state.sessions
    let changed = false, matched = 0, out: SessionInfo[] | undefined
    for (let i = 0; i < rows.length; i++) {
      const r = rows[i]!, p = patches.get(r.id)
      if (!p) { if (out) out.push(r); continue }
      matched++
      const ch = metaChanges(p)
      if (!Object.keys(ch).length) { if (out) out.push(r); continue }
      if (!out) out = rows.slice(0, i)
      out.push({ ...r, ...ch }); changed = true
    }
    if (changed && out) set("sessions", out)
    const sel = state.selected, own = sel && patches.get(sel.id), ch = own ? metaChanges(own) : {}
    if (sel && Object.keys(ch).length) set("selected", { ...sel, ...ch })
    return { unknown: matched < patches.size }
  }
  const dropSessionRow = (sid: string) => { if (state.sessions.some((r) => r.id === sid)) set("sessions", state.sessions.filter((r) => r.id !== sid)) }
  const applyAsk = (e: StreamEvent, opts?: { readonly descendantOf?: string }) => {
    const asked = e.permissionRequested?.interaction ?? e.questionRequested?.interaction, asking = asked?.session || e.session
    if (opts?.descendantOf && state.selected?.id === opts.descendantOf && asking && asking !== opts.descendantOf && !state.descendantIds.includes(asking)) set("descendantIds", [...state.descendantIds, asking])
    if (asked) upsertAsk({ ...asked, ...(asked.session ? {} : e.session ? { session: e.session } : {}), type: asked.type || (e.questionRequested ? "INTERACTION_TYPE_QUESTION" : "INTERACTION_TYPE_PERMISSION") })
    if (e.interactionResolved?.request) resolveInteraction(e.interactionResolved.request)
  }
  const resetSession = (session: SessionInfo | undefined) => {
    fold.reset(session?.lastSeq ?? "0"); noticedMode = session?.permissionMode || defaultMode
    batch(() => {
      set("selected", session); set("view", "chat"); set("cursor", fold.lastSeq); set("messages", []); set("hasOlderMessages", false); set("olderMessagesCursor", undefined)
      set("descendantIds", []); flushOverlay(); set("queued", []); set("running", false); set("turnId", ""); set("turnStartedAt", undefined); set("dividers", []); set("liveRound", undefined); set("compacting", undefined)
      set("jobs", session?.jobs ?? [])
      if (!session) set("todos", []); else mapRow(session.id, (r) => sessionRow(r, session))
    })
  }
  return {
    state, fold, set, flushOverlay, applyPermissionMode, applyAsk, applyArchived, patchSessionRows, dropSessionRow, waitingCallIds,
    inSelectedTree: (sid: string) => selectedTreeIds().has(sid),
    applyBootstrap: (b: Bootstrap, interactionSnapshot?: number) => batch(() => { set("agents", b.agents ?? []); set("models", b.models ?? []); setInteractions(b.interactions ?? [], interactionSnapshot); set("serverVersion", b.location?.version ?? ""); set("serverPid", b.location?.pid || undefined); if (b.location?.generation) set("serverGeneration", b.location.generation); if (b.location?.instanceId) set("serverInstanceId", b.location.instanceId); set("serverDraining", b.location?.draining === true); if (b.location?.tuiBuildId && !state.tuiBuildId) set("tuiBuildId", b.location.tuiBuildId); if (b.location?.tuiWebBuildId && !state.tuiWebBuildId) set("tuiWebBuildId", b.location.tuiWebBuildId); if (b.skills) set("skills", b.skills); set("contextFiles", b.contextFiles ?? []) }),
    applyCatalog: (c: Catalog, interactionSnapshot?: number) => batch(() => { set("sessions", c.sessions); setInteractions(c.interactions, interactionSnapshot); set("models", c.models); if (c.agents) set("agents", c.agents); set("providers", c.providers); set("backendCommands", c.commands); if (c.permissionModes) set("permissionModes", c.permissionModes); if (c.projects) set("projects", c.projects); const sel = state.selected, row = sel && c.sessions.find((r) => r.id === sel.id); if (row) set("selected", sessionRow(sel, row)); set("ready", true) }),
    openSession: (s: SessionInfo) => resetSession(s), closeSession: () => resetSession(undefined),
    applyRevert: (s: SessionInfo) => { const sel = state.selected; if (sel?.id !== s.id) return; fold.reset(fold.lastSeq); batch(() => { set("selected", sessionRow(sel, s)); flushOverlay(); mapRow(s.id, (r) => sessionRow(r, s)) }) },
    clearRevert: (s: SessionInfo) => {
      const sel = state.selected
      if (sel?.id !== s.id || sel.lastSeq !== s.lastSeq) return
      batch(() => {
        set("selected", { ...sel, revert: undefined })
        mapRow(s.id, (r) => r.lastSeq === s.lastSeq ? { ...r, revert: undefined } : r)
      })
    },
    updatePicker: (n: PickerState) => { if (state.picker) set("picker", { ...state.picker, ...n }) },
    setSessions: (rows: SessionInfo[]) => batch(() => { set("sessions", rows); const sel = state.selected, row = sel && rows.find((c) => c.id === sel.id); if (row) set("selected", sessionRow(sel, row)) }),
    syncSession: (row: SessionInfo) => batch(() => { if (state.selected?.id === row.id) { set("selected", sessionRow(state.selected, row)); if (row.jobs) set("jobs", row.jobs) } mapRow(row.id, (r) => sessionRow(r, row)) }),
    upsertSession(row: SessionInfo) { this.setSessions([row, ...state.sessions.filter((c) => c.id !== row.id)]) },
    setMessages: (sid: string, rows: MessageInfo[], p?: { readonly hasOlder?: boolean; readonly olderCursor?: string }) => {
      if (state.selected?.id !== sid) return false
      // A tail that starts inside the loaded history keeps the older pages before it, and their cursor.
      const k = rows.length ? state.messages.findIndex((m) => m.id === rows[0]!.id) : -1
      const { rows: reconciled, changed } = reconcileMessages(state.messages, k > 0 ? [...state.messages.slice(0, k), ...rows] : rows)
      fold.prune(reconciled)
      batch(() => {
        if (changed) set("messages", reconciled)
        if (p !== undefined && k <= 0) { set("hasOlderMessages", p.hasOlder === true); set("olderMessagesCursor", p.olderCursor || undefined) }
        flushOverlay()
      })
      return true
    },
    prependMessages: (sid: string, older: MessageInfo[], p: { readonly hasOlder: boolean; readonly olderCursor?: string }) => { if (state.selected?.id !== sid) return false; const seen = new Set(state.messages.map((r) => r.id)), fresh = older.filter((r) => !seen.has(r.id)), merged = fresh.length ? [...fresh, ...state.messages] : state.messages; fold.prune(merged); batch(() => { if (fresh.length) set("messages", merged); set("hasOlderMessages", p.hasOlder); set("olderMessagesCursor", p.olderCursor || undefined); if (fresh.length) flushOverlay() }); return true },
    applyEvent: (e: StreamEvent, opts?: { readonly deferCursor?: boolean }): OverlayEffect => {
      const eff = fold.apply(e); if (eff.durable && !opts?.deferCursor) set("cursor", fold.lastSeq); applyAsk(e)
      if (e.sessionReverted && eff.durable) { fold.reset(fold.lastSeq); flushOverlay() }
      const sel = state.selected
      if (e.messageStarted && eff.durable && sel?.revert && (!e.session || e.session === sel.id)) { const { revert: _r, ...rest } = sel; set("selected", rest) }
      if (sel && (!e.session || e.session === sel.id)) {
        if (e.compactionProgress) set("compacting", e.compactionProgress.active ? { manual: e.compactionProgress.manual === true } : undefined)
        const fin = eff.finished
        if (fin?.finish && fin.finish !== toolCallsFinish && (fin.role ?? state.messages.find((m) => m.id === fin.message)?.role) === assistantRole) set("compacting", undefined)
      }
      if (e.compactionApplied && eff.durable) addNotice(compactionText(e.compactionApplied), `divider-${e.seq}`, e.compactionApplied.message)
      if (e.todoUpdated && eff.durable) set("todos", e.todoUpdated.items ?? [])
      if (e.jobUpdated?.job?.id && eff.durable && (!e.session || e.session === state.selected?.id)) set("jobs", mergeJob(state.jobs, e.jobUpdated.job))
      if (e.tokensRecorded?.message && e.tokensRecorded.usage && eff.durable) set("liveRound", { message: e.tokensRecorded.message, model: e.tokensRecorded.model ?? "", usage: e.tokensRecorded.usage })
      if (e.sessionUpdated?.permissionMode && (!e.session || e.session === state.selected?.id)) applyPermissionMode(e.sessionUpdated.permissionMode)
      if (e.sessionUpdated && e.session && (e.sessionUpdated.title !== undefined || e.sessionUpdated.agent !== undefined || e.sessionUpdated.model !== undefined)) { const ch = metaChanges(e.sessionUpdated); if (Object.keys(ch).length) batch(() => { mapRow(e.session!, (r) => ({ ...r, ...ch })); if (state.selected?.id === e.session) set("selected", { ...state.selected!, ...ch }) }) }
      if (e.sessionUpdated?.archived !== undefined && e.session) applyArchived(e.session, e.sessionUpdated.archived)
      return eff
    },
    isProjectedFinished: (id: string) => finishedMessages().has(id), markLiveLost: () => { fold.markLiveLost(); set("compacting", undefined) },
    enqueue: (text: string, session: string, shell = false, attachments?: PromptAttachment[]): QueuedPrompt => { const item: QueuedPrompt = { id: ++queueIds, session, text, ...(shell ? { shell: true } : {}), ...(attachments?.length ? { attachments } : {}), state: "queued" }; set("queued", [...state.queued, item]); return item },
    setQueuedState: (id: number, v: QueuedPrompt["state"]) => set("queued", state.queued.map((i) => i.id === id ? { ...i, state: v } : i)),
    dequeue: (id: number) => set("queued", state.queued.filter((i) => i.id !== id)),
    setInteractions, beginInteractionSnapshot,
    refreshInteractions: async (list: () => Promise<Interaction[]>) => {
      const revision = beginInteractionSnapshot()
      setInteractions(await list(), revision)
    },
    beginInteractionResponse: (id: string) => {
      const index = state.interactions.findIndex((r) => r.id === id)
      if (index < 0) return false
      responding.set(id, index); answered.add(id); hideAsk(id)
      return true
    },
    resolveInteraction,
    unresolveInteraction: (interaction: Interaction, restartQuestion: boolean) => batch(() => {
      const id = interaction.id, index = responding.get(id)
      if (index === undefined) return
      appliedInteractionRevision = ++interactionRevision
      responding.delete(id); answered.delete(id)
      if (restartQuestion) {
        clearQuestionDraft(id)
        if (state.promptSelection?.id === id) set("promptSelection", undefined)
      }
      const rows = [...state.interactions]; rows.splice(index, 0, interaction); set("interactions", rows)
    }),
    promptIndex: (id: string) => state.promptSelection?.id === id ? state.promptSelection.index : 0,
    setPaneLayout: (l: PaneLayout) => set("paneLayout", normalizePaneFocus(l)), addTranscriptNotice: (text: string) => addNotice(text, `notice-${++noticeIds}`),
    toggleSidebar: () => set("sidebar", toggledSidebar(state.sidebar, state.columns)), toggleProjectsSidebar: () => set("projectsSidebar", toggledProjectsSidebar(state.projectsSidebar, state.columns)),
    setVim: (on: boolean) => batch(() => { set("vim", on); set("vimMode", "insert"); set("vimPending", "") }), setVimMode: (mode: VimMode, pending = "") => batch(() => { set("vimMode", mode); set("vimPending", pending) }),
    setFocused: (f: boolean) => { set("focused", f); if (f) set("unseenOutcome", undefined) },
    setThinking: (v: boolean) => batch(() => { set("thinking", v); set("reasoningToggles", new Map()) }), toggleReasoning: (id: string) => set("reasoningToggles", new Map(state.reasoningToggles).set(id, !(state.reasoningToggles.get(id) ?? state.thinking))),
    setTools: (v: boolean) => batch(() => { set("tools", v); set("toolToggles", new Map()) }), toggleTool: (id: string, exp: boolean) => set("toolToggles", new Map(state.toolToggles).set(id, !exp)),
    rememberShell: (id: string, cmd: string) => { if (id) set("shellCommands", new Map(state.shellCommands).set(id, cmd)) }, rememberCommand: (id: string, text: string) => { if (id) set("commandDisplay", new Map(state.commandDisplay).set(id, text)) },
    setVcs: (v: VcsStatus | undefined) => { if ((v?.branch ?? "") !== state.gitBranch) set("gitBranch", v?.branch ?? ""); if (JSON.stringify(v) !== JSON.stringify(state.vcs)) set("vcs", v) },
    // Calls onWrite for every field write made in run's async context (awaits and timers included), whoever else writes meanwhile.
    observeWrites: <T,>(onWrite: WriteSink, run: () => T): T => writeSinks.run(onWrite, run),
    followTranscript: () => batch(() => { set("view", "chat"); set("followTick", state.followTick + 1) }),
    beginTurn: () => batch(() => { set("running", true); set("turnId", ""); set("turnStartedAt", Date.now()) }), endTurn: () => batch(() => { set("running", false); set("compacting", undefined); set("turnId", ""); set("turnStartedAt", undefined) }),
    setProviderCatalog: (p: ProviderSummary[], m: ModelSummary[]) => batch(() => { set("providers", p); set("models", m) }), setSkills: (l: SkillListing) => batch(() => { set("skills", l.skills); set("skillDiagnostics", l.diagnostics) }),
    setProjects: (v: ProjectInfo[]) => { set("projects", v); set("projectsError", undefined) },
    setProjectsFocus: (focus: boolean) => { const ls = paneLeaves(state.paneLayout.root), act = ls.find((p) => p.id === state.paneLayout.active), target = focus ? ls.find((p) => p.kind === "projects") : act?.kind === "projects" ? ls.find((p) => p.kind === "composer") : undefined; if (target) set("paneLayout", { ...state.paneLayout, active: target.id }) },
    completionContext: (): CompletionContext => ({ panes: paneLeaves(state.paneLayout.root).map(({ id, kind }) => ({ id, kind })), layoutContainers: paneNodes(state.paneLayout.root).flatMap((n) => n.type === "pane" ? [] : [{ id: n.id, children: n.children.map((c) => c.node.id), removable: paneLeaves(n).every((p) => p.kind !== "conversation" && p.kind !== "composer") }]), backendCommands: state.backendCommands.map((c) => c.name), models: state.models.map((m) => m.id), sessions: state.sessions.map((s) => ({ id: s.id, title: s.title })), interactions: state.interactions.map((i) => i.id), agents: state.agents.map((a) => a.name), apiOperations: apiOperationNames, permissionModes: modeCycle(state.permissionModes), webTab: state.webTab }),
  }
}
export type AppStore = ReturnType<typeof createAppStore>
