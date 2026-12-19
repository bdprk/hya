import { stat } from "node:fs/promises"
import { homedir } from "node:os"
import { basename, resolve } from "node:path"
import { batch, createRoot } from "solid-js"
import { containsRelayLink, parseConnectRemote, redactRelayLinks, type Bridge, type BridgeFlags, probeHealth } from "../cli"
import { HttpError, type CommandSummary, HyaClient, type HydrateTuiRequest, type HydrateTuiResponse, type Interaction, type ProjectInfo, type ProjectTrustInfo, type PromptAttachment, type ServerGenerationAvailable, type SessionInfo, type SkillListing, type StreamEvent, type StreamFrame } from "../client"
import { completeCommand, createCommandRegistry, helpPickerHint, helpPickerRows, mergeCommandEntries, openModelPicker, selectAgent, toBackground, type AppActions, type CommandEntry, type CommandRegistry, type ReloadOptions } from "../commands"
import { attachmentName, ChipTable, editText, exceedsTurnBudget, findPattern, imageMentionPaths, inSshSession, inside, isPastedImagePath, looksLikeText, maxAttachmentBytes, maxTurnAttachmentBytes, mimeForPath, prepareImage, quoteMentionPath, rankPaths, readClipboard, shellCommand, spacedImageError, spacedImageMentions, sshPathHint, validateAttachmentBytes, type AttachmentPreview, type Chip, type ClipboardPaste, fileHistory, InputHistory, promptHistoryPath, type PastedPath } from "../composer/input"
import { printable } from "../composer/text"
import { SecretEntry } from "../composer/secretEntry"
import { builtinPresetNames, defaultPreset, initTuiConfig, loadTuiConfig, presetDescriptions, presetNames, resolveTuiConfig, statusSegments, structureEntries, switchableComponents, type LoadedTuiConfig, type ResolvedTuiConfig, type SessionOverrides, type TuiStructure, loadPaneLayout, loadPreferences, savePreferences, type TuiPreferences } from "../config/tuiConfig"
import { extensionManager, type CommandOrigin } from "../extensions/manager"
import { isJson, resolveBundleApiRequest, type HostCommand, type JsonValue, type PaneHostCommand, type ResolvedBundleApiRequest } from "../extensions/wire"
import { customKeybindings, setCustomKeybindings, type KeyLike } from "../keyBindings"
import type { ExitMetadata, ReloadReason } from "../reload"
import { chatPaneLayout, closeExtensionPane, defaultPaneLayout, focusExtensionPane, openExtensionPane, paneLeaves, pinExtensionPane, projectsSidebarVisible, type PaneLayout } from "../state/panes"
import { activeProject, askFrameRoute, askSessionLabel, assistantRole, canonicalMode, confirmKey, createAppStore, createPicker, currentModel, defaultMode, effectiveMode, endsRoundRetry, errorLine, forkHeadId, forkRows, formatUpdateProgress, globalAskRoute, hasBusyDescendant, isQuestion, isSessionPinnedToOlderGeneration, modeCycle, modeDisplay, modelReference, newestTopLevelSession, nextMode, noProjectStatus, otherAskNotice, pickerHighlighted, pickerKey as pickerKeyOutcome, projectScope, promptQueue, requestMode, resumeRows, revertSummary, roundRetryOf, sessionPlacement, sessionRow, stripTerminalControls, toolCallsFinish, transcriptLimit, transcriptViews, treeSessionIds, truncate, turnActive, webNotice, type AppState, type AppStore, type FinishedInfo, type OverlayEffect, type PickerRow, type PickerSpec, type PromptChoice, type QueuedPrompt, type ReloadOutcome, type ReloadTarget, type SessionMetaPatch } from "../state/store"
import { autoThemeSetting, resolveThemeSetting, setThemeSetting, themeSetting } from "../theme"
import { backendVersionError } from "../version"
import { createViewsController } from "../views/controller"
import { serverStateText } from "../views/model"
import { errorText } from "../state/errors"
import { createDebounce } from "./debounce"
import type { UiHandles } from "./handles"
import { readOnlyStatus, answerPrompt, pagePromptMembers } from "./sessionActions"
import type { StructureControl } from "../config/tuiConfig"

export type * from "./handles"
export * from "./debounce"
export * from "./sessionActions"
export type { SwitchableComponent, StructureControl } from "../config/tuiConfig"

const abortSleep = (sig: AbortSignal, ms: number) => new Promise<void>((res) => { const done = () => { clearTimeout(t); sig.removeEventListener("abort", done); res() }; const t = setTimeout(done, ms); sig.addEventListener("abort", done, { once: true }) })
export type ExitMode = "archive" | "background" | "signal"
export type LeaveOutcome = "unused" | "archived" | "kept"
export interface ExitResolution { outcome: LeaveOutcome; sessionId?: string; resumable: boolean }
function resolveCachedRoot(session: SessionInfo, sessions: readonly SessionInfo[]): SessionInfo {
  const byId = new Map(sessions.map((r) => [r.id, r])), seen = new Set<string>()
  let cur = session
  for (let hop = 0; hop < 32; hop++) {
    if (!cur.parent || cur.parent === cur.id || seen.has(cur.id)) return cur
    seen.add(cur.id)
    const next = byId.get(cur.parent)
    if (!next) return cur
    cur = next
  }
  return cur
}
export function createSessionKeeper({ client }: { client: { getSession(id: string): Promise<SessionInfo>; archiveSession(id: string): Promise<void> } }) {
  const fresh = new Set<string>()
  const isResumableRoot = (root: SessionInfo) => !root.parent && !root.ephemeral && !fresh.has(root.id) && root.kind !== "SESSION_KIND_TEMPORARY"
  const isResumableSelection = (selected: SessionInfo, root: SessionInfo) => !selected.ephemeral && !fresh.has(selected.id) && isResumableRoot(root)
  function resolveCachedExit(selected: SessionInfo, sessions: readonly SessionInfo[]): ExitResolution {
    const root = resolveCachedRoot(selected, sessions)
    if (selected.ephemeral || fresh.has(selected.id)) return { outcome: "unused", sessionId: root.id, resumable: false }
    return { outcome: "kept", sessionId: root.id, resumable: isResumableSelection(selected, root) }
  }
  async function rootSessionOf(first: SessionInfo): Promise<SessionInfo> {
    const seen = new Set<string>()
    let cur = first
    for (let hop = 0; hop < 32; hop++) {
      if (!cur.parent || cur.parent === cur.id || seen.has(cur.id)) return cur
      seen.add(cur.id)
      cur = await client.getSession(cur.parent)
    }
    return cur
  }
  async function rootOf(first: SessionInfo): Promise<string> { return (await rootSessionOf(first)).id }
  async function resolveExit(id: string, mode: ExitMode, fallback?: { session: SessionInfo; sessions: readonly SessionInfo[] }): Promise<ExitResolution> {
    if (mode === "signal") return { outcome: "kept", resumable: false }
    if (fresh.has(id)) return { outcome: "unused", sessionId: id, resumable: false }
    try {
      const s = await client.getSession(id)
      const root = await rootSessionOf(s)
      if (s.ephemeral || fresh.has(s.id)) return { outcome: "unused", sessionId: root.id, resumable: false }
      const resumable = isResumableSelection(s, root)
      if (mode === "archive") {
        try { await client.archiveSession(root.id); return { outcome: "archived", sessionId: root.id, resumable } }
        catch { return { outcome: "kept", sessionId: root.id, resumable } }
      }
      return { outcome: "kept", sessionId: root.id, resumable }
    } catch {
      if (!fallback) return { outcome: "kept", resumable: false }
      return resolveCachedExit(fallback.session, fallback.sessions)
    }
  }
  return {
    rootSessionOf,
    rootOf,
    created: (id: string) => { fresh.add(id) },
    used: (id: string) => { fresh.delete(id) },
    isFresh: (id: string) => fresh.has(id),
    resolveCachedExit,
    resolveExit,
    async leave(id: string, mode: ExitMode): Promise<LeaveOutcome> {
      if (fresh.has(id)) return "unused"
      if (mode !== "archive") return "kept"
      try {
        const s = await client.getSession(id)
        if (s.ephemeral) return "unused"
        await client.archiveSession(await rootOf(s))
        return "archived"
      } catch { return "kept" }
    },
  }
}

export interface SessionView { store: AppStore; loadOlderMessages(): Promise<void>; release(): void }
interface Watch { store: AppStore; refs: number; abort: AbortController; dispose(): void; loadOlderMessages(): Promise<void> }
export class SessionViews {
  private watches = new Map<string, Watch>()
  constructor(private client: Pick<HyaClient, "request" | "listMessages" | "listEventsSince" | "streamSession"> & Partial<Pick<HyaClient, "listMessagesTail">>) {}
  acquire(scope: string, id: string): SessionView {
    const key = JSON.stringify([scope, id]); let w = this.watches.get(key)
    if (!w) {
      let dispose = () => {}
      const store = createRoot((c) => { dispose = c; return createAppStore() })
      store.set("connected", false); store.set("status", "Loading subagent transcript…")
      const abort = new AbortController()
      let olderLoading = false, readEpoch = 0
      const loadOlderMessages = async () => {
        const sel = store.state.selected, cur = store.state.olderMessagesCursor
        if (abort.signal.aborted || !sel || sel.id !== id || !store.state.hasOlderMessages || !cur || olderLoading || typeof this.client.listMessagesTail !== "function") return
        olderLoading = true
        try {
          const p = await this.client.listMessagesTail(id, { before: cur, limit: 50 })
          if (abort.signal.aborted || store.state.selected?.id !== id) return
          readEpoch++
          store.prependMessages(id, p.messages, { hasOlder: p.hasMore, olderCursor: p.nextCursor })
        } catch {} finally { olderLoading = false }
      }
      w = { store, refs: 0, abort, dispose, loadOlderMessages }
      this.watches.set(key, w)
      void this.run(w, id, () => ++readEpoch, () => readEpoch)
    }
    w.refs++; const cur = w; let released = false
    return {
      store: cur.store,
      loadOlderMessages: cur.loadOlderMessages,
      release: () => { if (released) return; released = true; if (--cur.refs === 0) { cur.abort.abort(); cur.dispose(); if (this.watches.get(key) === cur) this.watches.delete(key) } },
    }
  }
  dispose() { for (const w of this.watches.values()) { w.abort.abort(); w.dispose() }; this.watches.clear() }
  private async run({ store, abort }: Watch, id: string, nextEpoch: () => number, currentEpoch: () => number) {
    let refresh: ReturnType<typeof setTimeout> | undefined, flush: ReturnType<typeof setTimeout> | undefined, reading = false, again = false
    const alive = () => !abort.signal.aborted
    const read = async () => {
      if (!alive()) return; if (reading) { again = true; return }; reading = true
      try {
        do {
          again = false
          const ticket = nextEpoch()
          const [session, msgRes] = await Promise.all([
            this.client.request<SessionInfo>("GET", `/v2/sessions/${encodeURIComponent(id)}`),
            typeof this.client.listMessagesTail === "function"
              ? this.client.listMessagesTail(id, { tail: Math.max(50, Math.min(transcriptLimit, store.state.messages.length + 16)) })
              : this.client.listMessages(id).then((messages) => ({ messages, hasMore: false as boolean, nextCursor: undefined as string | undefined })),
          ])
          if (!alive()) return
          const cur = store.state.selected; store.set("selected", cur ? sessionRow(cur, session) : session)
          if (ticket === currentEpoch()) {
            store.setMessages(id, msgRes.messages, { hasOlder: msgRes.hasMore, olderCursor: msgRes.nextCursor })
          }
          store.set("status", "")
        } while (again && alive())
      } finally { reading = false }
    }
    const scheduleFlush = () => { if (!flush && alive()) flush = setTimeout(() => { flush = undefined; if (alive()) store.flushOverlay() }, 33) }
    // The overlay shows streamed text and tool states; re-read only for events it cannot show.
    const schedule = () => { if (!refresh && alive()) refresh = setTimeout(() => { refresh = undefined; void read().catch((e: unknown) => { if (alive()) store.set("status", `Transcript refresh failed: ${String(e)}`) }) }, 250) }
    abort.signal.addEventListener("abort", () => { if (refresh) clearTimeout(refresh); if (flush) clearTimeout(flush) }, { once: true })
    while (alive()) {
      try {
        if (!store.state.selected) { const s = await this.client.request<SessionInfo>("GET", `/v2/sessions/${encodeURIComponent(id)}`); if (!alive()) return; store.openSession(s) }
        await this.client.streamSession(id, store.fold.lastSeq, (f) => { if (!alive()) return; if (f.resync) { store.markLiveLost(); throw new Error("Transcript resync requested") }; if (!f.event) return; const ev = f.event, eff = store.applyEvent(ev, { deferCursor: true }); if (eff.changed) scheduleFlush(); const fp = eff.foldedPartMessage, delta = ev.partAppended || ev.partReplaced || (fp !== undefined && !store.isProjectedFinished(fp)); if (eff.finished || (eff.durable && !delta)) schedule() }, abort.signal, async () => { const evs = await this.client.listEventsSince(id, store.fold.lastSeq); if (!alive()) return; for (const ev of evs) store.applyEvent(ev, { deferCursor: true }); store.flushOverlay(); await read(); if (alive()) store.set("connected", true) })
        if (alive()) throw new Error("Transcript stream disconnected")
      } catch (e) { if (!alive()) return; store.set("connected", false); store.markLiveLost(); store.set("status", `Reconnecting: ${String(e)}`); await abortSleep(abort.signal, 800) }
    }
  }
}

export interface ServerSwitch { url: string; pid: number; generation?: string; started: boolean; version?: string; startedAt?: number }
export interface ReconnectorOptions { url(): string; generation?: () => string | undefined; probe(url: string): Promise<boolean>; reconnect(): Promise<ServerSwitch>; find?(): Promise<ServerSwitch | undefined>; switchTo(next: ServerSwitch): Promise<boolean | void>; status(text: string): void; onStopped?(stopped: boolean): void; onRestarted?(next: ServerSwitch): void; sleep?: (ms: number) => Promise<void>; now?: () => number; probes?: number; gapMs?: number; restartWaitMs?: number; pollMs?: number }
export const switchNotice = (n: ServerSwitch) => n.started ? `Started a new server · pid ${n.pid}` : `Server moved · now pid ${n.pid}`
export const stoppedNotice = (r: string) => `Backend stopped (${r === "stop" ? "hya server stop" : r}) · /reconnect starts it again`
export const restartWaitNotice = "Backend restarting (hya server restart) · waiting for the new one…", restartGoneNotice = "Backend did not come back after hya server restart · /reconnect starts it again"
const bare = (u: string) => u.replace(/\/+$/, "")
const envMs = (name: string, fallback: number, env: Record<string, string | undefined> = process.env) => { const n = Number(env[name]); return Number.isFinite(n) && n > 0 ? Math.floor(n) : fallback }

export function createReconnector({ url, generation, probe, reconnect, find, switchTo, status, onStopped, onRestarted, sleep = (ms) => Bun.sleep(ms), now = () => Date.now(), probes = 2, gapMs = envMs("HYA_TUI_RECONNECT_GAP_MS", 500), restartWaitMs = 60_000, pollMs = envMs("HYA_TUI_RECONNECT_POLL_MS", 500) }: ReconnectorOptions) {
  let running: Promise<void> | undefined, switching = false, told: { url: string; reason: string; generation?: string } | undefined, restartingGen: string | undefined, stopped = false, rejected = false, interrupted = false
  const setStopped = (v: boolean) => { if (stopped !== v) { stopped = v; onStopped?.(v) } }
  const gone = async (target: string) => { for (let i = 0; i < probes; i++) { if (i) await sleep(gapMs); if (await probe(target)) return false }; return true }
  const sameServer = (n: ServerSwitch, cur: string) => { const g = generation?.(); return !rejected && !n.started && bare(n.url) === bare(cur) && (!g || !n.generation || n.generation === g) }
  const switchBackend = async (n: ServerSwitch) => { switching = true; rejected = await switchTo(n) === false; return !rejected }
  const attach = async (n: ServerSwitch) => { if (!await switchBackend(n)) return false; told = undefined; setStopped(false); status(switchNotice({ ...n, started: false })); return true }
  async function awaitRestart(oldGen?: string) {
    status(restartWaitNotice); const dl = now() + restartWaitMs
    while (!interrupted) { const next = await find?.().catch(() => undefined); if (next && (!oldGen || (next.generation !== undefined && next.generation !== oldGen))) { if (await attach(next)) onRestarted?.(next); return }; if (now() >= dl) break; await sleep(pollMs) }
    if (!interrupted) { setStopped(true); status(restartGoneNotice) }
  }
  async function run() {
    if (stopped) { const next = await find?.().catch(() => undefined); if (next) await attach(next); return }
    const lost = url(), reason = told && told.url === bare(lost) ? told.reason : undefined, oldGen = restartingGen
    if (reason !== "restart" && !(await gone(lost))) return
    told = undefined; restartingGen = undefined
    if (reason === "restart") return awaitRestart(oldGen)
    if (reason !== undefined) { setStopped(true); status(stoppedNotice(reason)); return }
    switching = true; status("Server stopped · reconnecting…")
    let next: ServerSwitch; try { next = await reconnect() } catch (e) { status(`Server lost: ${e instanceof Error ? e.message : String(e)} · retrying`); return }
    if (!sameServer(next, lost) && await switchBackend(next)) status(switchNotice(next))
  }
  async function runNow(pending: Promise<void> | undefined) {
    await pending?.catch(() => undefined); interrupted = false; status("Reconnecting…")
    let next: ServerSwitch; try { next = await reconnect() } catch (e) { status(`Reconnect failed: ${e instanceof Error ? e.message : String(e)} · /reconnect to try again`); return }
    told = undefined; if (!stopped && sameServer(next, url())) { status(`Connected · pid ${next.pid}`); return }
    if (await switchBackend(next)) { setStopped(false); status(switchNotice(next)) }
  }
  const track = (work: Promise<void>) => { const a = work.finally(() => { if (running === a) { running = undefined; switching = false } }); running = a; return a }
  return {
    lost: () => running ?? track(run()),
    stopping(from: string, reason: string) { const g = generation?.(); told = { url: bare(from), reason, ...(g ? { generation: g } : {}) }; if (reason === "restart") { restartingGen = g; if (!running) void track(run()) } },
    reconnectNow: () => { interrupted = true; switching = true; return track(runNow(running)) },
    reset: () => { told = undefined; rejected = false; setStopped(false) }, busy: () => running !== undefined, switching: () => switching, stopped: () => stopped,
  }
}

const retryHint = "/reconnect to try again"
export const forkPendingStatus = "Not sent · opening the fork · check the active session before sending again"
export const notConnectedStatus = `Not sent · the backend is not connected · ${retryHint}`
export const bridgeExitedStatus = (local: boolean) => `/connect-remote <link> connects again${local ? " · /disconnect-remote goes back to the local backend" : ""}`
const requireCompatible = (v: string | undefined) => { const err = backendVersionError(v ?? ""); if (err) throw new Error(err) }
export function createBackendLifecycle(opts: { client: HyaClient; store: AppStore; directory: string; startedRemote: boolean; startup: { continue: boolean; session?: string; resume?: { id?: string } }; connectionHint: string; env?: Record<string, string | undefined>; reconnect?: () => Promise<ServerSwitch>; find?: () => Promise<ServerSwitch | undefined>; onRestarted?: () => void; probe?: (url: string) => Promise<boolean>; startRemoteBridge?: (link: string, flags: BridgeFlags, onLine: (line: string) => void, signal: AbortSignal) => Promise<Bridge>; home?: () => Promise<ServerSwitch>; onScopeChanged?: (sessionId?: string) => void | Promise<void>; onHandoffDone?: () => void; allowProject: (paths: readonly string[], exitOnDecline: boolean) => Promise<boolean>; allowProjectDecisions?: (d: readonly ProjectTrustInfo[], exitOnDecline: boolean, paths?: readonly string[]) => Promise<boolean>; waitForServer?: () => Promise<void>; knownExtensions?: () => Promise<string[]>; loadPreloadedExtensions?: (catalog: unknown[]) => void; markSessionCreated?: (id: string) => void; status: (text: string) => void; isClosing: () => boolean; refresh: () => Promise<void>; refreshMessages: () => Promise<void>; refreshVcs: () => Promise<void>; subscribeFocus: () => void; startGlobalStream: (o?: { skipInitialSync?: boolean }) => void; startStream: (sid: string) => void; stopGlobalStream: () => void; stopSessionStream: () => void; leaveOpenSession: () => Promise<void>; activateProject: (p: ProjectInfo, o?: { skipScopeRefresh?: boolean }) => void; openProjectOverlay: () => void; openSession: (sid: string) => Promise<boolean>; newSession: () => Promise<void>; resume: (id: string | undefined, onCancel?: () => void, o?: { skipRefresh?: boolean }) => Promise<void> }) {
  const { client, store, directory, startedRemote, startup, connectionHint, env, reconnect, find, onRestarted, startRemoteBridge, home, onScopeChanged, onHandoffDone, status, isClosing, refresh, refreshMessages, refreshVcs, subscribeFocus, startGlobalStream, startStream, stopGlobalStream, stopSessionStream, leaveOpenSession, activateProject, openProjectOverlay, openSession, newSession, resume, allowProject, allowProjectDecisions, waitForServer, knownExtensions, loadPreloadedExtensions, markSessionCreated } = opts
  const probe = opts.probe ?? ((url: string) => probeHealth(url, fetch, undefined, bare(url) === client.baseUrl ? client.token : undefined))
  let remote = startedRemote, remoteBridge: Bridge | undefined, bridgeDown = false, connectingRemote: AbortController | undefined, catalogStale = false, starting: Promise<void> | undefined, projectOpeningBlocked = !startedRemote, replacementScope: string | undefined, handoffInFlight: Promise<boolean> | undefined
  const viaBridge = () => remoteBridge !== undefined || bridgeDown || connectingRemote !== undefined
  const bootstrapGlobal = async () => { client.setDirectory(""); const b = await client.bootstrap(); requireCompatible(b.location?.version); return b }
  const authorizeLocal = async (exitOnDecline: boolean) => allowProject([...new Set([directory, ...((await client.resolveProject(directory))?.roots ?? [])])], exitOnDecline)

  async function loadStartupResources(skipBundles = false) {
    const attempt = async <T,>(fn: () => Promise<T>) => { try { return await fn() } catch { return undefined } }
    const bundles = skipBundles ? Promise.resolve() : attempt(() => client.listBundles()).then((r) => { if (r) store.set("bundles", r) }), dl = Date.now() + 10_000
    for (;;) { const sv = await attempt(() => client.getMcpStatus()); if (!sv) break; store.set("mcpServers", sv); if (!sv.some((s) => s.state === "MCP_SERVER_STATE_DESIRED") || Date.now() >= dl) break; await Bun.sleep(500) }
    await bundles; store.set("startupReady", true)
  }
  function applyHydration(h: HydrateTuiResponse) {
    const bootstrap = h.bootstrap ?? { location: h.location }
    batch(() => {
      store.applyBootstrap(bootstrap); store.set("remote", remote); store.set("remoteVisitor", remote && h.remoteVisitor === true)
      store.applyCatalog({ sessions: h.sessions ?? [], interactions: bootstrap.interactions ?? [], models: bootstrap.models ?? [], agents: bootstrap.agents ?? [], providers: bootstrap.providers ?? [], commands: bootstrap.commands ?? [], permissionModes: h.permissionModes ?? [], projects: h.projects ?? [] })
      store.set("commandDiagnostics", h.commandDiagnostics ?? []); store.setSkills({ skills: bootstrap.skills ?? [], diagnostics: h.skillDiagnostics ?? [] })
      store.set("bundles", h.bundles ?? []); projectOpeningBlocked = false; if (h.activeProject) activateProject(h.activeProject, { skipScopeRefresh: true })
      if (h.initialSession) {
        if (h.initialSessionCreated) markSessionCreated?.(h.initialSession.id)
        if (h.initialSessionCreated || h.initialSessionResumed) store.upsertSession(h.initialSession)
        store.openSession(h.initialSession); store.setMessages(h.initialSession.id, h.initialMessages ?? [], { hasOlder: h.hasOlderMessages === true, olderCursor: h.olderMessagesCursor || undefined })
        if (h.initialTodos?.items) store.set("todos", h.initialTodos.items); if (h.initialSessionResumed) store.set("status", `Resumed ${h.initialSession.title || h.initialSession.id}`)
      }
    })
  }
  async function startOnce() {
    subscribeFocus()
    try {
      projectOpeningBlocked = true; if (waitForServer) await waitForServer()
      const known = knownExtensions ? await knownExtensions() : []
      const req = (): HydrateTuiRequest => ({ directory: remote ? "" : directory, remote, ...(startup.session ? { session: startup.session } : {}), ...(startup.resume?.id ? { resumeSession: startup.resume.id } : {}), ...(startup.resume && !startup.resume.id ? { resumePicker: true } : {}), ...(startup.continue ? { continueSession: true } : {}), tailMessages: 50, knownExtensions: known, ensureProject: !remote, createEphemeralIfNone: !remote && !startup.session && !startup.continue && !startup.resume, unarchiveInitial: true })
      let h = await client.hydrateTui(req()); requireCompatible(h.location?.version ?? h.bootstrap?.location?.version)
      // proto3 omits `trusted: false`, so an untrusted response has no `trusted` field.
      if (!remote && !h.trusted) { const paths = [...new Set([directory, ...(h.activeProject?.roots ?? [])].filter(Boolean))]; const ok = h.trust?.length && allowProjectDecisions ? await allowProjectDecisions(h.trust, true, paths) : await allowProject(paths, true); if (!ok) return; h = await client.hydrateTui(req()) }
      else if (!remote && h.trust?.length && allowProjectDecisions) await allowProjectDecisions(h.trust, false, [directory, ...(h.activeProject?.roots ?? [])])
      const bootstrap = h.bootstrap ?? { location: h.location }; let missing = h.initialSessionMissing ? ` · ${h.initialSessionMissing}` : ""
      applyHydration(h)
      if (h.initialSession) startStream(h.initialSession.id)
      else if (startup.resume && !startup.resume.id) await resume(undefined, () => void newSession().catch(() => undefined))
      else if (startup.continue && !missing) missing += remote ? " · --continue needs a project" : " · no earlier session in this project"
      if (remote && !store.state.selected) missing += ` · ${noProjectStatus}`
      if (remote && !store.state.remoteVisitor && !store.state.activeProjectId && !startup.resume) openProjectOverlay()
      if (!(!missing && store.state.status.startsWith("Resumed "))) status(webNotice(store.state.web) ?? `Connected to hya ${bootstrap.location?.version ?? h.location?.version ?? ""} · ? or /help for keys and commands${missing}`)
      startGlobalStream({ skipInitialSync: true })
      if (store.state.remoteVisitor) {
        store.set("startupReady", true)
        loadPreloadedExtensions?.([])
      } else {
        void refreshVcs(); void loadStartupResources(h.bundles !== undefined)
        if (h.tuiExtensions !== undefined) loadPreloadedExtensions?.(h.tuiExtensions)
      }
    } catch (e) { status(`Connection failed: ${String(e)} · ${connectionHint}`); store.set("view", "chat"); store.set("ready", true) }
  }
  async function switchServer(next: ServerSwitch): Promise<boolean> {
    replacementScope ??= client.directory; projectOpeningBlocked = true; stopGlobalStream(); stopSessionStream(); store.set("connected", false); client.setBaseUrl(next.url); store.set("serverUrl", next.url)
    try {
      const global = await bootstrapGlobal(), scope = replacementScope, pid = store.state.selected?.projectId ?? store.state.activeProjectId
      // A project deleted while the backend was away is not part of the replacement's scope.
      const project = pid ? await client.getProject(pid).catch((e: unknown) => { if (e instanceof HttpError && e.status === 404) return undefined; throw e }) : undefined, resolved = scope ? await client.resolveProject(scope) : undefined
      const roots = [...new Set([scope, store.state.selected?.workdir ?? "", ...(project?.roots ?? []), ...(resolved?.roots ?? [])].filter(Boolean))]
      if (roots.length && !await allowProject(roots, false)) { status(`${store.state.status} · ${retryHint}`); return false }
      client.setDirectory(scope); store.applyBootstrap(scope ? await client.bootstrap() : global); replacementScope = undefined; projectOpeningBlocked = false
    } catch (e) { client.setDirectory(""); status(`Connection failed: ${String(e)} · ${retryHint}`); return false }
    await refresh().catch((e: unknown) => status(`Refresh failed: ${String(e)}`)); void onScopeChanged?.(); startGlobalStream()
    const sel = store.state.selected
    if (sel) {
      const opened = await openSession(sel.id).catch(async (e: unknown) => { if (!(e instanceof HttpError && e.status === 404)) { status(`Open failed: ${String(e)}`); return false }; store.dropSessionRow(sel.id); await newSession().catch((f: unknown) => status(`Session ${sel.id} is gone · new session failed: ${String(f)}`)) })
      if (opened === false) return false; if (store.state.running && !store.state.selected?.busy) store.endTurn()
    }
    if (store.state.backend) store.set("backend", { ...store.state.backend, pid: next.pid, ...(next.startedAt !== undefined ? { startedAt: next.startedAt } : {}) })
    return true
  }
  const reconnector = reconnect ? createReconnector({ url: () => client.baseUrl, generation: () => { const b = store.state.backend; return b?.pid !== undefined && b.startedAt !== undefined ? `${b.pid}:${b.startedAt}` : undefined }, probe, reconnect, switchTo: switchServer, status, gapMs: envMs("HYA_TUI_RECONNECT_GAP_MS", 500, env), pollMs: envMs("HYA_TUI_RECONNECT_POLL_MS", 500, env), ...(find ? { find } : {}), onStopped: (s) => { store.set("backendStopped", s); if (s) store.set("connected", false) }, ...(onRestarted ? { onRestarted } : {}) }) : undefined
  async function enterServer(url: string, token?: string, paired?: HydrateTuiResponse): Promise<{ ok: boolean; detail: string }> {
    stopGlobalStream(); client.setBaseUrl(url, token); client.setDirectory("")
    replacementScope = undefined; projectOpeningBlocked = true; catalogStale = false
    batch(() => {
      store.resetBackend()
      store.set("serverUrl", url)
    })
    if (paired) {
      applyHydration(paired)
      if (paired.initialSession) startStream(paired.initialSession.id)
      startGlobalStream({ skipInitialSync: true })
      await onScopeChanged?.(paired.initialSession?.id)
      if (!store.state.remoteVisitor && !store.state.activeProjectId) openProjectOverlay()
      return { ok: true, detail: "" }
    }
    let detail = "", ok = true
    try { const global = await bootstrapGlobal(); if (!remote && !await authorizeLocal(false)) return { ok: false, detail: "" }; if (!remote) client.setDirectory(directory); store.applyBootstrap(remote ? global : await client.bootstrap()); const ensured = !remote ? (await client.ensureProjectForPath(directory)).project : undefined; projectOpeningBlocked = false; await refresh(); if (ensured) activateProject(ensured) }
    catch (e) { ok = false; catalogStale = remote; detail += ` · ${String(e)}` }
    if (ok) { startGlobalStream(); await onScopeChanged?.() }
    if (remote) { if (!store.state.activeProjectId) openProjectOverlay() } else if (ok) { void refreshVcs(); await newSession().catch(() => undefined) }
    return { ok, detail }
  }
  async function connectRemote(link: string, flags: BridgeFlags = {}) {
    if (!startRemoteBridge) { status("/connect-remote is not available here (no hya binary to run hya bridge)"); return }
    if (connectingRemote) { status("Already connecting to a remote backend…"); return }
    const attempt = new AbortController(), started = Date.now()
    connectingRemote = attempt
    let latest = ""
    const progress = () => store.set("remoteProgress", `Connecting to the relay… ${Math.round((Date.now() - started) / 1000)}s${latest ? ` · ${latest}` : ""}`), ticker = setInterval(progress, 1000)
    try {
      progress()
      let child: Bridge | undefined; child = await startRemoteBridge(link, flags, (raw) => { const line = stripTerminalControls(raw); latest = line.replace(/^(?:error:\s*)?(?:hya bridge:\s*)?/i, ""); if (!child) progress(); else if (child === remoteBridge && !child.stopping) status(line) }, attempt.signal)
      // Hydrate the grant before switching away from the local session. A
      // visitor cannot use bootstrapGlobal() or the private provider APIs.
      let paired: HydrateTuiResponse | undefined
      if (child.savedTarget) {
        try {
          const next = new HyaClient(child.url, "", fetch, child.token)
          paired = await next.hydrateTui({ remote: true, directory: "", tailMessages: 50 })
          requireCompatible(paired.location?.version ?? paired.bootstrap?.location?.version)
        } catch (error) { await child.stop(); throw error }
      }
      if (attempt.signal.aborted || isClosing()) { await child.stop(); return }
      // Keep the current backend usable if the invitation is cancelled or refused.
      clearInterval(ticker)
      const previous = remoteBridge
      await leaveOpenSession(); remoteBridge = child; bridgeDown = false
      if (previous) await previous.stop()
      void child.exited.then((code) => { if (child !== remoteBridge || child!.stopping || isClosing()) return; remoteBridge = undefined; bridgeDown = true; store.set("connected", false); const last = stripTerminalControls(child!.lastLine() ?? "").replace(/^(?:error:\s*)?(?:hya bridge:\s*)?/i, ""); status(`Remote bridge exited (${last || `code ${code}`}) · ${bridgeExitedStatus(home !== undefined)}`) })
      remote = true; store.set("remote", true); store.set("serverLabel", child.label); store.set("backend", { remoteBridge: true })
      const entered = await enterServer(child.url, child.token, paired)
      if (!entered.ok) status(`Connected to the relay, but the remote backend did not answer${entered.detail} · the TUI loads it when it comes online`)
      else if (child.savedTarget) {
        const hint = store.state.selected ? "" : " · /sessions to open a session"
        status(`Connected to @${child.savedTarget}${hint}${home ? " · /disconnect-remote goes back" : ""}`)
      } else status(`Connected to ${child.label} · choose a project, or t for a temporary session`)
    } catch (e) {
      if (!attempt.signal.aborted) status(`Remote connection failed: ${e instanceof Error ? e.message : String(e)} · /connect-remote to try again`)
    } finally {
      clearInterval(ticker); connectingRemote = undefined; store.set("remoteProgress", undefined)
    }
  }
  async function disconnectRemote() {
    if (connectingRemote) { connectingRemote.abort(); status("Remote connection cancelled"); return }
    if (!viaBridge()) { status(store.state.serverLabel ? `No local backend to go back to: this TUI was started on ${store.state.serverLabel} (hya --connect) · quit and run hya for a local one` : "Not connected to a remote backend · /connect-remote <link> connects to one"); return }
    if (!home) { status("No local backend to go back to: this TUI was started by hya --connect · quit and run hya for a local one"); return }
    await leaveOpenSession(); stopGlobalStream(); const child = remoteBridge; remoteBridge = undefined; bridgeDown = false; status("Closing the relay bridge…"); await child?.stop()
    if (store.state.extensionOverlay) store.set("extensionOverlay", undefined); remote = startedRemote; store.set("remote", remote); store.set("serverLabel", undefined); catalogStale = false; status("Switching back to the local backend…")
    let next: ServerSwitch; try { next = await home() } catch (e) { status(`Local backend unavailable: ${e instanceof Error ? e.message : String(e)} · /reconnect tries again`); return }
    reconnector?.reset(); const entered = await enterServer(next.url)
    status(entered.ok ? `Back on the local backend${next.pid ? ` · pid ${next.pid}` : ""}${entered.detail}` : `Local backend did not answer${entered.detail} · /reconnect tries again`)
  }
  async function reconnectNow() {
    if (bridgeDown) { status(bridgeExitedStatus(home !== undefined)); return }
    if (viaBridge() || store.state.serverLabel) { status(`Reconnecting to ${store.state.serverLabel ?? client.baseUrl}…`); startGlobalStream(); if (store.state.selected) startStream(store.state.selected.id); return }
    if (reconnector) return reconnector.reconnectNow()
    status(`Reconnecting to ${client.baseUrl} (--server without --db: no backend to find or start)`); startGlobalStream(); if (store.state.selected) startStream(store.state.selected.id)
  }
  async function handoff(targetUrl?: string): Promise<boolean> {
    if (handoffInFlight) return handoffInFlight
    handoffInFlight = (async () => {
      const pending = store.state.pendingServerUpdate
      const nextUrl = targetUrl || pending?.url || client.baseUrl
      if (!nextUrl) return false
      stopGlobalStream(); stopSessionStream()
      client.clearDrainTarget()
      client.setBaseUrl(nextUrl, client.token, { forceReconnect: true })
      store.set("serverUrl", nextUrl)
      store.set("serverDraining", false)
      const keepTuiUpdate = Boolean(
        (pending?.tuiBuildId && store.state.tuiBuildId && pending.tuiBuildId !== store.state.tuiBuildId) ||
        (pending?.tuiWebBuildId && store.state.tuiWebBuildId && pending.tuiWebBuildId !== store.state.tuiWebBuildId),
      )
      store.set("pendingServerUpdate", keepTuiUpdate ? {
        ...(pending?.tuiBuildId ? { tuiBuildId: pending.tuiBuildId } : {}),
        ...(pending?.tuiWebBuildId ? { tuiWebBuildId: pending.tuiWebBuildId } : {}),
        url: nextUrl,
        ...(pending?.version ? { version: pending.version } : {}),
      } : undefined)
      try {
        const b = await client.bootstrap()
        requireCompatible(b.location?.version)
        store.applyBootstrap(b)
      } catch (e) {
        status(`Server handoff failed: ${String(e)} · ${retryHint}`)
        return false
      }
      await refresh().catch(() => undefined)
      const sel = store.state.selected
      if (sel) {
        const row = await client.request<SessionInfo>("GET", `/v2/sessions/${encodeURIComponent(sel.id)}`).catch(() => undefined)
        if (row && store.state.selected?.id === row.id) store.syncSession(row)
        await refreshMessages().catch(() => undefined)
        startStream(sel.id)
      }
      void onScopeChanged?.(store.state.selected?.id)
      startGlobalStream()
      reconnector?.reset()
      onHandoffDone?.()
      return true
    })().finally(() => { handoffInFlight = undefined })
    return handoffInFlight
  }
  function onServerGenerationAvailable(ev: ServerGenerationAvailable) {
    batch(() => {
      store.set("pendingServerUpdate", ev)
      if (ev.currentProcessDraining) store.set("serverDraining", true)
    })
    const sel = store.state.selected
    if (ev.currentProcessDraining && ev.drainUrl && sel && (turnActive(store.state) || hasBusyDescendant(store.state))) {
      client.setDrainTarget(sel.id, ev.drainUrl)
    }
  }
  async function ensureLatestServerForNewSession() {
    if (viaBridge()) return
    const pending = store.state.pendingServerUpdate
    if (pending?.currentProcessDraining || store.state.serverDraining) {
      await handoff(pending?.url)
    }
  }
  return {
    start: () => { starting = startOnce().finally(() => { starting = undefined }); return starting }, connectRemote, disconnectRemote, reconnectNow, viaBridge, handoff, onServerGenerationAvailable, ensureLatestServerForNewSession,
    onStopping: (ev?: StreamEvent) => {
      if (!ev?.serverStopping) return false
      const reason = ev.serverStopping.reason ?? ""
      if ((reason === "handoff" || reason === "upgrade") && !viaBridge()) { void handoff(); return true }
      if (viaBridge()) status(`Remote backend stopping (${reason || "no reason"}) · the TUI reconnects when it is back`)
      else reconnector?.stopping(client.baseUrl, reason)
      return true
    },
    serverLost: () => {
      if (viaBridge() || handoffInFlight) return
      const drain = client.drainUrl
      if (drain && store.state.serverDraining) {
        void probe(drain).then((alive) => { if (!alive && !handoffInFlight && client.drainUrl === drain) void handoff(); else if (alive) void reconnector?.lost() }, () => { if (!handoffInFlight && client.drainUrl === drain) void handoff() })
        return
      }
      void reconnector?.lost()
    },
    refreshStaleCatalog: () => {
      if (!catalogStale) return
      catalogStale = false
      const interactionSnapshot = store.beginInteractionSnapshot()
      return bootstrapGlobal().then(async (b) => { store.applyBootstrap(b, interactionSnapshot); await refresh(); projectOpeningBlocked = false }).catch(() => { catalogStale = true })
    },
    stopBridge: async () => { connectingRemote?.abort(); const c = remoteBridge; remoteBridge = undefined; await c?.stop(500).catch(() => undefined) },
    get connectingRemote() { return connectingRemote !== undefined }, get projectOpeningBlocked() { return projectOpeningBlocked }, get starting() { return starting }, get remote() { return remote }, get bridgeDown() { return bridgeDown },
    reconnectBusy: () => Boolean(handoffInFlight) || reconnector?.busy(), reconnectSwitching: () => !viaBridge() && (Boolean(handoffInFlight) || reconnector?.switching() === true), reconnectStopped: () => reconnector?.stopped(),
  }
}

export function createSubscriptions({ client, store, backend, turns, status, notifyAsk, refreshProjects, refreshVcs, newSession, grantsChanged, refreshExtensions, refreshPinnedCatalog }: { client: HyaClient; store: AppStore; backend: Pick<ReturnType<typeof createBackendLifecycle>, "onStopping" | "onServerGenerationAvailable" | "serverLost" | "reconnectBusy" | "reconnectStopped" | "bridgeDown" | "refreshStaleCatalog">; turns: Pick<TurnRunner, "observe">; status: (t: string) => void; notifyAsk: (id: string, kind: "permission" | "question", detail: string) => void; refreshProjects: () => Promise<void>; refreshVcs: () => Promise<void>; newSession: () => Promise<void>; grantsChanged: (s?: string) => void; refreshExtensions: (sessionId?: string) => Promise<void>; refreshPinnedCatalog: (sessionId?: string) => Promise<void> }) {
  let streamAbort: AbortController | undefined, globalAbort: AbortController | undefined, flushTimer: ReturnType<typeof setTimeout> | undefined, streamReady: Promise<void> = Promise.resolve(), closing = false, readsStarted = 0, readApplied = 0, olderLoading = false, sessionDue = false, quietRefreshDue = false, overlayDirty = false
  let messagesInFlight: Promise<void> | undefined, messagesDirty = false, sessionInFlight: Promise<void> | undefined, sessionDirty = false, sessionsListInFlight: Promise<void> | undefined, sessionsListDirty = false
  const activeTools = new Map<string, string>(), selfDeleting = new Set<string>(), pendingSessionPatches = new Map<string, SessionMetaPatch>(), dbOpts = { wait: 120, maxWait: 400 }, treeDbOpts = { wait: 250, maxWait: 1500 }
  async function fetchMessagesOnce() {
    const sel = store.state.selected; if (!sel) return; const ticket = ++readsStarted
    let rows: Awaited<ReturnType<HyaClient["listMessages"]>>, pagination: { hasOlder?: boolean; olderCursor?: string } | undefined
    if (typeof client.listMessagesTail === "function") {
      const keep = Math.max(50, Math.min(transcriptLimit, store.state.messages.length + 16))
      let page = await client.listMessagesTail(sel.id, { tail: keep })
      const pages = [page.messages]
      // A long tool loop can push the user message needed to identify the turn off the tail.
      // Stop once the rows reach loaded history that already holds it: setMessages keeps that prefix.
      const turnStartLoaded = (first: string) => { const loaded = store.state.messages, k = loaded.findIndex((m) => m.id === first); for (let i = 0; i < k; i++) if (loaded[i]!.role === "ROLE_USER") return true; return false }
      while (store.state.running && store.state.selected?.id === sel.id && page.hasMore && page.nextCursor && !page.messages.some((m) => m.role === "ROLE_USER") && !(page.messages.length && turnStartLoaded(page.messages[0]!.id))) {
        const before = page.nextCursor
        const older = await client.listMessagesTail(sel.id, { before, limit: 50 }).catch(() => undefined)
        if (!older?.messages.length || older.nextCursor === before) break
        pages.unshift(older.messages)
        page = older
      }
      rows = pages.flat()
      pagination = { hasOlder: page.hasMore, olderCursor: page.nextCursor }
    } else rows = await client.listMessages(sel.id)
    if (ticket < readApplied) return; readApplied = ticket
    if (store.setMessages(sel.id, rows, pagination)) for (const [part, mid] of activeTools) if (store.isProjectedFinished(mid)) activeTools.delete(part)
    if (store.state.status === "Error · turn failed") { const failed = [...store.state.messages].reverse().find((m) => m.error); if (failed) status(turnEndStatus({ message: failed.id, role: failed.role, finish: failed.finish }, failed.error)) }
  }
  function refreshMessages(): Promise<void> {
    if (messagesInFlight) { messagesDirty = true; return messagesInFlight }
    messagesInFlight = (async () => {
      try { do { messagesDirty = false; await fetchMessagesOnce() } while (messagesDirty && !closing) }
      finally { messagesInFlight = undefined }
    })()
    return messagesInFlight
  }
  async function loadOlderMessages() { const sel = store.state.selected, cur = store.state.olderMessagesCursor; if (!sel || !store.state.hasOlderMessages || !cur || olderLoading || typeof client.listMessagesTail !== "function") return; olderLoading = true; try { const p = await client.listMessagesTail(sel.id, { before: cur, limit: 50 }); store.prependMessages(sel.id, p.messages, { hasOlder: p.hasMore, olderCursor: p.nextCursor }) } catch {} finally { olderLoading = false } }
  function refreshSession(): Promise<void> {
    if (sessionInFlight) { sessionDirty = true; return sessionInFlight }
    sessionInFlight = (async () => {
      try {
        do {
          sessionDirty = false
          const sel = store.state.selected; if (!sel) return
          const row = await client.request<SessionInfo>("GET", `/v2/sessions/${encodeURIComponent(sel.id)}`)
          if (store.state.selected?.id === row.id) store.syncSession(row)
        } while (sessionDirty && !closing)
      } finally { sessionInFlight = undefined }
    })()
    return sessionInFlight
  }
  function refreshSessionList(): Promise<void> {
    if (sessionsListInFlight) { sessionsListDirty = true; return sessionsListInFlight }
    sessionsListInFlight = (async () => {
      try {
        do {
          sessionsListDirty = false
          const rows = await client.listSessions()
          if (!closing) store.setSessions(rows)
        } while (sessionsListDirty && !closing)
      } finally { sessionsListInFlight = undefined }
    })()
    return sessionsListInFlight
  }
  const refreshInteractions = () => store.refreshInteractions(client.listInteractions)
  const readProjection = () => { quietRefreshDue = false; quietRefresh.cancel(); const ses = sessionDue; sessionDue = false; void Promise.all([refreshMessages(), ses ? refreshSession() : undefined]).catch((e: unknown) => status(`Refresh failed: ${String(e)}`)) }
  const refreshLater = createDebounce(readProjection, dbOpts), quietRefresh = createDebounce(() => { refreshLater.cancel(); readProjection() }, { wait: 120 }), projectsRefreshLater = createDebounce(() => { void refreshProjects().catch(() => undefined) }, dbOpts)
  const catalogRefreshLater = createDebounce(() => {
    void (async () => {
      const [m, p] = await Promise.all([
        client.listModels().catch(() => undefined),
        client.listProviders().catch(() => undefined),
        refreshSession().catch(() => undefined),
        client.listBundles?.().then((b) => store.set("bundles", b)).catch(() => undefined),
      ])
      if (m && p) store.setProviderCatalog(p, m)
      const sel = store.state.selected
      if (!isSessionPinnedToOlderGeneration(sel)) {
        await Promise.allSettled([refreshPinnedCatalog(sel?.id), refreshExtensions(sel?.id)])
      }
    })()
  }, dbOpts)
  const applyGenerationChange = (ev: StreamEvent) => {
    const g = ev.sessionGenerationChanged
    if (!g) return
    const sel = store.state.selected
    if (!sel || (ev.session && ev.session !== sel.id)) return
    const prevGen = sel.runtimeGeneration
    const nextGen = g.runtimeGeneration || prevGen
    const next: SessionInfo = {
      ...sel,
      ...(nextGen ? { runtimeGeneration: nextGen } : {}),
      ...(g.latestGeneration ? { latestGeneration: g.latestGeneration } : {}),
      reloadPending: g.reloadPending === true,
      bundlesOutdated: g.reloadPending === true,
    }
    store.syncSession(next)
    if (g.latestGeneration) store.set("serverGeneration", g.latestGeneration)
    if (nextGen && nextGen !== prevGen) {
      void Promise.allSettled([refreshPinnedCatalog(sel.id), refreshExtensions(sel.id)])
    }
  }
  const sessionListRefreshLater = createDebounce(() => { void refreshSessionList().catch(() => undefined) }, treeDbOpts)
  const sessionRefreshLater = createDebounce(() => { void refreshSession().catch(() => undefined) }, treeDbOpts)
  // Each read runs a worktree scan on the daemon; a gap fill replays many finished messages at once.
  const vcsRefreshLater = createDebounce(() => { void refreshVcs() }, dbOpts)
  const flushNow = () => {
    clearTimeout(flushTimer); flushTimer = undefined
    const hasPatches = pendingSessionPatches.size > 0, hasOverlay = overlayDirty
    overlayDirty = false
    if (!hasPatches && !hasOverlay) return
    let unknownSession = false
    batch(() => {
      if (hasOverlay) store.flushOverlay()
      if (hasPatches) {
        const res = store.patchSessionRows(pendingSessionPatches)
        pendingSessionPatches.clear()
        unknownSession = res.unknown
      }
    })
    if (unknownSession) sessionListRefreshLater.schedule()
  }
  const scheduleFlush = (overlay = true) => {
    if (overlay) overlayDirty = true
    if (!flushTimer) flushTimer = setTimeout(flushNow, 40)
  }
  const maxReconcileAttempts = 3
  let reconcileTimer: ReturnType<typeof setTimeout> | undefined
  const clearReconcileTimer = () => { if (reconcileTimer) { clearTimeout(reconcileTimer); reconcileTimer = undefined } }
  const applyUpdateProgress = (p: NonNullable<StreamEvent["updateProgress"]>) => {
    clearReconcileTimer()
    store.set("updateProgressSeq", store.state.updateProgressSeq + 1)
    store.set("updateProgress", p.done ? undefined : p)
    status(formatUpdateProgress(p))
  }
  const reconcileUpdateProgress = async (attempt = 1) => {
    clearReconcileTimer()
    if (closing || !store.state.updateProgress || store.state.updateProgress.done) return
    const seq = store.state.updateProgressSeq
    try {
      const res = await client.checkUpdate({})
      if (closing || store.state.updateProgressSeq !== seq) return
      if (!res.inProgress) {
        store.set("updateProgressSeq", store.state.updateProgressSeq + 1)
        store.set("updateProgress", undefined)
      }
    } catch {
      // Distinguish transient check failure (e.g. 503/offline) from confirmed idle: keep
      // live progress intact and bound retries per reconnect episode.
      if (
        !closing &&
        attempt < maxReconcileAttempts &&
        store.state.updateProgressSeq === seq &&
        store.state.updateProgress &&
        !store.state.updateProgress.done
      ) {
        reconcileTimer = setTimeout(() => { reconcileTimer = undefined; void reconcileUpdateProgress(attempt + 1) }, 2_000)
      }
    }
  }
  function applyEvent(ev: StreamEvent) {
    if (ev.serverGenerationAvailable) { backend.onServerGenerationAvailable(ev.serverGenerationAvailable); return }
    if (ev.updateProgress) { applyUpdateProgress(ev.updateProgress); return }
    if (ev.sessionGenerationChanged) { applyGenerationChange(ev); return }
    if (ev.catalogUpdated) { if (ev.catalogUpdated.generation) store.set("serverGeneration", ev.catalogUpdated.generation); catalogRefreshLater.schedule(); return }; if (ev.projectsUpdated) { projectsRefreshLater.schedule(); return }; if (ev.sessionGrantChanged) return
    const eff = store.applyEvent(ev, { deferCursor: true })
    const retry = roundRetryOf(ev, Date.now()), held = store.state.roundRetry
    if (retry) store.set("roundRetry", retry)
    else if (held && endsRoundRetry(ev, held)) store.set("roundRetry", undefined)
    if (ev.compactionProgress) return
    if (ev.extensionEvent) { if (eff.durable || !ev.seq) sessionRefreshLater.schedule(); if (eff.changed) scheduleFlush(true); turns.observe(eff); return }
    if (eff.changed) scheduleFlush(true)
    const fp = eff.foldedPartMessage, folded = fp !== undefined && !store.isProjectedFinished(fp), delta = ev.partAppended || ev.partReplaced || (!eff.durable && (ev.partStarted || ev.partCompleted)) || folded, ask = ev.permissionRequested || ev.questionRequested || ev.interactionResolved || ev.todoUpdated, asked = ev.permissionRequested?.interaction ?? ev.questionRequested?.interaction
    if (asked) notifyAsk(asked.id, ev.permissionRequested ? "permission" : "question", asked.title ?? "")
    if (eff.durable && (ev.tokensRecorded || (eff.finished && store.state.selected?.bundlesOutdated))) sessionDue = true
    if (ev.sessionReverted && eff.durable) { sessionDue = true; activeTools.clear() }
    const boundary = (eff.durable || !ev.seq) && (ev.messageStarted || ev.partCompleted || ev.tokensRecorded || ev.messageFinished)
    if (!delta && !ask && !boundary && (eff.durable || !ev.seq)) refreshLater.schedule()
    if (folded && eff.changed) { if (ev.partStarted?.kind === "tool_call") activeTools.set(ev.partStarted.part, fp); if (ev.toolStateChanged) { const { part, state: st } = ev.toolStateChanged; if (st === "TOOL_EXECUTION_STATE_PENDING" || st === "TOOL_EXECUTION_STATE_RUNNING") activeTools.set(part, fp); else if (st) activeTools.delete(part) } }
    if (eff.durable && ev.partDeleted) activeTools.delete(ev.partDeleted.part)
    // Publish the finished message with the turn end below: its final re-render replaces the reply's text renderables, and a click before the next frame would miss them.
    if (eff.finished) { flushNow(); for (const [p, m] of activeTools) if (m === eff.finished.message) activeTools.delete(p); vcsRefreshLater.schedule() }
    if (boundary) quietRefreshDue = true
    if (quietRefreshDue && (boundary || eff.changed)) { if (activeTools.size) quietRefresh.cancel(); else quietRefresh.schedule() }
    turns.observe(eff)
  }
  const gapFill = async (sid: string) => { const evs = await client.listEventsSince(sid, store.fold.lastSeq); if (store.state.selected?.id !== sid) return; for (const ev of evs) applyEvent(ev); store.setMessages(sid, store.state.messages) }
  const stopSessionStream = () => { streamAbort?.abort(); streamAbort = undefined; store.set("compacting", undefined); quietRefresh.cancel(); quietRefreshDue = false; activeTools.clear() }
  function startStream(sid: string) {
    stopSessionStream(); const ac = new AbortController(); streamAbort = ac; let conns = 0, ready!: () => void; streamReady = new Promise((r) => (ready = r))
    const onSessionFrame = (frame: StreamFrame): void | Promise<void> => {
      if (backend.onStopping(frame.event) || store.state.selected?.id !== sid) return
      if (frame.resync) return (async () => { store.markLiveLost(); await gapFill(sid); await refreshInteractions().catch(() => undefined); refreshLater.schedule() })()
      if (!frame.event) return
      const route = askFrameRoute(frame.event, sid)
      if (route === "own" && frame.event.sessionCostChanged) sessionRefreshLater.schedule()
      else if (route === "own") applyEvent(frame.event)
      else if (route === "descendantAsk") store.applyAsk(frame.event, { descendantOf: sid })
    }
    void (async () => {
      while (!closing && !ac.signal.aborted) {
        try { await client.streamSession(sid, store.fold.lastSeq, onSessionFrame, ac.signal, async () => { await gapFill(sid); await refreshInteractions().catch(() => undefined); store.set("connected", true); if (conns++ > 0) refreshLater.schedule(); ready() }, !store.state.remoteVisitor) }
        catch (e) { if (!ac.signal.aborted && !backend.reconnectBusy()) store.set("connected", false); if (!ac.signal.aborted && !backend.reconnectBusy() && !backend.reconnectStopped() && !backend.bridgeDown) status(`Stream reconnecting: ${String(e)}`) }
        ready(); if (!ac.signal.aborted && !closing) { if (store.state.selected?.id === sid) store.markLiveLost(); backend.serverLost() }
        if (!ac.signal.aborted) await Bun.sleep(800)
      }
    })()
  }
  function onGlobalFrame(frame: StreamFrame): void | Promise<void> {
    if (backend.onStopping(frame.event)) return
    if (frame.resync) return (async () => { grantsChanged(); await Promise.allSettled([refreshSessionList(), refreshInteractions(), refreshSession(), reconcileUpdateProgress()]) })()
    const ev = frame.event; if (!ev) return
    if (ev.serverGenerationAvailable) { backend.onServerGenerationAvailable(ev.serverGenerationAvailable); return }
    if (ev.updateProgress) { applyUpdateProgress(ev.updateProgress); return }
    if (ev.sessionGenerationChanged) { applyGenerationChange(ev); return }
    if (ev.catalogUpdated) { if (ev.catalogUpdated.generation) store.set("serverGeneration", ev.catalogUpdated.generation); catalogRefreshLater.schedule(); return }; if (ev.projectsUpdated) { projectsRefreshLater.schedule(); return }; if (ev.sessionGrantChanged?.grant) { grantsChanged(ev.sessionGrantChanged.grant.session); return }
    const sid = ev.session
    if (ev.extensionEvent) { const sel = store.state.selected; if (sel && (!sid || sid === sel.id || sid === sel.parent || store.inSelectedTree(sid))) sessionRefreshLater.schedule(); return }
    if (sid && ev.sessionStarted) { if (!store.state.sessions.some((r) => r.id === sid)) sessionListRefreshLater.schedule(); return }
    if (sid && ev.sessionDeleted) {
      const own = selfDeleting.delete(sid), wasOpen = store.state.selected?.id === sid
      pendingSessionPatches.delete(sid); store.dropSessionRow(sid)
      if (wasOpen && !own) return (async () => { await newSession().catch((e: unknown) => status(`Session ${sid} was deleted elsewhere · new session failed: ${String(e)}`)); if (store.state.selected?.id !== sid) status(`Session ${sid} was deleted elsewhere; opened a new session`) })()
      return
    }
    if (sid && ev.sessionUpdated) {
      if (ev.sessionUpdated.archived !== undefined) {
        pendingSessionPatches.delete(sid); store.applyArchived(sid, ev.sessionUpdated.archived)
        if (!ev.sessionUpdated.archived && !store.state.sessions.some((r) => r.id === sid)) sessionListRefreshLater.schedule()
        return
      }
      const prev = pendingSessionPatches.get(sid)
      pendingSessionPatches.set(sid, prev ? { ...prev, ...ev.sessionUpdated } : ev.sessionUpdated)
      scheduleFlush(false)
      return
    }
    const route = globalAskRoute(ev, store.state); if (route === "ignore") return
    const raw = ev.permissionRequested?.interaction ?? ev.questionRequested?.interaction, asked = raw && { ...raw, session: raw.session || ev.session }, fresh = asked !== undefined && !store.state.interactions.some((r) => r.id === asked.id)
    store.applyAsk(ev); if (route !== "other" || !asked || !fresh || !store.state.interactions.some((r) => r.id === asked.id)) return
    return (async () => {
      if (asked.session && !store.state.sessions.some((r) => r.id === asked.session)) await refreshSessionList().catch(() => undefined)
      if (globalAskRoute(ev, store.state) === "tree") return
      status(otherAskNotice(asked, store.state.sessions, store.state.activeProjectId)); notifyAsk(asked.id, ev.permissionRequested ? "permission" : "question", `${asked.title ?? ""}${asked.session ? ` · in ${askSessionLabel(asked.session, store.state.sessions, store.state.activeProjectId)}` : ""}`)
    })()
  }
  function startGlobalStream(o?: { skipInitialSync?: boolean }) {
    globalAbort?.abort(); const ac = new AbortController(); globalAbort = ac; let delay = 800, skip = o?.skipInitialSync === true
    void (async () => {
      while (!closing && !ac.signal.aborted) {
        try { await client.streamGlobal((f) => onGlobalFrame(f), ac.signal, async () => { delay = 800; const cat = backend.refreshStaleCatalog(); if (cat) await cat; grantsChanged(); if (skip) { skip = false; await reconcileUpdateProgress(); return }; await Promise.allSettled([refreshInteractions(), refreshSession(), reconcileUpdateProgress()]) }) } catch {}
        if (ac.signal.aborted) break; if (!closing) backend.serverLost(); await abortSleep(ac.signal, delay); delay = Math.min(delay * 2, 15_000)
      }
    })()
  }
  return { refreshMessages, loadOlderMessages, scheduleRefresh: () => refreshLater.schedule(), startStream, startGlobalStream, stopSessionStream, stopGlobalStream: () => globalAbort?.abort(), deleteSession: async (id: string) => { selfDeleting.add(id); setTimeout(() => selfDeleting.delete(id), 20_000); await client.deleteSession(id) }, dispose: () => { closing = true; clearReconcileTimer(); stopSessionStream(); globalAbort?.abort(); refreshLater.cancel(); projectsRefreshLater.cancel(); catalogRefreshLater.cancel(); sessionListRefreshLater.cancel(); sessionRefreshLater.cancel(); vcsRefreshLater.cancel(); pendingSessionPatches.clear(); if (flushTimer) { clearTimeout(flushTimer); flushTimer = undefined } }, get closing() { return closing }, get streamReady() { return streamReady } }
}

const plural = (n: number, w: string) => `${n} ${w}${n === 1 ? "" : "s"}`
export function createReloader({ store, client, structure, preferencesPath, refreshExtensions, readSkills, readCommands, refreshPinnedCatalog, handoff, reloadTui }: { store: AppStore; client: HyaClient; structure?: StructureControl; preferencesPath?: string; refreshExtensions?: (sessionId?: string) => Promise<void>; readSkills: () => Promise<SkillListing>; readCommands?: () => Promise<CommandSummary[]>; refreshPinnedCatalog?: (sessionId?: string) => Promise<void>; handoff?: (targetUrl?: string) => Promise<boolean>; reloadTui?: (opts?: { reason?: ReloadReason; server?: string; dropServer?: boolean }) => void }) {
  const ok = (target: ReloadTarget, text: string): ReloadOutcome => ({ target, ok: true, text }), fail = (target: ReloadTarget, text: string): ReloadOutcome => ({ target, ok: false, text })
  const needsTuiUpdate = (nextBuildId?: string, nextWebBuildId?: string) => Boolean(
    (nextBuildId && store.state.tuiBuildId && nextBuildId !== store.state.tuiBuildId) ||
    (nextWebBuildId && store.state.tuiWebBuildId && nextWebBuildId !== store.state.tuiWebBuildId),
  )
  async function one(target: ReloadTarget, plan: ReadonlySet<ReloadTarget>, done: ReadonlySet<ReloadTarget>, opts: ReloadOptions): Promise<ReloadOutcome> {
    if (target === "config") { if (!structure) return fail(target, "tui.toml: not used by this client"); const r = structure.reload(); return ok(target, `tui.toml (preset ${r.preset}${r.warnings.length ? `, ${plural(r.warnings.length, "warning")}` : ""})`) }
    if (target === "keybindings") { const w = structure ? structure.reloadPreference(target) : !preferencesPath ? "no tui-state.json" : (() => { const l = loadPreferences(preferencesPath); setCustomKeybindings(l.preferences.keybindings ?? {}); return l.warning })(); return w ? fail(target, `keybindings: ${w}`) : ok(target, `keybindings (${Object.keys(customKeybindings()).length} custom)`) }
    if (target === "theme") { if (structure) { const w = structure.reloadPreference(target); if (w) return fail(target, `theme: ${w}`) } else { if (!preferencesPath) return fail(target, "theme: no tui-state.json"); const l = loadPreferences(preferencesPath), wanted = l.preferences.theme ?? autoThemeSetting; if (!setThemeSetting(wanted)) { setThemeSetting(autoThemeSetting); return fail(target, `theme: unknown theme ${wanted} in ${preferencesPath}; using auto`) }; if (l.warning) return fail(target, `theme: ${l.warning}`) }; const s = themeSetting(); return ok(target, `theme ${s}${s === autoThemeSetting ? ` (${resolveThemeSetting(s)})` : ""}`) }
    if (target === "extensions") { await extensionManager.refreshSdkIfChanged().catch(() => false); await refreshExtensions?.(store.state.selected?.id); const exts = extensionManager.list(); for (const e of exts) if (e.state === "running" || e.state === "failed") await extensionManager.reload(e.id); const broken = extensionManager.list().filter((e) => e.state === "failed"); return broken.length ? fail(target, `TUI extensions: ${broken.map((e) => `${e.id} failed`).join(", ")}`) : ok(target, plural(exts.length, "TUI extension")) }
    if (target === "bundles") { await client.refreshBundles(undefined, store.state.selected?.id); if (!plan.has("extensions")) await refreshExtensions?.(store.state.selected?.id); return ok(target, "bundles") }
    if (target === "mcp") { if (!done.has("bundles")) await client.refreshBundles(); const servers = await client.getMcpStatus(); store.set("mcpServers", servers); if (!servers.length) return ok(target, "MCP (no servers)"); const counts = new Map<string, number>(); for (const s of servers) { const st = serverStateText(s.state); counts.set(st, (counts.get(st) ?? 0) + 1) }; const sum = [...counts].map(([st, c]) => `${c} ${st}`).join(", "), bad = servers.filter((s) => serverStateText(s.state) === "failed").map((s) => s.name); return bad.length ? fail(target, `MCP (${sum}: ${bad.join(", ")}; /mcp to fix)`) : ok(target, `MCP (${sum})`) }
    if (target === "commands") { const cmds = readCommands ? await readCommands() : await client.listCommands(store.state.selected?.id); if (!readCommands) store.set("backendCommands", cmds); return ok(target, plural(cmds.filter((c) => c.source !== "skill").length, "command")) }
    if (target === "skills") { const list = await readSkills(), sid = store.state.selected?.id; if (sid && typeof client.refreshSessionContext === "function") await client.refreshSessionContext(sid); return ok(target, plural(list.skills.length, "skill")) }
    if (target === "context") { const sid = store.state.selected?.id; if (!sid) return ok(target, "context (no open session)"); await client.refreshSessionContext(sid); return ok(target, "context (next turn)") }
    if (target === "server") {
      if (typeof client.reloadServer !== "function") return fail(target, "server reload unavailable in this client")
      const res = await client.reloadServer({ binary: opts.binary === true })
      if (res.generation) store.set("serverGeneration", res.generation)
      if (res.errors?.length) return fail(target, `server: ${res.errors.map((e) => `${e.bundleId}: ${e.message}`).join("; ")}`)
      if (res.handoffStarted && res.nextUrl) {
        if (needsTuiUpdate(res.tuiBuildId) && reloadTui) { reloadTui({ reason: "update", server: res.nextUrl }); return ok(target, `server handoff (${res.version || "new generation"}) · restarting TUI`) }
        return ok(target, `server handoff started${res.version ? ` (${res.version})` : ""}`)
      }
      return ok(target, `server${res.generation ? ` (gen ${res.generation})` : ""}`)
    }
    if (target === "tui") { if (!reloadTui) return fail(target, "TUI reload unavailable (no supervisor; start hya normally)"); reloadTui({ reason: "reload" }); return ok(target, "restarting TUI") }
    return fail(target, `${target}: not implemented`)
  }
  return {
    async run(targets: readonly ReloadTarget[], opts: ReloadOptions = {}): Promise<ReloadOutcome[]> {
      const out: ReloadOutcome[] = [], done = new Set<ReloadTarget>()
      let planTargets = [...targets]
      if (opts.full) {
        const sel = store.state.selected, pending = store.state.pendingServerUpdate
        if (sel && (turnActive(store.state) || hasBusyDescendant(store.state)) && !opts.force) {
          return [fail("bundles", "a turn is running · Esc to cancel, or /reload --force to cancel and reload")]
        }
        let targetUrl = pending?.url
        let handoffNeeded = Boolean(pending?.currentProcessDraining || store.state.serverDraining)
        if (sel && typeof client.reloadSession === "function") {
          try {
            const res = await client.reloadSession(sel.id, { forceCancel: opts.force === true, refreshContext: true })
            if (res.session) store.syncSession(res.session)
            if (res.handoffRequired) { handoffNeeded = true; if (res.targetUrl) targetUrl = res.targetUrl }
            const genLabel = res.newGeneration && res.previousGeneration && res.newGeneration !== res.previousGeneration ? `session (gen ${res.previousGeneration} → ${res.newGeneration})` : "session"
            out.push(ok("bundles", genLabel))
            done.add("bundles"); done.add("context")
            planTargets = planTargets.filter((t) => t !== "bundles" && t !== "context")
          } catch (e) {
            if (!(e instanceof HttpError && (e.status === 404 || e.status === 405))) {
              out.push(fail("bundles", `session reload: ${errorText(e)}`))
              return out
            }
          }
        }
        if (needsTuiUpdate(pending?.tuiBuildId, pending?.tuiWebBuildId) && reloadTui) {
          reloadTui({ reason: "update", ...(targetUrl ? { server: targetUrl } : {}) })
          out.push(ok("tui", "updating TUI"))
          return out
        }
        if (handoffNeeded && handoff) {
          const okHandoff = await handoff(targetUrl)
          if (okHandoff) out.push(ok("server", `switched to ${pending?.version ? `hya ${pending.version}` : "new server generation"}`))
          else out.push(fail("server", "server handoff failed"))
        }
      }
      const plan = new Set(planTargets)
      for (const t of planTargets) { try { const r = await one(t, plan, done, opts); out.push(r); if (r.ok) done.add(t) } catch (e) { out.push(fail(t, `${t}: ${errorText(e)}`)) } }
      if (opts.full) await refreshPinnedCatalog?.(store.state.selected?.id).catch(() => undefined)
      return out
    },
  }
}

export const notificationTitle = "hya", appTitle = "hya", titleMaxLength = 80, pushTitleSequence = "\x1b[22;0t", popTitleSequence = "\x1b[23;0t"
export type NotifyKind = "turnFinished" | "turnFailed" | "permission" | "question"
export type TitleActivity = "waiting" | "working" | "finished" | "failed" | "idle"
export const shouldNotify = (o: { notifications: boolean; focused: boolean }) => o.notifications && !o.focused
export const sanitizeNotificationText = (text: string, max = 120) => { const s = text.replace(/[\x00-\x1f\x7f]/g, " ").replace(/\s+/g, " ").trim(); return s.length > max ? `${s.slice(0, max - 1)}…` : s }
const notifyLabels: Record<NotifyKind, [string, string]> = { turnFinished: ["Turn finished", " · "], turnFailed: ["Turn failed", ": "], permission: ["Permission needed", ": "], question: ["Question", ": "] }
export const notificationBody = (kind: NotifyKind, detail: string) => `${notifyLabels[kind][0]}${detail ? `${notifyLabels[kind][1]}${detail}` : ""}`
export const notificationSequence = (body: string, title = notificationTitle) => { const t = sanitizeNotificationText(title, 60), b = sanitizeNotificationText(body); return `\x1b]9;${b}\x07\x1b]777;notify;${t};${b}\x07` }
const titleMarkers: Record<TitleActivity, string> = { waiting: "?", working: "●", finished: "✓", failed: "✗", idle: "" }
const titlePart = (s: string, max: number) => sanitizeNotificationText(s.replace(/[\x80-\x9f]/g, " "), max)
export const titleSequence = (title: string) => `\x1b]0;${title}\x07`
export const titleActivity = (s: { waiting: boolean; working: boolean; unseenOutcome?: "finished" | "failed" }): TitleActivity => s.waiting ? "waiting" : s.working ? "working" : (s.unseenOutcome ?? "idle")
export const terminalTitle = (i: { session?: string; project?: string; activity: TitleActivity }) => { const name = titlePart(i.session ?? "", 48) || appTitle, proj = titlePart(i.project ?? "", 28), show = proj && proj !== name && i.activity !== "finished" && i.activity !== "failed"; return titlePart([titleMarkers[i.activity], show ? `${name} · ${proj}` : name].filter(Boolean).join(" "), titleMaxLength) }
export const titleFromState = (state: AppState, directory: string) => terminalTitle({ session: state.selected?.title, project: state.projects.find((r) => r.id === state.activeProjectId)?.name || basename(state.selected?.workdir || directory), activity: titleActivity({ waiting: promptQueue(state.interactions, state).length > 0, working: turnActive(state), unseenOutcome: state.unseenOutcome }) })
export class TitleWriter {
  private last: string | undefined; private started = false
  constructor(private readonly write: (seq: string) => void) {}
  start() { if (!this.started) { this.started = true; this.write(pushTitleSequence) } }
  update(t: string) { if (this.started && t !== this.last) { this.last = t; this.write(titleSequence(t)) } }
  stop() { if (this.started) { this.started = false; this.last = undefined; this.write(popTitleSequence) } }
}


export const defaultBackoffMs = [100, 150, 250, 400, 600, 800, 1000, 1000, 1000, 1000]
const isSessionBusy = (e: unknown) => e instanceof HttpError && e.status === 409 && /^session_busy(?::|$)/.test(e.detail)
export const turnEndStatus = (end: FinishedInfo, error: { code: string; message: string } | undefined) => error ? `Error · ${error.code ? `${error.code}: ` : ""}${error.message}` : end.finish === "FINISH_REASON_ERROR" ? "Error · turn failed" : end.finish === "FINISH_REASON_CANCELLED" ? "Cancelled · Ready" : end.finish === "FINISH_REASON_LENGTH" ? "Ready · reply stopped at the length limit" : end.finish === "FINISH_REASON_REFUSAL" ? "Ready · the model refused to answer" : "Ready"
export function createTurnRunner({ store, client, sleep = (ms) => Bun.sleep(ms), backoffMs = defaultBackoffMs, onEnd }: { store: AppStore; client: Pick<HyaClient, "createTurn" | "createShellTurn" | "cancelTurn">; sleep?: (ms: number) => Promise<void>; backoffMs?: number[]; onEnd?: (o: { ok: boolean; detail: string }) => void }) {
  let draining: Promise<void> = Promise.resolve(), active = false, cancelRequested = false, holdDrainForHandoff = false, wake: (() => void) | undefined
  const status = (t: string) => store.set("status", t), waiting = () => store.state.queued.filter((i) => i.state === "queued")
  const runningStatus = () => { const n = waiting().length; return `Running · ${store.state.turnId}${n ? ` · ${n} queued` : ""}` }
  const pause = (ms: number) => new Promise<void>((res) => { wake = () => res(); void sleep(ms).then(() => res()) }).finally(() => { wake = undefined })
  function complete(end: FinishedInfo) {
    const err = store.fold.error(end.message) ?? store.state.messages.find((m) => m.id === end.message)?.error; store.endTurn()
    const text = turnEndStatus(end, err), cancelled = end.finish === "FINISH_REASON_CANCELLED" || (cancelRequested && !err && !text.startsWith("Error"))
    status(cancelled ? "Cancelled · Ready" : text)
    if (!cancelled) onEnd?.({ ok: !(Boolean(err) || end.finish === "FINISH_REASON_ERROR"), detail: err ? `${err.code ? `${err.code}: ` : ""}${err.message}` : "" })
    cancelRequested = false; if (!holdDrainForHandoff) drain()
  }
  // A refresh can prune the finished reply from the overlay before we learn the turn ID.
  function reconcileTurn() {
    const id = store.state.turnId
    if (!id) return
    const end = store.fold.turnEnd(id, store.state.messages)
    if (end) complete(end)
  }
  function failedSubmission(error: unknown, shell: boolean) {
    const detail = String(error)
    status(`Error: ${detail}`)
    if (store.state.remote) {
      const denied = error instanceof HttpError && error.status === 403
      const reason = denied && shell && store.state.remoteVisitor ? "Bash access denied · check Run Bash on the host"
        : denied ? "Remote access denied" : redactRelayLinks(stripTerminalControls(errorLine(error)))
      store.addTranscriptNotice(`Not sent · ${reason}`); store.followTranscript()
    }
    onEnd?.({ ok: false, detail })
  }
  async function send(item: QueuedPrompt): Promise<boolean> {
    store.beginTurn(); store.setQueuedState(item.id, "sending"); cancelRequested = false
    if (item.shell) {
      const sel = store.state.selected; if (!sel || sel.id !== item.session) return true
      status(`Running shell · ${item.text}`); store.set("pendingShell", item.text)
      try {
        // A visitor's allowed Bash turn runs with the host's sandbox and
        // cannot override the model.
        const turn = store.state.remoteVisitor
          ? await client.createShellTurn(item.session, item.text)
          : await client.createShellTurn(item.session, item.text, sel.model)
        if (store.state.selected?.id !== item.session) return true
        store.dequeue(item.id)
        batch(() => { store.rememberShell(turn.id, item.text); store.set("pendingShell", undefined) })
        complete({ message: turn.id, role: assistantRole, finish: turn.finish ?? "FINISH_REASON_STOP" })
      }
      catch (e) { if (store.state.selected?.id !== item.session) return true; store.set("pendingShell", undefined); store.dequeue(item.id); store.endTurn(); if (cancelRequested) status("Cancelled · Ready"); else failedSubmission(e, true); cancelRequested = false }
      return true
    }
    status("Sending prompt…")
    for (let attempt = 0; ; attempt++) {
      if (store.state.selected?.id !== item.session) return true
      try { const turn = await client.createTurn(item.session, item.text, item.attachments); if (store.state.selected?.id !== item.session) return true; store.dequeue(item.id); store.set("turnId", turn.id); reconcileTurn(); if (store.state.running) status(runningStatus()); return true }
      catch (e) {
        if (store.state.selected?.id !== item.session) return true
        if (!isSessionBusy(e)) { store.dequeue(item.id); store.endTurn(); failedSubmission(e, false); return true }
        store.setQueuedState(item.id, "queued"); const delay = backoffMs[attempt]
        if (delay === undefined) { store.endTurn(); const n = waiting().length; status(`Session busy · ${n} queued prompt${n === 1 ? "" : "s"} wait${n === 1 ? "s" : ""} for the running turn`); return false }
        status(`Session busy · retrying (${attempt + 1})`); await pause(delay); store.setQueuedState(item.id, "sending")
      }
    }
  }
  const drain = () => { if (active || holdDrainForHandoff) return; active = true; draining = (async () => { try { while (!store.state.running && !holdDrainForHandoff) { const next = waiting()[0]; if (!next || !(await send(next))) return } } finally { active = false } })() }
  return {
    async submit(text: string, opts: { shell?: boolean; attachments?: PromptAttachment[] } = {}) { const sid = store.state.selected?.id; if (!sid) throw new Error("No session is open"); store.enqueue(text, sid, opts.shell, opts.attachments); if (store.state.running || active || holdDrainForHandoff) { status(store.state.turnId ? runningStatus() : `Queued · ${waiting().length} waiting`); return }; drain(); await draining },
    async cancel() {
      const sid = store.state.selected?.id
      const isDraining = store.state.serverDraining || store.state.pendingServerUpdate?.currentProcessDraining === true
      const runCancel = async (turn: string) => {
        if (isDraining) holdDrainForHandoff = true
        try { await client.cancelTurn(sid!, turn) } catch (e) { if (isDraining) holdDrainForHandoff = false; throw e }
      }
      if (sid && !store.state.running && store.state.selected?.busy) { status("Cancelling…"); await runCancel("current"); status("Cancelled · Ready"); return }
      if (sid && !store.state.running && hasBusyDescendant(store.state)) { status("Stopping subagents…"); await runCancel("current"); status("Stopped subagents · Ready"); return }
      if (!sid || !store.state.running) throw new Error("No active turn")
      cancelRequested = true; status("Cancelling…"); await runCancel(store.state.turnId || "current")
    },
    releaseHandoffHold() { if (!holdDrainForHandoff) return; holdDrainForHandoff = false; if (!store.state.running && waiting().length) drain() },
    observe(eff: OverlayEffect) {
      const fin = eff.finished
      if (!fin || fin.finish === toolCallsFinish) return
      const role = fin.role ?? store.state.messages.find((m) => m.id === fin.message)?.role
      if (role !== undefined && role !== assistantRole) return
      const tid = store.state.turnId
      if (tid) {
        // A replayed finish may belong to a turn already completed by a refresh.
        if (store.isProjectedFinished(fin.message)) return reconcileTurn()
        const end = store.fold.knows(tid) ? store.fold.turnEnd(tid) : fin
        if (end) complete(end)
        return
      }
      if (store.state.running) wake?.()
      else if (waiting().length && !holdDrainForHandoff) drain()
    },
    reconcileTurn,
    idle: () => draining,
  }
}
export type TurnRunner = ReturnType<typeof createTurnRunner>

export function createModeSwitcher({ store, client, preferredMode, saveMode }: { store: AppStore; client: Pick<HyaClient, "updateSession" | "listInteractions">; preferredMode?: string; saveMode?: (m: string) => void }) {
  let bypassConfirmed = false, pending: Promise<void> = Promise.resolve(), remembered = preferredMode
  if (remembered && !store.state.selected) store.set("pendingMode", remembered)
  const remember = (m: string) => { if (remembered === m) return undefined; remembered = m; try { saveMode?.(m); return undefined } catch (e) { return String(e) } }
  const current = () => effectiveMode(store.state), label = (m: string) => modeDisplay(m, store.state.permissionModes).text
  async function apply(mode: string) {
    const sel = store.state.selected; if (!sel) { store.set("pendingMode", mode); store.set("status", `Permission mode → ${mode} · applies when the session is created`); return }
    // applyPermissionMode posts the change as a transcript notice; the status adds only a failure to save the default.
    try { const info = await client.updateSession(sel.id, { permissionMode: mode }); if (store.state.selected?.id !== sel.id) return; const applied = info.permissionMode || mode; store.applyPermissionMode(applied); const err = remember(applied); if (err) store.set("status", `Permission mode → ${label(applied)} · default could not be saved: ${err}`); await store.refreshInteractions(client.listInteractions) }
    catch (e) { store.set("status", `Permission mode failed: ${String(e)}`) }
  }
  function request(mode: string, opts: { confirmed?: boolean } = {}): Promise<void> {
    if (opts.confirmed) bypassConfirmed = true
    const d = requestMode(mode, current(), bypassConfirmed); store.set("modeConfirm", undefined)
    if (d.type === "same") { const err = store.state.selected ? remember(mode) : undefined; store.set("status", err ? `Permission mode is already ${label(mode)} · default could not be saved: ${err}` : `Permission mode is already ${label(mode)}`); return Promise.resolve() }
    return d.type === "confirm" ? (store.set("modeConfirm", d.confirm), Promise.resolve()) : (pending = apply(d.mode))
  }
  return {
    setPreferredMode: (m: string | undefined) => { remembered = m; if (!store.state.selected) store.set("pendingMode", m) },
    current, cycle: () => { void request(nextMode(current(), modeCycle(store.state.permissionModes))) }, request,
    key(ev: KeyLike): boolean { const c = store.state.modeConfirm; if (!c) return false; const out = confirmKey(ev, c, modeCycle(store.state.permissionModes)); store.set("modeConfirm", undefined); if (out.type === "confirm") { bypassConfirmed = true; pending = apply(c.target); return true }; if (out.type === "advance") { void request(out.mode); return true }; store.set("status", `Permission mode unchanged · ${label(c.from)}`); return out.type === "cancel" },
    async applyPending() { const mode = store.state.pendingMode ?? remembered; if (!mode || !store.state.selected) return; store.set("pendingMode", undefined); if (canonicalMode(mode) === canonicalMode(store.state.selected.permissionMode || defaultMode)) { const err = remember(mode); if (err) store.set("status", `Permission mode ${label(mode)} · default could not be saved: ${err}`); return }; await apply(mode) },
    idle: () => pending,
  }
}

const busyText = "a turn is running · wait for it to finish or press Esc to cancel it"
export function createRevertController({ store, client, composer, openSession, refresh, openPicker }: { store: AppStore; client: Pick<HyaClient, "revertSession" | "forkSession" | "listMessages">; composer(): ComposerAccess | undefined; openSession(id: string): Promise<boolean>; refresh(): Promise<void>; openPicker(spec: PickerSpec): void }) {
  let prefilled: string | undefined, forking = false
  const status = (t: string) => store.set("status", t), reload = async (sid: string) => { store.setMessages(sid, await client.listMessages(sid)); store.followTranscript() }
  const prefill = (text: string | undefined): "filled" | "kept" | "none" => { const inp = composer(); if (!text || !inp) return "none"; const cur = inp.text(); if (cur.trim() && cur !== prefilled) return "kept"; inp.setText(text); prefilled = text; return "filled" }
  const target = (verb: string) => { const sel = store.state.selected; if (!sel) { status(`Nothing to ${verb}: no session is open`); return undefined }; if (sel.parent) { status(readOnlyStatus); return undefined }; return sel }
  return {
    async undo() { const sel = target("undo"); if (!sel) return; try { const res = await client.revertSession(sel.id, {}); store.applyRevert(res.session); await reload(sel.id); const o = prefill(res.session.revert?.text); status(`${revertSummary(res.files, { undone: false, workdir: sel.workdir })}${o === "filled" ? " · the prompt is back in the input" : o === "kept" ? " · the input kept your text" : ""}`) } catch (e) { status(isSessionBusy(e) ? `Undo refused: ${busyText}` : e instanceof HttpError && e.status === 400 ? `Nothing to undo: ${e.detail}` : `Undo failed: ${e instanceof HttpError ? e.detail : String(e)}`) } },
    async redo() { const sel = target("redo"); if (!sel) return; if (!sel.revert) { status("Nothing to redo · /redo works after /undo, until the next prompt"); return }; const pending = sel.revert; try { const res = await client.revertSession(sel.id, { undo: true }); store.applyRevert(res.session); await reload(sel.id); const inp = composer(); if (inp && pending.text && inp.text() === pending.text) inp.setText(""); prefilled = undefined; status(revertSummary(res.files, { undone: true, workdir: sel.workdir })) } catch (e) { if (isSessionBusy(e)) status(`Redo refused: ${busyText}`); else if (e instanceof HttpError && e.status === 400) { store.clearRevert(sel); status(`Nothing to redo: ${e.detail}`) } else status(`Redo failed: ${e instanceof HttpError ? e.detail : String(e)}`) } },
    get forking() { return forking },
    fork() {
      if (forking) return
      const sel = store.state.selected
      if (!sel) { status("Nothing to fork: no session is open"); return }
      openPicker({
        title: "Fork · the new session ends before the picked prompt", rows: forkRows(transcriptViews(store.state)),
        hint: "Enter forks and switches to the new session · Esc closes · type to filter",
        onSelect: async (row) => {
          if (forking || store.state.selected?.id !== sel.id) return
          const mid = row.id === forkHeadId ? undefined : row.id
          // The picker closes synchronously. Until the fork is open, sending
          // a follow-up would put it in the original (possibly shared) chat.
          forking = true
          try {
            const res = await client.forkSession(sel.id, mid)
            if (store.state.selected?.id !== sel.id) return
            await refresh()
            if (store.state.selected?.id !== sel.id) return
            if (!await openSession(res.session.id)) { status("Fork created but not opened · check the active session"); return }
            if (store.state.selected?.id !== res.session.id) return
            const o = mid ? prefill(res.promptText) : "none"
            status(`${mid ? `Forked before “${truncate(row.label, 40)}”` : "Forked at the latest message"}${o === "filled" ? " · the prompt is in the input" : o === "kept" ? " · the input kept your text" : ""}`)
          } catch (e) { status(`Fork failed: ${e instanceof HttpError ? e.detail : String(e)}`) }
          finally { forking = false }
        },
      })
    },
  }
}
export function createResumer({ store, client, openSession, openPicker, refresh }: { store: AppStore; client: { listSessions(o: { includeArchived?: boolean; projectId?: string }): Promise<SessionInfo[]>; setArchived(id: string, archived: boolean): Promise<SessionInfo> }; openSession(id: string, beforeOpen: (s: SessionInfo) => Promise<SessionInfo>): Promise<boolean>; openPicker(spec: PickerSpec): void; refresh?: () => Promise<void> }) {
  const reopen = async (id: string, skipRefresh = false) => { if (!await openSession(id, () => client.setArchived(id, false))) return; if (!skipRefresh) await refresh?.().catch(() => undefined); store.set("status", `Resumed ${store.state.selected?.title || id}`) }
  return {
    async resume(id?: string, onCancel?: () => void, opts?: { skipRefresh?: boolean }) {
      if (id) return reopen(id, opts?.skipRefresh === true)
      const pid = store.state.activeProjectId, rows = resumeRows(await client.listSessions({ includeArchived: true, ...(pid ? { projectId: pid } : {}) }), pid, store.state.selected?.id)
      if (!rows.length) { store.set("status", pid ? "No session to resume in this project" : "No session to resume"); onCancel?.(); return }
      openPicker({ title: "Resume a session · archived ones included", rows, hint: "Enter resumes (and unarchives) · Esc closes · type to filter", onSelect: (r) => reopen(r.id), ...(onCancel ? { onCancel } : {}) })
    },
  }
}

const trustArtifacts = (i: ProjectTrustInfo) => stripTerminalControls(i.detectedArtifacts?.join(", ") || "none")
export function createProjectTrust({ client, openPicker, status, quit, refresh, onScopeChanged }: { client: HyaClient; openPicker: (s: PickerSpec) => void; status: (t: string) => void; quit: (m: "background", msg?: string) => void; refresh: () => Promise<void>; onScopeChanged?: () => void | Promise<void> }) {
  let checking = false, exiting = false, cachedUrl = ""; const approved = new Set<string>()
  const syncUrl = () => { const b = client.baseUrl ?? ""; if (b !== cachedUrl) { cachedUrl = b; approved.clear() } }, exit = (msg?: string) => { exiting = true; quit("background", msg) }
  async function resolveDecisions(decisions: readonly ProjectTrustInfo[], exitOnDecline: boolean, inputPaths: readonly string[] = []): Promise<boolean> {
    const blocked = decisions.find((i) => i.trust === "none"); if (blocked) { const msg = `Project blocked by permissions.toml · run hya trust "${stripTerminalControls(blocked.canonicalPath)}" limited|all`; status(msg); if (exitOnDecline) exit(msg); return false }
    const pending: Array<[string, "all" | "limited"]> = []
    for (const info of new Map(decisions.map((i) => [i.canonicalPath, i])).values()) {
      if (info.trust === "all" || info.trust === "limited") { approved.add(info.canonicalPath); continue }
      if (info.trust) throw new Error(`Unknown Project trust level: ${info.trust}`)
      const choice = await new Promise<"all" | "limited" | undefined>((res) => openPicker({ title: "Project Trust", description: `${stripTerminalControls(info.canonicalPath)}\nDetected artifacts · ${trustArtifacts(info)}`, rows: [{ id: "limited", label: "Limited", detail: "Open with general-path resources only" }, { id: "all", label: "Trust All", detail: "Load Project configuration and extensions" }, { id: "none", label: "Do not trust", detail: "Decline this opening" }], hint: "↑↓ select · Enter chooses · Esc declines", onSelect: (r) => res(r.id === "all" || r.id === "limited" ? r.id : undefined), onCancel: () => res(undefined) }))
      if (!choice) { status("Project opening cancelled"); if (exitOnDecline) exit(); return false }; pending.push([info.canonicalPath, choice])
    }
    for (const [p, c] of pending) { await client.setProjectTrust(p, c); approved.add(p) }
    for (const p of inputPaths) approved.add(p); return true
  }
  const guarded = async (fn: () => Promise<boolean>, exitOnDecline: boolean) => { if (checking || exiting) return false; checking = true; syncUrl(); try { return await fn() } catch (e) { const msg = `Could not check or save Project trust · ${stripTerminalControls(String(e))}`; status(msg); if (exitOnDecline) exit(msg); return false } finally { checking = false } }
  return {
    allow: (paths: readonly string[], exitOnDecline: boolean) => { syncUrl(); const u = paths.filter((p) => !approved.has(p)); return !u.length ? Promise.resolve(true) : guarded(async () => resolveDecisions(await Promise.all(u.map((p) => client.getProjectTrust(p))), exitOnDecline, u), exitOnDecline) },
    allowDecisions: (d: readonly ProjectTrustInfo[], exitOnDecline: boolean, paths: readonly string[] = []) => guarded(() => resolveDecisions(d, exitOnDecline, paths), exitOnDecline),
    clearCache: () => approved.clear(), get exiting() { return exiting },
    async command(path: string, args: readonly string[]) {
      if (checking || exiting) return; if (!path) throw new Error("Choose a project first"); const [level] = args
      if (!level) { const i = await client.getProjectTrust(path); status(`Project trust · ${i.trust || "undecided"} · ${stripTerminalControls(i.canonicalPath)} · detected artifacts: ${trustArtifacts(i)}`); return }
      if (args.length !== 1 || !["all", "limited", "none"].includes(level)) throw new Error("Usage: /trust [all|limited|none]")
      const info = await client.setProjectTrust(path, level as "all" | "limited" | "none"); syncUrl()
      if (level === "none") { approved.delete(path); approved.delete(info.canonicalPath); status("Project trust set to none in permissions.toml"); exit(); return }
      approved.add(path); approved.add(info.canonicalPath); await Promise.all([refresh(), onScopeChanged?.()]); status(`Project trust · ${info.trust} · ${stripTerminalControls(info.canonicalPath)}`)
    },
  }
}

export const statuslineDefaultNotice = "statusline-default", statuslineDefaultText = `[Layout] The default layout is now ${defaultPreset}. For the sidebars, write preset = "workspace" in tui.toml (/config init writes a template), or run /set preset workspace for this session.`
const shortHomePath = (p: string) => { const h = homedir(); return h && p.startsWith(`${h}/`) ? `~${p.slice(h.length)}` : p }
const tomlVal = (v: unknown) => Array.isArray(v) ? `[${v.map((i) => JSON.stringify(i)).join(", ")}]` : typeof v === "string" ? JSON.stringify(v) : String(v)
export function createStructureController({ store, path, preferencesPath, onPermissionMode, editFile }: { store: AppStore; path: string; preferencesPath?: string; onPermissionMode?(m: string | undefined): void; editFile?(p: string): Promise<{ ok: true } | { ok: false; error: string }> }): StructureControl {
  const session: SessionOverrides = {}; let loaded: LoadedTuiConfig = { path, exists: false, warnings: [] }, current = resolveTuiConfig(undefined), layoutActive: boolean | undefined, upgradeNotice = false, prefWarnings: string[] = [], permissionMode: string | undefined
  const savedLayout = (): PaneLayout => (preferencesPath ? loadPreferences(preferencesPath).preferences.paneLayout : undefined) ?? defaultPaneLayout(), warnings = () => [...loaded.warnings, ...current.warnings, ...prefWarnings]
  function applyPrefs(cfg: ResolvedTuiConfig, target?: "theme" | "keybindings"): string[] {
    const saved = preferencesPath ? loadPreferences(preferencesPath) : { preferences: {} }, eff = { ...cfg.preferences, ...saved.preferences }, probs = saved.warning ? [saved.warning] : []
    if (!target || target === "theme") { const th = eff.theme ?? autoThemeSetting; if (!setThemeSetting(th)) { setThemeSetting(cfg.preferences.theme ?? autoThemeSetting); probs.push(`Unknown theme ${th} in ${preferencesPath}; using the declarative or default theme`) } }
    if (!target || target === "keybindings") setCustomKeybindings(eff.keybindings ?? {})
    if (!target) { store.setVim(eff.vim ?? false); store.set("notifications", eff.notifications ?? true); permissionMode = eff.permissionMode; onPermissionMode?.(permissionMode) }
    return probs
  }
  function apply(reloadPrefs = false) {
    current = resolveTuiConfig(loaded.raw, session); if (reloadPrefs) prefWarnings = applyPrefs(current)
    const ws = current.structure.sidebar.enabled, all = warnings(), notices = [...(upgradeNotice ? [statuslineDefaultText] : []), ...(all.length ? [`[Config] ${shortHomePath(path)} · ${all.length} warning${all.length === 1 ? "" : "s"} · /config lists them`, ...all.map((w) => `  ${w}`)] : [])]
    batch(() => { store.set("structure", current.structure); extensionManager.setPaneSettings(current.panes); if (store.state.extensionOverlay && !extensionManager.paneEnabled(store.state.extensionOverlay)) store.set("extensionOverlay", undefined); if (ws !== layoutActive) { layoutActive = ws; store.setPaneLayout(ws ? savedLayout() : chatPaneLayout()) }; store.set("startupNotices", notices) })
  }
  const read = () => { const first = layoutActive === undefined; loaded = loadTuiConfig(path); if (first && !loaded.exists && preferencesPath) { const p = loadPreferences(preferencesPath).preferences, seen = p.seenNotices ?? []; if (p.paneLayout && !seen.includes(statuslineDefaultNotice)) { upgradeNotice = true; try { savePreferences(preferencesPath, { seenNotices: [...seen, statuslineDefaultNotice] }) } catch {} } }; apply(true) }
  read()
  return {
    path, resolved: () => current, reload: () => { read(); return { ...current, warnings: warnings() } }, preferredPermissionMode: () => permissionMode, presets: () => presetNames(loaded.raw),
    reloadPreference: (target) => { const f = loadTuiConfig(path), c = resolveTuiConfig(f.raw, session), p = applyPrefs(c, target); return [...f.warnings, ...c.warnings.filter((w) => w.startsWith(target === "theme" ? "theme:" : "keys")), ...p].join(" · ") || undefined },
    setPreset: (name) => { if (!presetNames(loaded.raw).includes(name)) throw new Error(`Unknown preset ${name} · presets: ${presetNames(loaded.raw).join(", ")}`); session.preset = name; session.enabled = {}; apply() },
    setEnabled: (c, on) => { session.enabled = { ...session.enabled, [c]: on }; apply() }, init: () => { initTuiConfig(path); read() },
    async edit() { if (!editFile) throw new Error("External editor unavailable: no terminal"); if (!loadTuiConfig(path).exists) initTuiConfig(path); const res = await editFile(path); if (!res.ok) throw new Error(`${res.error} · ${shortHomePath(path)} unchanged by the TUI`); read(); const n = warnings().length; return `Reloaded ${shortHomePath(path)} · preset ${current.preset}${n ? ` · ${n} warning${n === 1 ? "" : "s"}` : ""}` },
    describe: () => { const entries = structureEntries(current.structure as TuiStructure), w = Math.max(...entries.map(([n]) => n.length)), all = warnings(); return [`File      ${shortHomePath(path)}${loaded.exists ? "" : " (not found: built-in defaults; /config init writes a template)"}`, `Preset    ${current.preset} (${current.presetSource})${current.chain.length > 1 ? ` · ${current.chain.join(" → ")}` : ""}`, `Presets   ${presetNames(loaded.raw).join(", ")}`, "", ...entries.map(([n, v]) => `${n.padEnd(w + 2)}${tomlVal(v).padEnd(40)} ${current.sources[n] ?? ""}`), "", all.length ? `Warnings (${all.length})` : "Warnings  none", ...all.map((x) => `  ${x}`), "", `Segments  ${statusSegments.join(", ")}`, ...builtinPresetNames.map((n) => `  ${n.padEnd(11)}${presetDescriptions[n]}`), "", `Usage     /config reload · /config edit · /config init · /set preset <name> · /set <${switchableComponents.join("|")}> on|off`].join("\n") },
  }
}

export const fileChipMaxBytes = 256 * 1024
const cleanShortPath = (p: string) => { const h = homedir(), s = (h && (p === h || p.startsWith(`${h}/`)) ? `~${p.slice(h.length)}` : p).replace(/[\x00-\x1f\x7f]/g, "?"); return s.length > 60 ? `…${s.slice(-59)}` : s }
export async function resolvePastedPaths(paths: readonly PastedPath[], ctx: { chips: ChipTable; remote: boolean; workdir: string; roots: readonly string[]; existsOnBackend(p: string): Promise<boolean>; resizeImages?: boolean; ssh?: boolean }): Promise<{ insert: string; notices: string[] }> {
  const pieces: string[] = [], notices: string[] = [], wd = ctx.workdir.replace(/\/+$/, ""), readable = (p: string) => !ctx.remote && p.startsWith("/") && (inside(p, wd) || ctx.roots.some((r) => inside(p, r))), mention = (p: string) => `@${quoteMentionPath(!ctx.remote && wd && p.startsWith(`${wd}/`) ? p.slice(wd.length + 1) : p)}`, baseName = (p: string) => p.replace(/\/+$/, "").split("/").at(-1) || p
  for (const pasted of paths) {
    const raw = pasted.raw, p = pasted.path.startsWith("/") || !wd ? pasted.path : resolve(wd, pasted.path)
    try {
      const info = p.startsWith("/") ? await stat(p).catch(() => undefined) : undefined
      if (info?.isFile() && isPastedImagePath(p)) pieces.push((info.size > 64 * 1024 * 1024 ? ctx.chips.addImage(p, undefined, "larger than 64 MiB") : await prepareImage(new Uint8Array(await Bun.file(p).arrayBuffer()), { resize: ctx.resizeImages ?? true }).then((r) => ctx.chips.addImage(p, r.image, r.error))).token)
      else if (info && readable(p)) pieces.push(mention(p))
      else if (info?.isFile()) { if (info.size > fileChipMaxBytes) { notices.push(`${baseName(p)}: larger than ${fileChipMaxBytes / 1024} KiB; pasted its path`); pieces.push(raw); continue }; const bytes = new Uint8Array(await Bun.file(p).arrayBuffer()); if (!looksLikeText(bytes)) { notices.push(`${baseName(p)}: not a text file; pasted its path`); pieces.push(raw); continue }; pieces.push(ctx.chips.addFile(p, new TextDecoder().decode(bytes)).token) }
      else if (info) { notices.push(`${cleanShortPath(p)}: a directory outside the workspace; pasted its path`); pieces.push(raw) }
      else if (ctx.remote && await ctx.existsOnBackend(p).catch(() => false)) pieces.push(mention(p))
      else { notices.push(ctx.ssh ? sshPathHint(cleanShortPath(p)) : `${cleanShortPath(p)}: not found on this machine; pasted as text`); pieces.push(raw) }
    } catch (e) { notices.push(`${cleanShortPath(p)}: ${e instanceof Error ? e.message : String(e)}; pasted as text`); pieces.push(raw) }
  }
  return { insert: pieces.length ? `${pieces.join(" ")} ` : "", notices }
}

export interface TerminalAccess { copy(t: string): boolean; suspend(): void; resume(): void; notify?(seq: string): void; onFocusChange?(h: (f: boolean) => void): () => void }
export interface ComposerAccess { text(): string; setText(text: string): void }
export interface ControllerOptions { client: HyaClient; store: AppStore; directory: string; remote?: boolean; registry?: CommandRegistry; quit?: (mode: "archive" | "background", msg?: string) => void; startup?: { continue: boolean; session?: string; resume?: { id?: string } }; connectionHint?: string; preferencesPath?: string; stateDir?: string; refreshExtensions?: (sessionId?: string) => Promise<void>; preferredPermissionMode?: string; terminal?: TerminalAccess; env?: Record<string, string | undefined>; reconnect?: () => Promise<ServerSwitch>; find?: () => Promise<ServerSwitch | undefined>; onRestarted?: () => void; probe?: (url: string) => Promise<boolean>; bridge?: (link: string, flags: BridgeFlags, onLine: (l: string) => void, signal: AbortSignal) => Promise<Bridge>; home?: () => Promise<ServerSwitch>; onScopeChanged?: (sessionId?: string) => void | Promise<void>; waitForServer?: () => Promise<void>; knownExtensions?: () => Promise<string[]>; loadPreloadedExtensions?: (c: unknown[]) => void; reloadTui?: (opts?: { reason?: ReloadReason; server?: string; dropServer?: boolean }) => void; interceptSubmit?: (t: string) => Promise<{ text: string } | { blocked: string }>; structure?: StructureControl }
type FileRead = { size: number; data?: string } | { error: string }
export const fileSuggestionLimit = 8
export class NoProjectError extends Error { constructor() { super(noProjectStatus); this.name = "NoProjectError" } }
export const secretEntryHint = "paste or type the relay link (hidden) · Enter connects · Esc cancels", relayLinkRefusedStatus = "Not sent · the input holds a relay link, which is a secret · /connect-remote takes it", bridgeDownPromptStatus = "Not sent · the relay bridge exited · /connect-remote <link> connects again", stoppedPromptStatus = "Not sent · the backend is stopped (hya server stop) · /reconnect starts it again"

export function createController({ client, store, directory, remote: startedRemote = false, registry = createCommandRegistry(), quit = () => undefined, startup = { continue: false }, connectionHint = "run hya server start", preferencesPath, stateDir, preferredPermissionMode, terminal, env = process.env, reconnect, find, onRestarted, refreshExtensions, probe, bridge: startRemoteBridge, home, onScopeChanged, waitForServer, knownExtensions, loadPreloadedExtensions, interceptSubmit, structure, reloadTui }: ControllerOptions) {
  const sessionViews = new SessionViews(client), notifiedAsks = new Set<string>(), secret = new SecretEntry(), ui: UiHandles = {}, localPastes = new Set<string>(), chips = new ChipTable(), remotePreviews = new Map<string, Promise<FileRead | undefined>>()
  let unsubscribeFocus: (() => void) | undefined, secretFlags: BridgeFlags = {}, composer: ComposerAccess | undefined, editing = false
  const status = (text: string) => { const label = store.state.serverLabel, url = (client.baseUrl ?? "").replace(/\/+$/, ""); store.set("status", redactRelayLinks(label && url ? text.split(url).join(label) : text)) }
  // No pane renders the status state, so the last status a slash command or picker choice writes (or its error) becomes a transcript notice.
  // Writes are captured in the invocation's own async context, so overlapping invocations and background updates never swap results.
  async function reported(run: () => unknown) {
    const origin = store.state.selected?.id; let text = "", viewSet = false, switched = false, switchedTo: string | undefined, failed = false
    const onWrite = (k: keyof AppState, v: unknown) => { if (k === "status") text = v as string; else if (k === "view") viewSet = true; else if (k === "selected") { const id = (v as SessionInfo | undefined)?.id; if (id !== store.state.selected?.id) { switched = true; switchedTo = id } } }
    try { await store.observeWrites(onWrite, run) } catch (e) { if (e instanceof NoProjectError) return; failed = true; status(`Error: ${e instanceof Error ? e.message : String(e)}`); text = store.state.status }
    // Only the selected session's transcript is shown, so a result for a session the user has since left is not posted into another one.
    const now = store.state.selected?.id; if (!text || (now !== origin && !(switched && now === switchedTo))) return
    store.addTranscriptNotice(text); if (failed || !viewSet) store.followTranscript()
  }
  if (stateDir) ui.composerHistory = new InputHistory(200, fileHistory(promptHistoryPath(stateDir, directory), chips, status))
  const sendNotification = (kind: NotifyKind, detail: string) => { if (terminal?.notify && shouldNotify({ notifications: store.state.notifications, focused: store.state.focused })) terminal.notify(notificationSequence(notificationBody(kind, detail))) }
  const notifyAsk = (id: string, kind: "permission" | "question", detail: string) => { if (id && !notifiedAsks.has(id)) { notifiedAsks.add(id); sendNotification(kind, detail) } }
  const trust = createProjectTrust({ client, openPicker, status, quit, refresh, onScopeChanged })
  const backend = createBackendLifecycle({ allowProject: trust.allow, allowProjectDecisions: trust.allowDecisions, waitForServer, knownExtensions, loadPreloadedExtensions, markSessionCreated: (id) => keeper.created(id), client, store, directory, startedRemote, startup, connectionHint, env, reconnect, find, onRestarted, probe, startRemoteBridge, home, onScopeChanged, onHandoffDone: () => turns.releaseHandoffHold(), status, isClosing: () => subscriptions.closing, refresh, refreshMessages: () => subscriptions.refreshMessages(), refreshVcs, subscribeFocus: () => { unsubscribeFocus = terminal?.onFocusChange?.((f) => store.setFocused(f)) }, startGlobalStream: (o) => subscriptions.startGlobalStream(o), startStream: (id) => subscriptions.startStream(id), stopGlobalStream: () => subscriptions.stopGlobalStream(), stopSessionStream: () => subscriptions.stopSessionStream(), leaveOpenSession, activateProject, openProjectOverlay, openSession, newSession, resume: (id, onCancel, o) => resumer.resume(id, onCancel, o) })
  const turns = createTurnRunner({ store, client, onEnd: (o) => { if (!store.state.focused) store.set("unseenOutcome", o.ok ? "finished" : "failed"); sendNotification(o.ok ? "turnFinished" : "turnFailed", o.ok ? (store.state.selected?.title ?? "") : o.detail) } })
  const subscriptions = createSubscriptions({ store, client, backend, turns, status, notifyAsk, refreshProjects, refreshVcs, newSession, grantsChanged: (s) => views.grantsChanged(s), refreshExtensions: refreshExtensions ?? (() => Promise.resolve()), refreshPinnedCatalog })
  const { refreshMessages, loadOlderMessages, scheduleRefresh, startStream, deleteSession } = subscriptions
  const modes = createModeSwitcher({ store, client, preferredMode: preferredPermissionMode, saveMode: preferencesPath ? (m) => savePreferences(preferencesPath, { permissionMode: m }) : undefined })
  const keeper = createSessionKeeper({ client: { getSession: (id) => client.request<SessionInfo>("GET", `/v2/sessions/${encodeURIComponent(id)}`), archiveSession: async (id) => { await client.setArchived(id, true) } } })

  async function readCommands(sid = store.state.selected?.id): Promise<CommandSummary[]> { const l = client.listCommandCatalog ? await client.listCommandCatalog(sid) : { commands: await client.listCommands(sid), diagnostics: [] }; if (store.state.selected?.id === sid) { store.set("backendCommands", l.commands); store.set("commandDiagnostics", l.diagnostics) }; return l.commands }
  async function readSkills(sid = store.state.selected?.id): Promise<SkillListing> { const [l] = await Promise.all([client.listSkills(sid), readCommands(sid)]); if (store.state.selected?.id === sid) store.setSkills(l); return l }
  async function refreshPinnedCatalog(sid = store.state.selected?.id) {
    if (store.state.remoteVisitor) return
    const [agents, permissionModes] = await Promise.all([
      client.listAgents(sid).catch(() => undefined),
      client.listPermissionModes(sid).catch(() => undefined),
      readSkills(sid).catch(() => undefined),
    ])
    if (store.state.selected?.id !== sid) return
    batch(() => { if (agents) store.set("agents", agents); if (permissionModes) store.set("permissionModes", permissionModes) })
  }
  async function refresh() {
    const sid = store.state.selected?.id, interactionSnapshot = store.beginInteractionSnapshot()
    if (store.state.remoteVisitor) {
      // The workstation has already selected the catalog for this grant.
      // A normal refresh requests private provider and command settings.
      const [sessions, interactions, projects] = await Promise.all([client.listSessions(), client.listInteractions(), client.listProjects()])
      store.applyCatalog({ sessions, interactions, projects, models: store.state.models, providers: [], commands: [] }, interactionSnapshot)
      return
    }
    const [sessions, interactions, models, agents, providers, commands, permissionModes, projects, skills] = await Promise.all([client.listSessions(), client.listInteractions(), client.listModels(), client.listAgents(sid), client.listProviders(), client.listCommandCatalog ? client.listCommandCatalog(sid).then((l) => { if (store.state.selected?.id === sid) store.set("commandDiagnostics", l.diagnostics); return l.commands }) : client.listCommands(sid), client.listPermissionModes(sid).catch(() => undefined), client.listProjects().catch(() => undefined), (client.listSkills?.(sid) ?? Promise.resolve(undefined)).catch(() => undefined)])
    const same = store.state.selected?.id === sid
    store.applyCatalog({ sessions, interactions, models, agents: same ? agents : store.state.agents, providers, commands: same ? commands : store.state.backendCommands, ...(permissionModes && same ? { permissionModes } : {}), ...(projects ? { projects } : {}) }, interactionSnapshot); if (skills && same) store.setSkills(skills)
  }
  async function refreshProjects() { try { store.setProjects(await client.listProjects()) } catch (e) { store.set("projectsError", errorLine(e)); throw e } }
  const refreshTodos = async () => { if (store.state.selected) store.set("todos", await client.getSessionTodo(store.state.selected.id).catch(() => store.state.todos)) }
  async function refreshVcs() { if (!store.state.remoteVisitor) store.setVcs(await client.getVcsStatus().catch(() => undefined)) }
  function activateProject(project: ProjectInfo, o?: { skipScopeRefresh?: boolean }) { const nextScope = projectScope(project, directory, backend.remote), ch = store.state.activeProjectId !== project.id || client.directory !== nextScope; if (!store.state.projects.some((r) => r.id === project.id)) store.setProjects([project, ...store.state.projects]); store.set("activeProjectId", project.id); client.setDirectory(nextScope); if (ch && !o?.skipScopeRefresh) void onScopeChanged?.() }
  // Visitor project roots are chosen by the host. Never ask a visitor to
  // change the workstation's trust decisions when opening an allowed session.
  const allowInteractiveProject = async (paths: readonly string[]) => (backend.remote && store.state.remoteVisitor) || (await trust.allow([...new Set(paths.filter(Boolean))], false)) ? true : (backend.remote && !store.state.activeProjectId && void openProjectOverlay(), false)
  let openRequest = 0, selectedRequest = 0
  async function openSession(sid: string, beforeOpen?: (s: SessionInfo) => Promise<SessionInfo>, o?: { prefetched?: SessionInfo; skipMessages?: boolean }): Promise<boolean> {
    if (trust.exiting || backend.projectOpeningBlocked) return false
    const ticket = ++openRequest
    const superseded = () => ticket !== openRequest || subscriptions.closing
    const listed = o?.prefetched ?? store.state.sessions.find((r) => r.id === sid), session = o?.prefetched ?? await client.request<SessionInfo>("GET", `/v2/sessions/${encodeURIComponent(sid)}`).catch((e: unknown) => { if (listed) return listed; throw e })
    if (superseded()) return false
    const project = session.projectId ? store.state.projects.find((r) => r.id === session.projectId) ?? await client.getProject(session.projectId) : undefined
    if (superseded()) return false
    if (project && !await allowInteractiveProject([session.workdir, session.parent ? client.directory : projectScope(project, directory, backend.remote), ...project.roots])) return false
    if (superseded()) return false
    const prevGen = store.state.selected?.runtimeGeneration
    const opened = beforeOpen ? await beforeOpen(session) : session
    if (superseded()) return false
    let scopeChanged = false
    if (!session.parent) { if (project) { const nextScope = projectScope(project, directory, backend.remote); scopeChanged = store.state.activeProjectId !== project.id || client.directory !== nextScope; activateProject(project, { skipScopeRefresh: true }) } else if (session.kind === "SESSION_KIND_TEMPORARY" && session.workdir) { scopeChanged = client.directory !== session.workdir; client.setDirectory(session.workdir) } }
    selectedRequest = ticket
    const keepTurn = store.state.selected?.id === opened.id && (store.state.running || store.state.queued.length > 0)
    if (keepTurn) { store.syncSession(opened); store.set("view", "chat") }
    else store.openSession(opened)
    if (!o?.skipMessages) await refreshMessages()
    // A newer selection may already have a live stream, including /new
    // which skips the transcript read. Never abort that stream on return.
    if (ticket !== selectedRequest || subscriptions.closing || store.state.selected?.id !== opened.id) return false
    if (keepTurn) turns.reconcileTurn()
    void refreshTodos(); void refreshVcs(); startStream(opened.id)
    if (scopeChanged || (opened.runtimeGeneration && opened.runtimeGeneration !== prevGen)) { void onScopeChanged?.(opened.id); void refreshPinnedCatalog(opened.id) }
    return true
  }
  async function switchProject(id: string): Promise<boolean> {
    if (trust.exiting || backend.projectOpeningBlocked) return false
    const project = store.state.projects.find((r) => r.id === id) ?? await client.getProject(id), target = newestTopLevelSession(await client.listSessions({ projectId: project.id }), project.id)
    if (target) { if (!await openSession(target.id)) return false } else { if (!await allowInteractiveProject([projectScope(project, directory, backend.remote), ...project.roots])) return false; activateProject(project); await newSession() }
    status(`Project ${project.name} · ${target ? "opened its latest session" : "new session"}`); return true
  }
  async function newSession(agentArg?: string, modelArg?: string, o: { temporary?: boolean } = {}) {
    if (trust.exiting || backend.projectOpeningBlocked) return
    await backend.ensureLatestServerForNewSession()
    const placement = sessionPlacement({ project: activeProject(store.state), directory, remote: backend.remote, ...(o.temporary ? { temporary: true } : {}) })
    if (!placement) { status(noProjectStatus); void openProjectOverlay(); throw new NoProjectError() }
    const session = await client.createSession(agentArg ?? store.state.pendingAgent ?? "", modelArg || store.state.pendingModel || "", placement, { ephemeral: true })
    keeper.created(session.id); store.set("pendingAgent", undefined); store.set("pendingModel", undefined); store.upsertSession(session)
    if (!await openSession(session.id, undefined, { prefetched: session, skipMessages: true })) return
    status(`Created ${session.id}`); await modes.applyPending()
  }
  async function leaveOpenSession() { openRequest++; subscriptions.stopSessionStream(); store.closeSession() }

  function openPicker(spec: PickerSpec) { if (!store.state.picker?.description) store.set("picker", { ...createPicker(spec), onSelect: spec.onSelect, ...(spec.onAction ? { onAction: spec.onAction } : {}), ...(spec.onHighlight ? { onHighlight: spec.onHighlight } : {}), ...(spec.onCancel ? { onCancel: spec.onCancel } : {}) }) }
  const closePicker = () => { const o = store.state.picker; store.set("picker", undefined); o?.onCancel?.() }
  const choosePickerRow = (row: PickerRow) => { const o = store.state.picker; if (!o) return; store.set("picker", undefined); void reported(() => o.onSelect(row)) }
  function pickerKey(key: KeyLike) {
    const o = store.state.picker; if (!o) return; const out = pickerKeyOutcome(o, key)
    if (out.type === "update") { const before = pickerHighlighted(o); store.updatePicker(out.state); const after = pickerHighlighted(out.state); if (after && after.id !== before?.id) o.onHighlight?.(after) }
    else if (out.type === "close") closePicker()
    else if (out.type === "select") choosePickerRow(out.row)
    else if (out.type === "commit" && o.onAction) { store.set("picker", undefined); void reported(() => o.onAction!(out.id, out.row, out.value)) }
  }
  function openEntityMenu(kind: "session" | "project", id: string, point?: { x: number; y: number }) {
    const s = kind === "session" ? store.state.sessions.find((r) => r.id === id) : undefined, p = kind === "project" ? store.state.projects.find((r) => r.id === id) : undefined, label = s ? (s.title || id) : p?.name; if (!label) return
    const run = (act: string, tid: string, val?: string) => { const op = kind === "session" ? ({ open: () => openRootSession(tid), rename: () => client.updateSession(tid, { title: val ?? "" }).then(refresh).then(() => status("Session renamed")), archive: () => client.setArchived(tid, true).then(refresh).then(() => status("Session archived")), delete: () => deleteSession(tid).then(refresh).then(() => status("Session deleted")) } as Record<string, () => Promise<unknown>>)[act] : ({ open: () => switchProject(tid), rename: () => client.updateProject(tid, { name: val ?? "" }).then(refreshProjects).then(() => status("Project renamed")), delete: () => client.deleteProject(tid).then(refreshProjects).then(() => status("Project deleted")) } as Record<string, () => Promise<unknown>>)[act]; if (op) void op().catch((e: unknown) => status(`${act[0]!.toUpperCase()}${act.slice(1)} failed: ${errorLine(e)}`)) }
    openPicker({
      title: `${kind === "session" ? "Session" : "Project"} · ${label}`, ...(point ? { contextMenu: point } : {}),
      rows: point ? [{ id: "open", label: "Open" }, ...(s && !s.archived ? [{ id: "archive", label: "Archive" }] : []), { id: "delete", label: "Delete" }] : [{ id, label, name: label, ...(s ? { detail: s.archived ? "archived" : "active" } : {}) }],
      hint: point ? "Click an action · Esc closes" : kind === "session" ? "Enter opens · F2 renames · F3 archives · Ctrl+D deletes · Esc closes" : "Enter opens · F2 renames · Ctrl+D deletes · Esc closes",
      actions: [{ id: "rename", key: "f2", label: "F2 rename", prompt: "value" }, ...(kind === "session" ? [{ id: "archive", key: "f3", label: "F3 archive", prompt: "confirm" as const, confirmText: "Archive {label}? Enter confirms" }] : []), { id: "delete", key: "d", ctrl: true, label: "Ctrl+D delete", prompt: "confirm", confirmText: "Delete {label}? Enter confirms" }],
      onSelect: (r) => run(point ? r.id : "open", point ? id : r.id), onAction: (a, r, v) => run(a, r.id, v),
    })
  }
  const commandEntries = (): CommandEntry[] => mergeCommandEntries(registry.list().filter((s) => !(store.state.webTab && s.terminalOnly)), store.state.backendCommands, { skillCommands: store.state.structure.commands.skill_commands, extensionCommands: extensionManager.commands() })
  const openHelp = () => openPicker({ title: "Help · keys and commands", rows: helpPickerRows(commandEntries()), hint: helpPickerHint, maxRows: 40, detailPane: true, onSelect: () => undefined })
  function openEditor() { if (!composer || !terminal) { status("External editor unavailable: no terminal"); return }; if (editing) return; editing = true; const orig = composer.text(), inp = composer; return editText(orig, { env, suspend: () => terminal.suspend(), resume: () => terminal.resume() }).then((r) => { if (!r.ok) { status(`${r.error} · input unchanged`); return }; inp.setText(r.text); status(r.text === orig ? "Editor closed · input unchanged" : "Edited in the external editor · Enter sends") }).finally(() => { editing = false }) }
  function focusProjects() { if (!extensionManager.hasSurface("projects")) { status("Projects sidebar unavailable: no TUI bundles loaded"); return }; if (!store.state.structure.sidebar.enabled && structure) structure.setEnabled("sidebar", true); if (!paneLeaves(store.state.paneLayout.root).some((p) => p.kind === "projects")) { status("No Projects pane · /layout split left projects to add one"); return }; if (!projectsSidebarVisible(store.state.projectsSidebar, store.state.columns)) store.set("projectsSidebar", "open"); store.setProjectsFocus(true) }
  async function openProjectOverlay() { await extensionManager.settled(); const panel = extensionManager.replacement("project_view"); if (!panel) { status(extensionManager.placeholder("project_view") ?? "Projects are loading…"); return }; store.set("extensionOverlay", panel.key); void refreshProjects().catch(() => undefined) }
  const invokeBundleApi = async (req: ResolvedBundleApiRequest): Promise<JsonValue | undefined> => { const r = await client.request<unknown>(req.method, req.urlPath, req.body); return isJson(r) ? r : undefined }
  async function readExtensionState(bundleId: string, sid?: string): Promise<JsonValue | undefined> { const active = store.state.selected; if (!sid || sid === active?.id) { const v = active?.extensions?.[bundleId]; return isJson(v) ? v : undefined }; const cached = store.state.sessions.find((r) => r.id === sid)?.extensions?.[bundleId]; if (isJson(cached)) return cached; const v = (await client.request<SessionInfo>("GET", `/v2/sessions/${encodeURIComponent(sid)}`)).extensions?.[bundleId]; return isJson(v) ? v : undefined }
  function paneCommand(cmd: PaneHostCommand, origin: CommandOrigin): JsonValue | undefined {
    const key = cmd.pane.includes("#") ? cmd.pane : `${origin.extension}#${cmd.pane}`, inst = cmd.instance !== undefined ? { instance: cmd.instance } : {}
    if ((cmd.command === "pane.open" || cmd.command === "pane.pin") && !extensionManager.paneEnabled(key)) throw new Error(`Pane ${key} is disabled in tui.toml`)
    const desc = extensionManager.panes().find((p) => p.key === key)
    if (cmd.command === "pane.open") {
      const slot = cmd.slot ?? desc?.defaultSlot ?? "right"; if (slot === "overlay") { store.set("extensionOverlay", key); return { pane: key, slot: "overlay" } }
      const sw = (cmd.size ?? desc?.defaultSize)?.width, pct = typeof sw === "string" && sw.endsWith("%") ? Number(sw.slice(0, -1)) : NaN, weight = Number.isFinite(pct) && pct > 0 && pct < 100 ? pct / 100 : undefined
      const opened = openExtensionPane(store.state.paneLayout, { panel: key, slot, ...inst, ...(cmd.title !== undefined ? { title: cmd.title } : {}), ...(weight !== undefined ? { weight } : {}), ...(cmd.params !== undefined ? { params: cmd.params } : {}), ...(cmd.focus !== undefined ? { focus: cmd.focus } : {}) })
      store.setPaneLayout(opened.layout); return { id: opened.id, pane: key, ...(cmd.instance !== undefined ? { instance: cmd.instance } : {}) }
    }
    if (cmd.command === "pane.pin") { store.setPaneLayout(pinExtensionPane(store.state.paneLayout, { panel: key, ...inst, ...(cmd.pinned !== undefined ? { pinned: cmd.pinned } : {}) })); return { pane: key, pinned: cmd.pinned ?? true } }
    if (cmd.command === "pane.close") { if (store.state.extensionOverlay === key) { store.set("extensionOverlay", undefined); return { pane: key, closed: true } }; store.setPaneLayout(closeExtensionPane(store.state.paneLayout, { panel: key, ...inst })); return { pane: key, closed: true } }
    const next = focusExtensionPane(store.state.paneLayout, { panel: key, ...inst }); store.setPaneLayout(next); return { pane: key, active: next.active }
  }
  async function hostCommand(cmd: HostCommand, origin: CommandOrigin): Promise<JsonValue | undefined> {
    if (cmd.command === "session.open") await (cmd.exact ? openSession(cmd.id) : openRootSession(cmd.id))
    else if (cmd.command === "session.menu") openEntityMenu("session", cmd.id, origin.point)
    else if (cmd.command === "session.new_temporary") await actions.newTemporarySession()
    else if (cmd.command === "project.switch") await switchProject(cmd.id)
    else if (cmd.command === "project.menu") openEntityMenu("project", cmd.id, origin.point)
    else if (cmd.command === "project.create") { const p = await client.createProject({ name: cmd.name, roots: [...cmd.roots] }); await refreshProjects(); return { id: p.id, name: p.name } }
    else if (cmd.command === "project.rename") { await client.updateProject(cmd.id, { name: cmd.name }); await refreshProjects() }
    else if (cmd.command === "project.set_roots") { await client.updateProject(cmd.id, { roots: [...cmd.roots] }); await refreshProjects() }
    else if (cmd.command === "project.delete") { await client.deleteProject(cmd.id); await refreshProjects() }
    else if (cmd.command === "fs.complete") { const c = await client.findFiles(`${cmd.input.replace(/\/+$/, "")}*`, 1); return { candidates: c, ...(c[0] ? { completion: c[0] } : {}) } }
    else if (cmd.command === "bundle.api") { const r = resolveBundleApiRequest(origin.extension, cmd as unknown as Record<string, unknown>); if (typeof r === "string") throw new Error(r); return invokeBundleApi(r) }
    else if (cmd.command.startsWith("pane.")) return paneCommand(cmd as PaneHostCommand, origin)
    return undefined
  }
  const views = createViewsController({ store, client, directory, ui, refresh, openPicker, readSkills: () => readSkills(), fillInput: (t) => composer?.setText(t), copyText: (t) => terminal?.copy(t) ?? false, refreshExtensions: () => (refreshExtensions ? refreshExtensions(store.state.selected?.id) : Promise.resolve()), savePreferences: (p) => { if (preferencesPath) savePreferences(preferencesPath, p) }, selectAgent: (a) => selectAgent({ store, client, actions }, a), pickModel: (p, onChosen) => openModelPicker({ store, client, actions }, { title: `Model · pick one of ${p}'s models for this session`, highlight: p, onChosen }) })
  const reloader = createReloader({ store, client, structure, preferencesPath, refreshExtensions, reloadTui, readSkills, readCommands, refreshPinnedCatalog, handoff: (u) => backend.handoff(u) })
  const revert = createRevertController({ store, client, composer: () => composer, openSession, refresh, openPicker })
  const resumer = createResumer({ store, openSession, openPicker, client: { listSessions: (o) => client.listSessions(o), setArchived: (id, a) => client.setArchived(id, a) }, refresh: async () => { store.setSessions(await client.listSessions()) } })
  async function reviewPending() { const p = store.state.interactions.find((i) => i.session && !treeSessionIds(store.state.selected?.id ?? "", store.state.sessions).has(i.session)); if (!p?.session) { status("No pending request in another session"); return }; await resumer.resume(await keeper.rootOf(await client.request<SessionInfo>("GET", `/v2/sessions/${encodeURIComponent(p.session)}`))) }
  function savePreferencesPatch(patch: Partial<TuiPreferences>) { if (!preferencesPath) return; const next = "paneLayout" in patch && !store.state.structure.sidebar.enabled ? (({ paneLayout: _c, ...rest }) => rest)(patch) : patch; if (Object.keys(next).length) savePreferences(preferencesPath, next) }
  const actions: AppActions = {
    reviewPending, refresh, refreshMessages, openSession, newSession, scheduleRefresh, sessionUsed: (id: string) => keeper.used(id), openHelp, openEditor, switchProject, refreshProjects, deleteSession, openPicker, quit, structure,
    newTemporarySession: (a, m) => newSession(a, m, { temporary: true }), openProviders: () => views.open("providers"), openDiff: () => views.open("diff"), openMcp: () => views.open("mcp"),
    openBundles: () => views.open("bundles"), openRules: () => views.open("rules"), openAgents: () => views.open("agents"), openSkills: (f) => views.open("skills", f), openProjectOverlay,
    projectTrust: (a) => trust.command(activeProject(store.state)?.roots[0] ?? client.directory, a), copyText: (t) => terminal?.copy(t) ?? false,
    undo: () => revert.undo(), redo: () => revert.redo(), fork: () => revert.fork(), reconnect: () => backend.reconnectNow(), disconnectRemote: () => backend.disconnectRemote(),
    connectRemote: async (args) => { const { link, flags } = parseConnectRemote(args); if (link === undefined) { secret.clear(); secretFlags = flags; store.set("secretEntry", { title: "Relay link", length: 0, hint: secretEntryHint }); status("") } else await backend.connectRemote(link, flags) },
    cancelTurn: () => turns.cancel(), sendPrompt: (t) => submit(t, "message"), reload: (t, o) => reloader.run(t, o), resume: (id) => resumer.resume(id),
    requestPermissionMode: (m) => modes.request(m), savePreferences: savePreferencesPatch, expandChip: (i) => ui.expandChip?.(i) ?? false, pasteClipboard: (r) => ui.pasteClipboard?.(r) ?? Promise.resolve(false),
    paneBounds: () => new Map([...(ui.paneBounds ?? [])].map(([id, read]) => [id, read()])), loadPaneLayout: () => { if (!preferencesPath) throw new Error("No TUI preferences path configured"); return { layout: loadPaneLayout(preferencesPath), path: preferencesPath } },
  }

  const backendScope = (p: string) => (p.startsWith("/") ? activeProject(store.state)?.roots.find((r) => { const b = r.replace(/\/+$/, ""); return p === b || p.startsWith(`${b}/`) }) : undefined) || store.state.selected?.workdir || client.directory || undefined
  async function readBackendFile(p: string): Promise<FileRead | undefined> { const dir = backendScope(p); if (!dir) return { error: "choose a project first (in remote mode @path names a file on the backend)" }; try { const r = await client.readFile(p, { directory: dir, maxBytes: maxAttachmentBytes + 1 }); return !r ? undefined : r.size > maxAttachmentBytes ? { size: r.size } : { size: r.size, data: r.data } } catch (e) { const t = String(e); return { error: t.includes("path not found") ? "file not found" : t.includes("escapes the directory scope") ? "outside the project on the backend" : t } } }
  async function fileExists(p: string): Promise<boolean> { if (backend.remote) { if (p.startsWith("/") && await Bun.file(p).exists().catch(() => false)) { localPastes.add(p); return true }; const sc = backendScope(p); return sc ? client.readFile(p, { directory: sc, maxBytes: 1 }).then(Boolean, () => false) : false }; const wd = (store.state.selected?.workdir || directory).replace(/\/+$/, ""); return Bun.file(p.startsWith("/") ? p : `${wd}/${p}`).exists().catch(() => false) }
  async function loadAttachments(text: string, preview = false): Promise<AttachmentPreview[]> {
    const paths = imageMentionPaths(text), spaced = spacedImageMentions(text).filter((i) => !paths.includes(i.path)); if (!paths.length && !spaced.length) return []
    const wd = (store.state.selected?.workdir || directory).replace(/\/+$/, ""), sizes: number[] = [], out: AttachmentPreview[] = []
    for (const p of paths) {
      const name = attachmentName(p)
      try {
        let read: FileRead | undefined
        if (backend.remote && !localPastes.has(p)) { if (preview) { const k = `${client.baseUrl}\n${backendScope(p) ?? ""}\n${p}`; read = await (remotePreviews.get(k) ?? (() => { if (remotePreviews.size >= 16) remotePreviews.clear(); const pr = readBackendFile(p); remotePreviews.set(k, pr); return pr })()) } else read = await readBackendFile(p) }
        else { const f = Bun.file(p.startsWith("/") ? p : `${wd}/${p}`); read = !(await f.exists()) ? { error: "file not found" } : f.size > maxAttachmentBytes ? { size: f.size } : { size: f.size, data: Buffer.from(new Uint8Array(await f.arrayBuffer())).toString("base64") } }
        if (!read) continue
        if ("error" in read) { out.push({ path: p, name, error: read.error }); continue }
        const szErr = validateAttachmentBytes(p, read.size)
        if (szErr || read.data === undefined) { out.push({ path: p, name, size: read.size, error: szErr ?? `${name}: could not be read` }); continue }
        if (exceedsTurnBudget(sizes, read.size)) { out.push({ path: p, name, size: read.size, error: "attachments over 20 MiB for this turn" }); continue }
        sizes.push(read.size); out.push({ path: p, name, mime: mimeForPath(p), size: read.size, data: read.data })
      } catch (e) { out.push({ path: p, name, error: String(e) }) }
    }
    for (const i of spaced) if (await fileExists(i.path).catch(() => false)) out.push({ path: i.path, name: attachmentName(i.path), error: spacedImageError(i.path) })
    return out
  }
  async function submit(value: string, source: "auto" | "message" | "command" = "auto") {
    const text = value.trim(); if (!text || trust.exiting || store.state.picker?.description) return
    try {
      if (containsRelayLink(text)) {
        // Never dispatch an invitation to a plugin, even if its command
        // happens to use the same name as the built-in pairing command.
        if (source !== "message" && /^\/connect-remote\s/.test(text)) await reported(() => actions.connectRemote(text.split(/\s+/).slice(1)))
        else await reported(() => status(relayLinkRefusedStatus))
        return
      }
      if (source === "command" || (source === "auto" && text.startsWith("/"))) { if (!text.startsWith("/")) throw new Error("Command must start with /"); const [tok = ""] = text.split(/\s+/), ext = extensionManager.commands().find((e) => e.name === tok.slice(1)); if (ext) { await reported(() => extensionManager.runSlashCommand(ext.extension, ext.name, text.slice(tok.length).trimStart(), text)); return }; await reported(() => registry.dispatch(text, { store, client, actions })); return }
      if (revert.forking) { store.addTranscriptNotice(forkPendingStatus); store.followTranscript(); return }
      if (!store.state.selected) await backend.starting
      if (trust.exiting || backend.projectOpeningBlocked) return
      if (store.state.selected?.parent) { status(readOnlyStatus); return }
      if (backend.reconnectStopped() && !backend.viaBridge()) { status(stoppedPromptStatus); return }
      if (backend.connectingRemote) { await reported(() => status("Not sent · wait for the connection or cancel with /disconnect-remote")); return }
      if (backend.bridgeDown) { await reported(() => status(bridgeDownPromptStatus)); return }
      const cmd = shellCommand(text); if (cmd === "") throw new Error("Usage: !<shell command>")
      if (!store.state.selected) await newSession()
      const sid = store.state.selected!.id, revision = client.revision
      keeper.used(sid)
      const destinationChanged = () => {
        if (store.state.selected?.id === sid && client.revision === revision) return false
        if (composer && !composer.text()) composer.setText(value)
        status("Not sent · session or backend changed")
        return true
      }
      const send = async (body: string, opts: { shell?: boolean; attachments?: PromptAttachment[] }) => {
        store.followTranscript()
        await Promise.race([subscriptions.streamReady, Bun.sleep(3000)])
        if (!destinationChanged()) await turns.submit(body, opts)
      }
      if (cmd !== undefined) { await send(cmd, { shell: true }); return }
      let prompt = text; if (interceptSubmit) { const r = await interceptSubmit(text); if (destinationChanged()) return; if ("blocked" in r) { status(`Not sent · ${r.blocked}`); return }; prompt = r.text }
      remotePreviews.clear()
      const previews = await loadAttachments(prompt), failed = [...previews.filter((i) => i.error), ...chips.present(prompt).filter((c) => c.error).map((c) => ({ name: c.name ?? c.token, error: c.error }))]
      if (destinationChanged()) return
      if (failed.length) { status(`Not sent · ${failed.map((i) => `${i.name}: ${i.error}`).join(" · ")}`); return }
      const exp = chips.expand(prompt, { wrap: store.state.structure.composer.paste.wrap }), imgs: PromptAttachment[] = [...exp.images.map((i) => ({ name: i.name, mime: i.mime, data: i.data, path: i.path })), ...previews.map((i) => ({ name: i.name, mime: i.mime ?? "", data: i.data ?? "", path: i.path }))]
      if (containsRelayLink(exp.text)) { await reported(() => status(relayLinkRefusedStatus)); return }
      if (imgs.length && currentModel(store.state)?.imageInput === false) { status(`Not sent · ${modelReference(store.state.selected!)} does not accept image attachments`); return }
      if (exp.chips.reduce((s, c) => s + (c.image?.size ?? 0), 0) + previews.reduce((s, i) => s + (i.size ?? 0), 0) > maxTurnAttachmentBytes) { status("Not sent · attachments over 20 MiB for this turn"); return }
      await send(exp.text, imgs.length ? { attachments: imgs } : {})
    } catch (e) { if (!(e instanceof NoProjectError)) status(`Error: ${String(e)}`) }
  }
  const closeSecretEntry = () => { secret.clear(); secretFlags = {}; store.set("secretEntry", undefined) }
  function secretKey(key: KeyLike) {
    if (!store.state.secretEntry) return
    if (key.name === "escape") { closeSecretEntry(); status("Not connected · /connect-remote cancelled"); return }
    if ((key.name === "return" || key.name === "kpenter") && !key.meta) { const link = secret.take(), flags = secretFlags; closeSecretEntry(); if (!link) status("Not connected · no relay link was entered"); else void reported(() => backend.connectRemote(link, flags)); return }
    if (key.name === "backspace") secret.backspace(); else if (printable(key)) secret.append(key.sequence); else return
    store.set("secretEntry", { ...store.state.secretEntry, length: secret.length })
  }
  const openRootSession = (sid: string) => { const byId = new Map(store.state.sessions.map((s) => [s.id, s])), seen = new Set<string>(); let s = byId.get(sid); while (s?.parent && !seen.has(s.id)) { seen.add(s.id); s = byId.get(s.parent) }; return openSession((s ?? byId.get(sid))?.id ?? sid) }
  const dispose = () => { sessionViews.dispose(); subscriptions.dispose(); views.dispose(); unsubscribeFocus?.(); secret.clear() }
  return {
    // Bundle skills (/skill:<name>) follow the session agent's resource policy.
    refreshSessionCatalog: () => {
      if (!store.state.remoteVisitor) void readSkills().catch((e: unknown) => status(`Command list refresh failed: ${String(e)}`))
    },
    ...actions, sessionViews, openRootSession, hostCommand, invokeBundleApi, readExtensionState, paneCommand, focusProjects, registry, submit, chips, fileExists, commandEntries, modes, pickerKey, choosePickerRow, closePicker, secretKey, ui, loadOlderMessages, start: backend.start, dispose,
    openSessionContext: (id: string, pt?: { x: number; y: number }) => openEntityMenu("session", id, pt), openProjectContext: (id: string, pt?: { x: number; y: number }) => openEntityMenu("project", id, pt),
    attachComposer: (a: ComposerAccess) => { composer = a; return () => { if (composer === a) composer = undefined } },
    /** Why a prompt cannot be sent now: a backend switch is under way, or the last one failed and left the composer disconnected. */
    get promptSubmissionBlocked(): "forking" | "switching" | "disconnected" | undefined { return revert.forking ? "forking" : backend.starting ? undefined : backend.reconnectSwitching() ? "switching" : backend.projectOpeningBlocked ? "disconnected" : undefined },
    returnToParent: () => void (async () => { const p = store.state.selected?.parent; if (p && await openSession(p)) status("Back to the parent session") })().catch((e: unknown) => status(`Open failed: ${String(e)}`)),
    reviewPending: () => void reviewPending().catch((e: unknown) => status(`Review failed: ${String(e)}`)),
    cancelTurn: () => void turns.cancel().catch((e: unknown) => status(`Cancel failed: ${String(e)}`)),
    toBackground: () => toBackground({ store, client, actions }),
    answer: (i: Interaction, c: PromptChoice) => {
      const run = () => answerPrompt({ store, client }, i, c)
      void (isQuestion(i) ? reported(run) : run()).then(() => { if (c.kind !== "other") scheduleRefresh() })
    },
    pagePromptMembers: (id: string, a: "toggle" | "next") => void pagePromptMembers({ store, client }, id, a),
    findFiles: async (q: string) => rankPaths(await client.findFiles(findPattern(q), 50), q, fileSuggestionLimit),
    pastePaths: (paths: readonly PastedPath[]) => resolvePastedPaths(paths, { chips, remote: backend.remote, workdir: store.state.selected?.workdir || directory, roots: activeProject(store.state)?.roots ?? [], existsOnBackend: (p) => { const s = backendScope(p); return s ? client.readFile(p, { directory: s, maxBytes: 1 }).then(Boolean, () => false) : Promise.resolve(false) }, resizeImages: store.state.structure.composer.paste.image_resize, ssh: inSshSession(env) }),
    clipboard: (): Promise<ClipboardPaste> => readClipboard(env),
    clipboardImage: async (bytes: Uint8Array): Promise<Chip> => { const prep = await prepareImage(bytes, { resize: store.state.structure.composer.paste.image_resize }), hash = new Bun.CryptoHasher("sha256").update(bytes).digest("hex").slice(0, 8), ext = ({ "image/jpeg": "jpg", "image/gif": "gif", "image/webp": "webp" } as Record<string, string>)[prep.image?.mime ?? ""] ?? "png"; return chips.addImage(`clipboard-${hash}.${ext}`, prep.image, prep.error) },
    previewAttachments: (t: string) => loadAttachments(t, true),
    complete: (input: string) => completeCommand(input, { ...store.completionContext(), ...(structure ? { presets: structure.presets() } : {}), extensionCommands: extensionManager.commands().map((e) => e.name) }, registry),
    viewKey: (k: KeyLike) => views.key(k), viewPaste: (t: string) => views.paste(t), closeView: () => views.close(),
    secretPaste: (t: string) => { if (!store.state.secretEntry) return; secret.append(t); store.set("secretEntry", { ...store.state.secretEntry, length: secret.length }) },
    closeSecretEntry: () => { closeSecretEntry(); status("Not connected · /connect-remote cancelled") },
    refreshAll: () => void refresh().then(refreshMessages).catch((e: unknown) => status(`Refresh failed: ${String(e)}`)),
    async close(mode: ExitMode = "signal"): Promise<ExitMetadata | undefined> {
      const selected = store.state.selected
      let exitMeta: ExitMetadata | undefined
      if (mode === "archive" || mode === "background") {
        if (!selected || trust.exiting) {
          exitMeta = { resumable: false, exit_mode: mode }
        } else {
          const res = await Promise.race([
            keeper.resolveExit(selected.id, mode, { session: selected, sessions: store.state.sessions }).catch(() => undefined),
            Bun.sleep(2_000).then(() => undefined),
          ])
          const resolved = res ?? keeper.resolveCachedExit(selected, store.state.sessions)
          exitMeta = { ...(resolved.sessionId ? { session_id: resolved.sessionId } : {}), resumable: !backend.viaBridge() && resolved.resumable, exit_mode: mode }
        }
      }
      await backend.stopBridge()
      dispose()
      return exitMeta
    },
  }
}
export type Controller = ReturnType<typeof createController>
