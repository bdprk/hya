import { readdir, readFile, stat } from "node:fs/promises"
import { join } from "node:path"
import { buildBundleApiUrlPath } from "./extensions/wire"

export interface PermissionModeInfo { id: string; title?: string; description?: string; source?: string }
export type GroupResponse = { decision: "PERMISSION_GROUP_DECISION_ALLOW"; scope: ApprovalScope } | { decision: "PERMISSION_GROUP_DECISION_DENY_GROUP" } | { decision: "PERMISSION_GROUP_DECISION_SPLIT_INDIVIDUAL" }
export type RespondBody = { permissionGroup: GroupResponse } | { permission: { allowed: boolean; persist: boolean } } | { question: { answer: string } | { rejected: true; unsupportedReason?: string } } | { questionBatch: { answers: { labels: string[] }[] } }
export type SessionKind = "SESSION_KIND_PROJECT" | "SESSION_KIND_TEMPORARY"
export type ProjectTrust = "none" | "limited" | "all"
export type ApprovalScope = "APPROVAL_SCOPE_CALL" | "APPROVAL_SCOPE_STEP" | "APPROVAL_SCOPE_TURN" | "APPROVAL_SCOPE_SESSION" | "APPROVAL_SCOPE_ALWAYS"
export type SessionPlacement = { temporary: true } | { temporary?: false; projectId?: string; workdir?: string }
export type FetchLike = (input: string, init?: RequestInit) => Promise<Response>
export type TokenUsage = { input?: string; output?: string; reasoning?: string; cacheRead?: string; cacheWrite?: string; reasoningUnknown?: boolean }
export type SessionCost = { amount?: number; partial?: boolean }
export type ForkSource = { session: string; messageId?: string }
export type RevertedFile = { path: string; action?: string; reason?: string }
export type SessionRevert = { messageId: string; text?: string; hiddenMessages?: number; files?: RevertedFile[] }
export type SessionInfo = { id: string; agent: string; workdir: string; title?: string; model?: { providerId?: string; modelId?: string; variant?: string }; busy?: boolean; bundlesOutdated?: boolean; runtimeGeneration?: string; latestGeneration?: string; reloadPending?: boolean; pinnedServerInstance?: string; serverUpdateAvailable?: boolean; lastSeq?: string; permissionMode?: string; parent?: string; extensions?: Record<string, unknown>; timeCreated?: string; timeUpdated?: string; effectiveEffort?: string; effortSource?: string; usage?: TokenUsage; ownCost?: SessionCost; totalCost?: SessionCost; forkedFrom?: ForkSource; revert?: SessionRevert; projectId?: string; kind?: SessionKind; archived?: boolean; archivedAt?: string; ephemeral?: boolean; jobs?: BackgroundJob[]; additionalRoots?: string[]; instructions?: string }
export type SessionInstructionsPatch = { text: string }
export type ProjectInfo = { id: string; name: string; roots: string[]; createdAt?: string; updatedAt?: string; sessionCount?: number; busy?: boolean }
export type ToolCallPart = { tool: string; state?: string; callId?: string; inputJson?: string; outputJson?: string; durationMs?: string; errorCode?: string; errorMessage?: string; errorJson?: string }
export type TurnInfo = { id: string; state: string; finish?: string; errorCode?: string; errorMessage?: string }
export type PageInfo = { nextCursor?: string; hasMore?: boolean }
export type AttachmentPart = { name: string; mime?: string; path?: string; size?: string }
export type MessagePart = { id: string; text?: { text?: string }; reasoning?: { text?: string }; toolCall?: ToolCallPart; attachment?: AttachmentPart }
export type PromptAttachment = { name: string; mime?: string; data: string; path?: string }
export type MessageError = { code: string; message: string }
export type MessageInfo = { id: string; role: string; agent?: string; model?: string; parts?: MessagePart[]; finish?: string; finishCause?: string; error?: MessageError; usage?: TokenUsage; roundUsage?: TokenUsage }
export type PermissionGroupMember = { id: string; messageId?: string; callId?: string; action: string; resource?: string; tool?: string; input?: Record<string, unknown> }
export type Interaction = { id: string; session?: string; type: string; title: string; detail?: string; options?: string[]; payload?: { callId?: string; [k: string]: unknown }; group?: { groupKey: string; groupPattern?: string; effectClass: string; memberCount: number; sampleMembers: PermissionGroupMember[]; availableScopes: ApprovalScope[] } }
export type SessionGrant = { id: string; session: string; toolOrEffect: string; pattern?: string; remainingBudget?: number; scope?: ApprovalScope }
export type ModelSummary = { id: string; displayName?: string; auth?: string; providerId?: string; modelId?: string; contextLimit?: string; outputLimit?: string; reasoning?: boolean; reasoningVariants?: string[]; reasoningDefault?: string; imageInput?: boolean; source?: string }
export type ProviderSummary = { id: string; name?: string; auth?: string; result?: string; kind?: string; baseUrl?: string; keySource?: string; modelCount?: number }
export type BundleSummary = { id: string; version?: string; publisher?: string; scope?: string; kind?: string; state?: string; enabled?: boolean; removable?: boolean; description?: string; preparedDigest?: string; error?: string; components?: { agents?: string[]; skills?: string[]; tools?: string[]; mcpServers?: string[]; permissionModes?: string[]; apis?: string[]; hooks?: number; tui?: boolean; tuiPermissions?: string[] } }
export type ProviderProtocol = { kind: string; description?: string; supportsOauth?: boolean }
export type DiscoveryOutcome = { ok?: boolean; result?: string; errorMessage?: string; modelCount?: number }
export type ProviderInfo = { summary?: ProviderSummary; models?: ModelSummary[]; supportsApiKey?: boolean; supportsOauth?: boolean }
export type ProviderUpdate = { provider?: ProviderInfo; discovery?: DiscoveryOutcome }
export type ProviderModelPatch = { modelId: string; displayName?: string; contextLimit?: number; outputLimit?: number; reasoning?: boolean }
export type ProviderTestResponse = { ok?: boolean; text?: string; finishReason?: string; errorCode?: string; errorMessage?: string; latencyMs?: number | string }
export type SavedRule = { id: string; permission: string; tool?: string; pattern?: string; timeCreated?: string; projectId?: string; rule?: string; bucket?: string; projectPath?: string }
export type ProjectTrustInfo = { canonicalPath: string; trust?: ProjectTrust | ""; detectedArtifacts?: string[] }
export type McpServerStatus = { name: string; state?: string; tools?: string[]; error?: string; authRequired?: boolean }
export type ModelEffortPreference = { providerId: string; modelId: string; effort?: string; updatedAt?: string }
export type AgentModelSelection = { providerId?: string; modelId?: string }
export type AgentModelState = { agentId: string; description?: string; mode?: string; hidden?: boolean; configured?: boolean; settable?: boolean; preference?: AgentModelSelection; preferenceAvailable?: boolean; effective?: AgentModelSelection; source?: string; configuration?: AgentModelSelection; configurationPath?: string; sessionOverride?: AgentModelSelection; effort?: string; effortSource?: string }
export type SkillSummary = { name: string; description?: string; source?: string; location?: string; content?: string; disableModelInvocation?: boolean; bundleId?: string }
export type CatalogDiagnostic = { path?: string; kind?: string; message: string }
export type SkillDiagnostic = CatalogDiagnostic
export type SkillListing = { skills: SkillSummary[]; diagnostics: CatalogDiagnostic[] }
export type CommandSummary = { name: string; description?: string; argumentHint?: string; source?: string; scope?: string }
export type CommandListing = { commands: CommandSummary[]; diagnostics: CatalogDiagnostic[] }
export type TodoItem = { id: string; content: string; status: string }
export type BackgroundJob = { id: string; command?: string; cwd?: string; pgid?: number; outputPath?: string; status?: string; exitCode?: number; startedAt?: string; finishedAt?: string; notified?: boolean; tty?: boolean; service?: boolean; notify?: string }
export type AgentSummary = { name: string; model?: { providerId?: string; modelId?: string; variant?: string }; description?: string; hidden?: boolean }
export type VcsStatus = { branch?: string; head?: string; dirty?: number; ahead?: number; behind?: number }
export type LocationInfo = { version?: string; directory?: string; pid?: number; hostname?: string; generation?: string; instanceId?: string; draining?: boolean; drainUrl?: string; replacementUrl?: string; tuiBuildId?: string; tuiWebBuildId?: string }
export type ServerGenerationAvailable = { instanceId?: string; version?: string; url?: string; drainUrl?: string; tuiBuildId?: string; currentProcessDraining?: boolean; tuiWebBuildId?: string }
export type SessionGenerationChanged = { runtimeGeneration?: string; latestGeneration?: string; reloadPending?: boolean }
export type UpdateBundlesMode = "profile" | "compat" | "all" | "none"
export type CheckUpdateRequest = { version?: string; bundlesMode?: UpdateBundlesMode }
export type CheckUpdateResponse = { currentVersion?: string; targetVersion?: string; updateAvailable?: boolean; onlineHandoff?: boolean; handoffNote?: string; bundlesUpdateNeeded?: boolean; bundlesToUpdate?: string[]; releaseUrl?: string; summary?: string; rollbackAvailable?: boolean; previousVersion?: string; inProgress?: boolean }
export type ApplyUpdateRequest = { version?: string; bundlesMode?: UpdateBundlesMode; force?: boolean }
export type ApplyUpdateResponse = { started?: boolean; targetVersion?: string; message?: string }
export type RollbackUpdateRequest = { force?: boolean }
export type RollbackUpdateResponse = { started?: boolean; targetVersion?: string; message?: string }
export type UpdateProgress = { phase?: string; percent?: number; version?: string; detail?: string; done?: boolean; error?: string }
export type ReloadServerResponse = { generation?: string; instanceId?: string; version?: string; handoffStarted?: boolean; nextUrl?: string; tuiBuildId?: string; errors?: Array<{ bundleId: string; message: string }> }
export type ReloadSessionResponse = { session?: SessionInfo; previousGeneration?: string; newGeneration?: string; handoffRequired?: boolean; targetUrl?: string }
export type Bootstrap = { location?: LocationInfo; agents?: AgentSummary[]; models?: ModelSummary[]; providers?: ProviderSummary[]; interactions?: Interaction[]; skills?: SkillSummary[]; commands?: CommandSummary[]; contextFiles?: { path: string; scope?: string; bytes?: string | number }[] }
export type HydrateTuiRequest = { directory?: string; remote?: boolean; session?: string; resumeSession?: string; resumePicker?: boolean; continueSession?: boolean; tailMessages?: number; knownExtensions?: string[]; ensureProject?: boolean; createEphemeralIfNone?: boolean; unarchiveInitial?: boolean }
export type HydrateTuiResponse = { remoteVisitor?: boolean; location?: LocationInfo; trusted?: boolean; activeProject?: ProjectInfo; projectCreated?: boolean; trust?: ProjectTrustInfo[]; bootstrap?: Bootstrap; projects?: ProjectInfo[]; protocols?: ProviderProtocol[]; permissionModes?: PermissionModeInfo[]; commandDiagnostics?: CatalogDiagnostic[]; skillDiagnostics?: CatalogDiagnostic[]; sessions?: SessionInfo[]; initialSession?: SessionInfo; initialSessionCreated?: boolean; initialSessionResumed?: boolean; initialSessionMissing?: string; initialMessages?: MessageInfo[]; hasOlderMessages?: boolean; olderMessagesCursor?: string; initialTodos?: { items?: TodoItem[] }; tuiExtensions?: unknown[]; bundles?: BundleSummary[]; catalogGeneration?: string }
export type StreamEvent = { seq?: string; session?: string; messageStarted?: { message: string; role?: string }; messageFinished?: { message: string; finish?: string; cause?: string }; partStarted?: { message: string; part: string; kind?: string; tool?: string; callId?: string }; partAppended?: { message: string; part: string; textDelta?: string }; partDeleted?: { message: string; part: string }; partReplaced?: { message: string; part: string; text?: string }; partCompleted?: { message: string; part: string }; partsAdded?: { message: string; parts: MessagePart[] }; errorReported?: { message?: string; code?: string; errorMessage?: string }; toolStateChanged?: { message: string; part: string } & Partial<ToolCallPart>; extensionEvent?: { sessionId?: string; bundle?: string; kind?: string; payload?: unknown }; permissionRequested?: { interaction?: Interaction }; questionRequested?: { interaction?: Interaction }; interactionResolved?: { request?: string }; sessionGrantChanged?: { grant?: SessionGrant; change?: string }; sessionUpdated?: { title?: string; model?: string; agent?: string; background?: boolean; permissionMode?: string; archived?: boolean; busy?: boolean }; sessionStarted?: { agent?: string; model?: string; workdir?: string }; sessionDeleted?: Record<string, never>; compactionProgress?: { active?: boolean; manual?: boolean }; compactionApplied?: { untilSeq?: string; strategy?: string; message?: string; foldedCount?: number | string; manual?: boolean }; tokensRecorded?: { message?: string; model?: string; usage?: TokenUsage; cost?: number }; sessionCostChanged?: Record<string, never>; todoUpdated?: { items?: TodoItem[] }; jobUpdated?: { job?: BackgroundJob }; sessionReverted?: { messageId?: string; undone?: boolean; files?: RevertedFile[] }; catalogUpdated?: { projectId?: string; generation?: string; bundlesChanged?: boolean }; projectsUpdated?: Record<string, never>; serverStopping?: { reason?: string }; serverGenerationAvailable?: ServerGenerationAvailable; sessionGenerationChanged?: SessionGenerationChanged; updateProgress?: UpdateProgress }
export type StreamFrame = { event?: StreamEvent; resync?: { lastSeq?: string } }
export type ReadFileResult = { data: string; size: number; text: boolean; mime?: string }

export const bridgeTokenHeader = "x-hya-bridge-token", serverTokenEnv = "HYA_SERVER_TOKEN"
export const bridgeTokenHeaders = (token?: string): Record<string, string> => (token ? { [bridgeTokenHeader]: token } : {})
const enc = encodeURIComponent

export class SseDecoder {
  private pending = ""; private data: string[] = []
  push(chunk: string): StreamFrame[] {
    const buf = this.pending ? this.pending + chunk : chunk, frames: StreamFrame[] = []
    let pos = 0
    for (let end = buf.indexOf("\n", pos); end >= 0; end = buf.indexOf("\n", pos)) {
      const rawEnd = end > pos && buf.charCodeAt(end - 1) === 13 ? end - 1 : end
      const line = buf.slice(pos, rawEnd); pos = end + 1
      if (line === "") { if (this.data.length) { frames.push(JSON.parse(this.data.length === 1 ? this.data[0]! : this.data.join("\n")) as StreamFrame); this.data.length = 0 } }
      else if (line.startsWith("data:")) this.data.push(line.charCodeAt(5) === 32 ? line.slice(6) : line.slice(5))
    }
    this.pending = pos === 0 ? buf : pos >= buf.length ? "" : buf.slice(pos)
    return frames
  }
}
export class HttpError extends Error { constructor(readonly status: number, method: string, path: string, readonly detail: string) { super(`${method} ${path}: ${detail}`); this.name = "HttpError" } }
export function parseApiCommand(input: string): { method: string; path: string; body?: unknown } {
  const m = /^\/api\s+(GET|POST|PUT|PATCH|DELETE)\s+(\/v2\/\S+)(?:\s+([\s\S]+))?$/i.exec(input.trim())
  if (!m) throw new Error("Usage: /api METHOD /v2/path [JSON object]")
  const method = m[1]!.toUpperCase(), path = m[2]!; if (method === "GET" && m[3]) throw new Error("GET requests cannot have a JSON body")
  return { method, path, ...(m[3] ? { body: JSON.parse(m[3]) as unknown } : {}) }
}

const maxEtagEntries = 64
export class HyaClient {
  private base: string; private scope: string; private bridgeToken: string | undefined; private workspaceFilesMissing = false
  private drainBase: string | undefined; private drainSessionPrefix: string | undefined
  // A different grant can reuse the same loopback address. Retire old reads
  // before they can populate the new catalog or its conditional request cache.
  protected backendRevision = 0
  protected checkBackend(revision: number) {
    if (revision !== this.backendRevision) throw new DOMException("Backend changed", "AbortError")
  }
  private readonly etags = new Map<string, { etag: string; value: unknown }>()
  constructor(baseUrl: string, directory: string, private readonly fetcher: FetchLike = fetch, token?: string) { this.base = baseUrl.replace(/\/+$/, ""); this.scope = directory; this.bridgeToken = token || undefined }
  get directory() { return this.scope }; setDirectory(d: string) { this.scope = d }
  get baseUrl() { return this.base }; get token() { return this.bridgeToken }
  get revision() { return this.backendRevision }
  get drainUrl() { return this.drainBase }
  setBaseUrl(baseUrl: string, token?: string, _opts?: { forceReconnect?: boolean }) { this.backendRevision++; this.base = baseUrl.replace(/\/+$/, ""); this.bridgeToken = token || undefined; this.drainBase = undefined; this.drainSessionPrefix = undefined; this.workspaceFilesMissing = false; this.etags.clear() }
  setDrainTarget(sessionId: string | undefined, drainUrl: string | undefined) {
    if (!sessionId || !drainUrl) { this.drainBase = undefined; this.drainSessionPrefix = undefined; return }
    this.drainBase = drainUrl.replace(/\/+$/, "")
    this.drainSessionPrefix = `/v2/sessions/${enc(sessionId)}`
  }
  clearDrainTarget() { this.drainBase = undefined; this.drainSessionPrefix = undefined }
  private resolveBase(path: string, useDrain?: boolean): string {
    if (!this.drainBase) return this.base
    if (useDrain) return this.drainBase
    const pfx = this.drainSessionPrefix
    if (pfx && path.startsWith(pfx)) {
      const next = path.charCodeAt(pfx.length)
      if (Number.isNaN(next) || next === 47 || next === 63) return this.drainBase
    }
    return this.base
  }
  private scoped = (p: string, s = this.scope) => s ? `${p}${p.includes("?") ? "&" : "?"}directory=${enc(s)}` : p
  private dirBody = () => this.scope ? { directory: this.scope } : {}
  private get = <T>(p: string, s?: AbortSignal, opts?: { drain?: boolean }) => this.request<T>("GET", p, undefined, s, opts)
  private post = <T>(p: string, b: unknown = {}, s?: AbortSignal, opts?: { drain?: boolean }) => this.request<T>("POST", p, b, s, opts)
  private put = <T>(p: string, b: unknown, s?: AbortSignal) => this.request<T>("PUT", p, b, s)
  private patch = <T>(p: string, b: unknown) => this.request<T>("PATCH", p, b)
  private del = <T = void>(p: string, s?: AbortSignal) => this.request<T>("DELETE", p, undefined, s)

  async request<T>(method: string, path: string, body?: unknown, signal?: AbortSignal, opts?: { drain?: boolean }): Promise<T> {
    if (!path.startsWith("/v2/") || path.startsWith("//")) throw new Error("API path must start with /v2/")
    const revision = this.backendRevision, targetBase = this.resolveBase(path, opts?.drain)
    const isGet = method === "GET", cacheKey = targetBase === this.base ? path : `${targetBase}\0${path}`, cached = isGet ? this.etags.get(cacheKey) : undefined
    const res = await this.fetcher(`${targetBase}${path}`, { method, headers: { ...bridgeTokenHeaders(this.bridgeToken), ...(cached ? { "if-none-match": cached.etag } : {}), ...(body === undefined ? {} : { "content-type": "application/json" }) }, ...(body === undefined ? {} : { body: JSON.stringify(body) }), ...(signal ? { signal } : {}) })
    this.checkBackend(revision)
    if (isGet && res.status === 304 && cached) { this.etags.delete(cacheKey); this.etags.set(cacheKey, cached); return cached.value as T }
    if (res.headers.get("content-type")?.includes("text/event-stream")) { await res.body?.cancel(); throw new Error("This endpoint streams events; open a session to view its live updates") }
    const text = await res.text(); let payload: unknown = null
    this.checkBackend(revision)
    if (text) { try { payload = JSON.parse(text) } catch { if (res.ok) throw new Error(`${method} ${path}: invalid JSON response`) } }
    if (!res.ok) { const err = payload && typeof payload === "object" ? (payload as { error?: { code?: string; message?: string } }).error : undefined; throw new HttpError(res.status, method, path, err?.code ? `${err.code}: ${err.message ?? res.statusText}` : `HTTP ${res.status}${res.statusText ? ` ${res.statusText}` : ""}`) }
    if (isGet) {
      const etag = res.headers.get("etag")
      if (etag) {
        if (this.etags.has(cacheKey)) this.etags.delete(cacheKey)
        else if (this.etags.size >= maxEtagEntries) { const oldest = this.etags.keys().next().value; if (oldest !== undefined) this.etags.delete(oldest) }
        this.etags.set(cacheKey, { etag, value: payload })
      }
    }
    return payload as T
  }
  private async paginate<T>(path: string, field: string, extra = "", scoped = false): Promise<{ rows: T[]; diagnostics: CatalogDiagnostic[] }> {
    const rows: T[] = []; let diagnostics: CatalogDiagnostic[] | undefined
    for (let cursor = "", i = 0; i < 100; i++) {
      const q = `page.limit=500${cursor ? `&page.cursor=${enc(cursor)}` : ""}${extra}`
      const res = await this.get<Record<string, unknown> & { diagnostics?: CatalogDiagnostic[]; page?: PageInfo }>(scoped ? this.scoped(`${path}?${q}`) : `${path}?${q}`)
      if (Array.isArray(res[field])) rows.push(...res[field] as T[]); diagnostics ??= res.diagnostics ?? []
      if (!res.page?.hasMore) return { rows, diagnostics }; if (!res.page.nextCursor || res.page.nextCursor === cursor) throw new Error("Server returned an invalid page cursor"); cursor = res.page.nextCursor
    }
    throw new Error("Too many result pages")
  }
  private listAll = <T>(p: string, f: string, ex = "", sc = false) => this.paginate<T>(p, f, ex, sc).then((r) => r.rows)
  private catalogPages = async <T>(p: string, f: string, s?: string) => { try { return await this.paginate<T>(p, f, s ? `&session=${enc(s)}` : "", true) } catch (e) { if (!s || !(e instanceof HttpError && (e.status === 400 || e.status === 404))) throw e; return this.paginate<T>(p, f, "", true) } }
  private async wsFile<T>(path: string, query: Record<string, string>, scope: string, signal?: AbortSignal): Promise<T | undefined> {
    if (this.workspaceFilesMissing) return undefined
    const target = buildBundleApiUrlPath("hya/workspace-files", path, { query: { ...query, ...(scope ? { directory: scope } : {}) } }); if (!target.ok) throw new Error(target.error)
    const base = this.base; try { return await this.get<T>(target.urlPath, signal) } catch (e) { if (e instanceof HttpError && e.status === 404 && e.detail.startsWith("bundle_api_not_found:")) { if (base === this.base) this.workspaceFilesMissing = true; return undefined }; throw e }
  }

  bootstrap = () => this.get<Bootstrap>(this.scoped("/v2/bootstrap"))
  hydrateTui = (req: HydrateTuiRequest) => this.post<HydrateTuiResponse>("/v2/tui-hydrate", req)
  reloadServer = (o: { binary?: boolean } = {}, sig?: AbortSignal) => this.post<ReloadServerResponse>("/v2/server:reload", { directory: this.scope, ...(o.binary ? { binary: true } : {}) }, sig)
  reloadSession = (s: string, o: { forceCancel?: boolean; refreshContext?: boolean } = {}, sig?: AbortSignal) => this.post<ReloadSessionResponse>(`/v2/sessions/${enc(s)}/reload`, { ...(o.forceCancel ? { forceCancel: true } : {}), refreshContext: o.refreshContext ?? true }, sig)
  checkUpdate = (o: CheckUpdateRequest = {}, sig?: AbortSignal) => {
    const q = [o.version ? `version=${enc(o.version)}` : "", o.bundlesMode ? `bundlesMode=${enc(o.bundlesMode)}` : ""].filter(Boolean).join("&")
    return this.get<CheckUpdateResponse>(`/v2/system/update/check${q ? `?${q}` : ""}`, sig)
  }
  applyUpdate = (o: ApplyUpdateRequest = {}, sig?: AbortSignal) => this.post<ApplyUpdateResponse>("/v2/system/update:apply", { ...(o.version ? { version: o.version } : {}), ...(o.bundlesMode ? { bundlesMode: o.bundlesMode } : {}), ...(o.force ? { force: true } : {}) }, sig)
  rollbackUpdate = (o: RollbackUpdateRequest = {}, sig?: AbortSignal) => this.post<RollbackUpdateResponse>("/v2/system/update:rollback", { ...(o.force ? { force: true } : {}) }, sig)
  findFiles = async (pattern: string, limit: number) => (await this.wsFile<{ paths?: string[] }>("/fs/find", { pattern, limit: String(limit) }, this.scope))?.paths ?? []
  readFile = async (path: string, o: { directory?: string; maxBytes?: number; signal?: AbortSignal } = {}): Promise<ReadFileResult | undefined> => { const r = await this.wsFile<{ content?: string; text?: boolean; mime?: string }>("/fs/read", { path, ...(o.maxBytes ? { maxBytes: String(o.maxBytes) } : {}) }, o.directory ?? this.scope, o.signal); return r ? { data: r.content ?? "", size: Buffer.from(r.content ?? "", "base64").byteLength, text: r.text === true, ...(r.mime ? { mime: r.mime } : {}) } : undefined }
  createSession = async (agent: string, model: string, p: SessionPlacement, o: { ephemeral?: boolean; additionalRoots?: string[]; instructions?: string } = {}) => (await this.post<{ session: SessionInfo }>("/v2/sessions", { agent, model, instructions: o.instructions, ...(p.temporary ? { kind: "SESSION_KIND_TEMPORARY" } : { kind: "SESSION_KIND_PROJECT", ...(p.projectId ? { projectId: p.projectId } : {}), ...(p.workdir ? { workdir: p.workdir } : {}) }), ...(o.ephemeral ? { ephemeral: true } : {}), ...(o.additionalRoots ? { additionalRoots: o.additionalRoots } : {}) })).session
  listSessions = (f: { projectId?: string; includeArchived?: boolean } = {}) => this.listAll<SessionInfo>("/v2/sessions", "sessions", (f.projectId ? `&projectId=${enc(f.projectId)}` : "") + (f.includeArchived ? "&includeArchived=true" : ""))
  getSession = (s: string) => this.get<SessionInfo>(`/v2/sessions/${enc(s)}`)
  updateSession = (s: string, patch: { title?: string; agent?: string; permissionMode?: string; model?: string; archived?: boolean; additionalRoots?: { roots: string[] }; instructions?: SessionInstructionsPatch }) => this.patch<SessionInfo>(`/v2/sessions/${enc(s)}`, patch)
  updateSessionModel = (s: string, model: string) => this.updateSession(s, { model }); setArchived = (s: string, archived: boolean) => this.updateSession(s, { archived }); deleteSession = async (s: string) => { await this.del(`/v2/sessions/${enc(s)}`) }
  createTurn = async (s: string, text: string, attachments?: PromptAttachment[]) => (await this.post<{ turn: TurnInfo }>(`/v2/sessions/${enc(s)}/turns`, { prompt: { text, ...(attachments?.length ? { attachments } : {}) } })).turn
  createShellTurn = async (s: string, command: string, model?: { providerId?: string; modelId?: string }) => (await this.post<{ turn: TurnInfo }>(`/v2/sessions/${enc(s)}/turns`, { shell: { command, ...(model?.providerId && model.modelId ? { model: { providerId: model.providerId, modelId: model.modelId } } : {}) } })).turn
  createCommandTurn = async (s: string, command: string, argumentsText: string) => (await this.post<{ turn: TurnInfo }>(`/v2/sessions/${enc(s)}/turns`, { command: { command, arguments: argumentsText } })).turn
  cancelTurn = (s: string, t: string) => this.post(`/v2/sessions/${enc(s)}/turns/${enc(t)}/cancel`); revertSession = (s: string, body: { messageId?: string; undo?: boolean }) => this.post<{ session: SessionInfo; files?: RevertedFile[] }>(`/v2/sessions/${enc(s)}/revert`, body)
  forkSession = (s: string, messageId?: string) => this.post<{ session: SessionInfo; promptText?: string }>(`/v2/sessions/${enc(s)}/fork`, messageId ? { messageId } : {}); compactSession = (s: string) => this.post<{ compactedUntilSeq?: string; strategy?: string }>(`/v2/sessions/${enc(s)}/compact`)
  refreshSessionContext = async (s: string) => ({ pending: (await this.post<{ pending?: boolean }>(`/v2/sessions/${enc(s)}/refresh-context`)).pending === true })
  getSessionTodo = async (s: string) => (await this.get<{ items?: TodoItem[] }>(`/v2/sessions/${enc(s)}/todo`)).items ?? []; listMessages = (s: string) => this.listAll<MessageInfo>(`/v2/sessions/${enc(s)}/messages`, "messages")
  listMessagesTail = async (s: string, o: { tail?: number; before?: string; limit?: number } = {}) => { const q = o.before ? `before=${enc(o.before)}&page.limit=${o.limit ?? 50}` : o.tail && o.tail > 0 ? `tail=${Math.floor(o.tail)}` : `page.limit=${o.limit ?? 500}`, r = await this.get<{ messages?: MessageInfo[]; page?: PageInfo }>(`/v2/sessions/${enc(s)}/messages?${q}`); return { messages: r.messages ?? [], hasMore: r.page?.hasMore === true, ...(r.page?.nextCursor ? { nextCursor: r.page.nextCursor } : {}) } }
  listProjects = () => this.listAll<ProjectInfo>("/v2/projects", "projects"); getProject = (id: string) => this.get<ProjectInfo>(`/v2/projects/${enc(id)}`); createProject = (b: { name: string; roots: string[] }) => this.post<ProjectInfo>("/v2/projects", b)
  updateProject = (id: string, p: { name?: string; roots?: string[] }) => this.patch<ProjectInfo>(`/v2/projects/${enc(id)}`, p); deleteProject = async (id: string) => { await this.del(`/v2/projects/${enc(id)}`) }
  resolveProject = async (path: string) => (await this.get<{ project?: ProjectInfo }>(`/v2/projects/resolve?path=${enc(path)}`))?.project; getProjectTrust = (path: string) => this.get<ProjectTrustInfo>(`/v2/projects/trust?path=${enc(path)}`)
  setProjectTrust = (path: string, trust: ProjectTrust) => this.put<{ canonicalPath: string; trust: ProjectTrust }>("/v2/projects/trust", { path, trust }); ensureProjectForPath = async (path: string) => { const r = await this.post<{ project: ProjectInfo; created?: boolean }>("/v2/projects/ensure", { path }); return { project: r.project, created: r.created === true } }
  listInteractions = () => this.listAll<Interaction>("/v2/interactions", "interactions"); respondInteraction = (id: string, b: RespondBody, opts?: { drain?: boolean }) => this.post<{ applied?: boolean }>(`/v2/interactions/${enc(id)}/respond`, b, undefined, opts)
  respondPermission = (id: string, allowed: boolean, opts?: { drain?: boolean }) => this.respondInteraction(id, { permission: { allowed, persist: false } }, opts)
  listInteractionMembers = (id: string, limit: number, cursor?: string, opts?: { drain?: boolean }) => this.get<{ members?: PermissionGroupMember[]; page?: PageInfo }>(`/v2/interactions/${enc(id)}/members?page.limit=${limit}${cursor ? `&page.cursor=${enc(cursor)}` : ""}`, undefined, opts)
  listSavedRules = () => this.listAll<SavedRule>("/v2/permissions/rules", "rules", `&directory=${enc(this.scope)}`); deleteSavedRule = async (id: string, sig?: AbortSignal) => { await this.del(`/v2/permissions/rules/${enc(id)}?directory=${enc(this.scope)}`, sig) }
  listSessionGrants = (s: string) => this.listAll<SessionGrant>("/v2/permissions/grants", "grants", `&session=${enc(s)}`); revokeSessionGrant = (s: string, id: string, sig?: AbortSignal) => this.del<{ revoked?: boolean }>(`/v2/permissions/grants/${enc(id)}?session=${enc(s)}`, sig)
  listModels = () => this.listAll<ModelSummary>("/v2/models", "models"); listAgents = (s?: string) => this.listAll<AgentSummary>("/v2/agents", "agents", s ? `&session=${enc(s)}` : "", true); listProviders = () => this.listAll<ProviderSummary>("/v2/providers", "providers")
  listProviderProtocols = async () => (await this.get<{ protocols?: ProviderProtocol[] }>("/v2/providers?page.limit=1")).protocols ?? []; setProviderKey = (p: string, apiKey: string, sig?: AbortSignal) => this.put<{ status?: string; discovery?: DiscoveryOutcome }>(`/v2/auth/${enc(p)}`, { apiKey }, sig)
  removeProviderKey = async (p: string, sig?: AbortSignal) => { await this.del(`/v2/auth/${enc(p)}`, sig) }; upsertProvider = (p: string, b: { kind: string; baseUrl: string; apiKey?: string }, sig?: AbortSignal) => this.put<ProviderUpdate>(`/v2/providers/${enc(p)}`, b, sig)
  refreshProvider = (p: string, sig?: AbortSignal) => this.post<ProviderUpdate>(`/v2/providers/${enc(p)}/refresh`, {}, sig); setProviderModel = (p: string, m: ProviderModelPatch, sig?: AbortSignal) => this.put<ProviderUpdate>(`/v2/providers/${enc(p)}/models`, m, sig)
  removeProviderModel = (p: string, m: string, sig?: AbortSignal) => this.del<ProviderUpdate>(`/v2/providers/${enc(p)}/models?modelId=${enc(m)}`, sig); testProviderModel = (p: string, modelId: string, sig?: AbortSignal) => this.post<ProviderTestResponse>(`/v2/providers/${enc(p)}/test`, { modelId }, sig)
  listBundles = async (s?: string) => { const b = (await this.get<{ bundles?: BundleSummary[] }>(this.scoped(`/v2/bundles${s ? `?session=${enc(s)}` : ""}`))).bundles ?? []; if (b.some((x) => x.id === "hya/workspace-files" && x.state === "active")) this.workspaceFilesMissing = false; return b }
  refreshBundles = async (sig?: AbortSignal, session?: string) => { const r = await this.post<{ errors?: Array<{ bundleId: string; message: string }> }>("/v2/bundles:refresh", { directory: this.scope, session }, sig); if (r.errors?.length) throw new Error(r.errors.map((e) => `${e.bundleId}: ${e.message}`).join("; ")) }
  installBundle = async (path: string, project: boolean, sig?: AbortSignal) => { await this.post("/v2/bundles:install", { directory: this.scope, path, project }, sig) }; uninstallBundle = async (bundleId: string, project: boolean, sig?: AbortSignal) => { await this.post("/v2/bundles:uninstall", { directory: this.scope, bundleId, project }, sig) }
  setBundleEnabled = async (bundleId: string, enabled: boolean, sig?: AbortSignal) => { await this.post("/v2/bundles:set-enabled", { directory: this.scope, bundleId, enabled }, sig) }
  listCommands = async (s?: string) => (await this.listCommandCatalog(s)).commands; listCommandCatalog = async (s?: string): Promise<CommandListing> => { const { rows, diagnostics } = await this.catalogPages<CommandSummary>("/v2/commands", "commands", s); return { commands: rows, diagnostics } }
  listSkills = async (s?: string): Promise<SkillListing> => { const { rows, diagnostics } = await this.catalogPages<SkillSummary>("/v2/skills", "skills", s); return { skills: rows, diagnostics } }
  getVcsStatus = () => this.get<VcsStatus>(this.scoped("/v2/vcs")); getVcsDiff = async () => (await this.get<{ diff?: string }>(this.scoped("/v2/vcs/diff"))).diff ?? ""
  getMcpStatus = async () => (await this.get<{ servers?: McpServerStatus[] }>(`/v2/mcp?directory=${enc(this.scope)}`)).servers ?? []; connectMcp = (name: string, sig?: AbortSignal) => this.post<McpServerStatus>(`/v2/mcp/${enc(name)}/connect`, { directory: this.scope, name }, sig)
  disconnectMcp = (name: string, sig?: AbortSignal) => this.post<McpServerStatus>(`/v2/mcp/${enc(name)}/disconnect`, { directory: this.scope, name }, sig); startMcpAuth = (name: string, sig?: AbortSignal) => this.post<{ authorizationUrl?: string }>(`/v2/mcp/${enc(name)}/auth`, { directory: this.scope, name }, sig)
  completeMcpAuth = (name: string, code: string, sig?: AbortSignal) => this.post<McpServerStatus>(`/v2/mcp/${enc(name)}/auth/complete`, { directory: this.scope, name, code }, sig)
  listAgentModels = async (s?: string) => (await this.get<{ agents?: AgentModelState[] }>(this.scoped(`/v2/agent-models${s ? `?session=${enc(s)}` : ""}`))).agents ?? []
  setAgentModel = (id: string, preference?: AgentModelSelection, session?: string, sig?: AbortSignal) => this.put<AgentModelState>(`/v2/agent-models/${enc(id)}`, { ...this.dirBody(), ...(session ? { session } : {}), ...(preference ? { preference } : {}) }, sig)
  saveAgentModelConfiguration = (id: string, model?: AgentModelSelection, sig?: AbortSignal) => this.put<AgentModelState>(`/v2/agent-models/${enc(id)}/configuration`, { ...this.dirBody(), ...(model ? { model } : {}) }, sig)
  setModelEffortPreference = (pid: string, mid: string, effort: string, sig?: AbortSignal) => this.put<ModelEffortPreference>(`/v2/model-effort-preferences/${enc(pid)}/${enc(mid)}`, { effort }, sig)
  setAgentEffort = (id: string, effort: string, sig?: AbortSignal) => this.put<{ agentId: string; effort?: string }>(`/v2/agent-efforts/${enc(id)}`, { effort, ...this.dirBody() }, sig)
  listPermissionModes = async (s?: string) => { try { return (await this.get<{ modes?: PermissionModeInfo[] }>(this.scoped(`/v2/permission-modes${s ? `?session=${enc(s)}` : ""}`))).modes ?? [] } catch (e) { if (e instanceof HttpError && e.status === 404) return []; throw e } }
  async knownExtensionDigests(root: string): Promise<string[]> { try { return (await Promise.all((await readdir(root, { withFileTypes: true })).filter((d) => d.isDirectory() && /^[0-9a-f]{64}$/.test(d.name)).map(async (d) => { try { const p = join(root, d.name, ".complete"); return (await stat(p)).isFile() && (await readFile(p, "utf8")).trim() === d.name ? d.name : undefined } catch { return undefined } }))).filter((d): d is string => d !== undefined).slice(0, 64) } catch { return [] } }
  async listTuiExtensions(cacheDir: string, session?: string): Promise<unknown[]> { try { const k = await this.knownExtensionDigests(cacheDir), q: string[] = []; if (k.length) q.push(`known=${enc(k.join(","))}`); if (session) q.push(`session=${enc(session)}`); const r = await this.get<{ extensions?: unknown }>(this.scoped(`/v2/tui-extensions${q.length ? `?${q.join("&")}` : ""}`)); return Array.isArray(r.extensions) ? r.extensions : [] } catch (e) { if (e instanceof HttpError && e.status === 404) return []; throw e } }
  listEvents = (s: string, sinceSeq: string, limit?: number) => this.get<{ events?: StreamEvent[]; nextSeq?: string }>(`/v2/sessions/${enc(s)}/events?sinceSeq=${enc(sinceSeq)}${limit ? `&limit=${limit}` : ""}`)
  async listEventsSince(s: string, sinceSeq: string, pageSize = 500): Promise<StreamEvent[]> { const events: StreamEvent[] = []; for (let since = sinceSeq, i = 0; i < 1000; i++) { const p = await this.listEvents(s, since, pageSize), rows = p.events ?? []; events.push(...rows); const next = p.nextSeq ?? rows.at(-1)?.seq; if (rows.length < pageSize || !next || BigInt(next) <= BigInt(since)) return events; since = next }; throw new Error("Too many event pages") }
  streamSession(s: string, sinceSeq: string, onFrame: (f: StreamFrame) => void | Promise<void>, sig: AbortSignal, onOpen?: () => void | Promise<void>, desc = false) { return this.readStream(`/v2/sessions/${enc(s)}/events/stream?sinceSeq=${enc(sinceSeq)}${desc ? "&includeDescendants=true" : ""}`, onFrame, sig, onOpen) }
  streamGlobal(onFrame: (f: StreamFrame) => void | Promise<void>, sig: AbortSignal, onOpen?: () => void | Promise<void>) { return this.readStream("/v2/events/stream?interactionsOnly=true", onFrame, sig, onOpen) }
  private async readStream(path: string, onFrame: (f: StreamFrame) => void | Promise<void>, sig: AbortSignal, onOpen?: () => void | Promise<void>) {
    const res = await this.fetcher(`${this.resolveBase(path)}${path}`, { headers: { ...bridgeTokenHeaders(this.bridgeToken), accept: "text/event-stream" }, signal: sig })
    if (!res.ok || !res.body) throw new Error(`Event stream: HTTP ${res.status}`)
    if (onOpen) { try { await onOpen() } catch (e) { await res.body.cancel().catch(() => undefined); throw e } }
    const reader = res.body.getReader(), dec = new TextDecoder(), sse = new SseDecoder()
    try {
      while (!sig.aborted) {
        const { value, done } = await reader.read(); if (done) break
        const frames = sse.push(dec.decode(value, { stream: true }))
        for (let i = 0; i < frames.length; i++) {
          const r = onFrame(frames[i]!)
          if (r && typeof (r as PromiseLike<void>).then === "function") await r
        }
      }
    }
    finally { await reader.cancel().catch(() => undefined) }
  }
}
