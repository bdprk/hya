import fs from "node:fs"
import path from "node:path"
import { claudeHookPayload, claudeToolName, compileHookMatcher, hookRegistrationsFrom, runClaudeHookCommand, toolDecisionFromClaudeStdout, type ClaudeHookGroup, type CompiledHookGroup } from "./hooks"
import { ERROR_CODES, errMsg, errorResponse, isNonEmptyString, isRecord, okResponse, type JsonRpcMessage } from "./protocol"
import { runStdio, writeWithDrain, type HandledRequest, type TextSink } from "./stdio"
import { readMarketplace, readPluginJson, TranslateError, translatePlugin, withResolvedMarketplaceEntry, type TranslatedSkill } from "./translate"
import { HOOK_METHODS, isHookParams } from "./wire.gen"

export const VERSION = "1.0.0", PROTOCOL_VERSION = 1
export type RuntimeOptions = { readonly input: ReadableStream<Uint8Array>; readonly stdout: TextSink; readonly stderr: TextSink; readonly version: string; readonly pluginId: string; readonly pluginDir?: string; readonly bundleRuntime?: string; readonly env?: Readonly<Record<string, string | undefined>> }
type Loaded = { readonly skills: readonly TranslatedSkill[]; readonly hookGroups: Readonly<Record<string, readonly CompiledHookGroup[]>>; readonly hookEventNames?: Readonly<Record<string, string>> }

function loadSnapshot(file: string): Loaded {
  const d = JSON.parse(fs.readFileSync(file, "utf8")) as unknown
  if (!isRecord(d) || d.format_version !== 1 || !Array.isArray(d.skills) || !isRecord(d.hookGroups)) throw new Error(`${file} is not a Claude bundle runtime snapshot`)
  const hookEventNames = isRecord(d.hookEventNames) ? d.hookEventNames as Readonly<Record<string, string>> : undefined
  const hookGroups = Object.fromEntries(Object.entries(d.hookGroups).map(([name, groups]) => [
    name, (groups as readonly ClaudeHookGroup[]).map((g) => ({ ...g, matches: compileHookMatcher(hookEventNames?.[name] ?? name, g.matcher) })),
  ]))
  return { skills: d.skills as readonly TranslatedSkill[], hookGroups, hookEventNames }
}

export async function runAdapter(options: RuntimeOptions): Promise<void> {
  const bundleRoot = options.bundleRuntime ? path.join(path.dirname(path.dirname(options.bundleRuntime)), "claude-plugin") : undefined
  let tr: Loaded | undefined
  const bad = (id: number, m: string): HandledRequest => ({ response: errorResponse(id, ERROR_CODES.INVALID_PARAMS, m), ok: false })
  // Like Claude Code, run every matching command at once.
  const startGroups = (name: string, payload: unknown, tool?: string) => (tr?.hookGroups[name] ?? []).filter((g) => tool === undefined || g.matches(tool)).flatMap((g) => g.commands.map((h) => runClaudeHookCommand(h, payload, bundleRoot)))
  const runGroups = async (name: string, payload: unknown, tool?: string) => { await Promise.all(startGroups(name, payload, tool)) }
  const obs = async (m: string, p: unknown) => { const w = m.slice(5) as "session.start" | "session.end"; if (tr && isHookParams(w, p)) await runGroups(w, claudeHookPayload(w, { session: p.session })) }
  await runStdio(options, async ({ id, method, params }: JsonRpcMessage): Promise<HandledRequest> => {
    if (id === undefined) { if (method === HOOK_METHODS.SessionStart || method === HOOK_METHODS.SessionEnd) await obs(method, params); return { response: "", ok: false } }
    if (method === "initialize") {
      const err = !isRecord(params) ? "params must be an object" : params.protocol_version !== PROTOCOL_VERSION ? `params.protocol_version must be ${PROTOCOL_VERSION}` : !isRecord(params.host) || !isNonEmptyString(params.host.name) || !isNonEmptyString(params.host.version) ? "params.host must carry name and version strings" : undefined
      if (err) return bad(id, err)
      try {
        if (options.bundleRuntime) {
          tr = loadSnapshot(options.bundleRuntime)
        } else {
          const src = options.pluginDir ? readPluginJson(options.pluginDir) : undefined
          if (!src) throw new Error(options.pluginDir ? `${options.pluginDir} is not a Claude Code plugin (missing plugin.json)` : "no --plugin-dir was supplied")
          tr = translatePlugin(src.dir)
        }
      } catch (e) { return bad(id, errMsg(e)) }
      return { response: okResponse(id, { protocol_version: PROTOCOL_VERSION, plugin: { id: options.pluginId, version: options.version, kind: "claude" }, hooks: hookRegistrationsFrom({ groups: tr.hookGroups }), tools: [], skills: tr.skills.map(({ id: s, content, digest }) => ({ id: s, content, digest })), workspaceAdapters: [] }), ok: true }
    }
    if (method === "shutdown") return { response: okResponse(id, {}), ok: true }
    if (method === "tool/call") return { response: errorResponse(id, ERROR_CODES.METHOD_NOT_FOUND, "the Claude adapter declares no tools in v1; plugin tools arrive through MCP"), ok: false }
    if (method === HOOK_METHODS.SessionStart || method === HOOK_METHODS.SessionEnd) { await obs(method, params); return { response: okResponse(id, {}), ok: true } }
    if (method === HOOK_METHODS.ToolExecuteBefore) {
      if (!isHookParams("tool.execute.before", params)) return bad(id, "invalid tool.execute.before params")
      if (!tr) return bad(id, "adapter is not initialized")
      const tool = claudeToolName(params.tool)
      for (const run of await Promise.allSettled(startGroups("tool.execute.before", claudeHookPayload("tool.execute.before", { session: params.session, tool, input: params.input }), tool))) {
        if (run.status === "rejected") return { response: okResponse(id, { outcome: "veto", reason: `Claude guard failed: ${String(run.reason)}` }), ok: true }
        const d = toolDecisionFromClaudeStdout(run.value.stdout); if (d?.outcome === "veto") return { response: okResponse(id, d), ok: true }
      }
      return { response: okResponse(id, { outcome: "continue", input: params.input }), ok: true }
    }
    if (method === HOOK_METHODS.CompactionBefore || method === HOOK_METHODS.ToolExecuteAfter || method === HOOK_METHODS.MessageUserBefore) {
      const w = method.slice(5) as "compaction.before" | "tool.execute.after" | "message.user.before"
      if (!tr || !isHookParams(w, params)) return bad(id, w === "compaction.before" ? "params must be an object" : !tr ? "adapter is not initialized" : `invalid ${w} params`)
      const tool = w === "tool.execute.after" ? claudeToolName((params as { tool: string }).tool) : undefined
      await runGroups(w, claudeHookPayload(w, { session: params.session, ...(tool !== undefined ? { tool, input: (params as { input: unknown }).input, result: (params as { result: unknown }).result } : {}) }), tool)
      const reply = w === "compaction.before" ? { outcome: "proceed" } : w === "tool.execute.after" ? { outcome: "continue", result: (params as { result: unknown }).result } : { outcome: "continue", text: (params as { text: string }).text }
      return { response: okResponse(id, reply), ok: true }
    }
    if (method.startsWith("hook/")) {
      const pt = method.slice(5)
      if ((tr?.hookGroups[pt]?.length ?? 0) > 0) {
        const session = isRecord(params) ? (typeof params.parent === "string" ? params.parent : typeof params.session === "string" ? params.session : undefined) : undefined
        await runGroups(pt, claudeHookPayload(pt, { session, eventName: tr?.hookEventNames?.[pt] ?? pt }))
        return { response: okResponse(id, null), ok: true }
      }
    }
    return { response: errorResponse(id, ERROR_CODES.METHOD_NOT_FOUND, `method not found: ${method}`), ok: false }
  })
}

export const emitBundleManifest = (pluginDir: string) => { const t = translatePlugin(pluginDir); console.log(JSON.stringify({ manifest: t.manifestYaml, files: t.files }, null, 2)) }

if (import.meta.main) {
  const raw = Bun.argv.slice(2), args = raw[0] === "--" ? raw.slice(1) : raw, fail = (m: string): never => { console.error(m); process.exit(1) }
  if (args.length === 1 && args[0] === "--version") { console.log(VERSION); process.exit(0) }
  if (args.length === 1 && (args[0] === "--help" || args[0] === "-h")) { console.log(`hya-claude-adapter ${VERSION}\nUsage: bun run src/main.ts (--plugin-dir <dir> [--plugin-id <id>] | --emit-bundle-manifest --plugin-dir <dir>)`); process.exit(0) }
  let pluginDir: string | undefined, bundleRuntime: string | undefined, mRoot: string | undefined, mEntry: string | undefined, pluginId = "claude", emit = false, bad = false
  const req = (i: number, m: string) => { const v = args[i + 1]; if (!v || v.startsWith("--")) fail(m); return v }
  for (let i = 0; i < args.length; i++) {
    const f = args[i]
    if (f === "--plugin-dir") pluginDir = req(i++, "--plugin-dir requires a directory argument")
    else if (f === "--plugin-id") pluginId = req(i++, "--plugin-id requires an id argument")
    else if (f === "--bundle-runtime") bundleRuntime = path.resolve(process.cwd(), req(i++, "--bundle-runtime requires a file argument"))
    else if (f === "--emit-bundle-manifest") emit = true
    else if (f === "--marketplace") mRoot = args[++i]; else if (f === "--entry") mEntry = args[++i]; else bad = true
  }
  if (emit && mRoot !== undefined && mEntry !== undefined && !pluginDir && !bundleRuntime) {
    try { const m = readMarketplace(path.resolve(mRoot)), e = m.plugins.find((c) => c.name === mEntry); if (!e) throw new Error(`marketplace entry ${JSON.stringify(mEntry)} was not found`); await withResolvedMarketplaceEntry(m, e, async (d) => emitBundleManifest(d)); process.exit(0) } catch (e) { fail(errMsg(e)) }
  }
  if (bad || (pluginDir === undefined) === (bundleRuntime === undefined)) fail("expected exactly one of --plugin-dir <dir> or --bundle-runtime <file>")
  if (pluginDir && !path.isAbsolute(pluginDir)) pluginDir = path.resolve(process.cwd(), pluginDir)
  if (emit) { if (!pluginDir) fail("--emit-bundle-manifest requires --plugin-dir <dir>"); try { emitBundleManifest(pluginDir!); process.exit(0) } catch (e) { fail(e instanceof TranslateError ? e.message : String(e)) } }
  await runAdapter({ input: Bun.stdin.stream(), stdout: { write: (d) => writeWithDrain(process.stdout, d) }, stderr: { write: (d) => process.stderr.write(d) }, version: VERSION, pluginId, pluginDir, bundleRuntime, env: process.env })
}
