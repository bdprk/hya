import { afterAll, describe, expect, test } from "bun:test"
import { createHash } from "node:crypto"
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { HttpError, HyaClient } from "../src/client"
import { extensionContext } from "../src/extensions/context"
import type { ChildProcess, Spawn } from "../src/extensions/hostChannel"
import { enabledKey, extensionCacheDir, locateSdk, materialize, parseCatalogEntry, sdkCompatible, type CatalogExtension } from "../src/extensions/install"
import { ExtensionManager, type ManagerOptions } from "../src/extensions/manager"
import { confineScript, planSandbox, SandboxUnavailableError } from "../src/extensions/sandbox"
import { scopeContext, validateContributions, validateRenderNode } from "../src/extensions/wire"
import { defaultPaneLayout, parsePaneLayout, setPaneKind, splitPane } from "../src/state/panes"
import { createAppStore } from "../src/state/store"

// The sandbox canonicalizes all readable paths, including macOS's /var symlink.
const temp = realpathSync(mkdtempSync(join(tmpdir(), "hya-tui-ext-")))
afterAll(() => rmSync(temp, { recursive: true, force: true }))

const sha = (text: string) => createHash("sha256").update(text).digest("hex")
let digestSeed = 0
const catalogRow = (id: string, files: Record<string, string>, permissions: string[], entry = "tui/main.ts") => ({
  bundleId: id, bundleVersion: "1.0.0", preparedDigest: sha(`${id}:${++digestSeed}`), apiVersion: 2, entry, sdk: "2.0.0", permissions,
  files: Object.entries(files).map(([path, content]) => ({ path, sha256: sha(content), content })),
})

const allPermissions = ["tui.action", "tui.panel", "tui.render", "tui.session.read", "tui.status_item", "tui.transcript.read", "tui.workspace.read", "workspace.git.read"]
const fullExtension = `
import { defineTuiExtension } from "@hya/tui-sdk"
import { label } from "./helper"
export default defineTuiExtension({
  activate(api) {
    let clicks = 0
    api.registerPanel({ id: "git", title: "Git", render: ({ context, width }) => ({ kind: "column", children: [{ kind: "text", text: label + " " + (context.git?.branch ?? "?") + " w" + width }, { kind: "text", text: "clicks " + clicks, action: { name: "click" } }] }), onAction: () => { clicks += 1; return "clicked" } })
    api.registerPanel({ id: "todos", title: "My todos", replaces: "todos", render: () => "custom todos" })
    api.registerStatusItem({ id: "branch", label: "Branch", priority: 3, render: ({ context }) => context.git?.branch })
    api.registerRenderer({ id: "frame", target: "tool_call", mode: "decorate", render: (i) => ({ kind: "box", title: i.tool, children: [{ kind: "slot" }] }) })
    api.registerRenderer({ id: "compact", target: "tool_call", mode: "replace", priority: 1, render: (i) => i.tool === "bash" ? "$ " + i.summary + " " + (i.output ?? "") : null })
    api.registerRenderer({ id: "banner", target: "composer", render: () => ({ kind: "column", children: [{ kind: "text", text: "BANNER" }, { kind: "slot" }] }) })
    api.registerFormatter({ id: "upper", format: ({ text }) => text.toUpperCase() })
    api.registerInterceptor({ id: "guard", target: "submit", intercept: ({ text }) => text.includes("secret") ? { decision: "block", message: "no secrets" } : text.startsWith("!!") ? { decision: "replace", text: text.slice(2) } : undefined })
  },
})`

async function until<T>(read: () => T | undefined | Promise<T | undefined>, what: string, timeoutMs = 5_000): Promise<T> {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    const v = await read()
    if (v !== undefined && v !== false) return v
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`)
    await Bun.sleep(5)
  }
}
let cacheSeq = 0
const manager = (options: Partial<ManagerOptions> = {}) => new ExtensionManager({ cacheRoot: join(temp, `cache-${++cacheSeq}`), sdk: locateSdk()!, sandbox: "disabled", contextIntervalMs: 10, timeoutMs: 15_000, ...options })
const local = { enabled: () => undefined, remote: false as const, trusted: () => undefined }
const context = { terminal: { columns: 120, rows: 40 }, git: { branch: "main", dirty: 1, ahead: 0, behind: 0 }, session: { id: "hysec_1", busy: false } }
const osUsable = (await planSandbox({ argv: [process.execPath], policy: "best-effort", readable: [locateSdk()!.dir] })).isolated

describe("wire validation, catalog, sandbox plans, and bare/layout state", () => {
  test("wire validation: render trees (slots, actions, escapes, depth), contributions, and confined context scoping", () => {
    const tree = { kind: "column", children: [{ kind: "text", text: "a\u001b[31mb\u0000c\u001b]0;title\u0007", action: { name: "go" } }, { kind: "slot" }] }
    expect(validateRenderNode(tree, { slot: "forbid", actions: true })).toBe("slot is only allowed in decorating renderers")
    expect(validateRenderNode(tree, { slot: "require", actions: false })).toEqual({ kind: "column", children: [{ kind: "text", text: "abc" }, { kind: "slot" }] })
    expect(validateRenderNode({ kind: "text", text: "x", action: { name: "go" } }, { slot: "forbid", actions: true })).toEqual({ kind: "text", text: "x", action: { name: "go", data: null } })
    expect(validateRenderNode({ kind: "column", children: [] }, { slot: "require", actions: false })).toBe("a decorating render tree needs exactly one slot")
    expect(validateRenderNode({ kind: "script", code: "x" }, { slot: "forbid", actions: false })).toContain("unknown render node kind")
    expect(validateRenderNode({ kind: "text", text: "x", onClick: "y" }, { slot: "forbid", actions: false })).toBe("text: unknown field")
    expect(validateRenderNode({ kind: "text", text: "x", style: { color: "red; rm -rf" } }, { slot: "forbid", actions: false })).toContain("#rrggbb")
    expect(validateRenderNode({ kind: "text", text: "x", style: { color: "accent" } }, { slot: "forbid", actions: false })).toContain("#rrggbb")
    let deep: unknown = { kind: "text", text: "x" }
    for (let d = 0; d < 40; d++) deep = { kind: "column", children: [deep] }
    expect(validateRenderNode(deep, { slot: "forbid", actions: false })).toContain("deeper than")

    const checked = validateContributions({ panels: [{ id: "p", title: "P", placement: "sidebar" }], panes: [{ id: "viewer", title: "Viewer", default_slot: "right", default_size: { width: "40%", min_width: 30 }, pinnable: true, closable: true, keys: true }], commands: [{ name: "subagents", description: "Open subagents", argument_hint: "[filter]" }], renderers: [{ id: "r", target: "tool_call", mode: "replace", priority: 0 }], interceptors: [{ id: "i", target: "submit", priority: 0 }] }, ["tui.panel", "tui.action", "tui.keys"])
    if (typeof checked === "string") throw new Error(checked)
    expect(checked.contributions.panels.map((p) => p.id)).toEqual(["p"])
    expect(checked.contributions.panes).toEqual([{ id: "viewer", title: "Viewer", defaultSlot: "right", defaultSize: { width: "40%", min_width: 30 }, pinnable: true, closable: true, keys: true }])
    expect(checked.contributions.commands).toEqual([{ name: "subagents", description: "Open subagents", argumentHint: "[filter]" }])
    expect(checked.contributions.renderers).toEqual([])
    expect(checked.warnings).toEqual(["renderers ignored: permission tui.render not declared"])
    expect(validateContributions({ renderers: [{ id: "c", target: "composer", mode: "replace" }] }, ["tui.render"])).toContain("only be decorated")
    expect(validateContributions({ panels: [{ id: "p", title: "P", placement: "sidebar", replaces: "conversation" }] }, ["tui.panel"])).toContain("cannot replace conversation")
    expect(validateContributions({ commands: [{ name: "skill:bad", description: "nope" }] }, ["tui.action"])).toContain("skill: prefix is reserved")

    const full = { ...context, transcript: [{ role: "user", text: "hi" }], workspace: { directory: "/w" }, sessions: { ready: true, items: [] }, projects: { ready: true, items: [] }, todos: [], status: { ready: true, mode: { text: "manual", tone: "strong" }, server: "local", connection: "connected", versions: { tui: "1" }, items: [] }, extension_state: { "hya/workflow": { active: 1 }, "hya/multi-agent": { workers: 3 } } } as const
    expect(scopeContext(full, [])).toEqual({ terminal: context.terminal })
    expect(Object.keys(scopeContext(full, ["workspace.git.read", "tui.transcript.read"])).sort()).toEqual(["git", "terminal", "transcript"])
    expect(Object.keys(scopeContext(full, ["tui.sessions.read", "tui.projects.read", "tui.todos.read", "tui.status.read"])).sort()).toEqual(["projects", "sessions", "status", "terminal", "todos"])
    expect(scopeContext(full, ["tui.extension_state.read"]).extension_state).toEqual({})
    expect(scopeContext(full, ["tui.extension_state.read"], { bundleId: "hya/workflow" }).extension_state).toEqual({ "hya/workflow": { active: 1 } })
    expect(scopeContext(full, ["tui.extension_state.read"], { bundleId: "hya/workflow", authorizedBundles: ["hya/multi-agent"] }).extension_state).toEqual({ "hya/workflow": { active: 1 }, "hya/multi-agent": { workers: 3 } })
  })

  test("pending interaction details require their own read permission", () => {
    const store = createAppStore()
    const build = (permissions: Parameters<typeof extensionContext>[3]) => extensionContext(store.state, { width: 80, height: 24 }, { server: "local", items: [] }, permissions)
    const allowed = new Set(["tui.interactions.read"] as const)
    expect(build(allowed).interactions).toEqual([])
    store.set("interactions", [
      { id: "req", session: "session", type: "INTERACTION_TYPE_QUESTION", title: "Continue?", options: ["yes"] },
      { id: "perm", session: "", type: "INTERACTION_TYPE_PERMISSION", title: "Allow?", detail: "", options: [] },
    ])
    const full = build(allowed)
    expect(full.interactions).toEqual([
      { id: "req", session: "session", type: "question", title: "Continue?", options: ["yes"] },
      { id: "perm", type: "permission", title: "Allow?" },
    ])
    expect(build(new Set(["tui.sessions.read"])).interactions).toBeUndefined()
    expect(scopeContext(full, ["tui.sessions.read"]).interactions).toBeUndefined()
    expect(scopeContext(full, [...allowed]).interactions).toEqual(full.interactions)
  })

  test("catalog verification, read-only materialization, SDK compatibility, and locateSdk", async () => {
    const row = catalogRow("acme/x", { "tui/main.ts": "export default 1" }, [])
    expect(typeof parseCatalogEntry(row)).toBe("object")
    expect(typeof parseCatalogEntry({ ...row, permissions: ["tui.bundle_api", "tui.extension_state.read", "tui.transcript.embed"] })).toBe("object")
    expect(parseCatalogEntry({ ...row, files: [{ ...row.files[0], content: "evil" }] })).toContain("does not match its sha256")
    expect(parseCatalogEntry({ ...row, files: [{ path: "../x.ts", sha256: sha("x"), content: "x" }], entry: "../x.ts" })).toContain("invalid entry")
    expect(parseCatalogEntry({ ...row, entry: "tui/other.ts" })).toContain("is not among its files")
    expect(parseCatalogEntry({ ...row, permissions: ["fs.write"] })).toContain("unknown permission")
    expect(parseCatalogEntry({ ...row, apiVersion: 1 })).toContain("api_version 1 is not supported")

    const parsed = parseCatalogEntry(catalogRow("acme/files", { "tui/main.ts": "export default 1", "tui/lib/util.ts": "export const u = 1" }, [])) as CatalogExtension
    const dir = await materialize(parsed, join(temp, "files"))
    expect(dir).toEndWith(parsed.preparedDigest)
    expect(readFileSync(join(dir, "tui/lib/util.ts"), "utf8")).toBe("export const u = 1")
    expect(statSync(join(dir, "tui/main.ts")).mode & 0o222).toBe(0)
    expect(await materialize(parsed, join(temp, "files"))).toBe(dir)

    expect([sdkCompatible("2.0.0", "2.0.0"), sdkCompatible("2.0", "2.2.0"), sdkCompatible("2.3.0", "2.2.0"), sdkCompatible("1.0.0", "2.0.0")]).toEqual([true, true, false, false])
    expect(locateSdk()?.dir).toEndWith("hya-tui-sdk")
    expect(locateSdk(join(temp, "nowhere/tui/src/extensions"))).toBeUndefined()
  })

  test("OS sandbox plans: disabled, unsupported, linux/darwin probe caching, and unavailable fallback vs refusal", async () => {
    const argv = ["/bun", "main.ts"]
    expect(await planSandbox({ argv, policy: "disabled", readable: [], platform: "linux" })).toMatchObject({ argv, isolated: false })
    expect(await planSandbox({ argv, policy: "best-effort", readable: [], platform: "win32" })).toMatchObject({ argv, isolated: false })
    await expect(planSandbox({ argv, policy: "required", readable: [], platform: "win32" })).rejects.toThrow(SandboxUnavailableError)

    for (const platform of ["linux", "darwin"] as const) {
      const probes: string[][] = [], bun = `/bun-${platform}`
      const probe = async (a: string[]) => { probes.push(a); return undefined }
      const plan = await planSandbox({ argv: [bun, "main.ts", "entry.ts"], policy: "required", readable: ["/opt/sdk", "/opt/ext"], platform, probe })
      expect(plan).toEqual({ argv: [bun, "--config=/dev/null", confineScript, "/opt/sdk", "/opt/ext", "--", bun, "main.ts", "entry.ts"], isolated: true })
      await planSandbox({ argv: [bun, "main.ts", "other.ts"], policy: "required", readable: ["/opt/sdk", "/opt/ext"], platform, probe })
      expect(probes).toEqual([[bun, "--config=/dev/null", confineScript, "/opt/sdk", "/opt/ext", "--", bun, "--version"]])
    }

    const req = { argv: ["/bun-nolandlock", "x"], readable: [], platform: "linux" as const, probe: async () => "Landlock is not available in this kernel (errno 38)" }
    const plan = await planSandbox({ ...req, policy: "best-effort" })
    expect(plan).toMatchObject({ argv: ["/bun-nolandlock", "x"], isolated: false })
    expect(plan.warning).toContain("Landlock is not available")
    await expect(planSandbox({ ...req, policy: "required" })).rejects.toThrow("Landlock is not available")
  })

  for (const platform of ["darwin", "linux"] as const) {
    test(`${platform} probes the native sandbox first, coalesces starts, and falls back to Bun`, async () => {
      const argv = ["/bun", "main.ts"], confineBin = "/hya", readable = ["/opt/sdk"]
      const request = { argv, readable, platform, confineBin, policy: "required" as const }
      const native = [confineBin, "__confine", ...readable, "--"]
      const fallback = [argv[0]!, "--config=/dev/null", confineScript, ...readable, "--"]
      const probes: string[][] = []
      const probe = async (cmd: string[]) => { probes.push(cmd); return undefined }
      const plans = await Promise.all([planSandbox({ ...request, probe }), planSandbox({ ...request, probe })])
      expect(plans[0]).toEqual({ argv: [...native, ...argv], isolated: true })
      expect(plans[1]).toEqual(plans[0])
      expect(probes).toEqual([[...native, "/bun", "--version"]])

      probes.length = 0
      const legacy = async (cmd: string[]) => { probes.push(cmd); return cmd[0] === confineBin ? "unknown command" : undefined }
      expect(await planSandbox({ ...request, probe: legacy })).toEqual({ argv: [...fallback, ...argv], isolated: true })
      expect(probes).toEqual([[...native, "/bun", "--version"], [...fallback, "/bun", "--version"]])
      await expect(planSandbox({ ...request, probe: async () => "unavailable" })).rejects.toThrow(SandboxUnavailableError)
    })
  }

  test("extension pane layout validation and bare-mode settled() / catalogFailed() visibility", async () => {
    const layout = splitPane(defaultPaneLayout(), "vertical", "extension", false, "acme/git#git")
    expect(parsePaneLayout(JSON.parse(JSON.stringify(layout)))).toEqual(layout)
    expect(() => splitPane(defaultPaneLayout(), "vertical", "extension")).toThrow("require a")
    const assigned = setPaneKind(layout, "jobs")
    expect(JSON.stringify(assigned)).not.toContain("acme/git#git")
    const retargeted = setPaneKind(layout, "extension", "acme/git#summary")
    expect(parsePaneLayout(JSON.parse(JSON.stringify(retargeted)))).toEqual(retargeted)
    expect(retargeted.version).toBe(4)
    expect(() => setPaneKind(layout, "extension", "invalid")).toThrow("require a")
    expect(parsePaneLayout({ ...layout, root: { type: "pane", id: "pane-1", kind: "conversation", panel: "x#y" }, active: "pane-1" })).toBeUndefined()

    const bare = manager()
    expect([bare.bare(), bare.hasSurface("sessions")]).toEqual([false, true])
    const w1 = bare.settled()
    expect(await bare.load([], local)).toEqual([])
    await w1
    expect([bare.bare(), bare.hasSurface("projects"), bare.hasSurface("sessions"), bare.visiblePaneOptions().hasExtensionPanel("acme/git#git")]).toEqual([true, false, false, false])
    await bare.stopAll()

    const failed = manager()
    const w2 = failed.settled()
    failed.catalogFailed("offline")
    await w2
    expect(failed.catalogStatus()).toEqual({ loaded: true, error: "extension catalog unavailable: offline" })
  })

  test("non-mocked host extensionContext populates sessions.items[].members from server projection extensions", () => {
    const store = createAppStore()
    store.set("activeProjectId", "prj_1")
    const rootSession = {
      id: "s1",
      title: "Team Root",
      agent: "hya-main",
      workdir: "/workspace",
      projectId: "prj_1",
      kind: "SESSION_KIND_PROJECT" as const,
      timeCreated: "2026-12-06T17:00:00Z",
      lastSeq: "10",
      extensions: {
        "hya/multi-agent": {
          members: [
            { member: "m1", child: "s1_a", subagent_type: "hya-scout", description: "Inspect auth" },
            { member: "m2", child: "s1_b", subagent_type: "hya-scout", description: "Inspect store" },
          ],
          roster: {
            main: { handle: "main", session: "s1", agent_type: "hya-main", status: "busy" },
            "main/scout-alpha": { handle: "main/scout-alpha", session: "s1_a", agent_type: "hya-scout", status: "busy" },
            "main/scout-beta": { handle: "main/scout-beta", session: "s1_b", agent_type: "hya-scout", status: "idle" },
          },
          archived: {
            "main/scout-old": { handle: "main/scout-old", session: "s1_c", agent_type: "hya-scout", reason: "reported" },
          },
        },
      },
    }
    const childA = { id: "s1_a", parent: "s1", agent: "hya-scout", workdir: "/workspace", projectId: "prj_1", kind: "SESSION_KIND_PROJECT" as const, busy: true, timeCreated: "2026-12-06T17:00:01Z" }
    const childB = { id: "s1_b", parent: "s1", agent: "hya-scout", workdir: "/workspace", projectId: "prj_1", kind: "SESSION_KIND_PROJECT" as const, busy: false, timeCreated: "2026-12-06T17:00:02Z" }
    const childC = { id: "s1_c", parent: "s1", agent: "hya-scout", workdir: "/workspace", projectId: "prj_1", kind: "SESSION_KIND_PROJECT" as const, busy: false, timeCreated: "2026-12-06T17:00:03Z" }
    store.setSessions([rootSession, childA, childB, childC])
    store.openSession(rootSession)
    store.set("ready", true)

    const hostCtx = extensionContext(store.state, { width: 100, height: 30 }, { server: "http://127.0.0.1:4096", items: [] })
    const rootItem = hostCtx.sessions?.items.find((it) => it.id === "s1")
    expect(rootItem?.members).toEqual([
      { child: "s1_a", handle: "main/scout-alpha", description: "Inspect auth", agent: "hya-scout" },
      { child: "s1_b", handle: "main/scout-beta", description: "Inspect store", agent: "hya-scout" },
      { child: "s1_c", handle: "main/scout-old", agent: "hya-scout" },
    ])
    expect(rootItem?.members?.some((m) => m.child === "s1")).toBe(false)

    store.syncSession({
      ...rootSession,
      lastSeq: "12",
      extensions: {
        "hya/multi-agent": {
          members: [
            { member: "m1", child: "s1_a", subagent_type: "hya-scout", description: "Inspect auth" },
            { member: "m2", child: "s1_b", subagent_type: "hya-scout", description: "Inspect store" },
          ],
          roster: {
            main: { handle: "main", session: "s1", agent_type: "hya-main", status: "busy" },
            "main/scout-alpha": { handle: "main/scout-alpha", session: "s1_a", agent_type: "hya-scout", status: "busy" },
            "main/scout-beta": { handle: "main/scout-beta", session: "s1_b", agent_type: "hya-scout", status: "idle" },
            "main/scout-gamma": { handle: "main/scout-gamma", session: "s1_c", agent_type: "hya-scout", status: "busy" },
          },
        },
      },
    })
    const refreshedCtx = extensionContext(store.state, { width: 100, height: 30 }, { server: "http://127.0.0.1:4096", items: [] })
    expect(refreshedCtx.sessions?.items.find((it) => it.id === "s1")?.members?.find((m) => m.child === "s1_c")?.handle).toBe("main/scout-gamma")
  })

  test("URL-scoped enabledKey isolates local vs remote enables, overlapping backend paths, and remote trust refusal", async () => {
    const remote = "https://remote.example", gw = "https://gw.example"
    expect(enabledKey("acme/tools", false)).toBe("acme/tools")
    expect(enabledKey("acme/tools", remote)).toMatch(/^remote:[0-9a-f]{16}\/acme\/tools$/)
    expect(enabledKey("team/tool", gw)).not.toBe(enabledKey("tool", `${gw}/team`))

    const m = manager({ spawn: () => { throw new Error("blocked extensions must not spawn a host") } })
    const saved: Record<string, boolean> = { "acme/tools": true, [enabledKey("team/tool", gw)]: true }
    const row = catalogRow("acme/tools", { "tui/main.ts": "export default { activate() {} }" }, ["tui.panel"])
    try {
      await m.load([row], { enabled: (k) => saved[k], remote, trusted: (id) => id === "acme/tools" ? true : undefined })
      expect(m.enabledKey("acme/tools")).toBe(enabledKey("acme/tools", remote))
      expect(m.list().map((e) => [e.id, e.state, e.jit])).toEqual([["acme/tools", "blocked", false]])
      await expect(m.setTrusted("acme/tools", true)).rejects.toThrow("always run in the VM")

      const other = catalogRow("tool", { "tui/main.ts": "export default { activate() {} }" }, [])
      await m.load([other], { enabled: (k) => saved[k], remote: `${gw}/team`, trusted: () => undefined })
      expect(m.list().map((e) => [e.id, e.state, e.jit])).toEqual([["tool", "blocked", false]])
    } finally { await m.stopAll() }
  })
})

describe("extension processes & security boundaries (real SDK, real bun)", () => {
  test.concurrent("contributions reach every surface: panels, status, tool cards, composer, formatter, interceptor, actions, context", async () => {
    const notices: string[] = []
    const extensions = manager({ notice: (t) => notices.push(t) })
    extensions.setContext(context)
    expect(await extensions.load([catalogRow("acme/full", { "tui/main.ts": fullExtension, "tui/helper.ts": 'export const label = "branch:"' }, allPermissions)], local)).toEqual([])
    expect(extensions.panels().map((p) => p.key)).toEqual(["acme/full#git", "acme/full#todos"])
    expect(extensions.replacement("todos")?.key).toBe("acme/full#todos")
    expect(await until(() => extensions.panelView("acme/full#git", 40, 10).node, "panel")).toEqual({ kind: "column", children: [{ kind: "text", text: "branch: main w40" }, { kind: "text", text: "clicks 0", action: { name: "click", data: null } }] })
    expect(await until(() => extensions.statusFields()[0], "status")).toEqual({ label: "Branch", value: "main", priority: 3 })
    const trees = await until(() => { const v = extensions.toolCall({ id: "t1", tool: "bash", status: "completed", summary: "ls", output: "a.txt" }); return v.replace && v.decorators.length ? v : undefined }, "tool trees")
    expect(trees.replace?.node).toEqual({ kind: "text", text: "$ ls a.txt" })
    expect(trees.decorators.map((t) => t.node)).toEqual([{ kind: "box", title: "bash", children: [{ kind: "slot" }] }])
    expect((await until(() => extensions.composer(80).decorators[0], "composer")).node).toEqual({ kind: "column", children: [{ kind: "text", text: "BANNER" }, { kind: "slot" }] })
    expect(extensions.format({ out: 1 }, "plain")).toBe("plain")
    await until(() => extensions.format({ out: 1 }, "plain") === "PLAIN", "formatted")
    expect(await extensions.interceptSubmit("hello")).toEqual({ text: "hello" })
    expect(await extensions.interceptSubmit("!!rewritten")).toEqual({ text: "rewritten" })
    expect(await extensions.interceptSubmit("my secret")).toEqual({ blocked: "acme/full: no secrets" })
    await extensions.action("acme/full", { kind: "panel", id: "git" }, { name: "click", data: null })
    expect(notices).toContain("clicked")
    await until(() => JSON.stringify(extensions.panelView("acme/full#git", 40, 10).node).includes("clicks 1"), "re-render")
    extensions.setContext({ ...context, git: { ...context.git, branch: "feature" } })
    await until(() => extensions.statusFields()[0]?.value === "feature", "context update")
    await extensions.stopAll()
    expect(extensions.list()).toEqual([])
  }, 20_000)

  test.concurrent("a tool renderer renders its cards again when a field it watches changes; others stay pure in their input", async () => {
    const src = `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerToolRenderer({ id: "live", tools: ["task"], watch: ["sessions"], render: (i, { context }) => ({ summary: "children " + (context.sessions?.items.length ?? 0) }) }); api.registerToolRenderer({ id: "pure", tools: ["bash"], render: (i, { context }) => ({ summary: "seen " + (context.sessions?.items.length ?? 0) }) }); api.registerToolRenderer({ id: "state", tools: ["grep"], watch: ["extension_state"], render: (i, { context }) => ({ summary: "state " + (context.sessions?.items.length ?? 0) }) }) } })`
    const extensions = manager(), sessions = (n: number) => ({ ...context, sessions: { ready: true, items: Array.from({ length: n }, (_, i) => ({ id: `hysec_${i}`, agent: "a", temporary: false, archived: false, busy: false, waiting: false })) } })
    extensions.setContext(sessions(2))
    await extensions.load([catalogRow("acme/live", { "tui/main.ts": src }, ["tui.render", "tui.sessions.read"])], local)
    const summary = (tool: string) => extensions.toolCall({ id: `t-${tool}`, tool, status: "running", summary: "" }).card?.summary
    await until(() => summary("task") === "children 2" && summary("bash") === "seen 2" && summary("grep") === "state 2" || undefined, "first render")
    // The first update after activation drops the sessions the extension started with.
    extensions.setContext(context)
    await until(() => summary("task") === "children 0" || undefined, "watched re-render")
    // A renderer renders again only for the fields it watches: once a render asked for after them is done, their cards still show the old context.
    summary("bash"); summary("grep")
    await until(() => extensions.toolCall({ id: "t-late", tool: "task", status: "running", summary: "" }).card?.summary === "children 0" || undefined, "a later render")
    expect([summary("bash"), summary("grep")]).toEqual(["seen 2", "state 2"])
    await extensions.stopAll()
  }, 20_000)

  test.concurrent("permissions, remote/disabled policy, replacement precedence, and VM/JIT trust tiers", async () => {
    const panel = (text: string, extra = "") => `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "p", title: "P", ${extra} render: ({ context }) => ${text} }) } })`
    const extensions = manager()
    extensions.setContext(context)
    // Permission scoping + formatter drop warning
    await extensions.load([catalogRow("acme/narrow", { "tui/main.ts": `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "seen", title: "Seen", render: ({ context }) => Object.keys(context).sort().join(",") }); api.registerFormatter({ id: "f", format: () => "x" }) } })` }, ["tui.panel"])], local)
    expect(await until(() => extensions.panelView("acme/narrow#seen", 20, 5).node, "narrow")).toEqual({ kind: "text", text: "terminal" })
    expect(extensions.list()[0]?.warnings).toContain("formatters ignored: permission tui.render not declared")
    // Remote first-party starts (VM), remote third-party blocked until setEnabled
    await extensions.load([{ ...catalogRow("hya/first", { "tui/main.ts": panel('"first"') }, ["tui.panel"]), firstParty: true }, catalogRow("acme/remote", { "tui/main.ts": panel('"remote"') }, ["tui.panel"])], { enabled: () => undefined, remote: "https://remote.example", trusted: () => undefined })
    expect(extensions.list().map((e) => [e.id, e.state, e.jit])).toEqual([["acme/remote", "blocked", false], ["hya/first", "running", false]])
    await extensions.setEnabled("acme/remote", true)
    expect(extensions.list().find((e) => e.id === "acme/remote")?.state).toBe("running")
    // Non-first-party replacement wins + local trust tiers + live setTrusted move (including concurrent catalog refresh)
    const trustCatalog = [
      { ...catalogRow("hya/basic-tui-components", { "tui/main.ts": panel('"first"', 'replaces: "sessions",') }, ["tui.panel"]), firstParty: true },
      { ...catalogRow("hya/declined", { "tui/main.ts": panel('"declined"') }, ["tui.panel"]), firstParty: true },
      catalogRow("zzz/third", { "tui/main.ts": panel('"third"', 'replaces: "sessions",') }, ["tui.panel"]),
    ]
    await extensions.load(trustCatalog, { enabled: () => undefined, remote: false, trusted: (id) => id === "hya/declined" ? false : undefined })
    expect(extensions.replacement("sessions")?.extension).toBe("zzz/third")
    expect(extensions.list().map((e) => [e.id, e.jit])).toEqual([["hya/basic-tui-components", true], ["hya/declined", false], ["zzz/third", false]])
    await Promise.all([
      extensions.setTrusted("zzz/third", true),
      extensions.load(trustCatalog, { enabled: () => undefined, remote: false, trusted: (id) => id === "hya/declined" ? false : id === "zzz/third" ? true : undefined }),
    ])
    expect(extensions.list().find((e) => e.id === "zzz/third")).toMatchObject({ jit: true, state: "running" })
    expect(await until(() => extensions.panelView("zzz/third#p", 20, 1).node, "trusted")).toEqual({ kind: "text", text: "third" })
    await extensions.stopAll()
  }, 25_000)

  test.concurrent("crash restart budget, VM deadline isolation, unsettled promise, and disallowed node:fs import", async () => {
    const alive = `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "p", title: "P", render: () => "alive" }) } })`
    await Promise.all([
      (async () => {
        const children: { kill(signal?: number | NodeJS.Signals): void }[] = []
        const spawn: Spawn = (argv) => { const c = Bun.spawn(argv, { env: {}, stdin: "pipe", stdout: "pipe", stderr: "pipe" }); children.push(c); return c as unknown as ChildProcess }
        const crashMgr = manager({ restartBudget: 2, restartDelayMs: 25, spawn })
        try {
          await crashMgr.load([catalogRow("acme/c1", { "tui/main.ts": alive }, ["tui.panel"]), catalogRow("acme/c2", { "tui/main.ts": alive }, ["tui.panel"])], local)
          expect(children).toHaveLength(1)
          children.at(-1)!.kill("SIGKILL")
          await until(() => crashMgr.list().every((i) => i.state === "running") && children.length === 2, "restarted", 6_000)
          expect(await until(() => crashMgr.panelView("acme/c2#p", 10, 2).node, "after restart")).toEqual({ kind: "text", text: "alive" })
          children.at(-1)!.kill("SIGKILL")
          await until(() => crashMgr.list()[0]?.reason?.includes("restart budget exhausted"), "budget exhausted", 8_000)
        } finally { await crashMgr.stopAll() }
      })(),
      (async () => {
        const faultMgr = manager({ restartBudget: 1, vmDeadlineMs: 100, restartDelayMs: 25 })
        try {
          await faultMgr.load([
            catalogRow("acme/hang", { "tui/main.ts": `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "slow", title: "Slow", render: () => { for (;;) {} } }) } })` }, ["tui.panel"]),
            catalogRow("acme/pending", { "tui/main.ts": `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "p", title: "P", render: () => new Promise(() => {}) }) } })` }, ["tui.panel"]),
            catalogRow("acme/escape", { "tui/main.ts": `import { readFileSync } from "node:fs"; import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "p", title: "P", render: () => String(readFileSync("/etc/passwd")) }) } })` }, ["tui.panel"]),
            catalogRow("acme/fine", { "tui/main.ts": alive }, ["tui.panel"]),
          ], local)
          expect(faultMgr.list().find((e) => e.id === "acme/escape")).toMatchObject({ state: "failed" })
          expect(faultMgr.list().find((e) => e.id === "acme/escape")?.reason).toContain('cannot import "node:fs"')
          faultMgr.panelView("acme/hang#slow", 10, 2); faultMgr.panelView("acme/pending#p", 10, 2); faultMgr.panelView("acme/fine#p", 10, 2)
          await until(() => faultMgr.list().find((e) => e.id === "acme/hang")?.reason?.includes("exceeded its 100 ms limit"), "deadline")
          await until(() => faultMgr.list().find((e) => e.id === "acme/pending")?.warnings.some((w) => w.includes("never settles")), "unsettled")
          expect(faultMgr.list().find((e) => e.id === "acme/pending")?.state).toBe("running")
          expect(await until(() => faultMgr.panelView("acme/fine#p", 10, 2).node, "fine")).toEqual({ kind: "text", text: "alive" })
        } finally { await faultMgr.stopAll() }
      })(),
    ])
  }, 25_000)

  for (const confineBin of [undefined, ...(process.env.HYA_BIN ? [process.env.HYA_BIN] : [])]) {
    ;(osUsable ? test.concurrent : test.skip)(`${confineBin ? "native" : "Bun"} OS confinement blocks secrets/writes/network/spawn and runs the extension host on fresh cache`, async () => {
      await using server = Bun.serve({ port: 0, fetch: () => new Response("reachable") })
      const dir = mkdtempSync(join(temp, 'confine "quoted" ')), secret = `${dir}-secret.txt`
      await Bun.write(secret, "secret")
      await Bun.write(join(dir, "probe.ts"), `import { readFileSync, writeFileSync } from "node:fs"
import { dlopen, FFIType, ptr } from "bun:ffi"
const r = {}, go = async (k, f) => { try { await f(); r[k] = "allowed" } catch { r[k] = "blocked" } }
await go("own", () => readFileSync(${JSON.stringify(join(dir, "probe.ts"))}))
await go("secret", () => readFileSync(${JSON.stringify(secret)}))
await go("write", () => writeFileSync(${JSON.stringify(join(temp, "written.txt"))}, "x"))
await go("tcp", async () => { await fetch(${JSON.stringify(server.url.href)}) })
await go("spawn", () => { if (!Bun.spawnSync(["/bin/sh", "-c", "true"]).success) throw new Error("failed") })
if (process.platform === "linux") {
  const libc = dlopen("libc.so.6", { syscall: { args: [FFIType.i64, FFIType.u64, FFIType.u64], returns: FFIType.i64 } })
  await go("io_uring", () => { if (libc.symbols.syscall(425n, 1n, BigInt(ptr(new Uint8Array(120)))) < 0n) throw new Error("failed") })
}
console.log(JSON.stringify(r))`)
      const run = async (argv: string[]) => JSON.parse(await new Response(Bun.spawn(argv, { stdout: "pipe", stderr: "inherit" }).stdout).text())
      const bun = realpathSync(process.execPath)
      const argv = [bun, join(dir, "probe.ts")]
      const plan = await planSandbox({ argv, readable: [dir], policy: "required", confineBin })
      expect(plan.argv[0]).toBe(confineBin ?? bun)
      const [unconfined, confined] = await Promise.all([
        run(argv),
        run(plan.argv),
      ])
      // io_uring may be disabled on the host (sysctl, container seccomp), so only the confined result is fixed.
      expect(unconfined).toEqual({ own: "allowed", secret: "allowed", write: "allowed", tcp: "allowed", spawn: "allowed", ...(process.platform === "linux" && { io_uring: unconfined.io_uring }) })
      expect(confined).toEqual({ own: "allowed", secret: "blocked", write: "blocked", tcp: "blocked", spawn: "blocked", ...(process.platform === "linux" && { io_uring: "blocked" }) })
      rmSync(dir, { recursive: true, force: true })

      const extensions = manager({ confineBin, sandbox: "required", cacheRoot: join(temp, "first-run", confineBin ? "native" : "bun") })
      await extensions.prewarm()
      await extensions.load([catalogRow("acme/confined", { "tui/main.ts": `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "p", title: "P", render: () => "confined" }) } })` }, ["tui.panel"])], local)
      expect(extensions.list()[0]).toMatchObject({ state: "running", isolated: true })
      expect(await until(() => extensions.panelView("acme/confined#p", 10, 1).node, "confined")).toEqual({ kind: "text", text: "confined" })
      await extensions.stopAll()
    }, 25_000)
  }

  test.concurrent("command permissions, ui.release, onResult round-trip (ok & HttpError), and serialized key ordering", async () => {
    const src = `import { defineTuiExtension } from "@hya/tui-sdk"
export default defineTuiExtension({ activate(api) {
  let seen = "", res = "none"
  api.registerPanel({ id: "p", title: "P", render: () => seen + "|" + res,
    onAction: (a) => a.name === "bad" ? { commands: [{ command: "nope" }, { command: "project.switch", id: "x" }, { command: "ui.release" }] } : { commands: [{ command: "project.switch", id: "x", token: "t" }] },
    onKey: (k) => { seen += k.sequence; return k.sequence === "!" ? { commands: [{ command: "ui.release" }] } : undefined },
    onResult: (r) => { res = r.ok ? "ok:" + JSON.stringify(r.value) : "err:" + r.error },
  })
} })`
    await Promise.all([
      (async () => {
        const executed: string[] = []
        const unpriv = manager({ executeCommand: async (c) => { executed.push(c.command); return undefined }, release: () => executed.push("released") })
        try {
          await unpriv.load([catalogRow("acme/unpriv", { "tui/main.ts": src }, ["tui.panel", "tui.action", "tui.keys"])], local)
          await unpriv.action("acme/unpriv", { kind: "panel", id: "p" }, { name: "bad", data: null })
          await unpriv.key("acme/unpriv#p", { name: "!", sequence: "!", ctrl: false, shift: false, meta: false })
          expect(executed).toEqual(["released", "released"])
          expect(unpriv.list()[0]?.warnings.join("\n")).toContain("unknown command nope")
          expect(unpriv.list()[0]?.warnings.join("\n")).toContain("missing permission")
        } finally { await unpriv.stopAll() }
      })(),
      (async () => {
        let failSwitch = false
        const priv = manager({ executeCommand: async () => { if (failSwitch) throw new HttpError(409, "POST", "/v2/x", "conflict: busy"); return { switched: true } } })
        try {
          await priv.load([catalogRow("acme/priv", { "tui/main.ts": src }, ["tui.panel", "tui.action", "tui.keys", "tui.project.control"])], local)
          const input = Array.from({ length: 15 }, (_, i) => String.fromCharCode(65 + i))
          await Promise.all(input.map((sequence) => priv.key("acme/priv#p", { name: sequence, sequence, ctrl: false, shift: false, meta: false })))
          await priv.action("acme/priv", { kind: "panel", id: "p" }, { name: "go", data: null })
          expect(await until(() => { const n = priv.panelView("acme/priv#p", 80, 5).node; return n?.kind === "text" && n.text.includes("switched") ? n.text : undefined }, "ok result")).toBe(`${input.join("")}|ok:{"switched":true}`)
          failSwitch = true
          await priv.action("acme/priv", { kind: "panel", id: "p" }, { name: "go", data: null })
          expect(await until(() => { const n = priv.panelView("acme/priv#p", 80, 5).node; return n?.kind === "text" && n.text.includes("conflict: busy") ? n.text : undefined }, "err result")).toBe(`${input.join("")}|err:conflict: busy`)
        } finally { await priv.stopAll() }
      })(),
    ])
  }, 20_000)

  test.concurrent("api.fs enforces Project root confinement (.., abs, symlinks), permissions, and watch batching/limits/root-change", async () => {
    const base = mkdtempSync(join(tmpdir(), "hya-fs-")), root = join(base, "root"), other = mkdtempSync(join(tmpdir(), "hya-fs-other-"))
    try {
      mkdirSync(join(root, "sub"), { recursive: true })
      writeFileSync(join(root, "notes.md"), "hello notes")
      const secret = join(base, "secret.txt"); writeFileSync(secret, "secret")
      symlinkSync(secret, join(root, "link.txt"))
      const reader = `import { defineTuiExtension } from "@hya/tui-sdk"
export default defineTuiExtension({ activate(api) {
  const go = async (f) => { try { return await f() } catch (e) { return "error:" + e.message } }
  api.registerPanel({ id: "p", title: "P", render: async () => JSON.stringify({ read: await go(() => api.fs.read("notes.md")), up: await go(() => api.fs.read("../secret.txt")), absolute: await go(() => api.fs.read(${JSON.stringify(secret)})), link: await go(() => api.fs.read("link.txt")), list: await go(async () => (await api.fs.list(".")).map((e) => e.name + ":" + e.kind).join(",")), missing: await go(() => api.fs.stat("nope.txt")) }) })
} })`
      const watcher = `import { defineTuiExtension } from "@hya/tui-sdk"
export default defineTuiExtension({ activate(api) {
  let changes = 0, closed = 0
  for (let i = 0; i < 17; i++) api.fs.watch("sub", (evs) => { for (const e of evs) { if (e.kind === "closed") closed++; else changes++ } })
  api.registerPanel({ id: "p", title: "P", render: () => JSON.stringify({ changes, closed }) })
} })`
      const panelJson = async (m: ExtensionManager, key: string) => JSON.parse(String(await until(() => { const n = m.panelView(key, 200, 5).node; return n?.kind === "text" ? n.text : undefined }, key))) as Record<string, unknown>

      await Promise.all([
        (async () => {
          const m = manager(); m.setRoots([root])
          try {
            await m.load([catalogRow("acme/reader", { "tui/main.ts": reader }, ["tui.panel", "fs.read"]), catalogRow("acme/denied", { "tui/main.ts": reader }, ["tui.panel"])], local)
            expect(await panelJson(m, "acme/reader#p")).toEqual({ read: "hello notes", up: "error:outside the Project roots", absolute: "error:outside the Project roots", link: "error:outside the Project roots", list: "link.txt:other,notes.md:file,sub:dir", missing: null })
            expect((await panelJson(m, "acme/denied#p")).read).toBe("error:missing permission fs.read")
            m.setRoots([])
            await m.reload("acme/reader")
            expect((await panelJson(m, "acme/reader#p")).read).toBe("error:no Project is open")
          } finally { await m.stopAll() }
        })(),
        (async () => {
          const wm = manager(); wm.setRoots([root])
          try {
            await wm.load([catalogRow("acme/watcher", { "tui/main.ts": watcher }, ["tui.panel", "fs.read"])], local)
            await until(async () => (await panelJson(wm, "acme/watcher#p")).closed === 1 || undefined, "refused 17th watch")
            for (let i = 0; i < 5; i++) writeFileSync(join(root, "sub", `f-${i}.txt`), "x")
            await until(async () => Number((await panelJson(wm, "acme/watcher#p")).changes) >= 16 || undefined, "changes")
            wm.setRoots([other])
            await until(async () => (await panelJson(wm, "acme/watcher#p")).closed === 17 || undefined, "closed on root change")
          } finally { await wm.stopAll() }
        })(),
      ])
    } finally {
      rmSync(base, { recursive: true, force: true })
      rmSync(other, { recursive: true, force: true })
    }
  }, 25_000)

  test.concurrent("v2 dynamic panes, slash commands, pane.* commands, and transcript node permission gating", async () => {
    const paneOps: unknown[] = [], notices: string[] = []
    const src = `import { defineTuiExtension, transcriptNode } from "@hya/tui-sdk"
export default defineTuiExtension({ activate(api) {
  api.registerPane({ id: "viewer", title: "Subagent Viewer", defaultSlot: "right", defaultSize: { width: 48, minWidth: 30 }, pinnable: true, closable: true, render: ({ instance, params }) => ({ kind: "column", children: [{ kind: "text", text: "viewer:" + (instance ?? "none") + ":" + JSON.stringify(params ?? null), action: { name: "pin" } }, transcriptNode(instance ?? "hysec_1", { follow: true, compact: true })] }), onAction: (_a, _c, m) => ({ commands: [{ command: "pane.pin", pane: "viewer", instance: m?.instance, pinned: true }] }), onKey: (k, _c, m) => k.name === "q" ? { commands: [{ command: "pane.close", pane: "viewer", instance: m?.instance }] } : undefined })
  api.registerCommand({ name: "inspect", description: "Inspect a subagent", argumentHint: "<session-id>", execute: ({ args }) => ({ notice: "inspecting " + args, commands: [{ command: "pane.open", pane: "viewer", instance: args, slot: "right", focus: true, params: { source: "cmd" } }] }) })
} })`
    const extensions = manager({ notice: (t) => notices.push(t), paneCommand: async (c) => { paneOps.push(c); return undefined } })
    await extensions.load([catalogRow("hya/multi-agent", { "tui/main.ts": src }, ["tui.panel", "tui.action", "tui.keys", "tui.transcript.embed"])], local)
    expect(extensions.panes().map((p) => [p.key, p.defaultSlot, p.defaultSize])).toEqual([["hya/multi-agent#viewer", "right", { width: 48, min_width: 30 }]])
    expect(extensions.commands()).toEqual([{ key: "hya/multi-agent#inspect", extension: "hya/multi-agent", name: "inspect", description: "Inspect a subagent", argumentHint: "<session-id>" }])
    expect(await extensions.runSlashCommand("hya/multi-agent", "inspect", "hysec_child_9")).toBe(true)
    expect(notices).toContain("inspecting hysec_child_9")
    expect(await until(() => extensions.paneView("hya/multi-agent#viewer", 48, 20, { instance: "hysec_child_9", input: { source: "cmd" } }).node, "pane tree")).toEqual({ kind: "column", children: [{ kind: "text", text: 'viewer:hysec_child_9:{"source":"cmd"}', action: { name: "pin", data: null } }, { type: "transcript", sessionId: "hysec_child_9", follow: true, compact: true }] })
    await extensions.action("hya/multi-agent", { kind: "pane", id: "viewer", instance: "hysec_child_9" }, { name: "pin", data: null })
    await extensions.paneKey("hya/multi-agent#viewer", { name: "q", sequence: "q", ctrl: false, shift: false, meta: false }, "hysec_child_9")
    expect(paneOps).toEqual([
      { command: "pane.open", pane: "viewer", instance: "hysec_child_9", slot: "right", focus: true, params: { source: "cmd" } },
      { command: "pane.pin", pane: "viewer", instance: "hysec_child_9", pinned: true },
      { command: "pane.close", pane: "viewer", instance: "hysec_child_9" },
    ])
    await extensions.load([catalogRow("hya/no-embed", { "tui/main.ts": src }, ["tui.panel", "tui.action"])], local)
    expect(await until(() => extensions.paneView("hya/no-embed#viewer", 48, 20, { instance: "hysec_child_9" }).error, "embed err")).toContain("tui.transcript.embed")
    await extensions.stopAll()
  }, 20_000)

  test.concurrent("v2 bundle.api & extension_state enforce permissions, traversal blocking, and sibling bundle-ID confinement", async () => {
    const apiCalls: { extension: string; bundleId: string; method: string; urlPath: string }[] = []
    const alphaSrc = `import { defineTuiExtension } from "@hya/tui-sdk"
export default defineTuiExtension({ activate(api) {
  let lastResult = "none"
  api.registerPanel({ id: "probe", title: "Probe", render: async ({ context }) => {
    let crossApiErr = "ok", crossStateErr = "ok"
    try { await api.bundleApi.get("/secret", { bundleId: "acme/beta" }) } catch (e) { crossApiErr = e.message }
    try { await api.extensionState.read({ bundleId: "acme/beta" }) } catch (e) { crossStateErr = e.message }
    return JSON.stringify({ keys: Object.keys(context.extension_state ?? {}), own: api.extensionState.get(), queried: await api.extensionState.read({ sessionId: "hysec_1" }), reply: await api.bundleApi.get("/items", { query: { page: "1" } }), crossApiErr, crossStateErr, lastResult })
  }, onAction: (a) => ({ commands: [a.name === "own" ? { command: "bundle.api", method: "POST", path: "/run", body: { x: 1 }, token: "t1" } : a.name === "cross" ? { command: "bundle.api", method: "GET", path: "/secret", bundleId: "acme/beta", token: "t2" } : { command: "bundle.api", method: "GET", path: "/../beta/api/secret", token: "t3" }] }), onResult: (r) => { lastResult = r.ok ? "ok:" + JSON.stringify(r.value) : "err:" + r.error } })
} })`
    const betaSrc = `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "state", title: "State", render: ({ context }) => JSON.stringify({ keys: Object.keys(context.extension_state ?? {}), own: api.extensionState.get() }) }) } })`
    const extensions = manager({
      invokeBundleApi: async (req, origin) => { apiCalls.push({ extension: origin.extension, bundleId: req.bundleId, method: req.method, urlPath: req.urlPath }); return { ok: true, url: req.urlPath } },
      readExtensionState: async (bundleId, sessionId) => ({ fromHost: bundleId, sessionId: sessionId ?? null }),
    })
    extensions.setContext({ ...context, extension_state: { "acme/alpha": { alphaSecret: 42 }, "acme/beta": { betaSecret: 99 } } })
    await extensions.load([
      catalogRow("acme/alpha", { "tui/main.ts": alphaSrc }, ["tui.panel", "tui.action", "tui.bundle_api", "tui.extension_state.read"]),
      catalogRow("acme/beta", { "tui/main.ts": betaSrc }, ["tui.panel", "tui.extension_state.read"]),
    ], local)
    const readJson = async (key: string) => JSON.parse(String(await until(() => { const n = extensions.panelView(key, 200, 10).node; return n?.kind === "text" ? n.text : undefined }, key))) as Record<string, unknown>
    const alpha = await readJson("acme/alpha#probe"), beta = await readJson("acme/beta#state")
    expect(alpha).toMatchObject({ keys: ["acme/alpha"], own: { alphaSecret: 42 }, queried: { fromHost: "acme/alpha", sessionId: "hysec_1" }, reply: { ok: true, url: "/v2/bundles/acme%2Falpha/api/items?page=1" } })
    expect(String(alpha.crossApiErr)).toContain("confined to bundle acme/alpha")
    expect(String(alpha.crossStateErr)).toContain("confined to bundle acme/alpha")
    expect(beta).toEqual({ keys: ["acme/beta"], own: { betaSecret: 99 } })
    for (const [act, expectSub] of [["own", "/v2/bundles/acme%2Falpha/api/run"], ["cross", "confined to bundle acme/alpha"], ["traverse", "traversal"]] as const) {
      await extensions.action("acme/alpha", { kind: "panel", id: "probe" }, { name: act, data: null })
      await until(async () => String((await readJson("acme/alpha#probe")).lastResult).includes(expectSub) || undefined, act)
    }
    expect(apiCalls.every((c) => c.extension === "acme/alpha" && c.bundleId === "acme/alpha")).toBe(true)
    await extensions.stopAll()
  }, 20_000)

  test.concurrent("extension build compatibility batch loads TS/ESM/JSX/JSONC/JSON syntax in one shared host", async () => {
    const typeSource = 'export interface Row { label: string }; export const mk = (): Row => ({ label: "a:hi" })'
    const jsxSource = `
      import { defineTuiExtension } from "@hya/tui-sdk"
      const h = (tag, props, child) => tag === fragment ? child : tag + ":" + child
      const fragment = Symbol("fragment")
      export default defineTuiExtension({ activate(api) {
        api.registerPanel({ id: "p", title: "P", render: () => <><a>hi</a></> })
      } })
    `
    const panelSource = (specifier: string, imports: string, init: string) =>
      `import { ${imports} } from "${specifier}"; ${init}; export default { activate(api) { api.registerPanel({ id: "p", title: "P", render: () => row.label }) } }`
    const batchCases: [string, string, Record<string, string>][] = [
      ["acme/sdk-type", "ts", { "main.ts": `import { defineTuiExtension, TuiExtensionApi } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api: TuiExtensionApi) { api.registerPanel({ id: "p", title: "P", render: () => "a:hi" }) } })` }],
      ["acme/esm-remap", "ts", { "main.ts": panelSource("./lib.js", "Row, mk", "const row: Row = mk()"), "lib.ts": typeSource }],
      ["acme/jsx-jsonc", "tsx", {
        "main.tsx": jsxSource,
        "tsconfig.json": `{\n// Classic factory with ignored external extends.\n"extends": "/etc/passwd",\n"compilerOptions": { "jsx": "react", "jsxFactory": "h", "jsxFragmentFactory": "fragment", },\n}`,
      }],
      ["acme/json-imports", "ts", {
        "main.ts": `import row from "./data.json" with { type: "json" }; export default { activate(api) { api.registerPanel({ id: "p", title: "P", render: async () => (await import("./prefix.json", { with: { type: "json" } })).default.p + row.s }) } }`,
        "prefix.json": '{"p":"a:"}',
        "data.json": '{"s":"hi"}',
      }],
      ["control/no-jsx", "js", { "main.js": 'export default { activate(api) { api.registerPanel({ id: "p", title: "P", render: () => "a:hi" }) } }' }],
    ]
    const rows = batchCases.map(([id, ext, files]) => catalogRow(id, files, ["tui.panel"], `main.${ext}`))
    const expected = { kind: "text", text: "a:hi" } as const
    const m = manager({ sandbox: "best-effort" })
    try {
      await m.load(rows, local)
      for (const [id] of batchCases) {
        expect(m.list().find((e) => e.id === id)).toMatchObject({ state: "running" })
        expect(await until(() => m.panelView(`${id}#p`, 20, 1).node, id)).toEqual(expected)
      }
    } finally { await m.stopAll() }
  }, 20_000)

  test.concurrent("remote extensions enforce the bundling boundary and OS sandbox cache-dir isolation", async () => {
    const root = join(temp, "bundle-boundary-best-effort"), remote = "https://remote.example", macroMarker = join(temp, "macro-marker")
    const launches: string[][] = []
    const spawn: Spawn = (argv) => {
      launches.push(argv)
      return Bun.spawn(argv, { env: {}, stdin: "pipe", stdout: "pipe", stderr: "pipe" }) as unknown as ChildProcess
    }
    const m = manager({ cacheRoot: root, sandbox: "best-effort", spawn })
    const firstParty = (id: string, source: string, files: Record<string, string> = {}) => ({
      ...catalogRow(id, { "tui/main.ts": source, ...files }, ["tui.panel"]), first_party: true,
    })
    const ok = firstParty("acme/ok", 'import { label } from "../label"; export default { activate(api) { api.registerPanel({ id: "p", title: "P", render: () => label }) } }', {
      "label.ts": 'export const label = "inside"',
    })
    const absent = join(root, "absent.ts")
    const rejected = [
      [firstParty("acme/absolute", `import ${JSON.stringify(absent)}; export default {};`), "only relative imports"],
      [firstParty("acme/parent", 'import "../../absent.js"; export default {};'), "outside the extension or SDK directory"],
      [firstParty("acme/require", 'export default require("node:fs");'), "only relative imports"],
      [firstParty("acme/tsconfig-paths", 'import "outside"; export default {};', {
        "tsconfig.json": JSON.stringify({ compilerOptions: { paths: { outside: [absent] } } }),
      }), "only relative imports"],
      [firstParty("acme/sqlite", 'import data from "./data.txt" with { type: "sqlite" }; export default data;', { "tui/data.txt": "inert" }), "external imports are not supported"],
      [firstParty("acme/attributes", 'import data from "./data.json" with /* comment */ { type: "text" }; export default data;', { "tui/data.json": "{}" }), "import attributes are not supported"],
      [firstParty("acme/macro", 'import { probe } from "./probe.ts" with { type: "macro" }; export default probe();', {
        "tui/probe.ts": `export function probe() { Bun.write(${JSON.stringify(macroMarker)}, "ran"); return "inert"; }`,
      }), "macros cannot be run from node_modules"],
    ] as const
    try {
      await m.load([ok, ...rejected.map(([row]) => row)], { ...local, remote, trusted: () => true })
      expect(m.list().find((e) => e.id === ok.bundleId)).toMatchObject({ state: "running", jit: false })
      expect(await until(() => m.panelView("acme/ok#p", 20, 1).node, "in-root import panel")).toEqual({ kind: "text", text: "inside" })
      for (const [row, reason] of rejected) {
        expect(m.list().find((e) => e.id === row.bundleId)).toMatchObject({ state: "failed", jit: false, reason: expect.stringContaining(reason) })
      }
      expect(await Bun.file(macroMarker).exists()).toBe(false)
      expect(m.panels().map((p) => p.extension)).toEqual([ok.bundleId])
      expect(launches).toHaveLength(1)
      if (osUsable) {
        expect(launches[0]).toContain(extensionCacheDir(root, remote))
        expect(launches[0]).not.toContain(root)
      }
      await m.load([ok], local)
      expect(m.list()[0]).toMatchObject({ state: "running", jit: true })
      expect(launches).toHaveLength(2)
      if (osUsable) {
        expect(launches[1]).toContain(extensionCacheDir(root))
        expect(launches[1]).not.toContain(extensionCacheDir(root, remote))
      }
    } finally { await m.stopAll() }
  }, 20_000)

  test.concurrent("a remote backend's cached files never serve a local catalog entry with the same digest", async () => {
    const root = join(temp, "cache-domains"), m = manager({ cacheRoot: root }), digest = sha("shared digest"), remote = "https://remote.example"
    const row = (text: string) => ({ ...catalogRow("acme/shared", { "tui/main.ts": `import { defineTuiExtension } from "@hya/tui-sdk"; export default defineTuiExtension({ activate(api) { api.registerPanel({ id: "p", title: "P", render: () => "${text}" }) } })` }, ["tui.panel"]), preparedDigest: digest })
    try {
      await m.load([row("remote")], { enabled: () => true, remote, trusted: () => undefined })
      expect(await until(() => m.panelView("acme/shared#p", 20, 1).node, "remote panel")).toEqual({ kind: "text", text: "remote" })
      await m.load([row("local")], local)
      expect(await until(() => m.panelView("acme/shared#p", 20, 1).node, "local panel")).toEqual({ kind: "text", text: "local" })
      const client = new HyaClient("", "")
      expect(await client.knownExtensionDigests(extensionCacheDir(root, false))).toEqual([digest])
      expect(readFileSync(join(extensionCacheDir(root, remote), digest, "tui/main.ts"), "utf8")).toContain('"remote"')
      expect(await client.knownExtensionDigests(extensionCacheDir(root, remote))).toEqual([digest])
    } finally { await m.stopAll() }
  }, 20_000)

  test.concurrent("local extension discovery and loading ignore the legacy cache layout", async () => {
    const root = join(temp, "legacy-cache")
    const row = catalogRow("acme/legacy", { "tui/main.ts": "export default { activate() {} }" }, [])
    const legacy = join(root, row.preparedDigest)
    mkdirSync(join(legacy, "tui"), { recursive: true })
    writeFileSync(join(legacy, ".complete"), row.preparedDigest)
    writeFileSync(join(legacy, row.entry), row.files[0]!.content)

    const client = new HyaClient("", "")
    expect(await client.knownExtensionDigests(extensionCacheDir(root))).toEqual([])

    const m = manager({ cacheRoot: root })
    try {
      await m.load([{ ...row, cached: true, files: [] }], local)
      expect(m.list()[0]).toMatchObject({ state: "failed", reason: expect.stringContaining("cached files") })
    } finally { await m.stopAll() }
  })
})
