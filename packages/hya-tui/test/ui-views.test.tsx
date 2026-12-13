import { afterEach, describe, expect, spyOn, test } from "bun:test"
import { existsSync, readFileSync } from "node:fs"
import { extensionManager } from "../src/extensions/manager"
import { builtinTuiCatalogEntry, renderApp, type RenderedApp } from "./support/appHarness"

let app: RenderedApp | undefined
afterEach(async () => { await app?.dispose(); app = undefined })

async function runCmd(rendered: RenderedApp, text: string) {
  rendered.controller.ui.command?.open(text)
  await rendered.render()
  await rendered.press("RETURN")
  await rendered.waitForGone("Commands")
}

describe("UI ListDetail views (all 7 views)", () => {
  test("Providers view (/key): lists providers, opens detail models, and opens add-provider form", async () => {
    app = await renderApp({
      seed: {
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/key")
    await app.waitForText("Providers")
    expect(app.frame()).toContain("fake")
    await app.press("a")
    await app.waitForText("Add provider")
    await app.press("ESCAPE")
    await app.press("RETURN")
    await app.waitForText("Providers › fake")
    await app.press("ESCAPE")
    await app.press("ESCAPE")
    await app.waitForGone("Providers")
  })

  test("MCP view (/mcp): lists servers, opens tools detail, and closes with Esc", async () => {
    app = await renderApp({
      seed: {
        mcpServers: [{ name: "docs", state: "MCP_SERVER_STATE_CONNECTED", tools: ["mcp__docs__search", "mcp__docs__fetch"] }],
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/mcp")
    await app.waitForText("MCP servers")
    expect(app.frame()).toContain("docs")
    await app.press("RETURN")
    await app.waitForText("MCP › docs")
    expect(app.frame()).toContain("search")
    await app.press("ESCAPE")
    await app.press("ESCAPE")
    await app.waitForGone("MCP servers")
  })

  test("Skills view (/skills): lists skills, opens body detail, and inserts /skill:<name> via u", async () => {
    app = await renderApp({
      seed: {
        skills: [{ name: "review", description: "Code review checklist", source: "workspace", location: "/workspace/.hya/skills/review/SKILL.md", content: "# Review\nCheck tests first." }],
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/skills")
    await app.waitForText("Skills")
    expect(app.frame()).toContain("review")
    await app.press("RETURN")
    await app.waitForText("Check tests first.")
    await app.press("u")
    await app.waitForGone("Skills › review")
    expect(app.frame()).toContain("/skill:review")
  })

  test("Bundles view (/bundles): lists bundles, shows details, and opens install popup", async () => {
    app = await renderApp({
      seed: {
        bundles: [{ id: "hya/demo", version: "1.2.3", scope: "user", state: "inactive", error: "missing hya/network", enabled: true, removable: true, description: "Demo bundle" }],
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/bundles")
    await app.waitForText("Bundles")
    expect(app.frame()).toContain("hya/demo")
    expect(app.frame()).toContain("inactive")
    await app.press("i")
    await app.waitForText(".hyabundle")
    await app.press("ESCAPE")
    await app.press("RETURN")
    await app.waitForText("Demo bundle")
    expect(app.frame()).toContain("Error: missing hya/network")
    await app.press("ESCAPE")
    await app.press("ESCAPE")
    await app.waitForGone("1 bundle")
  })

  test("Bundles view trust (t) follows the loaded extension catalog, not listing metadata", async () => {
    const session = { id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }
    const trusted = (rendered: RenderedApp) => existsSync(rendered.preferencesPath) ? JSON.parse(readFileSync(rendered.preferencesPath, "utf8")).extensionTrusted ?? {} : {}
    // A listing row that claims a TUI extension the catalog never loaded cannot be trusted.
    app = await renderApp({ seed: { bundles: [{ id: "acme/forged", version: "1.0.0", scope: "user", state: "active", enabled: true, components: { tui: true } }], sessions: [session] } })
    await runCmd(app, "/bundles")
    await app.waitForText("acme/forged")
    await app.press("t")
    await app.waitForText("has no loaded TUI extension to trust")
    expect(trusted(app)["acme/forged"]).toBeUndefined()
    await app.dispose()

    // A loaded extension toggles both ways even when the listing omits `tui`.
    const id = "hya/basic-tui-components"
    app = await renderApp({ loadExtensions: true, seed: { bundles: [{ id, version: "1.0.0", scope: "user", state: "active", enabled: true }], tuiExtensions: [builtinTuiCatalogEntry("basic-tui-components")], sessions: [session] } })
    await app.waitFor(() => extensionManager.list().some((e) => e.id === id), "extension loaded")
    await runCmd(app, "/bundles")
    await app.waitForText(id)
    for (let i = 0; i < 2; i++) {
      const next = !extensionManager.list().find((e) => e.id === id)!.jit
      await app.press("t")
      await app.waitForText(`${id} ${next ? "trusted" : "untrusted"}: its TUI extension runs`)
      expect(trusted(app)[id]).toBe(next)
      expect(extensionManager.list().find((e) => e.id === id)?.jit).toBe(next)
    }
    await app.dispose()

    // A trusted loaded extension can still be revoked even if its sole listing row reports `shadowed`.
    app = await renderApp({ loadExtensions: true, preferences: { extensionTrusted: { [id]: true } }, seed: { bundles: [{ id, version: "1.0.0", scope: "user", state: "shadowed", enabled: true }], tuiExtensions: [builtinTuiCatalogEntry("basic-tui-components")], sessions: [session] } })
    await app.waitFor(() => extensionManager.list().find((e) => e.id === id)?.jit === true, "trusted extension loaded")
    await runCmd(app, "/bundles")
    await app.waitForText(id)
    await app.press("t")
    await app.waitForText(`${id} untrusted: its TUI extension runs in the VM`)
    expect(trusted(app)[id]).toBe(false)
    expect(extensionManager.list().find((e) => e.id === id)?.jit).toBe(false)
  })

  test("Agents view (/agent): lists agents and highlights current session agent", async () => {
    app = await renderApp({
      seed: {
        agents: [{ name: "hya-main", description: "Primary agent" }, { name: "explore", description: "Explorer" }],
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/agent")
    await app.waitForText("Agents")
    expect(app.frame()).toContain("hya-main")
    await app.press("ESCAPE")
    await app.waitForGone("Agents")
  })

  test("Rules view (/rules): lists saved rules and shows delete confirmation", async () => {
    app = await renderApp({
      seed: {
        savedRules: [{ id: "r1", permission: "RULE_PERMISSION_ALLOW", tool: "bash", pattern: "git status", timeCreated: new Date().toISOString() }],
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/rules")
    await app.waitForText("Saved Rules")
    expect(app.frame()).toContain("git status")
    await app.press("d")
    await app.waitForText("Enter confirms")
    await app.press("ESCAPE")
    await app.press("ESCAPE")
    await app.waitForGone("Saved Rules")
  })

  test("Diff view (/diff): splits multi-file git diff and navigates between files", async () => {
    app = await renderApp({
      seed: {
        diff: [
          "diff --git a/src/one.ts b/src/one.ts",
          "--- a/src/one.ts",
          "+++ b/src/one.ts",
          "@@ -1 +1 @@",
          "-beforeOne",
          "+afterOne",
          "diff --git a/src/two.ts b/src/two.ts",
          "--- a/src/two.ts",
          "+++ b/src/two.ts",
          "@@ -1 +1 @@",
          "-beforeTwo",
          "+afterTwo",
        ].join("\n"),
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/diff")
    await app.waitForText("src/one.ts")
    expect(app.frame()).toContain("afterOne")
    expect(app.frame()).toContain("▸ src/one.ts")
    expect(app.frame()).not.toContain("▸ src/two.ts")
    await app.press("n")
    await app.waitForText("afterTwo")
    expect(app.frame()).toContain("▸ src/two.ts")
    expect(app.frame()).not.toContain("▸ src/one.ts")
    await app.press("p")
    await app.waitForText("afterOne")
    expect(app.frame()).toContain("▸ src/one.ts")
    expect(app.frame()).not.toContain("▸ src/two.ts")
    await app.press("ESCAPE")
    await app.waitForGone("afterOne")
  })
})

describe("slash command feedback", () => {
  test("a command's status and a failed command's error land in the transcript", async () => {
    app = await renderApp({ seed: { sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }] } })
    await runCmd(app, "/thinking on")
    await app.waitForText("Reasoning expanded")
    await runCmd(app, "/api GET /v2/agents")
    await app.waitForText("API commands")
    await runCmd(app, "/api GET /v2/no-such-route")
    await app.waitForText(/Error: .*no-such-route|Error: .*404|Error: .*not found/i)
    expect(app.frame()).not.toContain("API commands")
  })

  test("overlapping commands report only their own result, and a requested view stays", async () => {
    let release!: () => void; const gate = new Promise<void>((r) => { release = r }); let held = false
    app = await renderApp({ seed: {
      sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      onRequest: async (method, path) => { if (held || method !== "GET" || path !== "/v2/agents") return undefined; held = true; await gate; return undefined },
    } })
    const notices = (t: string) => app!.store.state.dividers.filter((d) => d.text === t).length
    // The API view lists "…ListCommands", so these submit directly instead of waiting for the command pane to close.
    const api = app.controller.submit("/api GET /v2/agents", "command")
    await app.waitFor(() => held, "API request pending")
    await app.controller.submit("/thinking on", "command")
    await app.waitFor(() => notices("Reasoning expanded") === 1, "thinking reported")
    release(); await api
    expect(notices("Reasoning expanded")).toBe(1)
    await app.controller.submit("/config", "command")
    await app.waitFor(() => app!.store.state.view === "config", "config view")
    await app.controller.submit("/config reload", "command")
    await app.waitFor(() => app!.store.state.dividers.some((d) => d.text.startsWith("Reloaded tui.toml")), "reload reported")
    expect(app.store.state.view).toBe("config")
    await app.controller.submit("/reload", "command")
    await app.waitFor(() => app!.store.state.dividers.at(-1)!.text.startsWith("Reloaded"), "reload summary is the last notice")
    expect(notices("Reloading…")).toBe(0)
    await app.controller.submit("/open hya://relay.example/room#topsecret", "command")
    await app.waitForText("Not sent · the input holds a relay link")
    expect(app.frame()).not.toContain("topsecret")
  })

  test("each overlapping command reports its own result, and a result for a session the user left is dropped", async () => {
    let release!: () => void; const gate = new Promise<void>((r) => { release = r }); let held = false
    app = await renderApp({ seed: {
      sessions: ["s1", "s2"].map((id) => ({ id, agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } })),
      onRequest: async (method, path) => { if (held || method !== "GET" || path !== "/v2/no-such-route") return undefined; held = true; await gate; return undefined },
    } })
    const notices = () => app!.store.state.dividers.map((d) => d.text)
    await Promise.all([app.controller.submit("/thinking on", "command"), app.controller.submit("/thinking off", "command")])
    expect(notices()).toEqual(expect.arrayContaining(["Reasoning expanded", "Reasoning collapsed"]))
    await app.controller.openSession("s1")
    const api = app.controller.submit("/api GET /v2/no-such-route", "command")
    await app.waitFor(() => held, "API request pending")
    await app.controller.openSession("s2")
    release(); await api
    expect(app.store.state.selected?.id).toBe("s2")
    expect(notices().some((t) => t.includes("no-such-route"))).toBe(false)
  })

  test("a catalog refresh that rewrites the open session does not count as the command switching to it", async () => {
    let release!: () => void; const gate = new Promise<void>((r) => { release = r }); let armed = false, held = false
    app = await renderApp({ seed: {
      sessions: ["s1", "s2"].map((id) => ({ id, agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } })),
      onRequest: async (method, path) => { if (!armed || held || method !== "GET" || !path.startsWith("/v2/sessions?")) return undefined; held = true; await gate; return undefined },
    } })
    await app.controller.openSession("s1")
    armed = true
    const agent = app.controller.submit("/agent hya-main", "command")
    await app.waitFor(() => held, "refresh after /agent pending")
    await app.controller.openSession("s2")
    release(); await agent
    expect(app.store.state.selected?.id).toBe("s2")
    expect(app.store.state.dividers.some((d) => d.text.includes("Agent → hya-main"))).toBe(false)
  })

  test("/permissions reports one mode change once", async () => {
    app = await renderApp({ seed: { sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }] } })
    await app.controller.submit("/permissions plan", "command")
    expect(app.store.state.dividers.filter((d) => d.text.startsWith("Permission mode →"))).toHaveLength(1)
  })

  test("/editor and extension commands report their results", async () => {
    app = await renderApp({ env: { ...process.env, VISUAL: "false", EDITOR: "false" }, seed: { sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }] } })
    await app.controller.submit("/editor", "command")
    expect(app.store.state.dividers.at(-1)?.text).toContain("exited with status 1")
    // The production notice callback writes the extension's notice to the status, inside the command's call.
    const commands = spyOn(extensionManager, "commands").mockReturnValue([{ extension: "acme/flow", name: "flow", description: "Run a flow", key: "acme/flow#flow" } as unknown as ReturnType<typeof extensionManager.commands>[number]])
    const run = spyOn(extensionManager, "runSlashCommand").mockImplementation(async () => { await Promise.resolve(); app!.store.set("status", "Usage: /flow info <name>"); return true })
    try {
      await app.controller.submit("/flow info", "command")
      expect(app.store.state.dividers.at(-1)?.text).toBe("Usage: /flow info <name>")
    } finally { commands.mockRestore(); run.mockRestore() }
  })
})
