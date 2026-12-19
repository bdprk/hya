import { afterEach, expect, test } from "bun:test"
import fs from "node:fs"
import { mkdir, readFile, rm, writeFile } from "node:fs/promises"
import path from "node:path"
import { translatePlugin } from "../src/translate"
import { cleanupTempDirs, initializeRequest, makePluginDir, makeTempDir, runAdapterInProcess, runCli, writePluginDir } from "./helpers"

afterEach(cleanupTempDirs)

test("CLI flags handle --help, --version, marketplace emit, and reject missing or unknown flags", async () => {
  const root = await makeTempDir(), plugin = path.join(root, "plugins/demo")
  fs.mkdirSync(plugin, { recursive: true })
  await writePluginDir(plugin, { name: "market-demo" })
  fs.writeFileSync(path.join(root, "marketplace.json"), JSON.stringify({ name: "fixture", plugins: [{ name: "demo", source: "./plugins/demo" }] }))

  const [help, ver, emit, ...badRuns] = await Promise.all([
    runCli(["--help"]),
    runCli(["--version"]),
    runCli(["--emit-bundle-manifest", "--marketplace", root, "--entry", "demo"]),
    ...[[], ["--wat"], ["--plugin-dir"], ["--emit-bundle-manifest"]].map((args) => runCli(args)),
  ])
  expect(help.exitCode).toBe(0); expect(help.stdout).toContain("hya-claude-adapter")
  expect(ver.exitCode).toBe(0); expect(ver.stdout.trim()).toBe("1.0.0")
  expect(emit.exitCode).toBe(0)
  expect((JSON.parse(emit.stdout) as { manifest: string }).manifest).toContain('id: "claude/market-demo"')
  for (const bad of badRuns) expect(bad.exitCode).toBe(1)
})

test("initialize declares claude kind, configured id, hooks, rejects non-plugin directories, and declines tool/call", async () => {
  const dir = await makePluginDir({
    name: "handshake", agents: [{ name: "worker", body: "Work." }],
    hooksJson: { PreToolUse: [{ matcher: "", hooks: [{ type: "command", command: "true" }] }] },
  })
  const { responses, exitCode } = await runAdapterInProcess([
    initializeRequest(1),
    { jsonrpc: "2.0", id: 2, method: "tool/call", params: { tool: "x", session: "s", call: "c", input: {} } },
    { jsonrpc: "2.0", id: 3, method: "shutdown", params: {} },
  ], { argv: ["--plugin-dir", dir, "--plugin-id", "handshake"] })
  expect(exitCode).toBe(0)
  expect(responses[0]?.result).toMatchObject({ protocol_version: 1, plugin: { id: "handshake", kind: "claude" }, tools: [], skills: [], hooks: [{ name: "tool.execute.before" }] })
  expect(responses[1]?.error?.code).toBe(-32601)

  const bad = await runAdapterInProcess([initializeRequest(1), { jsonrpc: "2.0", id: 2, method: "shutdown", params: {} }], { argv: ["--plugin-dir", "/tmp/not-a-plugin"] })
  expect(bad.responses[0]?.error?.code).toBe(-32602); expect(bad.responses[0]?.error?.message).toContain("plugin.json")
})

test("initializes and runs hooks from a materialized --bundle-runtime snapshot after source removal", async () => {
  const plugin = await makePluginDir({
    skills: [{ name: "scan", body: "Scan." }],
    hooksJson: {
      PreToolUse: [{ matcher: "^Edit$", hooks: [{ type: "command", command: `printf '{"decision":"block","reason":"edits denied"}'` }] }],
      SessionStart: [{ hooks: [{ type: "command", command: "printf started > ${CLAUDE_PLUGIN_ROOT}/marker" }] }],
    },
  })
  const tr = translatePlugin(plugin), root = await makeTempDir()
  for (const f of tr.files) { const target = path.join(root, f.path); await mkdir(path.dirname(target), { recursive: true }); await writeFile(target, f.content) }
  await rm(plugin, { recursive: true, force: true })
  const runtimeFile = path.join(root, "runtime/claude-plugin.json")
  const run = await runAdapterInProcess([
    initializeRequest(1),
    { jsonrpc: "2.0", id: 3, method: "hook/session.start", params: { session: "ses_test" } },
    { jsonrpc: "2.0", id: 4, method: "hook/tool.execute.before", params: { session: "s", message: "m", call: "c1", tool: "edit", input: {} } },
    { jsonrpc: "2.0", id: 5, method: "hook/tool.execute.before", params: { session: "s", message: "m", call: "c2", tool: "read", input: {} } },
    { jsonrpc: "2.0", id: 2, method: "shutdown", params: {} },
  ], { argv: ["--bundle-runtime", runtimeFile, "--plugin-id", "installed"] })
  expect(run.exitCode).toBe(0)
  expect(run.responses[0]?.result).toMatchObject({ skills: [{ id: "scan" }], hooks: [{ name: "session.start" }, { name: "tool.execute.before" }] })
  expect(run.responses.find((r) => r.id === 4)?.result).toEqual({ outcome: "veto", reason: "edits denied" })
  expect(run.responses.find((r) => r.id === 5)?.result).toEqual({ outcome: "continue", input: {} })
  expect(await readFile(path.join(root, "claude-plugin/marker"), "utf8")).toBe("started")
})

test("initialize rejects an installed snapshot with an invalid hook matcher", async () => {
  const snapshot = path.join(await makeTempDir(), "claude-plugin.json")
  await writeFile(snapshot, JSON.stringify({
    format_version: 1,
    skills: [],
    hookGroups: { "tool.execute.before": [{ matcher: "*Edit*", commands: [{ command: "true", timeoutSeconds: 60 }] }] },
  }))
  const { responses } = await runAdapterInProcess([
    initializeRequest(1),
    { jsonrpc: "2.0", id: 2, method: "shutdown", params: {} },
  ], { argv: ["--bundle-runtime", snapshot] })
  expect(responses[0]).toMatchObject({ id: 1, error: { code: -32602 } })
  expect(responses[0]?.error?.message).toContain('PreToolUse matcher "*Edit*" is not a valid regular expression')
})

test("matching tool hook commands run concurrently", async () => {
  const flag = path.join(await makeTempDir(), "flag")
  // The first command only succeeds if the second starts while it waits.
  const wait = `for i in $(seq 40); do [ -f '${flag}' ] && rm '${flag}' && exit 0; sleep 0.05; done; echo second-never-ran >&2; exit 1`
  const dir = await makePluginDir({
    name: "concurrent",
    hooksJson: {
      PreToolUse: [{ hooks: [{ type: "command", command: wait }] }, { hooks: [{ type: "command", command: `touch '${flag}'` }] }],
      PostToolUse: [{ hooks: [{ type: "command", command: wait }, { type: "command", command: `sleep 0.2; touch '${flag}'` }] }],
    },
  })
  const { responses } = await runAdapterInProcess([
    initializeRequest(1),
    { jsonrpc: "2.0", id: 2, method: "hook/tool.execute.before", params: { session: "s", message: "m", call: "c", tool: "bash", input: {} } },
    { jsonrpc: "2.0", id: 3, method: "hook/tool.execute.after", params: { session: "s", message: "m", call: "c", tool: "bash", input: {}, result: { status: "ok", output: "x", time_ms: 1 } } },
    { jsonrpc: "2.0", id: 4, method: "shutdown", params: {} },
  ], { argv: ["--plugin-dir", dir] })
  expect(responses.find((r) => r.id === 2)?.result).toEqual({ outcome: "continue", input: {} })
  expect(responses.find((r) => r.id === 3)?.result).toMatchObject({ outcome: "continue" })
})

test("tool.execute.before translates CC block decision and regex matchers to veto, lets non-matching continue, and vetoes on guard failure", async () => {
  const dir = await makePluginDir({
    name: "veto",
    hooksJson: {
      PreToolUse: [
        { matcher: "Bash", hooks: [{ type: "command", command: `input=$(cat); printf '%s' "$input" | grep -q '"tool_name":"Bash"' && printf '{"decision":"block","reason":"denied by policy"}'` }] },
        { matcher: "^Write.*", hooks: [{ type: "command", command: `printf '{"decision":"block","reason":"writes blocked"}'` }] },
      ],
    },
  })
  const { responses } = await runAdapterInProcess([
    initializeRequest(1),
    { jsonrpc: "2.0", id: 2, method: "hook/tool.execute.before", params: { session: "s", message: "m", call: "c1", tool: "bash", input: { command: "ls" } } },
    { jsonrpc: "2.0", id: 3, method: "hook/tool.execute.before", params: { session: "s", message: "m", call: "c2", tool: "read", input: { path: "x" } } },
    { jsonrpc: "2.0", id: 4, method: "hook/tool.execute.before", params: { session: "s", message: "m", call: "c3", tool: "write", input: { path: "y" } } },
    { jsonrpc: "2.0", id: 5, method: "shutdown", params: {} },
  ], { argv: ["--plugin-dir", dir] })
  expect(responses.find((r) => r.id === 2)?.result).toEqual({ outcome: "veto", reason: "denied by policy" })
  expect(responses.find((r) => r.id === 3)?.result).toEqual({ outcome: "continue", input: { path: "x" } })
  expect(responses.find((r) => r.id === 4)?.result).toEqual({ outcome: "veto", reason: "writes blocked" })

  const brokenDir = await makePluginDir({ name: "broken-guard", hooksJson: { PreToolUse: [{ hooks: [{ type: "command", command: "echo unavailable >&2; exit 7" }] }] } })
  const broken = await runAdapterInProcess([
    initializeRequest(1),
    { jsonrpc: "2.0", id: 2, method: "hook/tool.execute.before", params: { session: "s", message: "m", call: "c", tool: "bash", input: {} } },
    { jsonrpc: "2.0", id: 3, method: "shutdown", params: {} },
  ], { argv: ["--plugin-dir", brokenDir] })
  expect(broken.responses[1]?.result).toMatchObject({ outcome: "veto" })
  expect((broken.responses[1]?.result as { reason: string }).reason).toContain("unavailable")
})
