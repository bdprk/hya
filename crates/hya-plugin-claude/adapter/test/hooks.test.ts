import { afterEach, expect, test } from "bun:test"
import { claudeHookPayload, claudeToolName, firstJsonObject, compileHookMatcher, hookRegistrationsFrom, parseClaudeHooks, runClaudeHookCommand, toolDecisionFromClaudeStdout } from "../src/hooks"
import { cleanupTempDirs } from "./helpers"

afterEach(cleanupTempDirs)

const matcherMatches = (matcher: string, tool: string) => compileHookMatcher("PreToolUse", matcher)(tool)

test("parseClaudeHooks maps CC events, hooks wrapper, wildcards, drops non-commands, and tolerates malformed docs", () => {
  const hooks = parseClaudeHooks({
    PreToolUse: [
      { matcher: "Bash", hooks: [{ type: "command", command: "echo block", timeout: 5 }] },
      { matcher: "", hooks: [{ type: "command", command: "echo all" }] },
    ],
    PostToolUse: [{ matcher: "*", hooks: [{ type: "command", command: "tee /tmp/seen" }] }],
    UserPromptSubmit: [{ hooks: [{ type: "prompt", command: "not-a-command" }] }],
    SessionStart: [{ hooks: [{ type: "command", command: "date" }] }],
    UnknownEvent: [{ hooks: [{ type: "command", command: "nope" }] }],
  })
  expect(hookRegistrationsFrom(hooks).map((e) => e.name)).toEqual(["session.start", "tool.execute.after", "tool.execute.before"])
  expect(hooks.groups["tool.execute.before"]).toHaveLength(2)
  expect(hooks.groups["tool.execute.before"]?.[0]?.commands[0]?.timeoutSeconds).toBe(5)
  expect(hooks.groups["message.user.before"]).toHaveLength(0)

  const wrapped = parseClaudeHooks({ hooks: { PreToolUse: [{ matcher: "Read", hooks: [{ type: "command", command: "true" }] }] } })
  expect(hookRegistrationsFrom(wrapped)).toEqual([{ name: "tool.execute.before", matcher: "Read|read" }])

  const wild = parseClaudeHooks({ PreToolUse: [{ matcher: "Read", hooks: [{ type: "command", command: "true" }] }, { matcher: "*", hooks: [{ type: "command", command: "true" }] }] })
  expect(hookRegistrationsFrom(wild)).toEqual([{ name: "tool.execute.before" }])

  for (const bad of [undefined, null, "nope", {}, { PreToolUse: "nope" }]) expect(hookRegistrationsFrom(parseClaudeHooks(bad))).toEqual([])
})

test("parseClaudeHooks maps manifest-declared hook_aliases to bundle hook points", () => {
  const hooks = parseClaudeHooks({
    hook_aliases: { CustomLifecycle: "acme/worker:spawn" },
    CustomLifecycle: [{ hooks: [{ type: "command", command: "true" }] }],
  })
  expect(hookRegistrationsFrom(hooks)).toEqual([{ name: "acme/worker:spawn" }])
  expect(hooks.eventNames?.["acme/worker:spawn"]).toBe("CustomLifecycle")
  expect(claudeHookPayload("acme/worker:spawn", { session: "ses_parent", eventName: hooks.eventNames?.["acme/worker:spawn"] }).hook_event_name).toBe("CustomLifecycle")
})

test("matcherMatches and claudeToolName handle wildcards, pipe lists, exact names, and canonical builtins", () => {
  expect(matcherMatches("", "Bash")).toBe(true)
  expect(matcherMatches("*", "Bash")).toBe(true)
  expect(matcherMatches("Bash|Edit", "Edit")).toBe(true)
  expect(matcherMatches("Bash|Edit", "Read")).toBe(false)
  expect(matcherMatches("Read", "Read")).toBe(true)
  expect(matcherMatches("Edit, Write", "Write")).toBe(true)
  expect(matcherMatches("Edit, Write", "Edit, Write")).toBe(false)
  expect(matcherMatches("mcp__memory", "mcp__memory__read")).toBe(false)
  expect([claudeToolName("read"), claudeToolName("bash"), claudeToolName("mcp__db__read"), claudeToolName("customTool")]).toEqual(["Read", "Bash", "mcp__db__read", "customTool"])
})

test("regex matchers follow Claude Code: unanchored RegExp.test, host matcher omitted, invalid pattern rejected", () => {
  for (const [m, tool] of [[".*", "Bash"], ["Bash.*", "Bash"], ["mcp__.*", "mcp__github__create_issue"], ["^Notebook", "NotebookEdit"], ["Edit.*", "NotebookEdit"]] as const) expect(matcherMatches(m, tool)).toBe(true)
  for (const [m, tool] of [["^Notebook", "Edit"], ["^Edit$", "NotebookEdit"], ["mcp__.*", "Bash"]] as const) expect(matcherMatches(m, tool)).toBe(false)
  const hooks = (...matchers: string[]) => parseClaudeHooks({ PreToolUse: matchers.map((matcher) => ({ matcher, hooks: [{ type: "command", command: "true" }] })) })
  expect(hookRegistrationsFrom(hooks("Read", ".*"))).toEqual([{ name: "tool.execute.before" }])
  expect(hookRegistrationsFrom(hooks("mcp__.*"))).toEqual([{ name: "tool.execute.before" }])
  expect(hookRegistrationsFrom(hooks("Read, Bash"))).toEqual([{ name: "tool.execute.before", matcher: "Read|Bash|read|bash" }])
  expect(() => hooks("Bash(")).toThrow("PreToolUse")
})

test("claudeHookPayload builds the CC stdin contract for tool events", () => {
  const payload = claudeHookPayload("tool.execute.before", { session: "s1", tool: "Bash", input: { command: "ls" } })
  expect(payload).toMatchObject({ hook_event_name: "PreToolUse", session_id: "s1", tool_name: "Bash", tool_input: { command: "ls" }, cwd: process.cwd() })
})

test("toolDecisionFromClaudeStdout and firstJsonObject translate block, deny, approve, embedded JSON, and plain text", () => {
  expect(toolDecisionFromClaudeStdout('{"decision":"block","reason":"no"}')).toEqual({ outcome: "veto", reason: "no" })
  expect(toolDecisionFromClaudeStdout('{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"r"}}')).toEqual({ outcome: "veto", reason: "r" })
  expect(toolDecisionFromClaudeStdout('{"permissionDecision":"allow"}')).toEqual({ outcome: "continue" })
  expect(toolDecisionFromClaudeStdout("plain text")).toBeUndefined()
  expect(toolDecisionFromClaudeStdout("{}")).toBeUndefined()
  expect(firstJsonObject('noise {"decision":"block"} tail')).toEqual({ decision: "block" })
  expect(firstJsonObject("no json here")).toBeUndefined()
  expect(firstJsonObject('log {"reason":"a } \\" {","n":{"x":1}} {"other":2}')).toEqual({ reason: 'a } " {', n: { x: 1 } })
  expect(firstJsonObject(`{${"}".repeat(200_000)}`)).toEqual({})
})

test("runClaudeHookCommand surfaces exit diagnostics and drains chatty stderr alongside stdout", async () => {
  await expect(runClaudeHookCommand({ command: "echo guard-broke >&2; exit 7", timeoutSeconds: 5 }, {})).rejects.toThrow("guard-broke")
  const ok = await runClaudeHookCommand({ command: "head -c 1048576 /dev/zero >&2; printf ok", timeoutSeconds: 5 }, {})
  expect(ok.stdout).toBe("ok")
})
