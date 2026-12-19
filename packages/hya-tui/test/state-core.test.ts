import { describe, expect, mock, test } from "bun:test"
import { createRevertController, createTurnRunner } from "../src/app/controller"
import { HttpError, type HyaClient, type MessageInfo, type ToolCallPart } from "../src/client"
import { defaultSegments } from "../src/config/tuiConfig"
import { activityText, atBottom, bandRule, borderInfoText, childDockRows, clipLines, compactedMarker, contextBar, contextUsage, createAppStore, diffLines, dividerView, dockRowCount, endsRoundRetry, errorLine, finishNotice, fitStatusLine, formatDuration, formatElapsed, formatTokens, lastReplyText, mainTitle, messageView, modelEffortLabel, modelReference, parseSkillBlock, partialField, promptTokens, queuedView, reasoningExpanded, reasoningLabel, reasoningPreview, roundRetryOf, sameRun, relativeTime, ScrollFollow, secretMask, sessionTokens, shownServer, skillBlockLabel, startupLines, statusLine, statusLineShown, statusLineText, stripTerminalControls, todoDockRows, toolCard, toolExpanded, toolStatus, TranscriptOverlay, transcriptViews, truncate, truncateStart, turnActive, workingLineText } from "../src/state/store"

describe("TranscriptOverlay and streaming projection merge", () => {
  test("merges live deltas over persisted messages and prunes once projection finishes", () => {
    const ov = new TranscriptOverlay("0")
    const base: MessageInfo[] = [{ id: "m1", role: "ROLE_USER", parts: [{ id: "p1", text: { text: "hi" } }] }]
    ov.apply({ seq: "1", messageStarted: { message: "m2", role: "ROLE_ASSISTANT" } })
    ov.apply({ seq: "2", partStarted: { message: "m2", part: "p2", kind: "text" } })
    ov.apply({ partAppended: { message: "m2", part: "p2", textDelta: "Hel" } })
    ov.apply({ partAppended: { message: "m2", part: "p2", textDelta: "lo" } })
    const merged = ov.messages(base)
    expect(merged).toHaveLength(2)
    expect(merged[1]?.parts?.[0]?.text?.text).toBe("Hello")

    const persisted: MessageInfo[] = [
      ...base,
      { id: "m2", role: "ROLE_ASSISTANT", finish: "FINISH_REASON_STOP", parts: [{ id: "p2", text: { text: "Hello" } }] },
    ]
    ov.prune(persisted)
    expect(ov.knows("m2")).toBe(false)
    expect(ov.messages(persisted)).toHaveLength(2)
  })

  test("preserves the structured tool failure alongside the display message", () => {
    const ov = new TranscriptOverlay("0")
    const errorJson = JSON.stringify({ error: { tool: "read", type: "io", code: "FILE_NOT_FOUND", message: "Missing file" } })
    ov.apply({ seq: "1", messageStarted: { message: "m", role: "ROLE_ASSISTANT" } })
    ov.apply({ seq: "2", partStarted: { message: "m", part: "p", kind: "tool_call", tool: "read", callId: "c" } })
    ov.apply({ seq: "3", toolStateChanged: { message: "m", part: "p", tool: "read", state: "TOOL_EXECUTION_STATE_ERROR", errorCode: "io", errorMessage: "Missing file", errorJson } })
    expect(ov.messages([])[0]?.parts?.[0]?.toolCall).toMatchObject({ tool: "read", errorMessage: "Missing file", errorJson })
  })

  test("turn completion spans projection and stream but stops at the next user", () => {
    const ov = new TranscriptOverlay("0")
    const rows: MessageInfo[] = [
      { id: "u", role: "ROLE_USER", finish: "FINISH_REASON_STOP" },
      { id: "tools", role: "ROLE_ASSISTANT", finish: "FINISH_REASON_TOOL_CALLS" },
    ]
    expect(ov.turnEnd("u", rows)).toBeUndefined()
    ov.apply({ seq: "1", messageStarted: { message: "a", role: "ROLE_ASSISTANT" } })
    ov.apply({ seq: "2", messageFinished: { message: "a", finish: "FINISH_REASON_ERROR" } })
    expect(ov.turnEnd("u", rows)?.finish).toBe("FINISH_REASON_ERROR")
    rows.push({ id: "next", role: "ROLE_USER" })
    expect(ov.turnEnd("u", rows)).toBeUndefined()
  })

  test("handles tool state changes, reasoning deltas, part replacement, and liveLost", () => {
    const ov = new TranscriptOverlay("0")
    ov.apply({ seq: "1", messageStarted: { message: "m1", role: "ROLE_USER" } })
    ov.apply({ seq: "2", messageStarted: { message: "m2", role: "ROLE_ASSISTANT" } })
    ov.apply({ seq: "3", partStarted: { message: "m2", part: "r1", kind: "reasoning" } })
    ov.apply({ partAppended: { message: "m2", part: "r1", textDelta: "think..." } })
    ov.apply({ seq: "4", partStarted: { message: "m2", part: "tc1", kind: "tool_call", tool: "read", callId: "c1" } })
    ov.apply({ seq: "5", toolStateChanged: { message: "m2", part: "tc1", state: "TOOL_EXECUTION_STATE_OK" } })
    ov.markLiveLost()
    ov.apply({ partAppended: { message: "m2", part: "r1", textDelta: "ignored-ephemeral" } })
    ov.apply({ seq: "6", messageFinished: { message: "m2", finish: "FINISH_REASON_STOP" } })
    const merged = ov.messages([])
    expect(merged[1]?.parts?.some((p) => p.reasoning?.text === "think...")).toBe(true)
    expect(merged[1]?.parts?.some((p) => p.toolCall?.tool === "read")).toBe(true)
    expect(ov.turnEnd("m1")?.finish).toBe("FINISH_REASON_STOP")
  })
})

describe("Tool cards, diffs, skill blocks, and transcript views", () => {
  test("a full session row clears omitted defaults and ignores older snapshots", () => {
    const store = createAppStore()
    const row = { id: "s1", agent: "a", workdir: "/w", model: { providerId: "p", modelId: "m" } }
    const initial = { ...row, lastSeq: "5", effectiveEffort: "high", effortSource: "EFFORT_SOURCE_PREFERENCE",
      additionalRoots: ["/extra"], archived: true, archivedAt: "123", title: "old", ephemeral: true, busy: true, instructions: "old" }
    store.setSessions([initial])
    store.openSession(initial)
    store.syncSession({ ...row, lastSeq: "6" })
    expect(store.state.selected).toEqual({ ...row, lastSeq: "6", busy: false })
    expect(store.state.sessions[0]).toEqual(store.state.selected!)
    expect(modelEffortLabel(store.state.selected!)).toBe("p/m:default")
    store.syncSession(initial)
    expect(store.state.selected?.lastSeq).toBe("6")
    expect(store.state.selected?.title).toBeUndefined()
  })

  test("long tool output clips only lines beyond the budget", () => {
    for (const tool of ["lsp", "bash"]) {
      for (const n of [10, 11, 12, 13, 14, 30]) {
        const lines = Array.from({ length: n }, (_, i) => i === 5 ? "" : "row " + i + "x".repeat(300))
        const command = tool === "bash" ? "echo" : undefined
        const card = toolCard({ callId: "c", tool, state: "TOOL_EXECUTION_STATE_OK",
          inputJson: JSON.stringify({ command }), outputJson: JSON.stringify(lines.join("\n")) })
        const extra = command ? 1 : 0
        expect(card.body.slice(extra)).toEqual(clipLines(lines.map((text) => ({ text, tone: "muted" })), 12 - extra))
      }
    }
  })

  test("toolCard renders edit diff, duration, clipping, and toggle helpers", () => {
    const tc: ToolCallPart = {
      callId: "c1",
      tool: "edit",
      state: "TOOL_EXECUTION_STATE_OK",
      inputJson: JSON.stringify({ path: "src/a.ts" }),
      outputJson: JSON.stringify({ diff: "@@ -1 +1 @@\n-old\n+new" }),
      durationMs: "1200",
    }
    const card = toolCard(tc)
    expect(card.tool).toBe("edit")
    expect(card.status).toBe("done")
    expect(card.duration).toBe("1.2s")
    expect(toolStatus("TOOL_EXECUTION_STATE_RUNNING")).toBe("running")
    const bash = toolCard({ callId: "c2", tool: "bash", state: "TOOL_EXECUTION_STATE_OK", inputJson: JSON.stringify({ command: "cargo test" }), outputJson: JSON.stringify({ output: "running 3 tests\nerror: test failed, to rerun pass `--lib`\ndone", metadata: { exit: 101 } }), durationMs: "900" })
    expect([bash.status, bash.summary, bash.error, bash.duration]).toEqual(["failed", "cargo test", "exit 101 · error: test failed, to rerun pass `--lib`", "900ms"])
    expect(toolCard({ callId: "c4", tool: "bash", state: "TOOL_EXECUTION_STATE_OK", inputJson: JSON.stringify({ command: "example" }), outputJson: JSON.stringify({ output: "usage: example FILE\n[exit code: 2]", metadata: { exit: 2 } }) }).error).toBe("exit 2 · usage: example FILE")
    expect(toolCard({ callId: "c3", tool: "mcp_lookup", state: "TOOL_EXECUTION_STATE_OK", inputJson: JSON.stringify({ repo: "a/b", number: 7 }) }).summary).toBe("repo: a/b · number: 7")
    expect(diffLines("-a\n+b\n c").map((l) => l.tone)).toEqual(["remove", "add", "muted"])
    expect(formatDuration(850)).toBe("850ms")
    expect(formatDuration(2500)).toBe("2.5s")
    expect(clipLines([{ text: "1", tone: "fg" }, { text: "2", tone: "fg" }, { text: "3", tone: "fg" }], 2)).toHaveLength(2)
    expect(partialField('{"command":"ls -la', "command")).toBe("ls -la")
    expect(toolExpanded({ tools: undefined, toolToggles: new Map([["b1", true]]) }, { kind: "tool", id: "b1", card })).toBe(true)
    expect(reasoningExpanded({ thinking: true, reasoningToggles: new Map() }, "r1")).toBe(true)
    expect(reasoningLabel({ kind: "reasoning", id: "r1", text: "a b", words: 2, active: false }, false)).toContain("2 words")
  })

  test("parseSkillBlock recognizes skill tags and transcriptViews formats messages, queued, and dividers", () => {
    const skill = parseSkillBlock('<skill name="review" location="/a/SKILL.md">\nbody\n</skill>')
    expect(skill?.name).toBe("review")
    expect(skillBlockLabel(skill!, false)).toContain("review")

    const msgs: MessageInfo[] = [
      { id: "m1", role: "ROLE_USER", parts: [{ id: "p1", text: { text: "Hello" } }] },
      { id: "m2", role: "ROLE_ASSISTANT", finish: "FINISH_REASON_STOP", parts: [{ id: "p2", text: { text: "Hi there" } }] },
    ]
    const v1 = messageView(msgs[0]!, { agent: "build", model: "a/m" })
    const v2 = messageView(msgs[1]!, { agent: "build", model: "a/m" })
    expect(v1.role).toBe("user")
    expect(lastReplyText([v1, v2])).toBe("Hi there")
    expect(queuedView({ id: 1, session: "s1", text: "next", state: "queued" }).queued).toBe(true)
    expect(dividerView({ id: "d1", text: "compacted" }).role).toBe("divider")
    expect(compactedMarker).toBe("HYA_COMPACTED_CONTEXT")
    expect(finishNotice({ id: "m3", role: "ROLE_ASSISTANT", finish: "FINISH_REASON_LENGTH", parts: [] })?.kind).toBe("length")
    expect([sameRun(v1, v2), sameRun(v2, v2), sameRun(v2, { ...v2, model: "a/n" })]).toEqual([false, true, false])
    expect(reasoningPreview("\n## **Plan** the `fix`\nmore")).toBe("Plan the fix")

    const store = createAppStore()
    store.set("messages", msgs)
    expect(transcriptViews(store.state).length).toBeGreaterThanOrEqual(2)
    store.addTranscriptNotice("first")
    store.addTranscriptNotice("second")
    expect(transcriptViews(store.state).filter((v) => v.role === "divider").map((v) => v.blocks[0]?.kind === "text" ? v.blocks[0].text : "")).toEqual(["first", "second"])
  })
})

describe("ScrollFollow, formatting, statusline, dock, and startup lines", () => {
  test("ScrollFollow tracks auto-follow and detaches when user scrolls up", () => {
    const sf = new ScrollFollow()
    expect(atBottom({ scrollTop: 90, scrollHeight: 100, viewportHeight: 10 })).toBe(true)
    expect(sf.observe({ scrollTop: 90, scrollHeight: 100, viewportHeight: 10 })).toEqual({ atBottom: true, unseen: false })
    expect(sf.observe({ scrollTop: 20, scrollHeight: 100, viewportHeight: 10 }).atBottom).toBe(false)
    expect(sf.observe({ scrollTop: 20, scrollHeight: 120, viewportHeight: 10 }).unseen).toBe(true)
    expect(sf.observe({ scrollTop: 110, scrollHeight: 120, viewportHeight: 10 })).toEqual({ atBottom: true, unseen: false })
    sf.reset()
  })

  test("formatting, tokens, context bar, statusline elision, and dock rows", () => {
    expect(stripTerminalControls("a\x1b[31mb\x07c")).toBe("ab c")
    expect(errorLine(new HttpError(500, "GET", "/v2/x", "fail\nmore"))).toBe("fail")
    expect(truncate("abcdef", 4)).toBe("abc…")
    expect(truncateStart("abcdef", 4)).toBe("…def")
    expect(secretMask(4)).toContain("••••")
    expect(formatTokens(1500)).toBe("1.5k")
    expect(promptTokens({ input: "100", cacheRead: "50", cacheWrite: "25" })).toBe(175)
    expect(sessionTokens({ input: "100", output: "200", reasoning: "50" })).toBe(300)
    expect(contextBar(50, 5)).toHaveLength(5)
    expect(modelReference({ id: "s1", agent: "a", workdir: "/w", model: { providerId: "a", modelId: "m" } })).toBe("a/m")
    expect(modelEffortLabel({ id: "s1", agent: "a", workdir: "/w", model: { providerId: "a", modelId: "m" }, effectiveEffort: "high" })).toBe("a/m:high")
    expect(relativeTime(new Date(Date.now() - 60_000).toISOString())).toBeTruthy()
    expect(mainTitle("chat")).toBe("Chat")

    const store = createAppStore()
    store.set("serverUrl", "http://127.0.0.1:4096")
    store.set("models", [{ id: "a/m", displayName: "M", contextLimit: "100000" }])
    store.set("selected", { id: "s1", agent: "a", workdir: "/w", model: { providerId: "a", modelId: "m" } })
    store.set("todos", [{ id: "1", content: "Write tests", status: "TODO_STATUS_IN_PROGRESS" }])
    store.set("structure", { ...store.state.structure, todos: { enabled: true, max_rows: 3 } })
    expect(shownServer(store.state, "fb")).toContain("4096")
    expect(contextUsage(store.state)).toBeUndefined()
    const sl = statusLine(store.state, defaultSegments, 120)
    expect(statusLineText(sl, 120)).toBeTruthy()
    expect(fitStatusLine(sl.left, 40)).toBeDefined()
    expect(borderInfoText(store.state, ["model", "mode"], 80)).toBeDefined()
    expect(statusLineShown(store.state, 120)).toBe(true)
    expect(bandRule(store.state, 40)).toContain("─")
    expect(todoDockRows(store.state, 60).length).toBeGreaterThan(0)
    expect(childDockRows(store.state)).toEqual([])
    expect(dockRowCount(store.state, 60)).toBeGreaterThan(0)
  })

  test("activity text, working line, and startupLines formatting", () => {
    const store = createAppStore()
    store.set("selected", { id: "s1", agent: "a", workdir: "/w" })
    store.set("running", true)
    store.set("turnStartedAt", Date.now() - 5000)
    expect(formatElapsed(5000)).toBe("0:05")
    expect(activityText(store.state)).toBeTruthy()
    expect(workingLineText(store.state, Date.now())).toContain("0:05")

    const now = Date.now(), ev = { seq: "9", session: "s1", extensionEvent: { sessionId: "s1", bundle: "hya/engine", kind: "round_retry", payload: { message: "m1", attempt: 2, max_attempts: 8, wait_ms: 10000, error: "transport: connection refused\nbody" } } }
    const retry = roundRetryOf(ev, now)!
    expect(retry).toEqual({ session: "s1", attempt: 2, maxAttempts: 8, retryAt: now + 10000, error: "transport: connection refused\nbody" })
    expect(roundRetryOf({ ...ev, extensionEvent: { ...ev.extensionEvent, bundle: "hya/compaction" } }, now)).toBeUndefined()
    store.set("roundRetry", retry)
    expect(workingLineText(store.state, now)).toContain("Retrying in 0:10 (attempt 2/8) · transport: connection refused · Esc")
    expect(workingLineText(store.state, now + 11000)).toContain("· Retrying (attempt 2/8)")
    expect(endsRoundRetry({ session: "s1", partStarted: { message: "m1", part: "p", kind: "text" } }, retry)).toBe(true)
    expect(endsRoundRetry({ session: "s2", messageFinished: { message: "m2" } }, retry)).toBe(false)
    expect(endsRoundRetry(ev, retry)).toBe(false)

    const lines = startupLines(
      {
        contextFiles: [{ path: "/work/AGENTS.md", scope: "project" }],
        skills: [{ name: "review", source: "workspace" }],
        commands: [{ name: "help", description: "Help" }],
        mcp: [{ name: "docs", state: "MCP_SERVER_STATE_CONNECTED" }],
        bundles: [{ id: "hya/demo", state: "inactive", error: "missing hya/network", enabled: true }],
        extensions: [],
        notices: ["Tip"],
      },
      { resources: "full", quiet: false, sections: ["context", "skills", "commands", "mcp", "bundles", "extensions"] },
      100,
    )
    expect(lines.some((l) => l.text.includes("AGENTS.md"))).toBe(true)
    expect(lines.some((l) => l.text.includes("review"))).toBe(true)
    expect(lines).toContainEqual({ text: "  hya/demo: inactive (missing hya/network) · /bundles", tone: "warning" })
  })

  test("createAppStore updates reactive fields, notices, messages, and completionContext", () => {
    const store = createAppStore()
    store.set("status", "ready")
    expect(store.state.status).toBe("ready")
    store.addTranscriptNotice("hello notice")
    expect(store.state.dividers.length).toBe(1)
    store.set("selected", { id: "s1", agent: "a", workdir: "/w" })
    store.prependMessages("s1", [{ id: "m0", role: "ROLE_USER", parts: [] }], { hasOlder: false })
    expect(store.state.messages.map((m) => m.id)).toEqual(["m0"])
    expect(store.completionContext().panes?.length).toBeGreaterThan(0)
  })

  test("switching grants drops pending prompts, previous results and stale interaction snapshots", () => {
    const store = createAppStore()
    const ask = { id: "i1", session: "s1", title: "Owner action", type: "INTERACTION_TYPE_PERMISSION" }
    store.applyAsk({ permissionRequested: { interaction: ask } })
    store.set("apiOutput", "owner-only settings")
    store.set("pendingAgent", "owner-agent")
    const revision = store.beginInteractionSnapshot()
    expect(store.state.interactions).toHaveLength(1)
    store.resetBackend()
    store.setInteractions([ask], revision)
    expect(store.state.interactions).toEqual([])
    expect(store.state.apiOutput).not.toContain("owner-only settings")
    expect(store.state.pendingAgent).toBeUndefined()
    store.setInteractions([{ ...ask, title: "New action" }])
    expect(store.state.interactions.map(row => row.title)).toEqual(["New action"])
  })

  test("setMessages preserves unchanged message/part references and patchSessionRows coalesces updates", () => {
    const store = createAppStore()
    store.openSession({ id: "s1", agent: "a", workdir: "/w" })
    const p1 = { id: "p1", text: { text: "hello" } }
    const p2 = { id: "p2", toolCall: { tool: "read", callId: "c1", state: "TOOL_EXECUTION_STATE_OK", inputJson: '{"path":"a.ts"}', outputJson: '{"ok":true}' } }
    store.setMessages("s1", [
      { id: "m1", role: "ROLE_USER", finish: "FINISH_REASON_STOP", parts: [p1] },
      { id: "m2", role: "ROLE_ASSISTANT", parts: [p2] },
    ])
    const prevFirst = store.state.messages[0]!
    const prevPart2 = store.state.messages[1]!.parts![0]!
    // Fresh objects from projection refresh with identical content for m1 and p2 plus a new part p3.
    store.setMessages("s1", [
      { id: "m1", role: "ROLE_USER", finish: "FINISH_REASON_STOP", parts: [{ id: "p1", text: { text: "hello" } }] },
      { id: "m2", role: "ROLE_ASSISTANT", parts: [{ id: "p2", toolCall: { tool: "read", callId: "c1", state: "TOOL_EXECUTION_STATE_OK", inputJson: '{"path":"a.ts"}', outputJson: '{"ok":true}' } }, { id: "p3", text: { text: "done" } }] },
    ])
    expect(store.state.messages[0]).toBe(prevFirst)
    expect(store.state.messages[1]!.parts![0]).toBe(prevPart2)

    store.setSessions([
      { id: "s1", agent: "a", workdir: "/w", busy: false },
      { id: "s2", parent: "s1", agent: "sub", workdir: "/w", busy: false },
    ])
    const res = store.patchSessionRows(new Map([["s2", { busy: true, title: "worker-1" }], ["missing", { busy: true }]]))
    expect(res.unknown).toBe(true)
    expect(store.state.sessions.find((s) => s.id === "s2")?.busy).toBe(true)
    expect(store.state.sessions.find((s) => s.id === "s2")?.title).toBe("worker-1")
    expect(store.inSelectedTree("s2")).toBe(true)
    expect(store.waitingCallIds().size).toBe(0)
    store.setInteractions([{ id: "i1", type: "INTERACTION_TYPE_PERMISSION", session: "s1", title: "Allow?", payload: { callId: "c1" } }])
    expect(store.waitingCallIds().has("c1")).toBe(true)
  })
})

describe("projected busy flag", () => {
  test.each(["syncSession", "setSessions"] as const)("an idle projection clears busy after losing the live idle event via %s", (refresh) => {
    const store = createAppStore()
    const idle = { id: "s1", agent: "hya-main", workdir: "/workspace", lastSeq: "2" }
    const busy = { ...idle, lastSeq: "1", busy: true }
    store.setSessions([busy])
    store.openSession(busy)

    if (refresh === "syncSession") store.syncSession(idle)
    else store.setSessions([idle])

    expect(store.state.selected?.lastSeq).toBe("2")
    expect(turnActive(store.state)).toBe(false)
    expect(store.state.sessions[0]?.busy).not.toBe(true)
  })

  test("visitor Bash uses host settings, while owners retain model selection", async () => {
    const store = createAppStore(), model = { providerId: "demo", modelId: "small" }
    store.openSession({ id: "remote", agent: "hya-main", workdir: "/workspace", model })
    store.set("remote", true); store.set("remoteVisitor", true)
    const createShellTurn = mock(async (..._args: Parameters<HyaClient["createShellTurn"]>) => { throw new HttpError(403, "POST", "/turns", "remote access denied") })
    const runner = createTurnRunner({ store, client: {
      createShellTurn, cancelTurn: async () => {}, createTurn: async () => { throw new HttpError(503, "POST", "/turns", "room offline") },
    } })
    await runner.submit("pwd", { shell: true })
    expect(createShellTurn.mock.calls[0]).toEqual(["remote", "pwd"])
    expect(store.state.dividers.at(-1)?.text).toContain("Bash access denied")
    expect(store.state.pendingShell).toBeUndefined()
    await runner.submit("hello")
    expect(store.state.dividers.at(-1)?.text).toContain("room offline")
    store.set("remoteVisitor", false)
    await runner.submit("pwd", { shell: true })
    expect(createShellTurn.mock.calls[1]).toEqual(["remote", "pwd", model])
  })

  test("a reopened busy session can be cancelled and follows the projection's busy flag", async () => {
    const store = createAppStore(), s = { id: "reattached", agent: "hya-main", workdir: "/workspace", busy: true }
    store.setSessions([s]); store.openSession(s)
    const cancelTurn = mock(async () => {})
    const runner = createTurnRunner({ store, client: { cancelTurn, createTurn: async () => { throw new Error("unexpected turn") }, createShellTurn: async () => { throw new Error("unexpected shell") } } })
    expect(turnActive(store.state)).toBe(true)
    await runner.cancel()
    expect(cancelTurn).toHaveBeenCalledWith("reattached", "current")
    store.patchSessionRows(new Map([["reattached", { title: "Renamed" }]]))
    expect(turnActive(store.state)).toBe(true)
    store.patchSessionRows(new Map([["reattached", { busy: false }]]))
    expect(store.state.selected?.busy).toBe(false)
    expect(turnActive(store.state)).toBe(false)
  })

  test("a rejected redo clears the revert marker without clearing live busy", async () => {
    const store = createAppStore()
    const session = { id: "s1", agent: "hya-main", workdir: "/workspace", lastSeq: "2", revert: { messageId: "m1" } }
    store.setSessions([session])
    store.openSession(session)
    const controller = createRevertController({
      store,
      client: {
        revertSession: async () => {
          store.patchSessionRows(new Map([[session.id, { busy: true }]]))
          throw new HttpError(400, "POST", "/v2/sessions/s1/revert", "nothing to redo")
        },
        forkSession: mock(),
        listMessages: mock(),
      },
      composer: () => undefined,
      openSession: mock(),
      refresh: mock(),
      openPicker: mock(),
    })

    await controller.redo()

    expect(store.state.selected?.revert).toBeUndefined()
    expect(store.state.sessions[0]?.revert).toBeUndefined()
    expect(turnActive(store.state)).toBe(true)
    expect(store.state.sessions[0]?.busy).toBe(true)
  })
})

describe("selected session sync", () => {
  test("a stale catalog row does not overwrite the newer selected session", () => {
    const store = createAppStore(), a = { id: "a", agent: "hya-main", workdir: "/workspace", title: "Original", lastSeq: "1" }
    store.openSession(a)
    store.syncSession({ ...a, lastSeq: "2", permissionMode: "bypass", busy: true })
    store.applyCatalog({ sessions: [a], interactions: [], models: [], providers: [], commands: [] })
    expect({ lastSeq: store.state.selected?.lastSeq, mode: store.state.selected?.permissionMode }).toEqual({ lastSeq: "2", mode: "bypass" })
    expect(turnActive(store.state)).toBe(true)
  })
})

describe("transcript paging past the tail", () => {
  test("older pages before the newest 200 show up and survive a tail refresh", () => {
    const store = createAppStore()
    const message = (i: number): MessageInfo => ({ id: `m${i}`, role: "ROLE_USER", parts: [{ id: `p${i}`, text: { text: `message ${i}` } }] })
    const range = (from: number, to: number) => Array.from({ length: to - from }, (_, i) => message(from + i))
    store.openSession({ id: "long", agent: "hya-main", workdir: "/workspace" })
    store.setMessages("long", range(100, 300), { hasOlder: true, olderCursor: "100" })
    const before = transcriptViews(store.state).length
    store.prependMessages("long", range(50, 100), { hasOlder: true, olderCursor: "50" })
    const views = transcriptViews(store.state)
    expect({ added: views.length - before, first: views[0]?.id }).toEqual({ added: 50, first: "m50" })
    store.setMessages("long", range(101, 301), { hasOlder: true, olderCursor: "101" })
    expect({ count: store.state.messages.length, first: store.state.messages[0]?.id, last: store.state.messages.at(-1)?.id, cursor: store.state.olderMessagesCursor }).toEqual({ count: 251, first: "m50", last: "m300", cursor: "50" })
  })
})
