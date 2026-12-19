import { afterAll, afterEach, describe, expect, spyOn, test } from "bun:test"
import { extensionManager } from "../src/extensions/manager"
import { chatPaneLayout } from "../src/state/panes"
import { promptArmMs, statusLineShown, turnActive } from "../src/state/store"
import { loadBasicComponents, renderApp, resetBasicComponents, type RenderedApp } from "./support/appHarness"
import { errorResponse, jsonResponse } from "./support/mockBackend"

const realNow = Date.now.bind(Date)
let app: RenderedApp | undefined
let activeClock: ReturnType<typeof spyOn> | undefined
function armClock() {
  let offset = 0
  activeClock?.mockRestore()
  activeClock = spyOn(Date, "now").mockImplementation(() => realNow() + offset)
  return (ms = promptArmMs + 1) => { offset += ms }
}

afterEach(async () => { activeClock?.mockRestore(); activeClock = undefined; await app?.dispose(); app = undefined })
afterAll(async () => { await resetBasicComponents() })

async function runCmd(rendered: RenderedApp, text: string) {
  rendered.controller.ui.command?.open(text)
  await rendered.render()
  await rendered.press("RETURN")
  await rendered.waitForGone("Commands")
}

describe("UI Sessions, Prompts, Permissions, Trust, Revert, and Extensions", () => {
  const promptSession = { id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }
  const multiQuestionAsk = {
    id: "q-2", session: "s1", type: "INTERACTION_TYPE_QUESTION" as const, title: "Which target?", detail: "Target", options: ["Staging", "Production"],
    payload: { questions: [
      { question: "Which target?", header: "Target", options: [{ label: "Staging", description: "" }, { label: "Production", description: "" }] },
      { question: "Release note?", header: "Note", options: [], custom: true },
    ] },
  }

  for (const [input, change, draft] of [
    ["for-a", "session", ""],
    ["!pwd", "session", ""],
    ["for-a", "backend", "new draft"],
    ["for-a", "reopen", ""],
  ] as const) test(`binds ${input} to its destination during replay (${change})`, async () => {
    const gate = Promise.withResolvers<void>()
    app = await renderApp({
      startup: { session: "a", continue: false },
      seed: {
        sessions: ["a", "b"].map(id => ({ ...promptSession, id })),
        onRequest: async (_, path) => { if (path.startsWith("/v2/sessions/a/events?")) await gate.promise; return undefined },
      },
    })
    const { backend, client, controller, store } = app
    const turns = () => backend.calls.filter(c => c.path.endsWith("/turns"))
    try {
      await app.submit(input)
      expect(turns()).toHaveLength(0)
      if (draft) await app.type(draft)
      if (change === "backend") client.setBaseUrl(client.baseUrl, "replacement")
      else await controller.submit(change === "reopen" ? "/open a" : "/open b")
    } finally { gate.resolve() }
    await app.waitFor(() => turns().length > 0 || store.state.status.startsWith("Not sent"))
    if (change === "reopen") {
      expect(turns().map(c => c.path)).toEqual(["/v2/sessions/a/turns"])
    } else {
      expect(turns()).toHaveLength(0)
      expect(controller.ui.composerInput?.text).toBe(draft || input)
    }
  })

  test("a projected reply finishes the turn even when CreateTurn returns late", async () => {
    const gate = Promise.withResolvers<void>()
    const prompts: string[] = []
    app = await renderApp({ seed: { onTurn: async (id, body, backend) => {
      const text = (body.prompt as { text: string }).text
      prompts.push(text)
      if (text === "first") {
        backend.emitReply(id, text, { text: "done" }, "u1")
        await gate.promise
      }
      return { id: text === "first" ? "u1" : "u2", state: "TURN_STATE_RUNNING" }
    } } })
    const s = app.store.state, pending = app.controller.submit("first")
    try {
      await app.waitFor(() => s.messages.some((m) => m.role === "ROLE_ASSISTANT" && !!m.finish))
    } finally { gate.resolve(); await pending }
    expect(s.running).toBe(false)
    expect(s.turnId).toBe("")
    await app.controller.submit("second")
    expect(prompts).toEqual(["first", "second"])
    expect(s.queued).toHaveLength(0)
    expect(s.turnId).toBe("u2")
  })

  test("reopening the active session keeps queued input until its turn finishes", async () => {
    app = await renderApp({ startup: { session: "s1", continue: false }, seed: { sessions: [{ ...promptSession }] } })
    const s = app.store.state, backend = app.backend
    const posts = () => backend.calls.filter((c) => c.path.endsWith("/turns")).map((c) => c.body)
    await app.controller.submit("first")
    const first = s.turnId
    backend.sessions[0]!.busy = true
    await app.submit("second")
    await app.waitFor(() => s.queued.length === 1)
    await app.controller.submit("/open s1")
    expect(s.queued.map((q) => q.text)).toEqual(["second"])
    expect(s.turnId).toBe(first)
    expect(posts()).toHaveLength(1)
    backend.sessions[0]!.busy = false
    backend.emitReply("s1", "first", { text: "done" }, first)
    backend.emitGlobal({ session: "s1", sessionUpdated: { busy: false } })
    await app.waitFor(() => s.queued.length === 0 && s.turnId !== first)
    expect(posts()).toEqual([{ prompt: { text: "first" } }, { prompt: { text: "second" } }])
  })

  test("reopening a paginated turn picks up a completed reply missed by the stream", async () => {
    app = await renderApp({ startup: { session: "s1", continue: false }, seed: { sessions: [{ ...promptSession }] } })
    const s = app.store.state
    await app.controller.submit("first")
    const first = s.turnId
    await app.controller.submit("second")
    app.backend.messages.set("s1", [
      { id: first, role: "ROLE_USER", finish: "FINISH_REASON_STOP" },
      ...Array.from({ length: 49 }, (_, i) => ({ id: `tool${i}`, role: "ROLE_ASSISTANT", finish: "FINISH_REASON_TOOL_CALLS" })),
      { id: "answer", role: "ROLE_ASSISTANT", finish: "FINISH_REASON_STOP" },
    ])
    await app.controller.submit("/open s1")
    await app.waitFor(() => s.queued.length === 0)
    const second = s.turnId, backend = app.backend
    await app.controller.submit("third")
    // The stream catches up after the projection has already ended the first turn.
    backend.emitSession("s1", { messageStarted: { message: "answer", role: "ROLE_ASSISTANT" } })
    backend.emitSession("s1", { messageFinished: { message: "answer", finish: "FINISH_REASON_STOP" } })
    await app.waitFor(() => app!.store.fold.lastSeq === backend.sessions[0]!.lastSeq)
    expect(s.turnId).toBe(second)
    expect(s.queued.map((q) => q.text)).toEqual(["third"])
    expect(app.backend.calls.filter((c) => c.path.endsWith("/turns"))).toHaveLength(2)
  })

  test("a long turn's refresh stops paging back once it reaches the loaded turn start", async () => {
    app = await renderApp({ startup: { session: "s1", continue: false }, seed: { sessions: [{ ...promptSession }] } })
    const s = app.store.state, backend = app.backend
    await app.controller.submit("go")
    const user = s.turnId
    const tools = (n: number, from: number) => Array.from({ length: n }, (_, i) => ({ id: `t${from + i}`, role: "ROLE_ASSISTANT", finish: "FINISH_REASON_TOOL_CALLS" }))
    backend.messages.set("s1", [{ id: user, role: "ROLE_USER", finish: "FINISH_REASON_STOP" }, ...tools(300, 0)])
    const pages = () => backend.calls.filter((c) => c.path.includes("/messages") && c.path.includes("before=")).length
    backend.emitSession("s1", { messageStarted: { message: "t299", role: "ROLE_ASSISTANT" } })
    await app.waitFor(() => s.messages.length === 301, "turn start paged in")
    const walked = pages()
    backend.messages.get("s1")!.push(...tools(5, 300))
    backend.emitSession("s1", { messageStarted: { message: "t304", role: "ROLE_ASSISTANT" } })
    await app.waitFor(() => s.messages.length === 306, "tail refreshed")
    expect({ walked: walked > 0, again: pages() - walked, first: s.messages[0]?.id, running: s.running }).toEqual({ walked: true, again: 0, first: user, running: true })
  })

  test("a late transcript cannot replace the stream opened by /new", async () => {
    app = await renderApp({ seed: { sessions: [promptSession, { ...promptSession, id: "older" }] } })
    const { controller, client, store, backend } = app
    const started = Promise.withResolvers<void>(), release = Promise.withResolvers<void>()
    const read = client.listMessagesTail.bind(client)
    spyOn(client, "listMessagesTail").mockImplementation(async (id, options) => {
      if (id === "older") { started.resolve(); await release.promise }
      return read(id, options)
    })
    const streams = spyOn(client, "streamSession")
    const pending = controller.openSession("older")
    await started.promise
    try { await controller.newSession() } finally { release.resolve() }
    const id = store.state.selected!.id
    expect(id).not.toBe("older")
    const opened = await pending
    expect(streams.mock.calls.map(([sid]) => sid)).toEqual([id])
    expect(streams.mock.calls[0]![3].aborted).toBe(false)
    expect(opened).toBe(false)
    backend.emitSession(id, { compactionProgress: { active: true, manual: true } })
    await app.waitFor(() => Boolean(store.state.compacting), "new session still receives events")
  })

  test("creates new & temporary sessions, renames, and switches via /open", async () => {
    app = await renderApp({
      seed: {
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", title: "Original", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/rename Renamed Title")
    await app.waitFor(() => app!.store.state.selected?.title === "Renamed Title", "renamed")
    await runCmd(app, "/new --temp")
    await app.waitFor(() => app!.store.state.selected?.kind === "SESSION_KIND_TEMPORARY", "temp session")
    await runCmd(app, "/open s1")
    await app.waitFor(() => app!.store.state.selected?.id === "s1", "open s1")
  })

  test("shows a title changed by another client in the session picker", async () => {
    app = await renderApp({ seed: { sessions: [{ ...promptSession, title: "Original" }] } })
    await runCmd(app, "/sessions")
    await app.waitForText("Original")
    await app.press("ESCAPE")
    app.backend.sessions[0]!.title = "Renamed in the editor"
    app.backend.emitGlobal({ session: "s1", sessionUpdated: { title: "Renamed in the editor" } })
    await app.waitFor(() => app!.store.state.selected?.title === "Renamed in the editor", "title update")
    await runCmd(app, "/sessions")
    await app.waitForText("Renamed in the editor")
  })

  test("a reopened turn stays busy through tool calls until the session becomes idle", async () => {
    app = await renderApp({ seed: { sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", busy: true }] } })
    expect(turnActive(app.store.state)).toBe(true)

    app.backend.emitSession("s1", { messageStarted: { message: "a1", role: "ROLE_ASSISTANT" } })
    app.backend.emitSession("s1", { messageFinished: { message: "a1", finish: "FINISH_REASON_TOOL_CALLS" } })
    await app.waitFor(() => app!.store.state.mergedTranscript.some((m) => m.id === "a1" && m.finish === "FINISH_REASON_TOOL_CALLS"), "tool-call message finished")
    expect(turnActive(app.store.state)).toBe(true)
    await app.waitForText("Esc to interrupt")

    app.backend.emitSession("s1", { messageStarted: { message: "a2", role: "ROLE_ASSISTANT" } })
    app.backend.emitSession("s1", { messageFinished: { message: "a2", finish: "FINISH_REASON_STOP" } })
    await app.waitFor(() => app!.store.state.mergedTranscript.some((m) => m.id === "a2" && m.finish === "FINISH_REASON_STOP"), "final assistant message finished")
    expect(turnActive(app.store.state)).toBe(true)

    app.backend.emitGlobal({ session: "s1", sessionUpdated: { busy: false } })
    await app.waitForGone("Esc to interrupt")
    expect(turnActive(app.store.state)).toBe(false)
  })

  test("a burst of finished messages reads the working-tree status once", async () => {
    app = await renderApp({ startup: { session: "s1", continue: false }, seed: { sessions: [{ ...promptSession }] } })
    const backend = app.backend, s = app.store.state
    await Bun.sleep(300)
    const vcsReads = () => backend.calls.filter((c) => c.path.split("?")[0] === "/v2/vcs").length, before = vcsReads()
    for (let i = 0; i < 5; i++) {
      backend.emitSession("s1", { messageStarted: { message: `a${i}`, role: "ROLE_ASSISTANT" } })
      backend.emitSession("s1", { messageFinished: { message: `a${i}`, finish: "FINISH_REASON_TOOL_CALLS" } })
    }
    await app.waitFor(() => app!.store.fold.lastSeq === backend.sessions[0]!.lastSeq)
    await Bun.sleep(300)
    expect({ reads: vcsReads() - before, finished: s.mergedTranscript.filter((m) => m.finish).length }).toEqual({ reads: 1, finished: 5 })
  })

  test("permission prompt routes early digits to composer, ignores transcript updates during arming, and approves when armed", async () => {
    const advance = armClock()
    app = await renderApp({
      seed: {
        sessions: [promptSession],
        interactions: [{ id: "perm-1", session: "s1", type: "INTERACTION_TYPE_PERMISSION", title: "Run bash command?", detail: "git status" }],
      },
    })
    await app.waitForText("Run bash command?")
    // Unarmed digit goes to composer, and armed digit with non-empty draft stays in composer.
    await app.press("1")
    await app.waitFor(() => app!.controller.ui.composerInput?.text === "1", "digit in the composer draft")
    advance()
    await app.press("1")
    expect(app.store.state.interactions.map((i) => i.id)).toEqual(["perm-1"])
    await app.press("BACKSPACE")
    await app.press("BACKSPACE")
    expect(app.controller.ui.composerInput?.text).toBe("")

    // Transcript updates while on screen do not restart the arming delay.
    app.store.setMessages("s1", [{ id: "m1", role: "ROLE_USER", parts: [{ id: "p1", text: { text: "streamed meanwhile" } }] }])
    await app.waitForText("streamed meanwhile")
    await app.press("1")
    await app.waitForGone("Run bash command?")
  })

  test("renders single question prompt and submits chosen option", async () => {
    const advance = armClock()
    app = await renderApp({
      seed: {
        sessions: [promptSession],
        interactions: [{ id: "q-1", session: "s1", type: "INTERACTION_TYPE_QUESTION", title: "Which target?", options: ["Staging", "Production"] }],
      },
    })
    await app.waitForText("Which target?")
    advance()
    await app.press("1")
    await app.waitForGone("Which target?")
  })

  test("re-arms each question and sends the answers together", async () => {
    const advance = armClock()
    app = await renderApp({ seed: { sessions: [promptSession], interactions: [multiQuestionAsk] } })
    await app.waitForText("Question 1/2")
    advance(promptArmMs)
    await app.press("2")
    await app.waitForText("Note: Release note?")
    expect(app.frame()).toContain("Question 2/2")

    await app.press("2")
    expect(app.controller.ui.composerInput?.text).toBe("2")
    await app.press("BACKSPACE")
    await app.type("ship it")
    await app.press("RETURN")
    expect(app.controller.ui.composerInput?.text).toBe("ship it")
    expect(app.store.state.questionAnswers).toEqual({ "q-2": ["Production"] })
    expect(app.backend.calls.some((c) => c.path.includes("/respond") || c.path.endsWith("/turns"))).toBe(false)

    advance(promptArmMs)
    await app.press("RETURN")
    await app.waitForGone("Release note?")
    expect(app.backend.calls.find((c) => c.path.includes("/respond"))?.body).toEqual({ questionBatch: { answers: [{ labels: ["Production"] }, { labels: ["ship it"] }] } })
  })

  test.each(["a permission approval after resync", "/answer"] as const)("keeps earlier answers to a multi-question ask after %s", async (route) => {
    const advance = armClock()
    const other = { id: "q-9", session: "s1", type: "INTERACTION_TYPE_QUESTION" as const, title: "Proceed?", options: ["yes", "no"] }
    const permission = { id: "perm-1", session: "s1", type: "INTERACTION_TYPE_PERMISSION" as const, title: "Run bash command?", detail: "git status" }
    app = await renderApp({ seed: { sessions: [promptSession], interactions: route === "/answer" ? [multiQuestionAsk, other] : [multiQuestionAsk] } })
    await app.waitForText("Question 1/2")
    advance()
    await app.press("2")
    await app.waitForText("Question 2/2")

    if (route === "/answer") {
      await runCmd(app, "/answer q-9 yes")
      await app.waitFor(() => app!.backend.calls.some((c) => c.path === "/v2/interactions/q-9/respond"), "other question answered")
    } else {
      app.backend.interactions = [permission, ...app.backend.interactions]
      app.backend.emitSession("s1", { permissionRequested: { interaction: permission } })
      await app.waitForText("Question 2/2 · 1 of 2")
      app.backend.emitSessionFrame("s1", { resync: { lastSeq: "0" } })
      await app.waitForText("Permission · 1 of 2")
      advance()
      await app.press("1")
      await app.waitFor(() => app!.backend.calls.some((c) => c.path === "/v2/interactions/perm-1/respond"), "permission answered")
    }

    await app.waitForText("Question 2/2")
    advance()
    await app.submit("ship it")
    await app.waitForGone("Release note?")
    expect(app.backend.calls.find((c) => c.path === "/v2/interactions/q-2/respond")?.body).toEqual({ questionBatch: { answers: [{ labels: ["Production"] }, { labels: ["ship it"] }] } })
  })

  test.each(["/answer", "switching sessions"] as const)("keeps both multi-question drafts after %s", async (route) => {
    const advance = armClock()
    const otherSession = route === "/answer" ? "s1" : "s2"
    const other = { ...multiQuestionAsk, id: "q-other", session: otherSession }
    app = await renderApp({
      seed: { sessions: [promptSession, { ...promptSession, id: "s2" }], interactions: [multiQuestionAsk, other] },
      startup: { continue: false, session: "s1" },
    })
    await app.waitForText("Question 1/2")
    await app.controller.submit("/answer q-2 Production")
    await app.waitForText("Question 2/2")

    if (route === "/answer") await app.controller.submit("/answer q-other Staging")
    else {
      await app.controller.submit("/open s2")
      await app.waitForText("Question 1/2")
      advance()
      await app.submit("Staging")
      await app.waitForText("Question 2/2")
      await app.controller.submit("/open s1")
    }

    await app.render()
    expect(app.frame()).toContain("Question 2/2")
    await app.controller.submit("/answer q-2 ship it")
    await app.controller.submit("/answer q-other hold")
    expect(app.backend.calls.filter((c) => c.path.endsWith("/respond")).map((c) => [c.path, c.body])).toEqual([
      ["/v2/interactions/q-2/respond", { questionBatch: { answers: [{ labels: ["Production"] }, { labels: ["ship it"] }] } }],
      ["/v2/interactions/q-other/respond", { questionBatch: { answers: [{ labels: ["Staging"] }, { labels: ["hold"] }] } }],
    ])
    expect(app.store.state.questionAnswers).toEqual({})
  })

  test.each(["rejection", "a resolution event", "an interaction refresh"] as const)("clears only the resolved ask's draft after %s", async (route) => {
    const other = { ...multiQuestionAsk, id: "q-other" }
    app = await renderApp({ seed: { sessions: [promptSession], interactions: [multiQuestionAsk, other] } })
    await app.controller.submit("/answer q-2 Production")
    await app.controller.submit("/answer q-other Staging")
    await app.waitForText("Question 2/2")

    if (route === "rejection") await app.press("ESCAPE")
    else {
      app.backend.interactions = [other]
      if (route === "a resolution event") app.backend.emitSession("s1", { interactionResolved: { request: "q-2" } })
      else app.backend.emitSessionFrame("s1", { resync: { lastSeq: "0" } })
    }

    await app.waitFor(() => app!.store.state.interactions.every((i) => i.id !== "q-2"), "resolved question removed")
    await app.waitFor(() => app!.store.state.questionAnswers["q-2"] === undefined, "resolved draft removed")
    expect(app.store.state.questionAnswers).toEqual({ "q-other": ["Staging"] })
    await app.waitForText("Question 2/2")
  })

  test("rejects custom text before advancing option-only questions with custom false or omitted", async () => {
    const advance = armClock()
    const optionOnly = {
      ...multiQuestionAsk,
      payload: {
        questions: [
          { ...multiQuestionAsk.payload.questions[0]!, custom: false },
          { ...multiQuestionAsk.payload.questions[0]! },
          multiQuestionAsk.payload.questions[1]!,
        ],
      },
    }
    app = await renderApp({ seed: { sessions: [promptSession], interactions: [optionOnly] } })
    await app.waitForText("Question 1/3")
    expect(app.frame().includes("Other…")).toBe(false)
    advance()
    await app.submit("canary")
    expect(app.store.state.status).toBe("Choose one of the listed options")
    await app.waitForText("Choose one of the listed options")
    expect(app.frame()).toContain("Question 1/3")
    await app.submit("Staging")

    await app.waitForText("Question 2/3")
    expect(app.frame().includes("Other…")).toBe(false)
    await app.controller.submit("/answer q-2 canary")
    expect(app.store.state.status).toBe("Choose one of the listed options")
    expect(app.backend.calls.some((c) => c.path.endsWith("/respond"))).toBe(false)
    advance()
    await app.submit("Production")
    await app.waitForText("Question 3/3")
  })

  test("retries the last question with earlier answers after a transport error", async () => {
    let attempts = 0
    app = await renderApp({ seed: {
      sessions: [promptSession], interactions: [multiQuestionAsk],
      onRequest: (method, path) => {
        if (attempts === 1 && method === "GET" && path.split("?")[0] === "/v2/interactions") throw new TypeError("fetch failed")
        if (method !== "POST" || path !== "/v2/interactions/q-2/respond" || ++attempts !== 1) return undefined
        throw new TypeError("fetch failed")
      },
    } })
    await app.waitForText("Question 1/2")
    await app.controller.submit("/answer q-2 Production")
    await app.waitForText("Question 2/2")
    await app.controller.submit("/answer q-2 ship it")
    expect(app.store.state.status).toStartWith("Answer failed:")
    await app.render()
    expect(app.frame()).toContain("Question 2/2")

    await app.controller.submit("/answer q-2 ship it")
    await app.waitForGone("Release note?")
    const body = { questionBatch: { answers: [{ labels: ["Production"] }, { labels: ["ship it"] }] } }
    expect(app.backend.calls.filter((c) => c.path === "/v2/interactions/q-2/respond").map((c) => c.body)).toEqual([body, body])
  })

  test("restarts a batch after the server rejects an earlier answer", async () => {
    app = await renderApp({ seed: {
      sessions: [promptSession], interactions: [multiQuestionAsk],
      onRequest: (method, path, body) => {
        if (method === "POST" && path === "/v2/interactions/q-2/respond" && JSON.stringify(body).includes("Production")) {
          return errorResponse(400, "invalid_argument", "the first answer was rejected")
        }
      },
    } })
    await app.controller.submit("/answer q-2 Production")
    await app.waitForText("Question 2/2")
    await app.controller.submit("/answer q-2 ship it")
    expect(app.store.state.status).toContain("the first answer was rejected")
    await app.render()
    expect(app.frame()).toContain("Question 1/2")

    await app.controller.submit("/answer q-2 Staging")
    await app.controller.submit("/answer q-2 ship it")
    await app.waitForGone("Release note?")
    expect(app.backend.calls.filter((c) => c.path.endsWith("/respond")).at(-1)?.body).toEqual({
      questionBatch: { answers: [{ labels: ["Staging"] }, { labels: ["ship it"] }] },
    })
  })

  test("keeps a live question draft across a stale catalog response and a fresh refresh", async () => {
    const asked = { ...multiQuestionAsk, payload: { questions: [
      { ...multiQuestionAsk.payload.questions[0]!, options: [{ label: "blue", description: "" }] },
      multiQuestionAsk.payload.questions[1]!,
    ] } }
    let captured = Promise.withResolvers<void>(), release = Promise.withResolvers<void>()
    let holdNextList = false
    app = await renderApp({ seed: {
      sessions: [promptSession],
      onRequest: async (method, path, _body, backend) => {
        if (holdNextList && method === "GET" && path.split("?")[0] === "/v2/interactions") {
          holdNextList = false
          const stale = jsonResponse({ interactions: backend.interactions })
          captured.resolve()
          await release.promise
          return stale
        }
      },
    } })
    holdNextList = true
    const refresh = app.controller.refresh()
    try {
      await captured.promise
      app.backend.interactions = [asked]
      app.backend.emitSession("s1", { questionRequested: { interaction: asked } })
      await app.waitForText("Question 1/2")
      await app.controller.submit("/answer q-2 blue")
      await app.waitForText("Question 2/2")
    } finally {
      release.resolve()
      await refresh
    }
    expect(app.store.state.questionAnswers["q-2"]).toEqual(["blue"])
    await app.controller.refresh()
    expect(app.store.state.questionAnswers["q-2"]).toEqual(["blue"])
    await app.waitForText("Question 2/2")

    captured = Promise.withResolvers<void>()
    release = Promise.withResolvers<void>()
    holdNextList = true
    const stalePending = app.controller.refresh()
    try {
      await captured.promise
      app.backend.interactions = []
      app.backend.emitSession("s1", { interactionResolved: { request: asked.id } })
      await app.waitForGone("Question 2/2")
    } finally {
      release.resolve()
      await stalePending
    }
    expect(app.store.state.interactions).toEqual([])
    expect(app.store.state.questionAnswers).toEqual({})
  })

  test("a question re-arms after switching sessions", async () => {
    const advance = armClock()
    app = await renderApp({
      startup: { continue: false, session: "a" },
      seed: {
        sessions: [
          { id: "a", agent: "hya-main", workdir: "/workspace", projectId: "prj_work" },
          { id: "b", agent: "hya-main", workdir: "/workspace", projectId: "prj_work" },
        ],
        interactions: [{ id: "q1", session: "a", type: "INTERACTION_TYPE_QUESTION", title: "Which color?", options: ["Blue", "Green"] }],
      },
    })
    const answers = () => app!.backend.calls.filter((c) => c.method === "POST" && c.path === "/v2/interactions/q1/respond")
    expect(app.frame()).toContain("1  Blue")
    advance()

    expect(await app.controller.openSession("b")).toBe(true)
    await app.render()
    expect(app.frame()).not.toContain("1  Blue")
    expect(await app.controller.openSession("a")).toBe(true)
    await app.render()
    expect(app.frame()).toContain("1  Blue")
    await app.press("1")
    expect(app.store.state.interactions.map((i) => i.id)).toEqual(["q1"])
    expect(answers()).toEqual([])
    expect(app.controller.ui.composerInput?.text).toBe("1")
    await app.press("BACKSPACE")

    advance()
    app.store.setInteractions([
      ...app.store.state.interactions,
      { id: "q2", session: "b", type: "INTERACTION_TYPE_QUESTION", title: "Another session's question", options: ["Yes", "No"] },
    ])
    await app.render()
    expect(app.frame()).toContain("Another session's question")
    await app.press("1")
    expect(answers().map((c) => c.body)).toEqual([{ question: { answer: "Blue" } }])
    expect(app.frame()).not.toContain("1  Blue")
  })

  test.each([
    ["/diff", "Diff", true],
    ["command palette", "Commands", false],
  ] as const)("Enter preserves the composer draft after closing %s", async (surface, title, occludesCard) => {
    app = await renderApp({
      width: 80,
      height: 24,
      preset: "workspace",
      seed: {
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work" }],
      },
    })
    const draft = "show logs"
    await app.type(draft)
    if (surface === "command palette") {
      await app.press("x", { ctrl: true })
      await app.press("/")
    } else {
      await runCmd(app, surface)
    }
    await app.waitForText(title)
    expect(app.controller.ui.composerInput?.text).toBe(draft)
    const advance = armClock()
    app.store.setInteractions([{ id: "q1", session: "s1", type: "INTERACTION_TYPE_QUESTION", title: "Which color?", options: ["Blue"] }])
    await app.render()
    if (occludesCard) expect(app.frame()).not.toContain("Which color?")
    advance()

    await app.press("ESCAPE")
    expect(app.frame()).not.toContain(title)
    expect(app.frame()).toContain("Which color?")
    const answers = () => app!.backend.calls.filter((c) => c.method === "POST" && c.path === "/v2/interactions/q1/respond")
    const turns = () => app!.backend.calls.filter((c) => c.method === "POST" && c.path.endsWith("/turns"))
    await app.press("RETURN")
    expect(answers()).toEqual([])
    expect(turns()).toEqual([])
    expect(app.controller.ui.composerInput?.text).toBe(draft)
    expect(app.store.state.interactions.map((i) => i.id)).toEqual(["q1"])

    advance(promptArmMs)
    await app.press("RETURN")
    expect(answers().map((c) => c.body)).toEqual([{ question: { answer: draft } }])
    expect(turns()).toEqual([])
    expect(app.store.state.interactions).toEqual([])
  })

  test("a question re-arms after resize from occluded 80×11/80×12 to 80×24 and after terminal refocus", async () => {
    app = await renderApp({
      width: 80,
      height: 11,
      preset: "workspace",
      seed: { sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work" }] },
    })
    const draft = Array.from({ length: 8 }, (_, i) => `draft line ${i + 1}`).join("\n")
    await app.paste(draft)
    expect(app.controller.ui.composerInput?.text).toBe(draft)

    const advance = armClock()
    const answers = () => app!.backend.calls.filter((c) => c.method === "POST" && c.path === "/v2/interactions/q1/respond")
    const turns = () => app!.backend.calls.filter((c) => c.method === "POST" && c.path.endsWith("/turns"))
    app.store.setInteractions([{ id: "q1", session: "s1", type: "INTERACTION_TYPE_QUESTION", title: "Which color?", options: ["Blue", "Green"] }])
    await app.render()
    expect(app.frame()).not.toMatch(/Question|Which color\?|Blue|Green|q1/)
    advance(650)

    await app.resize(80, 12)
    await app.press("RETURN")
    expect(answers()).toEqual([])
    expect(turns()).toEqual([])
    expect(app.controller.ui.composerInput?.text).toBe(draft)
    expect(app.frame()).not.toMatch(/Question|Which color\?|Blue|Green/)
    expect(app.frame()).toContain("Resize taller to view and answer · q1")

    await app.resize(80, 24)
    expect(app.frame()).toContain("Which color?")
    expect(app.frame()).toContain("Enter sends the input as the answer · q1")
    await app.press("RETURN")
    expect(answers()).toEqual([])
    expect(turns()).toEqual([])

    // Arm, then blur and refocus: refocus must re-arm before Enter can answer.
    advance(promptArmMs)
    app.terminal.setFocused(false)
    expect(app.store.state.focused).toBe(false)
    await app.render()
    advance(650)
    app.terminal.setFocused(true)
    expect(app.store.state.focused).toBe(true)
    await app.render()
    await app.press("RETURN")
    expect(answers()).toEqual([])
    expect(app.store.state.interactions.map((i) => i.id)).toEqual(["q1"])

    advance(promptArmMs)
    await app.press("RETURN")
    expect(answers().map((c) => c.body)).toEqual([{ question: { answer: draft } }])
    expect(turns()).toEqual([])
    expect(app.store.state.interactions).toEqual([])
  })

  test("renders grouped permission prompt and handles group approval", async () => {
    const advance = armClock()
    app = await renderApp({
      seed: {
        sessions: [promptSession],
        interactions: [{
          id: "grp-1",
          session: "s1",
          type: "INTERACTION_TYPE_PERMISSION_GROUP",
          title: "Approve 2 file edits?",
          group: {
            groupKey: "edit:workspace",
            effectClass: "workspace_write",
            memberCount: 2,
            sampleMembers: [
              { id: "m1", action: "edit", resource: "a.ts" },
              { id: "m2", action: "edit", resource: "b.ts" },
            ],
            availableScopes: ["APPROVAL_SCOPE_CALL", "APPROVAL_SCOPE_SESSION"],
          },
        }],
      },
    })
    await app.waitForText("edit · 2 calls")
    advance()
    await app.press("3")
    await app.waitForGone("edit · 2 calls")
  })

  test("permission mode cycling prompts confirmation before enabling bypass", async () => {
    app = await renderApp({
      seed: {
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", permissionMode: "default", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await runCmd(app, "/permissions bypass")
    await app.waitForText("Enable bypass?")
    await app.press("RETURN")
    await app.waitForGone("Enable bypass?")
    await app.waitFor(() => app!.store.state.selected?.permissionMode === "bypass", "bypass active")
  })

  test("/trust opens project trust selector for the active workspace", async () => {
    app = await renderApp({
      seed: {
        sessions: [promptSession],
      },
    })
    await runCmd(app, "/trust")
    await app.waitFor(() => app!.store.state.status.toLowerCase().includes("trust"), "trust status")
  })

  test("fork keeps a quick follow-up in the composer until the new session opens", async () => {
    app = await renderApp({ seed: { sessions: [promptSession] } })
    const { client, backend, controller } = app
    const gate = Promise.withResolvers<void>(), fork = client.forkSession
    const pending = spyOn(client, "forkSession").mockImplementationOnce(async (...args) => {
      await gate.promise
      return fork(...args)
    })
    try {
      await runCmd(app, "/fork")
      await app.waitForText("Fork at the latest message")
      await app.press("RETURN")
      await app.waitFor(() => pending.mock.calls.length === 1, "fork started")
      await app.type("branch draft")
      await app.press("RETURN")
      expect(controller.ui.composerInput?.text).toBe("branch draft")
      await app.waitForText("Not sent · opening the fork")
      await controller.submit("!echo never-run", "message")
      expect(backend.calls.filter(c => c.path.endsWith("/turns"))).toHaveLength(0)
      gate.resolve()
      await app.waitForText("Forked at the latest message")
      const child = app.store.state.selected!
      expect(child.forkedFrom?.session).toBe("s1")
      expect(controller.ui.composerInput?.text).toBe("branch draft")
      await app.press("RETURN")
      await app.waitFor(() => backend.calls.some(c => c.path.endsWith("/turns")), "sent to fork")
      expect(backend.calls.filter(c => c.path.endsWith("/turns")).map(c => c.path)).toEqual([`/v2/sessions/${child.id}/turns`])
    } finally { gate.resolve(); pending.mockRestore() }
  })

  test("a failed fork releases the composer without sending the draft", async () => {
    app = await renderApp({ seed: { sessions: [promptSession] } })
    const gate = Promise.withResolvers<never>()
    const pending = spyOn(app.client, "forkSession").mockImplementationOnce(() => gate.promise)
    try {
      await runCmd(app, "/fork")
      await app.waitForText("Fork at the latest message")
      await app.press("RETURN")
      await app.waitFor(() => pending.mock.calls.length === 1, "fork started")
      await app.type("keep this")
      await app.press("RETURN")
      gate.reject(new Error("unavailable"))
      await app.waitForText("Fork failed")
      expect(app.controller.promptSubmissionBlocked).toBeUndefined()
      expect(app.controller.ui.composerInput?.text).toBe("keep this")
      expect(app.backend.calls.filter(c => c.path.endsWith("/turns"))).toHaveLength(0)
    } finally { gate.reject(new Error("disposed")); pending.mockRestore() }
  })

  test("/undo reverts the last message into composer, /redo restores, and /fork opens fork picker", async () => {
    app = await renderApp({
      seed: {
        sessions: [promptSession],
        messages: {
          s1: [
            { id: "m1", role: "ROLE_USER", parts: [{ id: "p1", text: { text: "revertable prompt" } }] },
            { id: "m2", role: "ROLE_ASSISTANT", finish: "FINISH_REASON_STOP", parts: [{ id: "p2", text: { text: "reply" } }] },
          ],
        },
      },
    })
    await runCmd(app, "/undo")
    await app.waitForText("revertable prompt")
    await runCmd(app, "/redo")
    await app.waitForText("reply")
    await runCmd(app, "/fork")
    await app.waitForText("Fork at the latest message")
    await app.press("ESCAPE")
  })

  test("bare mode (zero TUI bundles) settles immediately with chatPaneLayout and status line", async () => {
    app = await renderApp({
      loadExtensions: true,
      seed: {
        bundles: [],
        tuiExtensions: [],
        workflowsUnavailable: true,
        sessions: [{ id: "s_bare", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", model: { providerId: "fake", modelId: "model" } }],
      },
    })
    await extensionManager.settled()
    expect(extensionManager.bare()).toBe(true)
    expect(app.store.state.paneLayout).toEqual(chatPaneLayout())
    expect(statusLineShown(app.store.state, 156)).toBe(true)
    expect(app.frame()).not.toContain("Loading…")
    expect(app.frame()).not.toContain("is not available")
  })

  test("first-party basic-tui-components bundle renders workspace sidebars cleanly", async () => {
    await loadBasicComponents()
    app = await renderApp({
      preset: "workspace",
      seed: {
        sessions: [{ id: "s1", agent: "hya-main", workdir: "/workspace", projectId: "prj_work", title: "Workspace Chat", model: { providerId: "fake", modelId: "model" } }],
        todos: { s1: [{ id: "t1", content: "Bundle todo", status: "TODO_STATUS_PENDING" }] },
      },
    })
    await app.waitForText("Workspace Chat")
    await app.waitForText("Bundle todo")
  })
})

describe("session keeper", () => {
  test("marks the session a backend command ran in for archive on /exit, even while pending across session switches", async () => {
    let release!: () => void; const gate = new Promise<void>((r) => { release = r }); let held = false
    app = await renderApp({ seed: {
      commands: [{ name: "init", description: "guided AGENTS.md setup", source: "command" }],
      onRequest: async (method, path) => { if (held || method !== "POST" || !path.endsWith("/turns")) return undefined; held = true; await gate; return undefined },
    } })
    const a = app.store.state.selected!.id
    await runCmd(app, "/init")
    await app.waitFor(() => held, "command turn requested")
    await runCmd(app, "/new")
    await app.waitFor(() => app!.store.state.selected?.id !== a, "switched to a new session")
    release()
    await app.waitFor(() => app!.store.state.turnId !== undefined, "command turn created")
    await runCmd(app, `/open ${a}`)
    await app.waitFor(() => app!.store.state.selected?.id === a, "back in the command's session")
    await app.controller.close("archive")
    expect(app.backend.calls.some((c) => c.method === "PATCH" && c.path.startsWith(`/v2/sessions/${a}`) && (c.body as { archived?: boolean })?.archived === true)).toBe(true)
  })
})

describe("startup trust prompt", () => {
  test("rehydrates after the user trusts a new project, keeping its skills", async () => {
    let asked = false
    app = await renderApp({
      skipStart: true,
      seed: {
        skills: [{ name: "review", description: "Review code", source: "workspace", content: "# Review" }],
        // The daemon's untrusted response: proto3 drops `trusted: false`.
        onRequest: (method, path, _body, b) => {
          if (asked || method !== "POST" || path !== "/v2/tui-hydrate") return undefined
          asked = true
          return Response.json({ location: { version: b.version }, trust: [{ canonicalPath: b.directory, trust: "", detectedArtifacts: [] }] })
        },
      },
    })
    const started = app.controller.start()
    await app.waitForText("Project Trust")
    await app.press("RETURN")
    await started
    expect(app.store.state.skills.map((s) => s.name)).toEqual(["review"])
    expect(app.backend.calls.filter((c) => c.path === "/v2/tui-hydrate")).toHaveLength(2)
  })
})
