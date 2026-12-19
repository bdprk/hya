import { afterEach, describe, expect, test } from "bun:test"
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, symlinkSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { createDevHandler, withSession } from "../dev/main"
import { createController, createDebounce, createReconnector, createSessionKeeper, SessionViews } from "../src/app/controller"
import { finalizeExitHint } from "../src/app/run"
import { bridgeArgv, bridgeEnv, connectOrStart, containsRelayLink, databasePaths, findRunningServer, formatStandaloneResumeHint, historyEntry, initialSessionId, looksLikeRelayLink, parseBridgeReady, parseConnectRemote, parseDiscovery, probeHealth, redactRelayLinks, resolveDaemonTarget, resolveHyaBinary, shellQuote, startBridge, startDaemonArgv, takeServerToken, type BridgeProcess } from "../src/cli"
import { bridgeTokenHeaders, HttpError, HyaClient, parseApiCommand, SseDecoder, type SessionInfo } from "../src/client"
import { preferencesPath, tuiConfigPath } from "../src/config/tuiConfig"
import { GrpcHyaClient, resolveGrpcOperation, resolveProtoRoot } from "../src/grpc_client"
import { exitFileEnv, parseExitMetadata, parseReloadRequest, reloadArguments, reloadExitCode, requestReload, startupMark, supervise, takeExitFile, takeReloadState, takeSupervision, writeExitMetadata } from "../src/reload"
import { createAppStore } from "../src/state/store"
import { tuiVersion } from "../src/version"

const servers: ReturnType<typeof Bun.serve>[] = []
const dirs: string[] = []
afterEach(() => {
  for (const s of servers.splice(0)) s.stop(true)
  for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
})
const tempDir = () => { const d = mkdtempSync(join(tmpdir(), "hya-tui-transport-")); dirs.push(d); return d }

describe("HyaClient, SSE, and API parsing", () => {
  test("a previous backend cannot repopulate the new grant's catalog or ETags", async () => {
    const seen: (string | null)[] = []
    const url = "http://127.0.0.1:4096"
    const client = new HyaClient(url, "", async (_input, init) => {
      const headers = new Headers(init?.headers)
      seen.push(headers.get("if-none-match"))
      const id = headers.get("x-hya-bridge-token")
      return Response.json({ sessions: [{ id }] }, { headers: { etag: "v1" } })
    }, "owner")
    const stale = client.listSessions()
    client.setBaseUrl(url, "visitor")
    await expect(stale).rejects.toThrow("Backend changed")
    expect((await client.listSessions()).map(s => s.id)).toEqual(["visitor"])
    expect(seen).toEqual([null, null])

    const local = new GrpcHyaClient("127.0.0.1:50051", "", {
      async unary() { return { sessions: [{ id: "local" }] } }, async stream() {}, close() {},
    })
    const previous = local.listSessions()
    local.setBaseUrl(url, "visitor")
    await expect(previous).rejects.toThrow("Backend changed")
  })

  test("HyaClient serializes requests, headers, auth token, and parses HttpError details", async () => {
    const seen: { url: string; method: string; headers: Headers }[] = []
    const client = new HyaClient("http://127.0.0.1:4096/", "/work", async (input, init) => {
      const headers = new Headers(init?.headers)
      seen.push({ url: String(input), method: init?.method ?? "GET", headers })
      if (String(input).includes("/fail")) return Response.json({ error: { code: "bad_input", message: "boom" } }, { status: 422 })
      return Response.json({ ok: true, version: "1.0" })
    }, "tok-123")
    expect(await client.request<Record<string, unknown>>("GET", "/v2/health")).toEqual({ ok: true, version: "1.0" })
    expect(seen[0]?.url).toBe("http://127.0.0.1:4096/v2/health")
    expect(seen[0]?.headers.get("x-hya-bridge-token")).toBe("tok-123")
    expect(bridgeTokenHeaders("abc")).toEqual({ "x-hya-bridge-token": "abc" })
    expect(bridgeTokenHeaders()).toEqual({})
    try {
      await client.request("POST", "/v2/fail", { a: 1 })
      throw new Error("expected failure")
    } catch (e) {
      expect(e).toBeInstanceOf(HttpError)
      expect((e as HttpError).status).toBe(422)
      expect((e as HttpError).detail).toContain("bad_input: boom")
    }
  })

  test("workspace file requests resume when the bundle becomes active", async () => {
    let state = "inactive", fileRequests = 0
    const client = new HyaClient("http://127.0.0.1:4096", "/work", async (input) => {
      if (new URL(String(input)).pathname === "/v2/bundles") return Response.json({ bundles: [{ id: "hya/workspace-files", enabled: true, state }] })
      fileRequests++
      return state === "active" ? Response.json({ paths: ["AGENTS.md"] }) : Response.json({ error: { code: "bundle_api_not_found", message: "inactive" } }, { status: 404 })
    })
    expect(await client.findFiles("*", 10)).toEqual([])
    await client.listBundles()
    expect(await client.findFiles("*", 10)).toEqual([])
    expect(fileRequests).toBe(1)
    state = "active"
    await client.listBundles()
    expect(await client.findFiles("*", 10)).toEqual(["AGENTS.md"])
  })

  test("SseDecoder reassembles chunked frames, ignores comments, and parses data lines", () => {
    const dec = new SseDecoder()
    expect(dec.push(': keepalive\n\nevent: delta\ndata: {"event":{"seq":"1","type":"A"}}\n\n')).toHaveLength(1)
    expect(dec.push('data: {"event":{"seq":"2",')).toEqual([])
    const frames = dec.push('"type":"B"}}\n\n')
    expect(frames).toHaveLength(1)
    expect(frames[0]?.event?.seq).toBe("2")
    const batch = dec.push('data: {"event":{"seq":"3"}}\r\n\r\ndata: {"event":{"seq":"4"}}\r\n\r\n')
    expect(batch.map((f) => f.event?.seq)).toEqual(["3", "4"])
  })

  test("HyaClient caches GET responses by ETag and reuses them on 304 Not Modified", async () => {
    const seenIfNoneMatch: (string | null)[] = []
    let calls = 0
    const client = new HyaClient("http://127.0.0.1:4096", "/work", async (_input, init) => {
      calls++
      const inm = new Headers(init?.headers).get("if-none-match")
      seenIfNoneMatch.push(inm)
      if (inm === '"v1"') return new Response(null, { status: 304, headers: { etag: '"v1"' } })
      return Response.json({ messages: [{ id: "m1", role: "ROLE_USER", parts: [] }] }, { headers: { etag: '"v1"' } })
    })
    const first = await client.request<{ messages: { id: string }[] }>("GET", "/v2/sessions/s1/messages")
    const second = await client.request<{ messages: { id: string }[] }>("GET", "/v2/sessions/s1/messages")
    expect(calls).toBe(2)
    expect(seenIfNoneMatch).toEqual([null, '"v1"'])
    expect(second).toBe(first)
  })

  test("HyaClient streams SSE session events and respects AbortSignal", async () => {
    const client = new HyaClient("http://127.0.0.1:4096", "/work", async () => new Response(new ReadableStream({
      start(c) {
        c.enqueue(new TextEncoder().encode('data: {"event":{"seq":"3","session":"s1"}}\n\n'))
        c.close()
      },
    }), { headers: { "Content-Type": "text/event-stream" } }))
    const frames: unknown[] = []
    let opened = 0
    await client.streamSession("s1", "0", (f) => { frames.push(f) }, new AbortController().signal, () => { opened++ })
    expect(opened).toBe(1)
    expect(frames).toHaveLength(1)
  })

  test("parseApiCommand validates methods, paths, and JSON body", () => {
    expect(parseApiCommand("/api GET /v2/health")).toEqual({ method: "GET", path: "/v2/health" })
    expect(parseApiCommand('/api post /v2/sessions {"agent":"build"}')).toEqual({ method: "POST", path: "/v2/sessions", body: { agent: "build" } })
    expect(() => parseApiCommand("/api")).toThrow()
    expect(() => parseApiCommand("/api TRACE /v2/health")).toThrow()
    expect(() => parseApiCommand("/api GET health")).toThrow()
    expect(() => parseApiCommand("/api GET /v2/health {}")).toThrow()
  })

  test("HyaClient paginates tail messages and events", async () => {
    const urls: string[] = []
    const client = new HyaClient("http://127.0.0.1:4096", "/work", async (input) => {
      const u = String(input); urls.push(u)
      if (u.includes("/v2/sessions/s1/messages")) return Response.json({ messages: [{ id: "m1", role: "ROLE_USER", parts: [] }], page: { hasMore: true, nextCursor: "c1" } })
      if (u.includes("/v2/sessions/s1/events")) return Response.json({ events: [{ seq: "2", session: "s1" }], nextSeq: "2" })
      return Response.json({})
    })
    const page = await client.listMessagesTail("s1", { limit: 25, before: "c2" })
    expect(page.messages).toHaveLength(1)
    expect(page.hasMore).toBe(true)
    expect(page.nextCursor).toBe("c1")
    expect(urls[0]).toContain("before=c2")
    expect((await client.listEventsSince("s1", "0")).length).toBe(1)
  })
})

describe("gRPC client operation resolution", () => {
  test("resolveGrpcOperation maps REST paths to gRPC services, params, and rejects unknown paths", () => {
    const health = resolveGrpcOperation("GET", "/v2/health", undefined, "/work")
    expect(health.method).toBe("GetHealth")
    const msgs = resolveGrpcOperation("GET", "/v2/sessions/hysec_42/messages?page.limit=10&before=c9", undefined, "/work")
    expect(msgs.method).toBe("ListMessages")
    expect(msgs.request.session).toBe("hysec_42")
    expect(msgs.request.before).toBe("c9")
    expect(() => resolveGrpcOperation("GET", "/v2/does-not-exist", undefined, "/work")).toThrow()
    expect(() => resolveGrpcOperation("GET", "/bad", undefined, "/work")).toThrow()
  })

  test("GrpcHyaClient delegates unary & stream calls to GrpcWire and maps gRPC errors to HttpError", async () => {
    const calls: string[] = []
    const client = new GrpcHyaClient("127.0.0.1:50051", "/work", {
      async unary(s, m, r) {
        calls.push(`${s}.${m}:${String(r.directory)}`)
        if (m === "GetProject") throw { code: 5, details: "missing project" }
        return { ok: true }
      },
      async stream(s, m, _r, onFrame, _sig, onOpen) {
        calls.push(`stream:${s}.${m}`)
        await onOpen?.()
        await onFrame({ event: { seq: "1", session: "s1" } })
      },
      close() { calls.push("closed") },
    })
    expect(client.baseUrl).toBe("grpc://127.0.0.1:50051")
    expect(await client.request<Record<string, unknown>>("GET", "/v2/health")).toEqual({ ok: true })
    await expect(client.getProject("p1")).rejects.toBeInstanceOf(HttpError)
    const got: string[] = []
    await client.streamSession("s1", "0", (f) => { got.push(f.event?.seq ?? "") }, new AbortController().signal)
    expect(got).toEqual(["1"])
    client.close()
    expect(calls).toContain("closed")
  })
})

describe("Relay bridge helpers", () => {
  test("relay link detection, redaction, and history stripping", () => {
    const link = "hya://relay.example.com/room1#secret-fragment"
    expect(looksLikeRelayLink(link)).toBe(true)
    expect(looksLikeRelayLink("hya+insecure://127.0.0.1:9000/r#k")).toBe(true)
    expect(looksLikeRelayLink("https://example.com#k")).toBe(false)
    expect(containsRelayLink(`connect ${link} now`)).toBe(true)
    expect(redactRelayLinks(`url ${link}!`)).toBe("url hya://relay.example.com/room1#…")
    expect(historyEntry(`/connect-remote ${link} --transport ws`)).toBe("/connect-remote --transport ws")
  })

  test("paired links are secrets, including malformed and embedded invitations", () => {
    const offer = "hya-pair://v2/#Secret_Qf-42"
    expect(looksLikeRelayLink(offer)).toBe(true)
    expect(looksLikeRelayLink(offer + "?")).toBe(false)
    expect(containsRelayLink(`retry (${offer}?)`)).toBe(true)
    expect(redactRelayLinks(`url ${offer}`)).toBe("url hya-pair://v2/#…")
    expect(historyEntry(`/connect-remote ${offer} --name desk`)).toBe("/connect-remote --name desk")
    expect(parseConnectRemote(["--name", "desk"])).toEqual({ flags: { name: "desk" } })
    expect(() => parseConnectRemote(["--name", offer])).toThrow()
    expect(() => parseConnectRemote(["--relay-ca", offer])).toThrow()
  })

  test("parseConnectRemote parses optional link and transport/CA flags", () => {
    expect(parseConnectRemote(["hya://r/1#k", "--transport", "ws", "--relay-ca", "/ca.pem"])).toEqual({
      link: "hya://r/1#k",
      flags: { transport: "ws", relayCa: "/ca.pem" },
    })
    expect(parseConnectRemote([])).toEqual({ flags: {} })
    expect(() => parseConnectRemote(["--transport", "udp"])).toThrow()
    expect(() => parseConnectRemote(["--unknown"])).toThrow()
    expect(() => parseConnectRemote(["hya://a#1", "hya://b#2"])).toThrow()
  })

  test("parseBridgeReady strips terminal controls and validates token", () => {
    const ready = parseBridgeReady(JSON.stringify({ url: "http://127.0.0.1:7777", room: "r\x1b[31m1", proxy: "p", label: " lab\x07 ", token: "tok_99" }))
    expect(ready).toEqual({ url: "http://127.0.0.1:7777", room: "r1", proxy: "p", label: "lab", token: "tok_99" })
    expect(parseBridgeReady("not-json")).toBeUndefined()
    expect(parseBridgeReady(JSON.stringify({ url: "ftp://bad" }))).toBeUndefined()
  })

  test("bridgeArgv, bridgeEnv, and takeServerToken scrub sensitive env vars", () => {
    expect(bridgeArgv("/bin/hya", { transport: "grpc", relayCa: "/a.pem" })).toEqual(["/bin/hya", "relay", "bridge", "-", "--json", "--exit-with-stdin", "--transport", "grpc", "--ca", "/a.pem"])
    const env: Record<string, string | undefined> = { PATH: "/usr/bin", HYA_RELAY_LINK: "hya://a#b", HYA_SERVER_TOKEN: "sec" }
    expect(bridgeEnv(env)).toEqual({ PATH: "/usr/bin" })
    expect(takeServerToken(env)).toBe("sec")
    expect(env.HYA_SERVER_TOKEN).toBeUndefined()
    expect(env.HYA_RELAY_LINK).toBeUndefined()
  })

  test("paired bridges read the URL only through stdin and reconnect by saved target", async () => {
    const offer = "hya-pair://v2/#Secret_Qf-42"
    const args: string[][] = [], writes: string[] = []
    const spawn = (argv: string[]): BridgeProcess => {
      args.push(argv)
      let exit!: (code: number) => void
      const exited = new Promise<number>((resolve) => { exit = resolve })
      return {
        write: (s) => writes.push(s), end: () => exit(0), kill: () => exit(1), exited,
        stdout: new Response('{"url":"http://127.0.0.1:8000","token":"private"}\n').body!,
        stderr: new Response("").body!,
      }
    }
    const open = (link: string, flags = {}) => startBridge({ bin: "hya", link, flags, spawn })
    const first = await open(offer, { name: "desk" })
    expect(first.savedTarget).toBe("desk")
    await first.stop()
    const again = await open("@desk")
    expect(again.savedTarget).toBe("desk")
    await again.stop()
    await expect(open(offer, { transport: "ws" })).rejects.toThrow("Paired connections")
    await expect(open("@" + offer)).rejects.toThrow("Invalid workstation name")
    await expect(open("@desk", { name: "other" })).rejects.toThrow("--name")
    expect(args).toEqual([
      ["hya", "remote", "join", "-", "--json", "--bridge", "--label", "Hya TUI", "--name=desk"],
      ["hya", "remote", "bridge", "--json", "--exit-with-stdin", "--", "desk"],
    ])
    expect(writes).toEqual([offer + "\n"])
  })

  test("cancelling a pending confirmation closes the private pipe", async () => {
    const controller = new AbortController()
    let exit!: (code: number) => void, closed = false
    const exited = new Promise<number>((resolve) => { exit = resolve })
    const pending = startBridge({ bin: "hya", link: "hya-pair://v2/#pending", signal: controller.signal, spawn: () => ({
      write: () => {}, end: () => { closed = true; exit(0) }, kill: () => exit(1), exited,
      stdout: new ReadableStream(), stderr: new Response("").body!,
    }) })
    controller.abort()
    await expect(pending).rejects.toThrow("Connection cancelled")
    expect(closed).toBe(true)
  })

  test("startBridge delivers link on stdin, resolves ready payload, and stops cleanly", async () => {
    const writes: string[] = []
    let resolveExit!: (n: number) => void
    const exited = new Promise<number>((r) => (resolveExit = r))
    const fakeSpawn = (): BridgeProcess => ({
      pid: 42,
      write: (t) => writes.push(t),
      end: () => resolveExit(0),
      kill: () => resolveExit(0),
      exited,
      stdout: new ReadableStream({ start(c) { c.enqueue(new TextEncoder().encode(JSON.stringify({ url: "http://127.0.0.1:8888", room: "rm", label: "remote" }) + "\n")); c.close() } }),
      stderr: new ReadableStream({ start(c) { c.close() } }),
    })
    const b = await startBridge({ bin: "hya", link: "hya://r/1#sec", spawn: fakeSpawn })
    expect(writes).toEqual(["hya://r/1#sec\n"])
    expect(b.url).toBe("http://127.0.0.1:8888")
    await b.stop(10)
    expect(b.stopping).toBe(true)
    await expect(startBridge({ bin: "hya", link: "not-a-link", spawn: fakeSpawn })).rejects.toThrow("not a relay link")
  })
})

describe("Backend launch, discovery, and reload supervision", () => {
  test("resolveHyaBinary prefers --hya, then HYA_BIN, then PATH", () => {
    const exists = (p: string) => p.includes("ok")
    expect(resolveHyaBinary({ flag: "/ok/hya", env: {}, exists })).toEqual({ path: "/ok/hya", source: "--hya" })
    expect(resolveHyaBinary({ env: { HYA_BIN: "/ok/env" }, exists })).toEqual({ path: "/ok/env", source: "HYA_BIN" })
    expect(resolveHyaBinary({ env: {}, which: () => "/usr/bin/hya", exists })).toEqual({ path: "/usr/bin/hya", source: "PATH" })
    expect(() => resolveHyaBinary({ flag: "/missing", env: {}, exists })).toThrow()
    expect(() => resolveHyaBinary({ env: {}, which: () => null, exists })).toThrow()
  })

  test("databasePaths, parseDiscovery, and initialSessionId", () => {
    expect(databasePaths(":memory:", "/w")).toBeUndefined()
    expect(databasePaths("sqlite://x", "/w")).toBeUndefined()
    const d = tempDir()
    const paths = databasePaths("sessions.db", d)
    expect(paths?.discovery.endsWith("sessions.db.server.json")).toBe(true)
    expect(parseDiscovery(JSON.stringify({ url: "http://127.0.0.1:4096", pid: 99, version: "1.0", startedAt: 1 }))?.pid).toBe(99)
    expect(parseDiscovery(JSON.stringify({ url: "http://x", pid: 0 }))).toBeUndefined()
    const sessions = [
      { id: "s1", agent: "a", workdir: "/w", projectId: "p1", timeUpdated: "2026-01-01T00:00:00Z" },
      { id: "s2", agent: "a", workdir: "/w", projectId: "p1", timeUpdated: "2026-01-02T00:00:00Z" },
      { id: "s3", agent: "a", workdir: "/w", projectId: "p1", parent: "s2", timeUpdated: "2026-01-03T00:00:00Z" },
    ]
    expect(initialSessionId(sessions, { continue: true }, "p1")).toBe("s2")
    expect(initialSessionId(sessions, { continue: false, session: "s1" }, "p1")).toBe("s1")
  })

  test("findRunningServer and connectOrStart reuse healthy daemon or start a new one", async () => {
    const d = tempDir(), db = join(d, "s.db")
    writeFileSync(`${db}.server.json`, JSON.stringify({ url: "http://127.0.0.1:4096", pid: 123, version: "1", startedAt: 1 }))
    const okFetch = (async () => Response.json({ ok: true })) as unknown as typeof fetch
    const found = await findRunningServer(db, d, { alive: () => true, fetcher: okFetch })
    expect(found?.url).toBe("http://127.0.0.1:4096")
    const reused = await connectOrStart({ bin: "hya", directory: d, db }, { alive: () => true, fetcher: okFetch })
    expect(reused.started).toBe(false)
    let started = 0
    const fresh = await connectOrStart({ bin: "hya", directory: d, db }, {
      alive: () => false,
      start: async () => { started++; return { url: "http://127.0.0.1:4097", pid: 200, version: "1", startedAt: 2, db, started: true } },
    })
    expect(started).toBe(1)
    expect(fresh.started).toBe(true)
    const failFetch = (async () => { throw new Error("down") }) as unknown as typeof fetch
    expect(await probeHealth("http://127.0.0.1:1", failFetch, 50)).toBe(false)
  })

  test("standalone TUI with config.toml profile = 'auto' resolves auto DB/state and omits --db when spawning daemon", async () => {
    const home = tempDir(), work = tempDir(), cfgDir = join(home, "config"), autoState = join(home, "state", "profiles", "auto")
    mkdirSync(cfgDir, { recursive: true })
    writeFileSync(join(cfgDir, "config.toml"), 'schema_version = 3\nprofile = "auto"\n')
    const env: Record<string, string | undefined> = { HYA_HOME: home, PATH: process.env.PATH }
    const autoDb = join(autoState, "sessions.db")

    // Standalone target resolves auto's DB and preferences dir with explicitDb = false.
    const target = resolveDaemonTarget({}, env)
    expect(target).toEqual({ db: autoDb, explicitDb: false })
    expect(preferencesPath(env)).toBe(join(autoState, "tui-state.json"))
    expect(startDaemonArgv({ bin: "/bin/hya", db: target.db!, explicitDb: target.explicitDb })).toEqual(["/bin/hya", "server", "start", "--json"])
    // Explicit --db or launcher-provided HYA_STATE_PROFILE passes --db.
    expect(resolveDaemonTarget({ db: "/custom/s.db" }, env)).toEqual({ db: "/custom/s.db", explicitDb: true })
    expect(startDaemonArgv({ bin: "/bin/hya", db: "/custom/s.db", explicitDb: true })).toEqual(["/bin/hya", "server", "start", "--json", "--db", "/custom/s.db"])
    expect(resolveDaemonTarget({}, { ...env, HYA_STATE_PROFILE: "auto" })).toEqual({ db: autoDb, explicitDb: true })
    expect(resolveDaemonTarget({ server: "http://127.0.0.1:4096" }, env)).toEqual({ explicitDb: false })

    // When no auto daemon is running, connectOrStart spawns `hya server start --json` without passing default sessions.db.
    const argsFile = join(home, "spawned-args.json")
    const fakeHya = join(home, "fake-hya.sh")
    writeFileSync(
      fakeHya,
      `#!/bin/sh\nprintf '%s\\n' "$@" > ${JSON.stringify(argsFile)}\nprintf '{"url":"http://127.0.0.1:43123","pid":4321,"version":"0.60.0","startedAt":123,"db":%s,"started":true}\\n' ${JSON.stringify(JSON.stringify(autoDb))}\n`,
    )
    chmodSync(fakeHya, 0o755)
    const started = await connectOrStart({ bin: fakeHya, directory: work, db: target.db!, explicitDb: target.explicitDb, env })
    expect(started.db).toBe(autoDb)
    expect(started.started).toBe(true)
    const spawnedArgs = readFileSync(argsFile, "utf8").trim().split("\n")
    expect(spawnedArgs).toEqual(["server", "start", "--json"])
    expect(spawnedArgs).not.toContain("--db")
    expect(spawnedArgs).not.toContain(join(home, "state", "sessions.db"))

    // When auto's daemon is already running, connectOrStart discovers and reuses it from auto's state dir.
    mkdirSync(autoState, { recursive: true })
    writeFileSync(`${autoDb}.server.json`, JSON.stringify({ url: "http://127.0.0.1:43124", pid: 9999, version: "0.60.0", startedAt: 456 }))
    const okFetch = (async () => Response.json({ ok: true })) as unknown as typeof fetch
    const reused = await connectOrStart({ bin: fakeHya, directory: work, db: target.db!, explicitDb: target.explicitDb, env }, { alive: () => true, fetcher: okFetch })
    expect(reused).toEqual({ url: "http://127.0.0.1:43124", pid: 9999, version: "0.60.0", startedAt: 456, db: autoDb, started: false })
  })

  test("reloadArguments, requestReload, and supervise loop on reload exit code", async () => {
    expect(reloadArguments(["--dir", "/w", "--session", "old", "-c"], { session: "new" })).toEqual(["--dir", "/w", "--session", "new"])
    expect(reloadArguments(["--dir", "/w", "--resume", "old"], {})).toEqual(["--dir", "/w"])
    const d = tempDir(), f = join(d, "reload.json")
    requestReload(f, { argv: ["--session", "s9"], draft: { text: "hello", cursor: 5 } })
    expect(parseReloadRequest(JSON.stringify({ argv: ["--session", "s9"], draft: { text: "hello", cursor: 5 } }))).toEqual({
      argv: ["--session", "s9"],
      draft: { text: "hello", cursor: 5 },
    })
    const env: Record<string, string | undefined> = { HYA_TUI_RELOAD_FILE: f, HYA_TUI_SUPERVISOR: "123", HYA_TUI_RELOAD: JSON.stringify({ draft: { text: "hi", cursor: 2 } }) }
    expect(takeSupervision(env)).toEqual({ file: f, parent: 123 })
    expect(takeReloadState(env)).toEqual({ draft: { text: "hi", cursor: 2 } })
    let runs = 0
    const code = await supervise({
      bun: "bun", entry: "src/main.ts", argv: ["--dir", "/w"], env: {}, file: f,
      onSignal: () => {},
      spawn: (cmd, childEnv) => {
        runs++
        if (runs === 1) {
          requestReload(childEnv.HYA_TUI_RELOAD_FILE!, { argv: ["--session", "s2"], draft: { text: "keep", cursor: 4 } })
          return { exited: Promise.resolve(75), kill: () => {} }
        }
        expect(cmd).toContain("s2")
        expect(childEnv.HYA_TUI_RELOAD).toContain("keep")
        return { exited: Promise.resolve(0), kill: () => {} }
      },
    })
    expect(code).toBe(0)
    expect(runs).toBe(2)
  })
})

describe("Lifecycle controllers and single-RPC startup", () => {
  test("createDebounce coalesces calls and cancels cleanly", async () => {
    let n = 0
    const d = createDebounce(() => n++, { wait: 15 })
    d.schedule(); d.schedule(); d.schedule()
    await Bun.sleep(35)
    expect(n).toBe(1)
    d.schedule(); d.cancel()
    await Bun.sleep(25)
    expect(n).toBe(1)
  })

  test("SessionViews opens, reuses, and releases secondary session views", () => {
    const client = new HyaClient("http://127.0.0.1:4096", "/work", async () => Response.json({ messages: [], events: [] }))
    const views = new SessionViews(client)
    const v1 = views.acquire("/work", "s1")
    const v2 = views.acquire("/work", "s1")
    expect(v1.store).toBe(v2.store)
    v1.release()
    v2.release()
    views.dispose()
  })

  test("SessionViews re-reads a subagent transcript at message boundaries, not on every folded tool update", async () => {
    let tails = 0, emit!: (seq: number, ev: Record<string, unknown>) => void
    const opened = Promise.withResolvers<void>()
    const views = new SessionViews({
      request: (async () => ({ id: "s1", agent: "a", workdir: "/w" })) as never,
      listMessages: async () => [],
      listEventsSince: async () => [],
      listMessagesTail: async () => { tails++; return { messages: [], hasMore: false, nextCursor: undefined } },
      streamSession: (async (_id: string, _since: string, onFrame: (f: unknown) => void, sig: AbortSignal, onOpen?: () => Promise<void>) => {
        await onOpen?.(); emit = (seq, ev) => onFrame({ event: { seq: String(seq), session: "s1", ...ev } }); opened.resolve()
        await new Promise((r) => sig.addEventListener("abort", r, { once: true }))
      }) as never,
    })
    const view = views.acquire("/work", "s1")
    await opened.promise
    const base = tails
    emit(1, { messageStarted: { message: "m1", role: "ROLE_ASSISTANT" } })
    emit(2, { partStarted: { message: "m1", part: "p1", kind: "tool_call", tool: "bash" } })
    for (let seq = 3; seq < 7; seq++) { await Bun.sleep(260); emit(seq, { toolStateChanged: { message: "m1", part: "p1", state: seq < 6 ? "TOOL_EXECUTION_STATE_RUNNING" : "TOOL_EXECUTION_STATE_OK" } }) }
    await Bun.sleep(300)
    expect(tails - base).toBe(1)
    view.release(); views.dispose()
  })

  test("createSessionKeeper archives used sessions and leaves unused ones", async () => {
    const archived: string[] = []
    const keeper = createSessionKeeper({
      client: {
        getSession: async (id) => ({ id, agent: "a", workdir: "/w", ephemeral: id === "unused" }),
        archiveSession: async (id) => { archived.push(id) },
      },
    })
    expect(await keeper.leave("unused", "archive")).toBe("unused")
    expect(await keeper.leave("used", "archive")).toBe("archived")
    expect(await keeper.leave("used", "background")).toBe("kept")
    expect(archived).toEqual(["used"])
  })

  test("createSessionKeeper.resolveExit resolves root sessions and excludes ephemeral, fresh, temporary, and signal exits", async () => {
    const archived: string[] = []
    const sessions: Record<string, SessionInfo> = {
      root: { id: "root", agent: "a", workdir: "/w", kind: "SESSION_KIND_PROJECT", ephemeral: false },
      child: { id: "child", agent: "sub", workdir: "/w", parent: "root", kind: "SESSION_KIND_PROJECT", ephemeral: false },
      grandchild: { id: "grandchild", agent: "sub2", workdir: "/w", parent: "child", kind: "SESSION_KIND_PROJECT", ephemeral: false },
      unused: { id: "unused", agent: "a", workdir: "/w", kind: "SESSION_KIND_PROJECT", ephemeral: true },
      temp: { id: "temp", agent: "a", workdir: "/tmp/t", kind: "SESSION_KIND_TEMPORARY", ephemeral: false },
      tempChild: { id: "tempChild", agent: "sub", workdir: "/tmp/t", parent: "temp", kind: "SESSION_KIND_TEMPORARY", ephemeral: false },
    }
    const keeper = createSessionKeeper({
      client: {
        getSession: async (id) => sessions[id]!,
        archiveSession: async (id) => { archived.push(id) },
      },
    })
    keeper.created("fresh")
    expect(await keeper.resolveExit("fresh", "archive")).toEqual({ outcome: "unused", sessionId: "fresh", resumable: false })
    expect(await keeper.resolveExit("unused", "archive")).toEqual({ outcome: "unused", sessionId: "unused", resumable: false })
    expect(await keeper.resolveExit("unused", "background")).toEqual({ outcome: "unused", sessionId: "unused", resumable: false })
    expect(await keeper.resolveExit("temp", "archive")).toEqual({ outcome: "archived", sessionId: "temp", resumable: false })
    expect(await keeper.resolveExit("tempChild", "background")).toEqual({ outcome: "kept", sessionId: "temp", resumable: false })
    expect(await keeper.resolveExit("root", "signal")).toEqual({ outcome: "kept", resumable: false })
    expect(await keeper.resolveExit("grandchild", "background")).toEqual({ outcome: "kept", sessionId: "root", resumable: true })
    expect(await keeper.resolveExit("child", "archive")).toEqual({ outcome: "archived", sessionId: "root", resumable: true })
    expect(archived).toEqual(["temp", "root"])
  })

  test("exit metadata bridge and standalone resume hint respect clean exit modes, reload, signals, and secret redaction", () => {
    const d = tempDir(), exitFile = join(d, "exit.json")
    const env: Record<string, string | undefined> = { [exitFileEnv]: exitFile }
    expect(takeExitFile(env)).toBe(exitFile)
    expect(env[exitFileEnv]).toBeUndefined()

    // Supervised clean exit writes JSON payload and prints nothing to stdout.
    const out: string[] = []
    finalizeExitHint({
      code: 0,
      mode: "archive",
      meta: { session_id: "hysec_01", resumable: true, exit_mode: "archive" },
      exitFile,
      options: {},
      writeStdout: (s) => out.push(s),
    })
    expect(out).toEqual([])
    expect(parseExitMetadata(readFileSync(exitFile, "utf8"))).toEqual({
      session_id: "hysec_01",
      resumable: true,
      exit_mode: "archive",
    })

    // Signal, reload (exit 75), and abnormal exit do NOT write exit metadata or print hints.
    rmSync(exitFile, { force: true })
    finalizeExitHint({ code: 130, mode: "signal", meta: { session_id: "hysec_01", resumable: true, exit_mode: "archive" }, exitFile, options: {}, writeStdout: (s) => out.push(s) })
    finalizeExitHint({ code: reloadExitCode, mode: "signal", meta: { session_id: "hysec_01", resumable: true, exit_mode: "archive" }, exitFile, options: {}, writeStdout: (s) => out.push(s) })
    finalizeExitHint({ code: 1, mode: "background", meta: { session_id: "hysec_01", resumable: true, exit_mode: "background" }, exitFile, options: {}, writeStdout: (s) => out.push(s) })
    expect(existsSync(exitFile)).toBe(false)
    expect(out).toEqual([])

    // Standalone invocation prints shell-quoted hint on clean resumable exit and suppresses non-resumable/secret output.
    finalizeExitHint({
      code: 0,
      mode: "background",
      meta: { session_id: "hysec_02", resumable: true, exit_mode: "background" },
      options: { db: "/tmp/my db/sessions.db" },
      env: { HYA_PROFILE: "work", HYA_CONFIG: "/tmp/it's/config.toml" },
      writeStdout: (s) => out.push(s),
    })
    expect(out).toEqual(["Resume this session with:\nhya --config '/tmp/it'\\''s/config.toml' --profile work --db '/tmp/my db/sessions.db' --resume hysec_02\n"])

    out.length = 0
    finalizeExitHint({
      code: 0,
      mode: "archive",
      meta: { session_id: "hysec_03", resumable: false, exit_mode: "archive" },
      options: {},
      writeStdout: (s) => out.push(s),
    })
    expect(out).toEqual([])

    expect(shellQuote("simple/path-1")).toBe("simple/path-1")
    expect(shellQuote("a b'c")).toBe("'a b'\\''c'")
    expect(formatStandaloneResumeHint({ server: "http://127.0.0.1:8080" }, "hysec_04", {})).toBe("Resume this session with:\nhya attach http://127.0.0.1:8080 --resume hysec_04\n")
    expect(formatStandaloneResumeHint({ server: "http://user:secret@127.0.0.1:8080" }, "hysec_04", {})).toBe("Resume this session with:\nhya attach --resume hysec_04\n")
    expect(formatStandaloneResumeHint({ server: "http://127.0.0.1:54321", remote: true, serverLabel: "remote" }, "hysec_04", {})).toBe("Resume this session with:\nhya attach --resume hysec_04\n")

    // Standalone direct --grpc has no reconstructible `hya attach` target: omit misleading hint.
    expect(formatStandaloneResumeHint({ grpc: "127.0.0.1:50051" }, "hysec_grpc", {})).toBeUndefined()
    out.length = 0
    finalizeExitHint({
      code: 0,
      mode: "background",
      meta: { session_id: "hysec_grpc", resumable: true, exit_mode: "background" },
      options: { grpc: "127.0.0.1:50051" },
      writeStdout: (s) => out.push(s),
    })
    expect(out).toEqual([])
  })

  test("cached and timeout exit resolution reject ephemeral or fresh children of a persisted parent", async () => {
    const persistedRoot: SessionInfo = { id: "root", agent: "a", workdir: "/w", kind: "SESSION_KIND_PROJECT", ephemeral: false }
    const ephemeralChild: SessionInfo = { id: "ephChild", agent: "sub", workdir: "/w", parent: "root", kind: "SESSION_KIND_PROJECT", ephemeral: true }
    const freshChild: SessionInfo = { id: "freshChild", agent: "sub", workdir: "/w", parent: "root", kind: "SESSION_KIND_PROJECT", ephemeral: false }
    const persistedChild: SessionInfo = { id: "okChild", agent: "sub", workdir: "/w", parent: "root", kind: "SESSION_KIND_PROJECT", ephemeral: false }
    const all = [persistedRoot, ephemeralChild, freshChild, persistedChild]

    const failingKeeper = createSessionKeeper({
      client: {
        getSession: async () => { throw new Error("backend offline") },
        archiveSession: async () => { throw new Error("backend offline") },
      },
    })
    failingKeeper.created("freshChild")

    // Catch fallback path (backend throws during exit)
    expect(await failingKeeper.resolveExit("ephChild", "archive", { session: ephemeralChild, sessions: all })).toEqual({ outcome: "unused", sessionId: "root", resumable: false })
    expect(await failingKeeper.resolveExit("freshChild", "background", { session: freshChild, sessions: all })).toEqual({ outcome: "unused", sessionId: "freshChild", resumable: false })
    expect(await failingKeeper.resolveExit("okChild", "background", { session: persistedChild, sessions: all })).toEqual({ outcome: "kept", sessionId: "root", resumable: true })

    // Timeout fallback path (`resolveCachedExit` used when resolveExit times out in controller.close)
    expect(failingKeeper.resolveCachedExit(ephemeralChild, all)).toEqual({ outcome: "unused", sessionId: "root", resumable: false })
    expect(failingKeeper.resolveCachedExit(freshChild, all)).toEqual({ outcome: "unused", sessionId: "root", resumable: false })
    expect(failingKeeper.resolveCachedExit(persistedChild, all)).toEqual({ outcome: "kept", sessionId: "root", resumable: true })
  })

  test("writeExitMetadata uses exclusive O_NOFOLLOW 0600 open and standalone supervise strips inherited HYA_TUI_EXIT_FILE", async () => {
    const d = tempDir()
    const freshPath = join(d, "fresh-exit.json")
    writeExitMetadata(freshPath, { session_id: "hysec_ok", resumable: true, exit_mode: "archive" })
    expect(statSync(freshPath).mode & 0o777).toBe(0o600)

    // Pre-existing regular file must never be truncated or overwritten.
    const existing = join(d, "existing.txt")
    writeFileSync(existing, "precious-content", { mode: 0o644 })
    expect(() => writeExitMetadata(existing, { session_id: "hysec_bad", resumable: true, exit_mode: "archive" })).toThrow()
    expect(readFileSync(existing, "utf8")).toBe("precious-content")

    // Symlink destination (both pointing to existing target and dangling) must fail safely.
    const target = join(d, "victim.txt")
    writeFileSync(target, "untouched")
    const link = join(d, "exit-link.json")
    symlinkSync(target, link)
    expect(() => writeExitMetadata(link, { session_id: "hysec_bad", resumable: true, exit_mode: "archive" })).toThrow()
    expect(readFileSync(target, "utf8")).toBe("untouched")

    const danglingTarget = join(d, "dangling-target.txt")
    const danglingLink = join(d, "dangling-exit.json")
    symlinkSync(danglingTarget, danglingLink)
    expect(() => writeExitMetadata(danglingLink, { session_id: "hysec_bad", resumable: true, exit_mode: "archive" })).toThrow()
    expect(existsSync(danglingTarget)).toBe(false)

    // Standalone supervise() must clear inherited HYA_TUI_EXIT_FILE before spawning child.
    const seenEnvs: Record<string, string | undefined>[] = []
    const reloadFile = join(d, "reload.json")
    const code = await supervise({
      bun: "bun",
      entry: "main.ts",
      argv: [],
      env: { PATH: process.env.PATH, [exitFileEnv]: existing },
      file: reloadFile,
      onSignal: () => {},
      spawn: (_cmd, env) => {
        seenEnvs.push({ ...env })
        return { exited: Promise.resolve(0), kill: () => {} }
      },
    })
    expect(code).toBe(0)
    expect(seenEnvs).toHaveLength(1)
    expect(seenEnvs[0]![exitFileEnv]).toBeUndefined()
  })

  test("createReconnector switches when backend recovers on a new server and honors reconnect timer env overrides", async () => {
    let switched = 0
    const sleeps: number[] = []
    const prevGap = process.env.HYA_TUI_RECONNECT_GAP_MS, prevPoll = process.env.HYA_TUI_RECONNECT_POLL_MS
    delete process.env.HYA_TUI_RECONNECT_GAP_MS; delete process.env.HYA_TUI_RECONNECT_POLL_MS
    try {
      const defRec = createReconnector({
        url: () => "http://127.0.0.1:4096",
        probe: async () => false,
        reconnect: async () => ({ url: "http://127.0.0.1:4097", pid: 99, started: true }),
        switchTo: async () => { switched++ },
        status: () => {},
        sleep: async (ms) => { sleeps.push(ms) },
      })
      await defRec.lost()
      expect(switched).toBe(1)
      expect(sleeps).toEqual([500])

      sleeps.length = 0
      process.env.HYA_TUI_RECONNECT_GAP_MS = "35"
      process.env.HYA_TUI_RECONNECT_POLL_MS = "40"
      let polls = 0
      const envRec = createReconnector({
        url: () => "http://127.0.0.1:4096",
        generation: () => "1:1",
        probe: async () => false,
        reconnect: async () => ({ url: "http://127.0.0.1:4097", pid: 99, started: true }),
        find: async () => ++polls < 2 ? undefined : { url: "http://127.0.0.1:4098", pid: 100, generation: "100:2", started: false },
        switchTo: async () => { switched++ },
        status: () => {},
        sleep: async (ms) => { sleeps.push(ms) },
      })
      await envRec.lost()
      expect(sleeps).toEqual([35])
      sleeps.length = 0
      envRec.stopping("http://127.0.0.1:4096", "restart")
      await envRec.lost()
      expect(sleeps).toEqual([40])
      expect(switched).toBe(3)
    } finally {
      if (prevGap === undefined) delete process.env.HYA_TUI_RECONNECT_GAP_MS; else process.env.HYA_TUI_RECONNECT_GAP_MS = prevGap
      if (prevPoll === undefined) delete process.env.HYA_TUI_RECONNECT_POLL_MS; else process.env.HYA_TUI_RECONNECT_POLL_MS = prevPoll
    }
  })

  for (const visitor of [true, false]) test(`paired ${visitor ? "visitor" : "owner"} uses the permitted session stream`, async () => {
    const session = { id: "s1", agent: "build", workdir: "/work", title: "Shared" }
    const streams: URL[] = []
    const blocked: string[] = []
    const fork = { ...session, id: "s2", title: "Private fork" }
    const server = Bun.serve({
      port: 0,
      fetch(req) {
        const u = new URL(req.url)
        if (u.pathname === "/v2/tui-hydrate") return Response.json({
          location: { version: tuiVersion }, remoteVisitor: visitor,
          sessions: [session], initialSession: session, initialSessionResumed: true,
        })
        if (u.pathname === "/v2/sessions/s1/fork") return Response.json({ session: fork })
        if (u.pathname === "/v2/sessions") return Response.json({ sessions: [session, fork] })
        if (u.pathname === "/v2/sessions/s2") return Response.json(fork)
        if (visitor && ["/v2/providers", "/v2/commands", "/v2/skills", "/v2/projects/trust"].includes(u.pathname)) {
          blocked.push(u.pathname)
          return new Response("", { status: 403 })
        }
        if (u.pathname.endsWith("/events/stream")) {
          if (u.pathname === "/v2/sessions/s1/events/stream") streams.push(u)
          return new Response(new ReadableStream({ start(c) { c.enqueue(new TextEncoder().encode(": ok\n\n")) } }), { headers: { "Content-Type": "text/event-stream" } })
        }
        return Response.json({})
      },
    })
    servers.push(server)
    const store = createAppStore()
    const client = new HyaClient(server.url.toString(), "")
    const ctrl = createController({ client, store, directory: "", remote: true, startup: { continue: false }, preferencesPath: join(tempDir(), "tui.json") })
    try {
      await ctrl.start()
      for (let i = 0; i < 100 && !streams.length; i++) await Bun.sleep(10)
      ctrl.refreshSessionCatalog()
      expect(store.state.remoteVisitor).toBe(visitor)
      expect(store.state.selected?.id).toBe(session.id)
      expect(streams[0]?.searchParams.get("includeDescendants")).toBe(visitor ? null : "true")
      if (visitor) {
        await ctrl.submit("/fork")
        ctrl.pickerKey({ name: "return", ctrl: false, meta: false, shift: false, sequence: "\r" })
        for (let i = 0; i < 100 && store.state.selected?.id !== fork.id; i++) await Bun.sleep(10)
        expect(blocked).toEqual([])
        expect(store.state.selected?.id).toBe(fork.id)
      }
    } finally { ctrl.dispose() }
  })

  test("startup hydrates via single POST /v2/tui-hydrate and paginates older messages on demand", async () => {
    const reqs: string[] = []
    const server = Bun.serve({
      port: 0,
      async fetch(req) {
        const u = new URL(req.url); reqs.push(`${req.method} ${u.pathname}${u.search}`)
        if (u.pathname === "/v2/tui-hydrate" && req.method === "POST") {
          const body = await req.json() as { directory: string }
          return Response.json({
            location: { version: tuiVersion, directory: body.directory, pid: 1, hostname: "local" },
            trusted: true,
            activeProject: { id: "p1", roots: [body.directory], name: "work" },
            trust: [{ canonicalPath: body.directory, trust: "all" }],
            bootstrap: {
              location: { version: tuiVersion, directory: body.directory },
              agents: [{ name: "build" }],
              models: [{ id: "m/1", displayName: "M1", auth: "AUTH_STATUS_CREDENTIALED" }],
              providers: [{ id: "m", name: "M", auth: "AUTH_STATUS_CREDENTIALED" }],
              commands: [], skills: [], interactions: [], contextFiles: [],
            },
            projects: [{ id: "p1", roots: [body.directory], name: "work" }],
            permissionModes: [{ id: "ask", label: "Ask" }],
            sessions: [{ id: "s1", projectId: "p1", agent: "build", workdir: body.directory, title: "Alpha" }],
            initialSession: { id: "s1", projectId: "p1", agent: "build", workdir: body.directory, title: "Alpha" },
            initialMessages: [{ id: "m2", role: "ROLE_USER", parts: [{ id: "p2", text: { text: "recent" } }] }],
            hasOlderMessages: true,
            olderMessagesCursor: "cur-1",
            initialTodos: { items: [{ id: "t1", content: "Ship", status: "TODO_STATUS_PENDING" }] },
            tuiExtensions: [], bundles: [],
          })
        }
        if (u.pathname === "/v2/sessions/s1/messages") {
          return Response.json({
            messages: [
              { id: "m1", role: "ROLE_USER", parts: [{ id: "p1", text: { text: "older" } }] },
              { id: "m2", role: "ROLE_USER", parts: [{ id: "p2", text: { text: "recent" } }] },
            ],
            page: { hasMore: false, nextCursor: "" },
          })
        }
        if (u.pathname.endsWith("/events/stream")) return new Response(new ReadableStream({ start(c) { c.enqueue(new TextEncoder().encode(": ok\n\n")) } }), { headers: { "Content-Type": "text/event-stream" } })
        return Response.json({})
      },
    })
    servers.push(server)
    const store = createAppStore()
    const client = new HyaClient(server.url.toString(), "/work")
    const ctrl = createController({ client, store, directory: "/work", remote: false, quit: () => {}, startup: { continue: false }, preferencesPath: join(tempDir(), "tui.json") })
    await ctrl.start()
    expect(reqs.filter((r) => r.startsWith("POST /v2/tui-hydrate"))).toHaveLength(1)
    expect(store.state.messages.map((m) => m.id)).toEqual(["m2"])
    expect(store.state.hasOlderMessages).toBe(true)
    expect(store.state.todos).toHaveLength(1)
    await ctrl.loadOlderMessages()
    expect(store.state.messages.map((m) => m.id)).toEqual(["m1", "m2"])
    expect(store.state.hasOlderMessages).toBe(false)
    ctrl.dispose()
  })

  test("HYA_TUI_CONFIG fallback for tuiConfigPath/preferencesPath and startupMark trace contract", () => {
    const legacy = "/tmp/e2e/config/hya/tui.json"
    expect(preferencesPath({ HYA_TUI_CONFIG: legacy })).toBe(legacy)
    expect(preferencesPath({ HYA_TUI_STATE: "/tmp/state.json", HYA_TUI_CONFIG: legacy })).toBe("/tmp/state.json")
    expect(tuiConfigPath({ HYA_TUI_CONFIG: legacy })).toBe("/tmp/e2e/config/hya/tui.toml")
    expect(tuiConfigPath({ HYA_TUI_TOML: "/tmp/custom.toml", HYA_TUI_CONFIG: legacy })).toBe("/tmp/custom.toml")

    const trace = join(tempDir(), "trace.jsonl")
    const prev = process.env.HYA_STARTUP_TRACE_FILE
    process.env.HYA_STARTUP_TRACE_FILE = trace
    try {
      startupMark("tui_app_entry")
      startupMark("tui_extensions_loaded", "hya/basic-tui-components")
    } finally {
      if (prev === undefined) delete process.env.HYA_STARTUP_TRACE_FILE
      else process.env.HYA_STARTUP_TRACE_FILE = prev
    }
    const entries = readFileSync(trace, "utf8").trim().split("\n").map((l) => JSON.parse(l) as Record<string, unknown>)
    expect(entries).toHaveLength(2)
    expect(entries[0]).toMatchObject({ hya_startup: true, mark: "tui_app_entry", pid: process.pid })
    expect(typeof entries[0]?.wall_ms).toBe("number")
    expect(entries[1]).toMatchObject({ hya_startup: true, mark: "tui_extensions_loaded", detail: "hya/basic-tui-components", pid: process.pid })
  })

  test("dev session tracker updates only on foreground includeDescendants=true stream and ignores child transcript reads", async () => {
    const handler = createDevHandler({
      fetcher: async (input) => {
        const u = new URL(String(input))
        if (u.pathname.includes("missing")) return new Response("not found", { status: 404 })
        return Response.json({ ok: true })
      },
    })
    const readSession = async () => ((await (await handler(new Request("http://127.0.0.1/__dev/session"))).json()) as { session?: string }).session

    // Foreground stream sets active session A
    await handler(new Request("http://127.0.0.1/v2/sessions/hysec_A/events/stream?includeDescendants=true"))
    expect(await readSession()).toBe("hysec_A")

    // Child pane reads messages and follows child stream without includeDescendants=true -> must NOT overwrite A
    await handler(new Request("http://127.0.0.1/v2/sessions/hysec_B/messages"))
    await handler(new Request("http://127.0.0.1/v2/sessions/hysec_B/events/stream"))
    await handler(new Request("http://127.0.0.1/v2/sessions/hysec_B/events/stream?includeDescendants=false"))
    expect(await readSession()).toBe("hysec_A")

    // Failed foreground stream (404) must NOT overwrite A
    await handler(new Request("http://127.0.0.1/v2/sessions/hysec_missing/events/stream?includeDescendants=true"))
    expect(await readSession()).toBe("hysec_A")

    // Switching foreground stream to C succeeds and updates active session
    await handler(new Request("http://127.0.0.1/v2/sessions/hysec_C/events/stream?includeDescendants=true"))
    expect(await readSession()).toBe("hysec_C")

    // Deleting active session C clears it
    await handler(new Request("http://127.0.0.1/v2/sessions/hysec_C", { method: "DELETE" }))
    expect(await readSession()).toBeUndefined()

    expect(withSession(["--server", "http://127.0.0.1:7680", "--continue", "--session", "old"], "hysec_A")).toEqual(["--server", "http://127.0.0.1:7680", "--session", "hysec_A"])
  })

  test("resolveProtoRoot prefers repo proto over stale dist/proto in source mode", () => {
    const repo = tempDir()
    const pkg = join(repo, "packages", "hya-tui")
    mkdirSync(join(repo, "proto", "hya", "v2"), { recursive: true })
    mkdirSync(join(pkg, "dist", "proto", "hya", "v2"), { recursive: true })
    // Source mode resolves live repo ../../proto even when stale dist/proto exists.
    expect(resolveProtoRoot(pkg, false)).toBe(join(repo, "proto"))
    // Bundled dist/ mode resolves adjacent dist/proto.
    expect(resolveProtoRoot(pkg, true)).toBe(join(pkg, "dist", "proto"))
    // Staged package without repo root resolves package-local proto/.
    const staged = tempDir()
    mkdirSync(join(staged, "proto", "hya", "v2"), { recursive: true })
    mkdirSync(join(staged, "dist", "proto", "hya", "v2"), { recursive: true })
    expect(resolveProtoRoot(staged, false)).toBe(join(staged, "proto"))
    expect(resolveProtoRoot(staged, true)).toBe(join(staged, "dist", "proto"))
  })
})
