import { createHash } from "node:crypto"
import { existsSync, readFileSync, statSync, watch as watchPath, type FSWatcher } from "node:fs"
import { access, mkdir, readdir, readFile, realpath, rename, rm, stat, writeFile } from "node:fs/promises"
import { release as osRelease } from "node:os"
import { dirname, isAbsolute, join, normalize, relative, resolve, sep } from "node:path"
import { packageRoot } from "../packageRoot"
import { hyaCacheDir } from "../paths"
import { extensionApiVersion, extensionPermissions, extensionSdkMajor, JSONRPC_VERSION, MAX_FRAME_BYTES, type ExtensionPermission, type FsEvent } from "./wire"
export type { FsEvent } from "./wire"
const sha256 = (data: string | Buffer) => createHash("sha256").update(data).digest("hex")

export type SandboxPolicy = "required" | "best-effort" | "disabled"; export type SandboxProbe = (argv: string[]) => Promise<string | undefined>
export const sandboxPolicies: readonly SandboxPolicy[] = ["required", "best-effort", "disabled"], confineScript = join(packageRoot, "src/extensions/confine.ts")
export interface SandboxPlan { readonly argv: string[]; readonly isolated: boolean; readonly warning?: string }
export interface SandboxRequest { readonly argv: string[]; readonly policy: SandboxPolicy; readonly readable: readonly string[]; readonly platform?: NodeJS.Platform; readonly probe?: SandboxProbe; readonly cacheRoot?: string; readonly confineBin?: string }
export class SandboxUnavailableError extends Error {}
const runProbe: SandboxProbe = async (argv) => { try { const c = Bun.spawn(argv, { env: {}, stdin: "ignore", stdout: "ignore", stderr: "pipe" }), [code, err] = await Promise.all([c.exited, new Response(c.stderr).text()]); return code === 0 ? undefined : err.trim().split("\n")[0] || `exited with status ${code}` } catch (e) { return e instanceof Error ? e.message : String(e) } }
// A supplied probe has its own in-memory cache and never populates the real launcher cache.
const probed = new WeakMap<SandboxProbe, Map<string, Promise<string | undefined>>>()
export async function planSandbox(req: SandboxRequest): Promise<SandboxPlan> {
  const { argv, policy } = req, platform = req.platform ?? process.platform; if (!argv.length) throw new SandboxUnavailableError("empty extension command")
  if (policy === "disabled") return { argv, isolated: false, warning: "OS sandbox disabled by preference; the extension VM still applies" }
  let reason: string | undefined = platform === "linux" || platform === "darwin" ? undefined : "unsupported platform"
  if (!reason) {
    const readable = [...new Set(await Promise.all(req.readable.map((p) => realpath(p).catch(() => p))))]
    const probe = req.probe ?? runProbe
    let cache = probed.get(probe)
    if (!cache) probed.set(probe, cache = new Map())
    const tryLauncher = (launcher: string[], native = false) => {
      const command = [...launcher, argv[0]!, "--version"], key = JSON.stringify([platform, ...command])
      let pending = cache.get(key)
      if (!pending) {
        pending = (async () => {
          if (!req.cacheRoot || req.probe) return probe(command)
          // A failed native probe and a successful fallback must both survive a restart.
          const path = join(req.cacheRoot, native ? "sandbox-probe-native.json" : "sandbox-probe.json")
          const revision = native ? (await stat(launcher[0]!)).mtimeMs : sha256(await readFile(confineScript))
          const cacheKey = sha256(JSON.stringify({ key, revision, bunVersion: process.versions.bun ?? process.version, release: osRelease() }))
          try {
            const v = JSON.parse(await readFile(path, "utf8")) as { key?: unknown; reason?: unknown }
            if (v.key === cacheKey && (v.reason === undefined || typeof v.reason === "string")) return v.reason
          } catch {}
          const result = await probe(command)
          try {
            await mkdir(req.cacheRoot, { recursive: true })
            await writeFile(path, JSON.stringify({ key: cacheKey, reason: result }))
          } catch {}
          return result
        })().catch((e: unknown) => e instanceof Error ? e.message : String(e))
        cache.set(key, pending)
      }
      return pending
    }
    if (req.confineBin) {
      const native = [req.confineBin, "__confine", ...readable, "--"]
      if ((await tryLauncher(native, true)) === undefined) return { argv: [...native, ...argv], isolated: true }
    }
    const launcher = [argv[0]!, "--config=/dev/null", confineScript, ...readable, "--"]; if ((reason = await tryLauncher(launcher)) === undefined) return { argv: [...launcher, ...argv], isolated: true }
  }
  const msg = `no OS sandbox on ${platform} (${reason})`; if (policy === "required") throw new SandboxUnavailableError(msg); return { argv, isolated: false, warning: `${msg}; the extension VM still applies` }
}

export interface CatalogExtension { readonly bundleId: string; readonly bundleVersion: string; readonly preparedDigest: string; readonly entry: string; readonly sdk: string; readonly permissions: readonly ExtensionPermission[]; readonly files: readonly { readonly path: string; readonly sha256: string; readonly content: string }[]; readonly firstParty: boolean; readonly cached: boolean }
export interface InstalledSdk { readonly dir: string; readonly version: string; readonly cacheTag?: string }
const safeRel = (p: string) => Boolean(p) && !isAbsolute(p) && !p.includes("\\") && !p.includes("\0") && normalize(p) === p && !p.startsWith("..") && !p.split(sep).includes("..")
export function parseCatalogEntry(value: unknown): CatalogExtension | string {
  if (!value || typeof value !== "object") return "catalog entry is not an object"
  const r = value as Record<string, unknown>, id = typeof r.bundleId === "string" ? r.bundleId : "", perms = Array.isArray(r.permissions) ? r.permissions : [], files = Array.isArray(r.files) ? r.files as Record<string, unknown>[] : [], cached = r.cached === true
  if (!/^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$/.test(id)) return `invalid bundle id ${JSON.stringify(r.bundleId)}`
  if ((r.apiVersion ?? 0) !== extensionApiVersion) return `${id}: api_version ${String(r.apiVersion)} is not supported (host speaks ${extensionApiVersion})`
  if (typeof r.preparedDigest !== "string" || !/^[0-9a-f]{64}$/.test(r.preparedDigest)) return `${id}: invalid prepared digest`
  if (typeof r.entry !== "string" || !safeRel(r.entry)) return `${id}: invalid entry`
  if (typeof r.sdk !== "string") return `${id}: missing sdk version`
  const badPerm = perms.find((p) => !extensionPermissions.includes(p as ExtensionPermission)); if (badPerm !== undefined) return `${id}: unknown permission ${String(badPerm)}`
  if ((!files.length && !cached) || files.length > 256) return `${id}: expected ${files.length ? "at most 256" : "1-256"} extension files`
  let total = 0
  for (const f of files) { if (!f || typeof f.path !== "string" || !safeRel(f.path) || typeof f.content !== "string" || typeof f.sha256 !== "string") return `${id}: malformed extension file`; if (sha256(f.content) !== f.sha256) return `${id}: ${f.path} does not match its sha256`; total += f.content.length }
  if (total > 8 * 1024 * 1024) return `${id}: extension files exceed ${8 * 1024 * 1024} bytes`
  if (!cached && !files.some((f) => f.path === r.entry)) return `${id}: entry ${r.entry} is not among its files`
  return { bundleId: id, bundleVersion: typeof r.bundleVersion === "string" ? r.bundleVersion : "", preparedDigest: r.preparedDigest, entry: r.entry, sdk: r.sdk, permissions: perms as ExtensionPermission[], files: files as unknown as CatalogExtension["files"], firstParty: r.first_party === true || r.firstParty === true, cached }
}
export function locateSdk(from = resolve(packageRoot, "src/extensions")): InstalledSdk | undefined { for (const name of ["tui-sdk", "hya-tui-sdk"]) { const dir = resolve(from, "../../..", name); try { const m = JSON.parse(readFileSync(join(dir, "package.json"), "utf8")) as { version?: unknown }; if (typeof m.version === "string" && existsSync(join(dir, "src/main.ts"))) { let mt = 0; try { mt = Math.floor(statSync(join(dir, "src/runtime.ts")).mtimeMs) } catch {} return { dir, version: m.version, cacheTag: `${m.version}-${mt}` } } } catch {} } return undefined }
const remoteBackendKey = (remote: string) => sha256(remote).slice(0, 16)
// Legacy top-level digests may belong to any backend. Only use scoped caches.
export const extensionCacheDir = (root: string, remote: false | string = false) => remote === false ? join(root, "local", "node_modules") : join(root, "remote", remoteBackendKey(remote), "node_modules")
// The fixed backend prefix keeps slashes in the backend identity and bundle ID from aliasing.
export const enabledKey = (id: string, remote: false | string) => remote === false ? id : `remote:${remoteBackendKey(remote)}/${id}`
export const sdkCompatible = (req: string, has: string) => { const [maj, min = 0] = req.split(".").map(Number), [hMaj, hMin = 0] = has.split(".").map(Number); return maj === extensionSdkMajor && hMaj === extensionSdkMajor && Number.isInteger(min) && min <= hMin }
// Store compiled scripts next to source directories, where catalog files cannot supply them.
export const bundledScriptPath = (dir: string, sdk: InstalledSdk) => `${dir}.bundle-${(sdk.cacheTag ?? sdk.version).replace(/[^A-Za-z0-9._-]/g, "_")}.js`
export const extensionCacheRoot = (env: Record<string, string | undefined>) => join(hyaCacheDir(env) ?? ".cache/hya", "tui-extensions")
let tmpSeq = 0
export async function writeBundledScript(path: string, script: string) { const tmp = `${path}.tmp-${process.pid}-${Date.now()}-${++tmpSeq}`; try { await writeFile(tmp, script, { mode: 0o444 }); await rename(tmp, path) } catch { await rm(tmp, { force: true }).catch(() => undefined) } }
export async function materialize(ext: CatalogExtension, cacheRoot: string): Promise<string> {
  const dir = join(cacheRoot, ext.preparedDigest), present = await access(join(dir, ".complete")).then(() => true, () => false)
  if (!present && ext.cached) throw new Error(`cached files for ${ext.preparedDigest} are gone; reload the catalog`)
  if (!present) { const staging = `${dir}.tmp-${process.pid}-${Date.now()}-${++tmpSeq}`; await rm(staging, { recursive: true, force: true }); for (const f of ext.files) { const t = join(staging, f.path); await mkdir(dirname(t), { recursive: true }); await writeFile(t, f.content, { mode: 0o444 }) } await writeFile(join(staging, ".complete"), ext.preparedDigest); await mkdir(cacheRoot, { recursive: true }); try { await rename(staging, dir) } catch { if (await access(join(dir, ".complete")).then(() => true, () => false)) await rm(staging, { recursive: true, force: true }).catch(() => undefined); else { await rm(dir, { recursive: true, force: true }); await rename(staging, dir) } } }
  return dir
}

export interface ChildProcess { stdin: { write(chunk: string): unknown; end(): unknown }; stdout: AsyncIterable<Uint8Array>; stderr: AsyncIterable<Uint8Array>; exited: Promise<number>; kill(signal?: "SIGTERM" | "SIGKILL"): void }
export type Spawn = (argv: string[]) => ChildProcess
export interface HostChannelOptions { argv: string[]; spawn?: Spawn; timeoutMs?: number; maxLineBytes?: number; maxPending?: number; serve: (method: string, params: Readonly<Record<string, unknown>>) => Promise<unknown>; log: (ext: string | undefined, line: string) => void; onExit: (reason: string) => void }
export class HostChannelError extends Error { override name = "HostChannelError" }
export class HostTimeoutError extends HostChannelError { override name = "HostTimeoutError" }
const defaultSpawn: Spawn = (argv) => Bun.spawn(argv, { env: {}, stdin: "pipe", stdout: "pipe", stderr: "pipe" }) as unknown as ChildProcess
export class HostChannel {
  private readonly child: ChildProcess; private readonly pending = new Map<number, { resolve: (v: unknown) => void; reject: (e: Error) => void; timer: Timer; method: string }>(); private nextId = 1; private ended: string | undefined; private stopping = false; private readonly timeoutMs: number; private readonly maxLineBytes: number; private readonly maxPending: number
  constructor(private readonly options: HostChannelOptions) {
    this.timeoutMs = options.timeoutMs ?? 5_000; this.maxLineBytes = options.maxLineBytes ?? MAX_FRAME_BYTES; this.maxPending = options.maxPending ?? 2048; this.child = (options.spawn ?? defaultSpawn)(options.argv)
    void this.readStream(this.child.stdout, (l) => this.handle(l), true)
    void this.readStream(this.child.stderr, (raw) => { const line = raw.slice(0, 4_000); if (!line.trim()) return; try { const p = JSON.parse(line) as { ext?: unknown; line?: unknown }; if (p && typeof p === "object" && typeof p.line === "string") return this.options.log(typeof p.ext === "string" ? p.ext : undefined, p.line) } catch {} this.options.log(undefined, line) }, false)
    void this.child.exited.then((c) => this.end(`exited with status ${c}`), () => this.end("exited"))
  }
  get failure() { return this.ended }
  request<T = unknown>(method: string, params: unknown, timeoutMs = this.timeoutMs): Promise<T> {
    if (this.ended) return Promise.reject(new HostChannelError(`extension host not running: ${this.ended}`))
    if (this.pending.size >= this.maxPending) return Promise.reject(new HostChannelError("too many pending extension requests"))
    const id = this.nextId++, { promise, resolve, reject } = Promise.withResolvers<T>(), timer = setTimeout(() => { this.pending.delete(id); reject(new HostTimeoutError(`${method} timed out after ${timeoutMs} ms`)) }, timeoutMs)
    this.pending.set(id, { resolve: (v) => resolve(v as T), reject, timer, method }); this.write({ jsonrpc: JSONRPC_VERSION, id, method, params }); return promise
  }
  async stop() { if (this.stopping) return; this.stopping = true; this.end("stopped"); try { this.child.stdin.end() } catch {} try { this.child.kill("SIGTERM") } catch {} await this.child.exited.catch(() => undefined) }
  private write(f: object) { try { this.child.stdin.write(`${JSON.stringify(f)}\n`) } catch (e) { this.fail(`write failed: ${e instanceof Error ? e.message : String(e)}`) } }
  private fail(r: string) { this.end(r); try { this.child.kill("SIGKILL") } catch {} }
  private end(r: string) { if (this.ended) return; this.ended = r; for (const p of this.pending.values()) { clearTimeout(p.timer); p.reject(new HostChannelError(`extension host ${r} (during ${p.method})`)) } this.pending.clear(); if (!this.stopping) this.options.onExit(r) }
  private async readStream(stream: AsyncIterable<Uint8Array>, onLine: (l: string) => void, strict: boolean) {
    const dec = new TextDecoder(); let buf = ""
    try {
      for await (const chunk of stream) {
        const next = dec.decode(chunk, { stream: true })
        buf = buf ? buf + next : next
        let pos = 0
        for (let nl = buf.indexOf("\n", pos); nl >= 0; nl = buf.indexOf("\n", pos)) {
          const end = nl > pos && buf.charCodeAt(nl - 1) === 13 ? nl - 1 : nl
          const l = buf.slice(pos, end); pos = nl + 1
          if (l) onLine(l)
          if (strict && this.ended) return
        }
        buf = pos === 0 ? buf : pos >= buf.length ? "" : buf.slice(pos)
        if (strict && buf.length > this.maxLineBytes) return this.fail(`frame exceeds ${this.maxLineBytes} bytes`)
        if (!strict && buf.length > 4_000) buf = buf.slice(-4_000)
      }
      if (!strict && buf) onLine(buf)
    } catch {}
  }
  private handle(line: string) {
    if (line.length > this.maxLineBytes) return this.fail(`frame exceeds ${this.maxLineBytes} bytes`)
    let msg: unknown; try { msg = JSON.parse(line) } catch { return this.fail("sent invalid JSON") }
    if (!msg || typeof msg !== "object" || !("jsonrpc" in msg) || msg.jsonrpc !== JSONRPC_VERSION || !("id" in msg)) return this.fail("sent a malformed JSON-RPC frame")
    const id = msg.id
    if ("method" in msg) { const params = "params" in msg && msg.params && typeof msg.params === "object" && !Array.isArray(msg.params) ? msg.params as Readonly<Record<string, unknown>> : {}; void this.options.serve(typeof msg.method === "string" ? msg.method : "", params).then((res) => this.write({ jsonrpc: JSONRPC_VERSION, id, result: res ?? null }), (e: unknown) => this.write({ jsonrpc: JSONRPC_VERSION, id, error: { code: -32000, message: e instanceof Error ? e.message : String(e) } })); return }
    const err = "error" in msg && msg.error && typeof msg.error === "object" && "message" in msg.error && typeof msg.error.message === "string" ? msg.error.message : undefined
    if (("result" in msg) === (err !== undefined)) return this.fail("sent a malformed JSON-RPC frame")
    if (typeof id !== "number") return this.fail("answered an unknown request id")
    const p = this.pending.get(id); if (!p) return; this.pending.delete(id); clearTimeout(p.timer); if (err !== undefined) p.reject(new HostChannelError(err)); else p.resolve("result" in msg ? msg.result : undefined)
  }
}

export const maxReadBytes = 1024 * 1024, maxListEntries = 2_000, maxWatches = 16, watchBatchMs = 100, maxBatchEvents = 100
export class FsAccessError extends Error { override name = "FsAccessError" }
type EntryKind = "file" | "dir" | "other"; interface Watch { readonly ext: string; readonly id: number; readonly path: string; readonly real: string; readonly watcher: FSWatcher; batch: FsEvent[]; timer?: Timer }
const kindOf = (e: { isFile(): boolean; isDirectory(): boolean }): EntryKind => e.isFile() ? "file" : e.isDirectory() ? "dir" : "other", inside = (root: string, child: string) => { const r = relative(root, child); return r === "" || (!r.startsWith("..") && !isAbsolute(r) && !r.startsWith(`..${sep}`)) }
async function realOrAncestor(path: string): Promise<string> { const rest: string[] = []; let cur = path; for (;;) { try { return join(await realpath(cur), ...rest.reverse()) } catch (e) { const parent = resolve(cur, ".."); if (parent === cur || (e instanceof Error && "code" in e && e.code !== "ENOENT")) throw new FsAccessError(`${path}: ${e instanceof Error ? e.message : String(e)}`); rest.push(relative(parent, cur)); cur = parent } } }
export class ExtensionFiles {
  private roots: readonly string[] = []; private realRoots: Promise<readonly string[]> = Promise.resolve([]); private readonly watches = new Map<string, Watch>()
  constructor(private readonly deliver: (ext: string, watch: number, events: readonly FsEvent[]) => void) {}
  setRoots(roots: readonly string[]) { if (roots.length === this.roots.length && roots.every((r, i) => r === this.roots[i])) return; this.roots = roots; this.realRoots = Promise.all(roots.map((r) => realpath(r).catch(() => resolve(r)))); void this.realRoots.then((real) => { for (const w of [...this.watches.values()]) if (!real.some((r) => inside(r, w.real))) this.close(w, true) }) }
  private async resolvePath(path: string) { const primary = this.roots[0]; if (!primary) throw new FsAccessError("no Project is open"); if (typeof path !== "string" || !path || path.includes("\0")) throw new FsAccessError("path required"); const real = await realOrAncestor(isAbsolute(path) ? resolve(path) : resolve(primary, path)); if (!(await this.realRoots).some((r) => inside(r, real))) throw new FsAccessError("outside the Project roots"); return real }
  async read(path: string) { const real = await this.resolvePath(path), info = await stat(real).catch(() => { throw new FsAccessError(`${path}: not found`) }); if (!info.isFile()) throw new FsAccessError(`${path}: not a file`); if (info.size > maxReadBytes) throw new FsAccessError("file larger than 1 MiB"); return { text: await readFile(real, "utf8") } }
  async list(path: string) { const es = await readdir(await this.resolvePath(path), { withFileTypes: true }).catch(() => { throw new FsAccessError(`${path}: not a directory`) }); return { entries: es.map((e) => ({ name: e.name, kind: kindOf(e) })).sort((a, b) => a.name.localeCompare(b.name)).slice(0, maxListEntries) } }
  async stat(path: string) { const i = await stat(await this.resolvePath(path)).catch(() => undefined); return i ? { kind: kindOf(i), size: i.size, mtime: i.mtimeMs } : null }
  async watch(ext: string, id: number, path: string, recursive: boolean) {
    if (!Number.isSafeInteger(id)) throw new FsAccessError("watch id required"); const real = await this.resolvePath(path), key = `${ext}\0${id}`
    if ([...this.watches.values()].filter((w) => w.ext === ext).length >= maxWatches) throw new FsAccessError(`at most ${maxWatches} watches`)
    if (this.watches.has(key)) throw new FsAccessError(`watch ${id} exists`)
    let watcher: FSWatcher; try { watcher = watchPath(real, { recursive, persistent: false }) } catch (e) { throw new FsAccessError(`${path}: ${e instanceof Error ? e.message : String(e)}`) }
    const entry: Watch = { ext, id, path, real, watcher, batch: [] }
    watcher.on("change", (ev, f) => { if (entry.batch.length >= maxBatchEvents) return; const n = typeof f === "string" ? f : f?.toString() ?? ""; entry.batch.push({ path: n ? join(path, n) : path, kind: ev === "rename" ? "rename" : "change" }); entry.timer ??= setTimeout(() => { entry.timer = undefined; const evs = entry.batch; entry.batch = []; if (evs.length) this.deliver(entry.ext, entry.id, evs) }, watchBatchMs) })
    watcher.on("error", () => this.close(entry, true)); this.watches.set(key, entry); return null
  }
  unwatch(ext: string, id: number) { const w = this.watches.get(`${ext}\0${id}`); if (w) this.close(w, false); return null }
  release(ext: string) { for (const w of [...this.watches.values()]) if (w.ext === ext) this.close(w, false) }
  private close(w: Watch, tell: boolean) { clearTimeout(w.timer); w.watcher.close(); this.watches.delete(`${w.ext}\0${w.id}`); if (tell) this.deliver(w.ext, w.id, [{ path: w.path, kind: "closed" }]) }
}
