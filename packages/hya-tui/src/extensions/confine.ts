import { CString, dlopen, FFIType, ptr, toArrayBuffer } from "bun:ffi"
import { closeSync, openSync, readSync, realpathSync, statSync } from "node:fs"
import { dirname } from "node:path"

const unavailable = (r: string): never => { process.stderr.write(`${r}\n`); process.exit(97) }
const sep = process.argv.indexOf("--"), readable = sep < 0 ? [] : process.argv.slice(2, sep).map((p) => realpathSync(p)), program = sep < 0 ? [] : process.argv.slice(sep + 1)
if (sep < 0 || !program.length) unavailable("usage: confine.ts <readable>... -- <program> <args>...")
const executable = realpathSync(program[0]!), cArray = (vals: readonly string[], keep: Buffer[]) => { const arr = Buffer.alloc((vals.length + 1) * 8); vals.forEach((v, i) => { const b = Buffer.from(`${v}\0`); keep.push(b); arr.writeBigUInt64LE(BigInt(ptr(b)), i * 8) }); return arr }
function elfInterpreter(path: string): string | undefined {
  const fd = openSync(path, "r")
  try {
    const h = Buffer.alloc(64); if (readSync(fd, h, 0, 64, 0) < 64 || h.readUInt32BE(0) !== 0x7f454c46) return undefined
    const phoff = Number(h.readBigUInt64LE(0x20)), size = h.readUInt16LE(0x36), count = h.readUInt16LE(0x38), ph = Buffer.alloc(size * count)
    if (readSync(fd, ph, 0, ph.length, phoff) < ph.length) return undefined
    for (let i = 0; i < count; i++) { const at = i * size; if (ph.readUInt32LE(at) !== 3) continue; const off = Number(ph.readBigUInt64LE(at + 8)), len = Number(ph.readBigUInt64LE(at + 32)); if (len <= 1 || len > 4096) return undefined; const buf = Buffer.alloc(len - 1); return readSync(fd, buf, 0, buf.length, off) < buf.length ? undefined : buf.toString() }
    return undefined
  } finally { closeSync(fd) }
}
function confineLinux(): (path: Buffer, argv: Buffer, envp: Buffer) => number {
  const libc = dlopen("libc.so.6", { syscall: { args: [FFIType.i64, FFIType.u64, FFIType.u64, FFIType.u64, FFIType.u64], returns: FFIType.i64 }, prctl: { args: [FFIType.i32, FFIType.u64, FFIType.u64, FFIType.u64, FFIType.u64], returns: FFIType.i32 }, execve: { args: [FFIType.ptr, FFIType.ptr, FFIType.ptr], returns: FFIType.i32 }, __errno_location: { args: [], returns: FFIType.ptr } })
  const errno = () => new Int32Array(toArrayBuffer(libc.symbols.__errno_location()!, 0, 4))[0], abi = Number(libc.symbols.syscall(444n, 0n, 0n, 1n, 0n))
  if (abi < 1) unavailable(`Landlock is not available in this kernel (errno ${errno()}); enable CONFIG_SECURITY_LANDLOCK and the landlock LSM`)
  const attr = Buffer.alloc(24); attr.writeBigUInt64LE(((1n << 13n) - 1n) | (abi >= 2 ? 1n << 13n : 0n) | (abi >= 3 ? 1n << 14n : 0n) | (abi >= 5 ? 1n << 15n : 0n), 0); attr.writeBigUInt64LE(abi >= 4 ? 3n : 0n, 8); attr.writeBigUInt64LE(abi >= 6 ? 3n : 0n, 16)
  const ruleset = Number(libc.symbols.syscall(444n, BigInt(ptr(attr)), BigInt(abi >= 6 ? 24 : abi >= 4 ? 16 : 8), 0n, 0n)); if (ruleset < 0) unavailable(`landlock_create_ruleset failed (errno ${errno()})`)
  const EXEC = 1n, WR = 2n, RD = 4n, RDIR = 8n, FILE_MASK = EXEC | WR | RD | (1n << 14n) | (1n << 15n)
  const allow = (p: string, access: bigint) => { let fd: number; try { fd = openSync(p, 0o10000000 | 0o2000000) } catch { return }; const rule = Buffer.alloc(12); rule.writeBigUInt64LE(statSync(p).isDirectory() ? access : access & FILE_MASK, 0); rule.writeInt32LE(fd, 8); if (libc.symbols.syscall(445n, BigInt(ruleset), 1n, BigInt(ptr(rule)), 0n) !== 0n) unavailable(`landlock_add_rule ${p} failed (errno ${errno()})`) }
  for (const p of ["/usr", "/lib", "/lib64", "/lib32", "/bin", "/etc/ld.so.cache", ...readable]) allow(p, RD | RDIR)
  allow(dirname(executable), RD | RDIR | EXEC); const interp = elfInterpreter(executable); if (interp) { allow(interp, RD | EXEC); allow(realpathSync(interp), RD | EXEC) }
  allow(`/proc/${process.pid}`, RD | RDIR); allow("/dev/null", RD | WR); allow("/dev/urandom", RD)
  const arch = process.arch === "arm64" ? { a: 0xc00000b7, s: 198, sp: 199 } : process.arch === "x64" ? { a: 0xc000003e, s: 41, sp: 53 } : unavailable(`seccomp filter not defined for ${process.arch}`)
  const ins = (c: number, jt: number, jf: number, k: number) => { const b = Buffer.alloc(8); b.writeUInt16LE(c, 0); b[2] = jt; b[3] = jf; b.writeUInt32LE(k >>> 0, 4); return b }
  const filter = Buffer.concat([ins(0x20, 0, 0, 4), ins(0x15, 1, 0, arch.a), ins(0x06, 0, 0, 0x80000000), ins(0x20, 0, 0, 0), ins(0x35, 5, 0, 0x40000000), ins(0x15, 4, 0, arch.s), ins(0x15, 3, 0, arch.sp), ins(0x35, 0, 1, 425), ins(0x25, 0, 1, 427), ins(0x06, 0, 0, 0x7fff0000), ins(0x06, 0, 0, 0x00050001)])
  const fprog = Buffer.alloc(16); fprog.writeUInt16LE(filter.length / 8, 0); fprog.writeBigUInt64LE(BigInt(ptr(filter)), 8)
  if (libc.symbols.prctl(38, 1n, 0n, 0n, 0n) !== 0) unavailable(`no_new_privs failed (errno ${errno()})`)
  if (libc.symbols.syscall(446n, BigInt(ruleset), 0n, 0n, 0n) !== 0n) unavailable(`landlock_restrict_self failed (errno ${errno()})`)
  if (libc.symbols.prctl(22, 2n, BigInt(ptr(fprog)), 0n, 0n) !== 0) unavailable(`seccomp filter failed (errno ${errno()})`)
  return (p, a, e) => { libc.symbols.execve(ptr(p), ptr(a), ptr(e)); return errno() ?? -1 }
}
function confineDarwin(): (path: Buffer, argv: Buffer, envp: Buffer) => number {
  let sb; try { sb = dlopen("/usr/lib/libsandbox.1.dylib", { sandbox_init: { args: [FFIType.ptr, FFIType.u64, FFIType.ptr], returns: FFIType.i32 } }) } catch (e) { unavailable(`libsandbox unavailable: ${e instanceof Error ? e.message : String(e)}`) }
  const libc = dlopen("/usr/lib/libSystem.B.dylib", { execve: { args: [FFIType.ptr, FFIType.ptr, FFIType.ptr], returns: FFIType.i32 }, __error: { args: [], returns: FFIType.ptr } })
  // Mirror the native macOS profile in hya-backend/src/confine.rs.
  const exe = JSON.stringify(executable), paths = readable.map((p) => `(subpath ${JSON.stringify(p)})`).join(" ")
  const profile = `(version 1)
    (deny default)
    (allow process-exec (literal ${exe}))
    (allow process-fork)
    (allow signal (target self))
    (allow sysctl-read)
    (allow mach-lookup)
    (allow ipc-posix-shm)
    (allow file-read-metadata)
    (allow file-read* (literal "/") (literal ${exe})
      (subpath "/usr/lib") (subpath "/usr/share") (subpath "/System")
      (subpath "/Library/Apple") (subpath "/private/var/db") (subpath "/dev")
      ${paths})
    (allow file-write* (literal "/dev/null"))`
  const err = Buffer.alloc(8)
  if (sb!.symbols.sandbox_init(ptr(Buffer.from(`${profile}\0`)), 0n, ptr(err)) !== 0) { const msg = err.readBigUInt64LE(0); unavailable(`sandbox_init failed: ${msg ? new CString(Number(msg)).toString() : "unknown error"}`) }
  return (p, a, e) => { libc.symbols.execve(ptr(p), ptr(a), ptr(e)); return new Int32Array(toArrayBuffer(libc.symbols.__error()!, 0, 4))[0] ?? -1 }
}
const execve = process.platform === "linux" ? confineLinux() : process.platform === "darwin" ? confineDarwin() : unavailable(`no OS sandbox for ${process.platform}`), keep: Buffer[] = [], failed = execve(Buffer.from(`${executable}\0`), cArray(program, keep), cArray([], keep))
process.stderr.write(`execve ${executable} failed (errno ${failed})\n`); process.exit(98)
