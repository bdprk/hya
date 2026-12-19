// Exercise only trusted local builds. Pass the root of extracted packages to
// verify their asset lists independently of the source checkout.
import { strict as assert } from "node:assert";
import { join, resolve } from "node:path";

const unpacked = Bun.argv[2];
const entries = [
  ["provider-anthropic", "dist/main.mjs"],
  ["disk-inspector", "backend/main.ts"],
  ["jev-model-router", "router.ts"],
  ["model-fallback", "fallback.ts"],
  ["oneshot", "oneshot.ts"],
  ["orchestrator", "runtime.ts", "workflow"],
  ["token-summary", "summary.ts"],
] as const;

function exercise(name: string, argv: string[], frames: unknown[]) {
  const kind = name === "provider-anthropic" ? "builtin" : "extra";
  const cwd = unpacked ? resolve(unpacked, name) : join(import.meta.dir, "../..", kind, name);
  const data = frames.map((frame) => JSON.stringify(frame) + "\n").join("");
  const child = Bun.spawnSync([process.execPath, "run", ...argv], {
    cwd,
    stdin: new TextEncoder().encode(data),
    stdout: "pipe",
    stderr: "pipe",
    env: { ...process.env, HYA_BUNDLE_CONFIG_FILE: undefined, HYA_BUNDLE_CONFIG_DIR: undefined },
    timeout: 5000,
  });
  assert.equal(child.exitCode, 0, name + " " + child.stderr);
  return child.stdout.toString().trim().split("\n").map((line) => JSON.parse(line));
}

const init = { jsonrpc: "2.0", id: 1, method: "initialize", params: { protocol_version: 1 } };
const stop = { jsonrpc: "2.0", id: 2, method: "shutdown", params: {} };
for (const [name, ...argv] of entries) {
  const replies = exercise(name, argv, [{ ...init, id: "start" }, { jsonrpc: "2.0", method: "event" }, stop]);
  assert.equal(replies.length, 2);
  assert.equal(replies[0].id, "start");
  assert.equal(replies[0].result.protocol_version, 1);
  assert.equal(replies[0].result.plugin.id, name);
  assert.deepEqual(replies[1], { jsonrpc: "2.0", id: 2, result: {} });
  console.log(name, "PASS");
}

// The host can start a request with the same ID as an outstanding reverse call.
const [reverse, reply, completed] = exercise("token-summary", ["summary.ts"], [
  { jsonrpc: "2.0", id: 83, method: "api/request", params: {
    api: "usage", method: "GET", query: { scope: "session" },
    host_capability: "test", session: "s", call: "c",
  } },
  init,
  { jsonrpc: "2.0", id: 1, error: { code: 123, message: "test error" } },
]);
assert.equal(reverse.method, "host/capability");
assert.equal(reverse.params.method, "session.usage");
assert.equal(reverse.id, init.id);
assert.equal(reply.result.plugin.id, "token-summary");
assert.equal(completed.id, 83);
assert.deepEqual(completed.result, { status: 500, body: { error: "test error" } });
console.log("interleaved reverse call PASS");

const [call, failed] = exercise("token-summary", ["summary.ts"], [
  { jsonrpc: "2.0", id: "usage", method: "api/request", params: {
    api: "usage", method: "GET", query: { scope: "session" },
    host_capability: "test", session: "s", call: "c",
  } },
  { jsonrpc: "2.0", id: 1, error: null },
]);
assert.equal(call.method, "host/capability");
assert.equal(failed.id, "usage");
assert.deepEqual(failed.result, { status: 500, body: { error: "Malformed host response" } });
console.log("malformed reverse response PASS");
