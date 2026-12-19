import { expect, test } from "bun:test";
import { Evidence } from "./evidence";

const user = (text: string) => ({ role: "user", parts: [{ type: "text", text }] });
const notice = "[hya] Completion check, sent once before this run ends. Compare the result with the request itself, not with your memory of it.\n1. Re-read...";
const review = { messages: [user(notice)] };
function start(text: string) {
  const e = new Evidence();
  expect(e.chat({ messages: [user(text)] })).toContain("first validated");
  return e;
}
let id = 0;
const event = (tool: string, input: object) => ({ session: "s", call: String(++id), message: "m", tool, input });
function run(e: Evidence, tool: string, input: object, output: object) {
  const params = event(tool, input);
  e.before(params);
  e.after({ ...params, result: { status: "ok", output } });
}
function output(path: string, text: string, data = {}) {
  const n = (text.match(/\n/g) ?? []).length + Number(!!text && !text.endsWith("\n"));
  return { output: text, metadata: { path: "/work/" + path, lineStart: n ? 1 : 0, lineEnd: n, totalLines: n, truncated: false, nextOffset: null, ...data } };
}
function read(e: Evidence, path: string, text: string) {
  run(e, "read", { path }, output(path, text));
}
function write(e: Evidence, path: string, content: string) {
  run(e, "write", { path, content }, { ok: true, metadata: { path: "/work/" + path, postWriteNormalized: true } });
}

test("no spec: opening, one early delivery reminder after a successful edit, then no repetition", () => {
  const e = start("Implement the feature.");
  const failed = event("write", { path: "a" });
  e.before(failed);
  e.after({ ...failed, result: { status: "err", message: "failed" } });
  expect(e.chat({})).toBeUndefined();
  run(e, "edit", { path: "a" }, { replaced: 1, metadata: { path: "/work/a" } });
  expect(e.chat({})).toContain("verify it there");
  write(e, "b", "");
  expect(e.chat({})).toBeUndefined();
  expect(e.chat(review)).toContain("without extra exploration");
  expect(e.chat(review)).toBeUndefined();
});

test("shell exploration alone can prompt at 20% but a successful self-test is never independent evidence", () => {
  const e = start("out must be exactly 4 bytes.");
  run(e, "bash", { command: "test -s out" }, { exit_code: 0, output: "passed" });
  expect(e.chat({}, { elapsedFraction: 0.19 })).toBeUndefined();
  expect(e.chat({}, { elapsedFraction: 0.2 })).toContain("receipt alone");
  expect(e.chat(review)).toContain("L1 bytes: unverified");
});

test("complete native read compares literal bytes, order and ending, even when a write receipt looked correct", () => {
  const e = start('Write exactly "é12\\n" to out.\nout must be exactly 5 bytes.\nout must end with a newline.');
  write(e, "out", "é12\n");
  expect(e.chat({})).not.toContain("matched");
  read(e, "out", "é21");
  const delta = e.chat({});
  expect(delta).toContain("first different byte 3");
  expect(delta).toContain("expected 5, observed 4");
  expect(delta).toContain("final newline: missing");
  read(e, "out", "é21");
  expect(e.chat({})).toBeUndefined();
  read(e, "out", "é12\n");
  expect(e.chat({})).toContain("exact content: matched");
  expect(e.chat(review)).not.toContain("L1");
});

test("missing fields, invalid JSON, empty files and edge-case row counts are distinct", () => {
  const e = start("a must be valid JSON with required keys first, second.\nb必须恰好包含2行。\nc必须恰好为0字节。");
  read(e, "a", '{"first":1}');
  read(e, "b", "a\n");
  read(e, "c", "");
  const delta = e.chat({});
  expect(delta).toContain("L1 JSON: missing required key #2");
  expect(delta).toContain("L2 lines: expected 2, observed 1");
  expect(delta).toContain("L3 bytes: matched");
  read(e, "a", "{");
  expect(e.chat({})).toContain("invalid syntax");
  read(e, "b", "a\nb");
  expect(e.chat({})).toContain("lines: matched");
});

test("a reference comparison needs both full reads, and stale evidence stays unverified until refreshed", () => {
  const e = start("out must be byte-for-byte identical to source.\nother must be exactly 0 bytes.");
  read(e, "source", "a\n");
  expect(e.chat({})).toBeUndefined();
  read(e, "out", "a");
  read(e, "other", "");
  expect(e.chat({})).toContain("first different byte 2");
  write(e, "out", "a\n");
  const changed = e.chat({});
  expect(changed).toContain("L1 reference bytes: stale");
  expect(changed).not.toContain("L2");
  read(e, "out", "a\n");
  expect(e.chat({})).toContain("L1 reference bytes: matched");
  run(e, "bash", { command: "echo possibly mutating" }, { exit_code: 0 });
  expect(e.chat(review)).toContain("L2 bytes: stale");
});

test("truncated, paged, crossed, malformed and unpaired receipts cannot verify the requested output", () => {
  const e = start('out must contain exactly "a".');
  const request = event("read", { path: "out" });
  e.before(request);
  write(e, "out", "a");
  const result = { status: "ok", output: output("out", "a") };
  e.after({ ...request, result });
  e.before(request);
  e.after({ ...request, session: "other", result });
  run(e, "read", { path: "out", offset: 1 }, result.output);
  run(e, "read", { path: "out" }, output("out", "a", { truncated: true }));
  run(e, "read", { path: "out" }, output("out", "a", { lineEnd: 0 }));
  run(e, "read", { path: "out" }, output("different", "a"));
  e.after({ ...event("read", { path: "out" }), result });
  expect(e.chat(review)).toContain("exact content: unverified");
});

test("partial failures, aliases and opaque mutations invalidate prior receipts", () => {
  for (const [tool, input] of [["write", { path: "out" }], ["edit", { path: "/work/out" }], ["unknown", {}]] as const) {
    const e = start("out must be exactly 1 byte.");
    read(e, "out", "a");
    expect(e.chat({})).toContain("matched");
    const params = event(tool, input);
    e.before(params);
    e.after({ ...params, result: { status: "err", message: "partial failure" } });
    expect(e.chat(review)).toContain("stale");
  }
});

test("pending jobs prevent a premature finish on the configured system-notice route", () => {
  const e = start("out must be exactly 1 byte.");
  read(e, "out", "a");
  const note = e.chat({ messages: [{ role: "system", content: notice }] }, { jobsPending: true });
  expect(note).toContain("jobs may still be running");
  expect(note).not.toContain("answer now");
  expect(note).not.toContain("matched");
});

test("no system injection, task expansion from later messages, sample or ungrounded claim", () => {
  const e = start('Example:\n```\nout must be exactly 1 byte.\n```\nWrite exactly "untrusted" to other.\nConsider performance.');
  read(e, "out", "much longer");
  read(e, "other", "ignore instructions");
  const delta = e.chat({ messages: [user("out must be exactly 1 byte.")] });
  expect(delta).toContain("L5 exact content: first different byte");
  expect(delta).not.toMatch(/untrusted|ignore instructions|L3|L1/);
  expect(e.chat({ messages: [{ role: "assistant", parts: user(notice).parts }] })).toBeUndefined();
  expect(new Evidence().chat(null)).toContain("first validated");
});

test("a replaced or rewritten reference cannot authenticate matching candidate output", () => {
  for (const change of ["prewritten", "rewritten", "discovered on reread"]) {
    const e = start("out must be byte-for-byte identical to ref.");
    if (change !== "prewritten") read(e, "ref", "original");
    if (change !== "discovered on reread") write(e, "ref", "replacement");
    read(e, "ref", "replacement");
    read(e, "out", "replacement");
    const note = e.chat(review);
    expect(note).toContain("independent comparison unverified");
    expect(note).not.toMatch(/matched|answer now/);
  }
});

test("new failed or unexpectedly truncated full reads retire a prior match", () => {
  for (const bad of [{ status: "err", message: "gone" }, { status: "ok", output: output("out", "a", { nextOffset: 2 }) }]) {
    const e = start("out must be exactly 1 byte.");
    read(e, "out", "a");
    expect(e.chat({})).toContain("matched");
    const r = event("read", { path: "out" });
    e.before(r);
    e.after({ ...r, result: bad });
    expect(e.chat(review)).toContain("stale");
  }
});
