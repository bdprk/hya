import { expect, test } from "bun:test";
import { compactContext } from "./context";

// Mirror hya-domain Message/Part/ToolPartState and built-in read/bash receipts.
// A single assistant id spans multiple serialized batches in a single turn.
const uuid = (n: number) => `01955d63-7f08-7725-81f9-${String(n).padStart(12, "0")}`;
const content = "hello, 世界 👋\r\n".repeat(200);

function receipt(n: number, text = content, name = "read") {
  const lines = text.split("\n").length - Number(text.endsWith("\n"));
  const input = name === "read" ? { path: "notes" } : { command: "show" };
  const metadata = name === "read"
    ? { path: "/work/notes", lineStart: 1, lineEnd: lines, totalLines: lines, truncated: false, nextOffset: null }
    : { cwd: "/work", truncated: false };
  const output = name === "read" ? { title: "notes", output: text, metadata }
    : { title: "show", output: text + "[exit code: 0]", metadata, exit_code: 0 };
  return {
    type: "tool", name, id: uuid(n), call_id: uuid(n + 100),
    provider_data: { call_id: `upstream_${n}` },
    state: { phase: "completed", input, output, time_ms: n },
  };
}

function assistant(...parts: unknown[]) {
  return { role: "assistant", id: uuid(500), agent: "agent", model: "test/model", parts, finish: "tool_calls" };
}

function output(messages: unknown[], message = 0, part = 0) {
  const { parts } = messages[message] as ReturnType<typeof assistant>;
  return (parts[part] as ReturnType<typeof receipt>).state.output.output;
}

test("compacts earlier receipts across wire batches without changing the canonical history or latest output", () => {
  const user = { role: "user", id: uuid(501), parts: [{ type: "text", id: uuid(502), text: content }] };
  const old = receipt(1), current = receipt(4);
  const signed = { type: "reasoning", id: uuid(3), text: "reasoning", provider_data: { signature: "opaque" } };
  const request = { model: "test/model", messages: [user, assistant(old, signed), assistant(receipt(2), current)] };
  const original = JSON.stringify(request);
  const patched = compactContext(request.messages)!;
  expect(JSON.stringify(request)).toEqual(original);
  expect(patched[0]).toBe(user);
  const marker = output(patched, 1);
  expect(marker).toContain("identical output");
  expect(marker).toContain("2 tool call(s) later");
  expect(marker).toContain(current.call_id);
  expect(output(patched, 2)).toContain(current.call_id);
  expect(output(patched, 2, 1)).toBe(content);
  expect(patched[1]).toEqual(assistant({
    ...old, state: { ...old.state, output: { ...old.state.output, output: marker } },
  }, signed));
  expect((patched[2] as ReturnType<typeof assistant>).parts[1]).toBe(current);
  expect(compactContext(patched)).toBeUndefined();
  const after = JSON.stringify({ ...request, messages: patched });
  const saved = Buffer.byteLength(original) - Buffer.byteLength(after);
  const expected = 2 * Buffer.byteLength(JSON.stringify(content))
    - Buffer.byteLength(JSON.stringify(marker)) - Buffer.byteLength(JSON.stringify(output(patched, 2)));
  expect(saved).toBe(expected);
  expect(saved).toBeGreaterThan(8_000);
});

test("reverse splice reconstructs historical bytes across edits, including CRLF, quotes and EOF", () => {
  const variants = [
    [content + 'old"\\\r\n' + content, content + "new\nnew\n" + content],
    [content, content.slice(0, -1)],
    [content.slice(0, -1), content],
    [content, "added\n" + content],
    ["removed\n" + content, content],
    [content + "尾行", content + "新行"],
  ];
  for (const [earlier, newest] of variants) {
    const write = { ...receipt(2), name: "edit" };
    const messages = [assistant(receipt(1, earlier), write), assistant(receipt(3, newest))];
    const patch = compactContext(messages)!;
    expect(output(patch, 1)).toBe(newest);
    expect(patch[1]).toBe(messages[1]);
    expect((patch[0] as ReturnType<typeof assistant>).parts[1]).toBe(write);
    const marker = output(patch);
    const [, first, middle, last] = /first (\d+) lines, insert (.*), keep its last (\d+) lines/s.exec(marker)!;
    const lines = newest.split("\n");
    const restored = [...lines.slice(0, Number(first)), ...JSON.parse(middle), ...lines.slice(lines.length - Number(last))];
    expect(restored.join("\n")).toBe(earlier);
  }
});

test("only successful identical foreground command captures shrink and retain visible exit code", () => {
  const earlier = receipt(1, content, "bash"), newest = receipt(2, content, "bash");
  const batch = assistant(earlier, newest);
  const patch = compactContext([batch])!;
  expect(output(patch)).toContain(newest.call_id);
  expect(output(patch)).toEndWith("[exit code: 0]");
  expect(output(patch, 0, 1)).toBe(newest.state.output.output);
  for (const change of [
    { exit_code: 1 }, { timed_out: "deadline" }, { status: "partial" },
    { output: content }, { output: "different\n" + content + "[exit code: 0]" },
    ...[{ truncated: true }, { background: true }, { timedOut: true }, { cwd: "/other" },
      { artifact: "artifact://receipt" }, { outputPath: "log" }]
      .map(m => ({ metadata: { ...earlier.state.output.metadata, ...m } })),
  ]) {
    const altered = { ...earlier, state: { ...earlier.state, output: { ...earlier.state.output, ...change } } };
    expect(compactContext([assistant(altered, newest)])).toBeUndefined();
  }
  earlier.state.input.command = "other";
  expect(compactContext([batch])).toBeUndefined();
});

test("errors, evictions, truncated pages, attachments, other tools and different reads pass through", () => {
  const a = receipt(1), b = receipt(2), { state } = a;
  for (const change of [
    { phase: "error", message: content }, { phase: "running" }, { phase: "pending" },
    { input: { path: "other" } }, { input: { path: "notes", limit: 10 } },
    { output: "[evicted]" }, { output: { ...state.output, attachments: [{ data: content }] } },
    ...[{ path: "/other" }, { truncated: true }, { nextOffset: 19 }, { lineStart: 2 }, { lineEnd: 2 }]
      .map(m => ({ output: { ...state.output, metadata: { ...state.output.metadata, ...m } } })),
  ]) {
    const altered = { ...a, state: { ...state, ...change } };
    expect(compactContext([assistant(altered, b)])).toBeUndefined();
    expect(compactContext([assistant(b, altered)])).toBeUndefined();
  }
  expect(compactContext([assistant({ ...a, name: "unrelated" }, { ...b, name: "unrelated" })])).toBeUndefined();
  expect(compactContext([assistant(receipt(3, "short"), receipt(4, "short"))])).toBeUndefined();
  expect(compactContext([assistant(a, receipt(3, "z".repeat(4000)))])).toBeUndefined();
});

test("no cross-turn or cross-request state and no unsafe JSON round-trips", () => {
  const a = assistant(receipt(1)), b = assistant(receipt(2));
  expect(compactContext([a])).toBeUndefined();
  expect(compactContext([b])).toBeUndefined();
  expect(compactContext([a, { ...b, id: uuid(503) }])).toBeUndefined();
  for (const role of ["user", "system"]) {
    expect(compactContext([a, { role, id: uuid(504), parts: [receipt(3)] }, b])).toBeUndefined();
  }
  for (const provider_data of [2 ** 60, Number.POSITIVE_INFINITY, "x".repeat(2 ** 21),
    Array(33_000).fill(null), Array(65).fill(null).reduce((d) => [d], null)]) {
    expect(compactContext([{ ...a, provider_data }, b])).toBeUndefined();
  }
  expect(compactContext([null, undefined, 1, [], {}, { role: "assistant", parts: [null] }])).toBeUndefined();
});
