// Only project the provider request. The host restores the original transcript
// after chat.params, including the exact output used for replay and re-reads.
type Row = Record<string, unknown>;

function row(value: unknown): value is Row {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

// The hook replaces a whole JSON message array. Avoid round-tripping opaque
// provider data containing integers that JSON.parse cannot represent exactly.
// Bound work even when the history includes large attachments or deep tool JSON.
function safeHistory(messages: unknown[]): boolean {
  let nodes = 32_768, chars = 2 * 1024 * 1024;
  function visit(value: unknown, depth: number): boolean {
    if (--nodes < 0 || depth > 64) return false;
    if (typeof value === "string") return (chars -= value.length) >= 0;
    if (typeof value === "number") {
      return Number.isFinite(value) && (!Number.isInteger(value) || Number.isSafeInteger(value));
    }
    if (Array.isArray(value)) return value.every(v => visit(v, depth + 1));
    if (row(value)) {
      for (const k in value) {
        if ((chars -= k.length) < 0 || !visit(value[k], depth + 1)) return false;
      }
    }
    return true;
  }
  return visit(messages, 0);
}

type Anchor = { id: string; index: number; text: string };
const MARKER = "[oneshot history: ";

// A reverse line splice keeps the newest file verbatim. Split on LF, retaining
// CRs and a trailing empty line, so even an EOF newline change is reversible.
function earlierRead(old: string, current: string, source: string): string | undefined {
  const a = old.split("\n"), b = current.split("\n");
  let first = 0, last = 0;
  const limit = Math.min(a.length, b.length);
  while (first < limit && a[first] === b[first]) first++;
  while (first + last < limit && a[a.length - 1 - last] === b[b.length - 1 - last]) last++;
  if (!first && !last) return;
  const middle = JSON.stringify(a.slice(first, a.length - last));
  return `${MARKER}earlier version of ${source}. Split that output on LF, keep its first ${first} lines, insert ${middle}, keep its last ${last} lines, then join with LF.]`;
}

function compactPart(part: Row, index: number, anchors: Map<string, Anchor>): Row | undefined {
  const { name, state, call_id: id } = part;
  if ((name !== "read" && name !== "bash") || typeof id !== "string" ||
      !/^[\w-]{1,96}$/.test(id) || !row(state) || state.phase !== "completed") return;
  const { input, output } = state;
  if (!row(input) || !row(output) || !row(output.metadata)) return;
  const { metadata: meta, output: text } = output;
  if (meta.truncated !== false || typeof text !== "string" || text.startsWith(MARKER) ||
      text.length > 128 * 1024 || "attachments" in output || "artifact" in meta ||
      "outputPath" in meta || "status" in output || "timed_out" in output) return;

  // Compare actual completed receipts, never infer that a command or read can
  // be skipped. Include arguments and resolved location, not just the title.
  let location: string;
  if (name === "read") {
    if (typeof input.path !== "string" || typeof meta.path !== "string" ||
        meta.lineStart !== 1 || meta.lineEnd !== meta.totalLines ||
        !Number.isSafeInteger(meta.totalLines) || meta.nextOffset != null) return;
    location = meta.path;
  } else {
    if (typeof input.command !== "string" || input.background || typeof meta.cwd !== "string" ||
        meta.timedOut || meta.background || output.exit_code !== 0 ||
        !text.endsWith("[exit code: 0]")) return;
    location = meta.cwd;
  }
  const key = JSON.stringify([name, location, input]);
  const anchor = anchors.get(key);
  if (anchor && text.length >= 1024 && anchor.id !== id) {
    const source = `${name} result ${index - anchor.index} tool call(s) later (${anchor.id})`;
    let ref: string | undefined;
    if (text === anchor.text) {
      ref = `${MARKER}identical output to ${source}.]` + (name === "bash" ? "\n[exit code: 0]" : "");
    } else if (name === "read" && anchor.text.length <= text.length * 4) {
      ref = earlierRead(text, anchor.text, source);
    }
    // Compare encoded sizes because the JSON splice itself can contain escapes.
    if (ref && Buffer.byteLength(JSON.stringify(ref)) + 256 < Buffer.byteLength(JSON.stringify(text))) {
      return { ...part, state: { ...state, output: { ...output, output: ref } } };
    }
  }
  // Anchor only verbatim outputs, never another reference. No cross-request cache.
  anchors.set(key, { id, index, text });
}

/** chat.params/full_history. Omit patch.messages altogether if nothing shrinks. */
export function compactContext(messages: unknown[]): unknown[] | undefined {
  if (!Array.isArray(messages) || !safeHistory(messages)) return;
  const anchors = new Map<string, Anchor>();
  let result: unknown[] | undefined;
  let turn: string | undefined, index = 0;
  for (let i = messages.length - 1; i >= 0; i--) {
    const message = messages[i];
    if (!row(message) || message.role !== "assistant" ||
        typeof message.id !== "string" || !Array.isArray(message.parts)) {
      anchors.clear();
      continue;
    }
    // A single assistant turn can span several wire messages with the same id.
    if (turn !== message.id) anchors.clear();
    turn = message.id;
    let parts: unknown[] | undefined;
    for (let j = message.parts.length - 1; j >= 0; j--) {
      const part = message.parts[j];
      if (!row(part) || part.type !== "tool") continue;
      const update = compactPart(part, ++index, anchors);
      if (update) (parts ??= message.parts.slice())[j] = update;
    }
    if (parts) (result ??= messages.slice())[i] = { ...message, parts };
  }
  return result;
}
