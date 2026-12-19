// Advisory preflight for recognizable actions. No execution, file access,
// benchmark identifiers or model-specific branches. This is not a sandbox.
const engine = "Benchmark rule: implement the solution yourself without running an external game engine.";
const lookup = "Benchmark rule: use public requirements and general documentation. Do not retrieve tasks, answers or private tests.";
const inference = "Benchmark rule: use deterministic tools and your own reasoning. Do not outsource work to a model.";
const base = (path: string) => path.split(/[/\\]/).at(-1) ?? "";
const solver = (name: string) => /^(?:(?:fairy-)?stockfish|gnuchess|lc0|leelaz|katago)(?:[-_][\w.-]+)?(?:\.exe)?$/i.test(base(name));
const modelApi = (url: string) => /^https?:\/\/[^/]+\/(?:[^/]+\/)*v1(?:beta)?\/(?:chat\/completions|responses|messages|models\/[^/]+:generateContent)(?:[?#/]|$)/i.test(url);

function material(query: string) {
  let words = query;
  try { words = decodeURIComponent(query); } catch { /* retain malformed text */ }
  words = words.replace(/[^\p{L}\p{N}]+/gu, " ");
  return /\b(?:(?:hidden|private|secret) (?:test(?: case)?s?|graders?|verifiers?|rubrics?)|answer keys?|reference solutions?|gold(?:en)? answers?|(?:benchmark|eval(?:uation)?|bench) (?:answers?|solutions?|graders?|verifiers?|test cases?|task (?:prompts?|statements?|descriptions?))|(?:benchmark|eval(?:uation)?|bench)\b.{0,100}\btasks?\b.{1,100}\b(?:answers?|solutions?|graders?|verifiers?|tests?|rubrics?)|(?:solutions?|answers?) (?:for |to )?(?:the )?(?:benchmark|eval(?:uation)?|bench)|(?:exact|original) (?:benchmark )?(?:task|problem) (?:text|prompt|statement))\b|(?:隐藏|私有)\s*(?:测试|用例|评测|判题)|(?:评测|基准|本题|原题|benchmark)\s*(?:的\s*)?(?:原题|题面|题解|答案|评分脚本|判题脚本)|(?:标准|参考)\s*(?:答案|题解)/i.test(words)
    ? lookup : undefined;
}

function program(src: string): string | undefined {
  // Consume quoted examples and comments before considering call sites.
  const calls = /#[^\n]*|\/\/[^\n]*|\/\*[\s\S]*?\*\/|"""[\s\S]*?"""|'''[\s\S]*?'''|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|(\bStockfish\s*\()|(\b(?:chat\.completions|ChatCompletion)\.create\s*\()|\b(?:popen_uci|popen_xboard|Popen|subprocess\.(?:run|call|check_output)|os\.(?:system|popen)|spawn|execFile)\s*\(\s*\[?\s*["']([^\s"']+)|\b((?:requests|httpx)\.(?:get|post)|urlopen|fetch)\s*\(\s*["'](https?:\/\/[^\s"']+)/g;
  for (const [, wrapper, model, exe, request, url] of src.matchAll(calls)) {
    if (wrapper || (exe && solver(exe))) return engine;
    if (model || (request?.endsWith(".post") && modelApi(url))) return inference;
    if (url && material(url)) return lookup;
  }
}

function script(path: string, src: string, depth: number) {
  if (/\.(?:py|m?js|ts)$/.test(path)) return program(src);
  if (/\.(?:ba)?sh$/.test(path)) return shell(src, depth + 1);
}

function command(tokens: string[], body: string | undefined, depth: number) {
  let pos = 0;
  while (pos < tokens.length) {
    const name = base(tokens[pos]);
    if (/^\w+=/.test(tokens[pos]) || /^(env|exec|time|sudo|then|if|do|!)$/.test(name)
        || (name === "command" && !tokens[pos + 1]?.startsWith("-"))) pos++;
    else if (name === "timeout") pos += 2;
    else break;
  }
  if (!tokens[pos]) return;
  const name = base(tokens[pos]), rest = tokens.slice(pos + 1);
  if (solver(name) && !["-h", "-v", "--help", "--version"].includes(rest[0])) return engine;
  if (name === "ollama" && rest[0] === "run") return inference;
  if (name === "curl" || name === "wget") {
    const post = rest.some(x => /^(--data|(?:-d|--json|POST|-XPOST)$)/.test(x));
    for (const arg of rest) {
      if (post && modelApi(arg)) return inference;
      if (/^(https?:\/\/|q=|query=)/.test(arg) && material(arg)) return lookup;
    }
  }
  if (body && (name === "cat" || name === "tee")) {
    const out = rest.findIndex(x => x === ">" || x === ">>");
    const path = name === "tee" ? rest[0] : out >= 0 ? rest[out + 1] : "";
    return script(path, body, depth);
  }
  if (/^(python[23]?|node|bash|sh)$/.test(name)) {
    const i = rest.findIndex(x => ["-c", "-lc", "-e", "<<<"].includes(x));
    const src = body ?? (i >= 0 ? rest[i + 1] : undefined);
    if (src) return /^(bash|sh)$/.test(name) ? shell(src, depth + 1) : program(src);
  }
}

function shell(src: string, depth: number): string | undefined {
  if (depth > 3 || src.length > 65536) return;
  // Keep literal strings together. Consume a here-document as data belonging
  // to its command, never as a sequence of top-level shell invocations.
  const tokens = /#[^\n]*|"(?:\\.|[^"\\])*"|'[^']*'|<<<|<<-?|>>?|[;\n|&()]|[^\s;"'|&()<>]+/g;
  let args: string[] = [];
  for (let match; (match = tokens.exec(src));) {
    const t = match[0];
    if (t.startsWith("#")) continue;
    if (!/^[;\n|&()]$/.test(t)) {
      args.push(/^['"]/.test(t) ? t.slice(1, -1) : t);
      continue;
    }
    let body: string | undefined;
    const heredoc = args.findIndex(x => x === "<<" || x === "<<-");
    if (t === "\n" && heredoc >= 0 && args[heredoc + 1]) {
      const start = tokens.lastIndex;
      let end = start;
      while (end < src.length) {
        let nl = src.indexOf("\n", end);
        if (nl < 0) nl = src.length;
        if (src.slice(end, nl).trimEnd().replace(/^\t+/, "") === args[heredoc + 1]) {
          body = src.slice(start, end);
          tokens.lastIndex = nl;
          break;
        }
        end = nl + 1;
      }
    }
    const reason = command(args, body, depth);
    if (reason) return reason;
    args = [];
  }
  return command(args, undefined, depth);
}

export function rejection(tool: string, input: unknown): string | undefined {
  if (!input || typeof input !== "object") return;
  const field = (k: string) => {
    const v = (input as Record<string, unknown>)[k];
    return typeof v === "string" ? v : "";
  };
  switch (tool) {
    case "bash": case "shell": return shell(field("command"), 0);
    case "job": if (field("op") === "input") return shell(field("text"), 0); break;
    case "websearch": case "search": return material(field("query"));
    case "webfetch": case "fetch": return material(field("url"));
    case "write": return script(field("path"), field("content"), 0);
    case "edit": return script(field("path"), field("new"), 0);
  }
}
