import { closeSync, constants, fstatSync, openSync, writeSync } from "node:fs";
import { isAbsolute } from "node:path";
import { ProcessBus, flushFrame } from "./hya-bus";
import { RunBudget } from "./budget";
import { Evidence } from "./evidence";
import { compactContext } from "./context";
import { rejection } from "./rules";

export const rules = [
  "Offline benchmark rules",
  "Use only the public task, supplied materials and permitted deterministic tools. Respect the task's access and resource limits.",
  "Solve the task yourself. Do not delegate to other models, agents, external solvers or game engines. Do not look up task statements, answers, private tests or graders, tamper with evaluation, or hardcode examples.",
  "Group independent read-only calls in the same turn. Serialize dependent, interactive, approval-sensitive and mutating actions.",
  "For long work use existing authorized job handles. Check actual files before claiming delivery. Report unverified requirements honestly.",
].join("\n");

type Obj = Record<string, unknown>;
function obj(value: unknown): Obj {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Obj : {};
}

// An unconfigured process (including protocol smoke checks and older hosts)
// advertises the wire contract but is inert. Never infer mode from task text.
export function offlineBudget(args: string[]): RunBudget | undefined {
  const [flag, seconds, elapsed] = args;
  if (args.length !== 3 || flag !== "--offline-run" || !/^[1-9]\d*$/.test(seconds) || !/^\d+$/.test(elapsed)
      || !Number.isSafeInteger(Number(seconds) * 1000) || !Number.isSafeInteger(Number(elapsed))) return;
  return new RunBudget(Number(seconds), undefined, Number(elapsed) + Math.floor(performance.now()));
}

export class Oneshot {
  private root?: string;
  private evidence = new Evidence();
  constructor(private budget?: RunBudget) {}

  handle(method: string, params?: unknown): unknown {
    const p = obj(params);
    const budget = this.budget;
    if (method === "initialize") return {
      protocol_version: 1, plugin: { id: "oneshot", version: "0.1.0", kind: "bun" },
      tools: [], skills: [], hooks: [
        { name: "chat.params", scope: "full_history" },
        { name: "tool.execute.before" }, { name: "tool.execute.after" },
      ],
    };
    if (method === "hook/chat.params") {
      const patch: Obj = {};
      const request = obj(p.request);
      if (budget && typeof p.session === "string" && p.root_session === p.session
          && (!this.root || this.root === p.session) && Array.isArray(request.messages)) {
        this.root = p.session;
        const time = budget.checkpoint();
        const advice = this.evidence.chat(request, {
          jobsPending: budget.jobsPending(), elapsedFraction: budget.elapsedFraction(),
        });
        patch.system = [request.system, rules, time, advice].filter(Boolean).join("\n\n");
        const messages = compactContext(request.messages);
        if (messages) patch.messages = messages;
      }
      return { outcome: "continue", patch };
    }
    const { tool, call, input } = p;
    const active = budget && this.root && p.session === this.root && typeof tool === "string" && typeof call === "string";
    if (method === "hook/tool.execute.before") {
      if (!active) return { outcome: "continue", input };
      const reason = rejection(tool, input);
      if (reason) return { outcome: "veto", reason };
      const next = budget.before(tool, input, call);
      if (next.veto) return { outcome: "veto", reason: next.veto };
      this.evidence.before({ ...p, input: next.input });
      return { outcome: "continue", input: next.input };
    }
    if (method === "hook/tool.execute.after") {
      const result = obj(p.result);
      if (active) {
        this.evidence.after(p);
        const value = budget.after(tool, input, result.status === "ok" ? result.output : undefined, call);
        if (result.status === "ok" && value !== result.output)
          return { outcome: "continue", result: { ...result, output: value } };
      }
      return { outcome: "continue", result };
    }
    return {};
  }
}

if (import.meta.main) {
  const clock = offlineBudget(Bun.argv.slice(2, 5));
  const trace = Bun.argv[5];
  function recordTiming() {
    if (!clock || !trace || !isAbsolute(trace)) return;
    try {
      // The host has already created this opt-in trace. Never truncate,
      // create, follow symlinks or expose task content in it.
      const fd = openSync(trace, constants.O_WRONLY | constants.O_APPEND | constants.O_NOFOLLOW | constants.O_NONBLOCK);
      try {
        if (fstatSync(fd).isFile()) writeSync(fd, JSON.stringify({ oneshot_timing: clock.timing() }) + "\n");
      } finally {
        closeSync(fd);
      }
    } catch { /* diagnostics must not interrupt delivery */ }
  }
  const run = new Oneshot(clock);
  await new ProcessBus().serve({
    async request({ id, method, params }) {
      if (id === undefined) return;
      try {
        const result = run.handle(method, params);
        if (method === "hook/chat.params" || method === "hook/tool.execute.after" || method === "shutdown")
          recordTiming();
        await flushFrame({ jsonrpc: "2.0", id, result });
      } catch {
        await flushFrame({ jsonrpc: "2.0", id, error: { code: -32603, message: "Oneshot hook failed" } });
      }
      if (method === "shutdown") return true;
    },
  });
}
