import { describe, expect, test } from "bun:test";
import { RunBudget } from "./budget";

const launch = { command: "long computation", cwd: "work", background: true, timeout: 600 };
const wait = { op: "wait", ids: ["j000001"], timeout: 3600 };
const log = ".hya/jobs/j000001.log";

function clock(seconds = 1000, elapsed = 0) {
  let now = 9000;
  const budget = new RunBudget(seconds, () => now, elapsed);
  return { budget, advance(ms: number) { now += ms; } };
}

function started(id = "j000001") {
  return {
    title: launch.command, exit_code: null, job_id: id, output: "started",
    metadata: { background: true, cwd: "work", tty: false, service: false, jobId: id, logPath: log },
  };
}

function job(id = "j000001", running = true) {
  return { id, running, service: false, elapsedMs: 47, outputPath: log };
}

function waiting(budget: RunBudget, id = "j000001") {
  const raw = { output: "still running", metadata: { jobs: [], running: [job(id)] } };
  return (budget.after("job", wait, raw) as typeof raw).output;
}

function read(budget: RunBudget, text: string, start: number, end: number, total = end, path = log) {
  const raw = {
    output: text,
    metadata: {
      path, lineStart: start, lineEnd: end, totalLines: total,
      nextOffset: end < total ? end + 1 : null, truncated: end < total,
    },
  };
  expect(budget.after("read", { path }, raw)).toBe(raw);
}

describe("foreground wait budget", () => {
  test("keeps the host's implicit one-fifth cap and never extends a shorter wait", () => {
    const { budget } = clock(400);
    expect(budget.before("job", { op: "wait" }).input).toEqual({ op: "wait", timeout: 80 });
    expect(budget.before("job", wait).input).toEqual({ ...wait, timeout: 120 });
    const short = { ...wait, timeout: 4 };
    expect(budget.before("job", short).input).toBe(short);
    expect(wait.timeout).toBe(3600);
    expect(budget.timing().shortenedWaits).toBe(2);
  });

  test("subtracts startup exactly once and keeps a single delivery reserve", () => {
    const { budget, advance } = clock(1000, 20000);
    expect(budget.checkpoint()).toBe("");
    advance(850000);
    expect(budget.elapsedFraction()).toBe(0.87);
    for (let i = 0; i < 3; i++) {
      expect(budget.before("job", wait).input).toEqual({ ...wait, timeout: 10 });
    }
    advance(9001);
    expect(budget.before("job", wait).veto).toContain("No whole second");
    expect(budget.checkpoint()).toContain("120s");
    expect(budget.checkpoint()).toBe("");
    advance(200000);
    expect(budget.elapsedFraction()).toBe(1);
    expect(budget.timing()).toMatchObject({ budgetMs: 1000000, reserveMs: 120000, remainingMs: 0 });
    expect(budget.before("job", { op: "list" }).veto).toBeUndefined();
  });

  test("does not modify shell lifetime, interaction, service, stop or invalid input", () => {
    const { budget } = clock(30, 29000);
    const calls: [string, unknown][] = [
      ["bash", { command: "compute", timeout: 3600 }], ["bash", launch],
      ["bash", { ...launch, tty: true }], ["bash", { command: "serve", background: true, service: true }],
      ["job", { ...wait, op: "input", text: "x" }], ["job", { op: "stop", ids: wait.ids }],
      ["job", { ...wait, ids: [1] }], ["job", { ...wait, timeout: 0 }],
      ["job", { ...wait, timeout: 1.25 }], ["job", { ...wait, timeout: 3601 }],
      ["job", { ...wait, text: "" }], ["job", { ...wait, unknown: false }],
      ["job", null], ["other", wait],
    ];
    for (const [tool, input] of calls) {
      const result = budget.before(tool, input);
      expect(result.input).toBe(input);
      expect(result.veto).toBeUndefined();
    }
  });
});

describe("session-local background ownership", () => {
  test("deduplicates both pending launches and confirmed handles, and frees errors", () => {
    const { budget } = clock();
    expect(budget.before("bash", launch, "c1").input).toBe(launch);
    expect(budget.jobsPending()).toBe(true);
    expect(budget.before("bash", launch, "c2").veto).toContain("being started");
    expect(budget.after("bash", launch, undefined, "c1")).toBeUndefined();
    expect(budget.jobsPending()).toBe(false);
    expect(budget.before("bash", launch, "c3").veto).toBeUndefined();
    const original = started();
    const out = budget.after("bash", launch, original, "c3") as typeof original;
    expect(out.output).toContain("j000001 read offset=1");
    expect(out.metadata).toBe(original.metadata);
    expect(original.output).toBe("started");
    budget.checkpoint();
    expect(budget.before("bash", { ...launch, tty: false, notify: "" }).veto).toContain("j000001");
    expect(clock().budget.before("bash", launch).veto).toBeUndefined();
    expect(budget.timing().duplicateLaunchesAvoided).toBe(2);
  });

  test("a later veto without a result releases only unconfirmed reservations", () => {
    const { budget } = clock();
    budget.before("bash", launch, "c1");
    budget.checkpoint();
    expect(budget.before("bash", launch, "c2").veto).toBeUndefined();
  });

  test("changed commands, working directories, lifetimes and interactive calls stay independent", () => {
    const { budget } = clock();
    budget.after("bash", launch, started());
    for (const diff of [
      { command: "long  computation" }, { cwd: "." }, { tty: true }, { background: false },
      { timeout: 601 }, { service: true }, { notify: "ready" },
    ]) expect(budget.before("bash", { ...launch, ...diff }).veto).toBeUndefined();
  });

  test("only a confirmed terminal row frees a handle and only once", () => {
    const { budget } = clock();
    budget.after("bash", launch, started());
    budget.after("job", wait, { output: "notices delivered", metadata: { jobs: [], running: [] } });
    expect(budget.jobsPending()).toBe(true);
    budget.after("job", { op: "stop" }, { output: "still exiting", metadata: { jobs: [job()] } });
    expect(budget.before("bash", launch).veto).toContain("job list");
    const done = { output: "exited", metadata: { jobs: [job("j000001", false)] } };
    for (const op of ["stop", "wait", "list"]) expect(budget.after("job", { op }, done)).toBe(done);
    expect(budget.jobsPending()).toBe(false);
    expect(budget.timing().observedCompletions).toBe(1);
    expect(budget.before("bash", launch).veto).toBeUndefined();
  });

  test("unknown jobs and untrusted responses never grant control of a command", () => {
    const { budget } = clock();
    const bad = { ...started(), job_id: "different" };
    expect(budget.after("bash", launch, bad)).toBe(bad);
    expect(budget.jobsPending()).toBeUndefined();
    const other = { output: "running", metadata: { jobs: [{ ...job(), command: launch.command }] } };
    expect(budget.after("job", { op: "list" }, other)).toBe(other);
    expect(budget.before("bash", launch).veto).toBeUndefined();
    budget.after("job", { op: "list" }, { output: "none", metadata: { jobs: [] } });
    expect(budget.jobsPending()).toBe(false);
  });
});

describe("log and timing receipts", () => {
  test("never advances over a missing page, unrelated file or an unfinished line", () => {
    const { budget } = clock();
    budget.after("bash", launch, started());
    read(budget, "a\nb", 1, 2, 8);
    read(budget, "progress: 99%", 6, 8);
    read(budget, "progress: 98%", 3, 8, 8, "other");
    expect(waiting(budget)).toContain("offset=3, progress=unknown");
    read(budget, "a\nb\nc\nd\ne\npartial", 3, 8);
    expect(waiting(budget)).toContain("offset=8");
    read(budget, "unrelated 90%", 8, 8);
    expect(waiting(budget)).toContain("progress=unknown");
  });

  test("stable live progress estimates expire and 100% does not complete a job", () => {
    const { budget, advance } = clock();
    budget.after("bash", launch, started());
    for (const n of [1, 2, 3]) {
      advance(1000);
      read(budget, "progress: " + n * 10 + "%", Math.max(n - 1, 1), n);
      expect(waiting(budget)).toContain(n < 3 ? "ETA=unknown" : "ETA=~7s");
    }
    advance(3000);
    expect(waiting(budget)).toContain("ETA=unknown");
    read(budget, "progress: 100%", 3, 4);
    expect(waiting(budget)).toContain("progress=100%, ETA=unknown");
    expect(budget.jobsPending()).toBe(true);
  });

  test("separates wall-clock phases, concurrent intervals and startup without private data", () => {
    const { budget, advance } = clock(1000, 15);
    expect(budget.timing().firstChatParamsMs).toBeUndefined();
    advance(5);
    budget.checkpoint();
    advance(10);
    budget.before("job", wait, "private-id");
    advance(20);
    budget.before("bash", launch, "private-command");
    advance(30);
    budget.after("bash", launch, started(), "private-command");
    advance(40);
    budget.after("job", wait, undefined, "private-id");
    advance(10);
    const metrics = budget.timing();
    expect(metrics).toMatchObject({
      elapsedMs: 130, startupMs: 15, firstChatParamsMs: 20, firstToolMs: 30,
      firstToolResultMs: 80, toolMs: 30, waitMs: 60, overlapMs: 30, outsideToolsMs: 25,
      chatToFirstToolMs: 10, sinceLastResultMs: 10,
    });
    expect(Object.values(metrics).every(Number.isFinite)).toBe(true);
    expect(JSON.stringify(metrics)).not.toMatch(/private|computation|\.log|j000001/);
  });
});
