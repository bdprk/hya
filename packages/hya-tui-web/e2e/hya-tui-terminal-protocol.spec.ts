// Real PTY terminal escape protocol seam checks: OSC 52 clipboard, OSC 9
// focus-gated notifications, OSC 0 terminal title, COLORFGBG auto-light theme,
// bracketed paste/image chips, plus browser-only Notification and document.title.
import { mkdtemp, rm, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { terminalDriver, type Tui } from "./harness"
import { answerPrompt, expect, hyaTui, pollIntervals, test, textStep, toolStep } from "./hya"

async function captureOsc52(term: Tui): Promise<void> {
  await term.inspect((terminal, state) => { state.osc52 = []; terminal.parser.registerOscHandler(52, (d: string) => { state.osc52!.push(d); return true }) })
}
async function copied(term: Tui): Promise<string[]> {
  return (await term.inspect((_t, s) => s.osc52 ?? [])).map((p) => Buffer.from(p.slice(p.indexOf(";") + 1), "base64").toString("utf8"))
}
async function captureOsc9(term: Tui): Promise<void> {
  await term.inspect((terminal, state) => { state.osc9 = []; terminal.parser.registerOscHandler(9, (d: string) => { state.osc9!.push(d); return true }) })
}
const osc9Payloads = (term: Tui) => term.inspect((_t, s) => s.osc9 ?? [])
async function captureTitles(term: Tui): Promise<void> {
  await term.inspect((terminal, state) => { const v = state as { titles?: string[] }; v.titles = []; terminal.onTitleChange((t: string) => { v.titles!.push(t) }) })
}
const titles = (term: Tui) => term.inspect((_t, s) => (s as { titles?: string[] }).titles ?? [])
const lastTitle = async (term: Tui) => (await titles(term)).at(-1) ?? ""

async function cellPoint(term: Tui, row: number, col: number): Promise<{ x: number; y: number }> {
  const box = await term.screenBox(), { cols, rows } = await term.size()
  return { x: box.x + ((col + 0.5) / cols) * box.width, y: box.y + ((row + 0.5) / rows) * box.height }
}
async function prompt(term: Tui, text: string, { blur = false } = {}): Promise<void> {
  await term.focus(true); await term.type(text); await term.press("Enter"); if (blur) await term.focus(false)
}
const pngBytes = (size = 2048) => Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), Buffer.alloc(size - 8, 1)])

test.describe("OSC 52 clipboard, OSC 9 notifications, and OSC 0 title", () => {
  test.use({
    model: {
      steps: [
        textStep("Alpha bravo charlie delta echo.", { chunkSize: 3 }),
        textStep("Unseen reply.", { chunkSize: 4 }),
        toolStep("bash", { command: "echo notified" }),
        textStep("Ran notified."),
      ],
    },
  })

  test("emits OSC 52 on /copy and drag, focus-gated OSC 9, and OSC 0 title markers (●, ✓, ?)", async ({ tui, backend }) => {
    test.setTimeout(60_000)
    const term = await tui(hyaTui(backend))
    await term.waitForText("Message, !shell, or @file · / commands")
    await captureOsc52(term); await captureOsc9(term); await captureTitles(term)

    // Focused turn: running title ●, cleared when idle, silent OSC 9.
    await prompt(term, "say it")
    await expect.poll(async () => (await titles(term)).some((t) => t.startsWith("● ")), { timeout: 20_000, intervals: pollIntervals }).toBe(true)
    await term.waitForText("Alpha bravo charlie delta echo.", 20_000)
    await term.waitForIdle()
    await expect.poll(() => lastTitle(term), { intervals: pollIntervals }).toMatch(/^[^●?✓✗]/)
    expect(await osc9Payloads(term)).toEqual([])

    // `/copy` and mouse drag selection emit OSC 52.
    await prompt(term, "/copy")
    await expect.poll(() => copied(term), { intervals: pollIntervals }).toEqual(["Alpha bravo charlie delta echo."])
    await captureOsc52(term)
    const at = (await term.find("bravo charlie"))!
    const start = await cellPoint(term, at.row, at.col), end = await cellPoint(term, at.row, at.col + "bravo charlie".length - 1)
    await term.mouse.move(start.x, start.y); await term.mouse.down()
    await term.mouse.move((start.x + end.x) / 2, end.y, { steps: 3 }); await term.mouse.move(end.x, end.y, { steps: 3 })
    await expect.poll(async () => (await term.cell(at.row, at.col + 2))?.bg, { intervals: pollIntervals }).toBe("#2f4d6b")
    await term.mouse.up()
    await expect.poll(() => copied(term), { intervals: pollIntervals }).toEqual(["bravo charlie"])

    // Unseen outcome while blurred sets ✓ title until focus returns.
    await prompt(term, "say it while away", { blur: true })
    await term.waitForText("Unseen reply.", 20_000)
    await expect.poll(() => lastTitle(term), { timeout: 20_000, intervals: pollIntervals }).toMatch(/^✓ /)
    await term.focus(true)
    await expect.poll(() => lastTitle(term), { intervals: pollIntervals }).toMatch(/^[^●?✓✗]/)

    // Unfocused permission ask emits OSC 9 and sets ? title.
    await captureOsc9(term)
    await prompt(term, "run command", { blur: true })
    await expect.poll(() => osc9Payloads(term), { timeout: 20_000, intervals: pollIntervals }).toEqual(["Permission needed: bash echo notified"])
    await expect.poll(() => lastTitle(term), { timeout: 20_000, intervals: pollIntervals }).toMatch(/^\? /)
    await term.focus(true)
    // The prompt arms on focus receipt. Wait for a post-focus frame before answering.
    await term.press("ArrowDown")
    await term.waitForText("▸ 2  Allow for this turn")
    await answerPrompt(term, "1")
    await term.waitForText("Ran notified.", 20_000)
  })
})

test.describe("COLORFGBG auto theme and PTY bracketed paste", () => {
  test.use({ model: { steps: [textStep("got the paste"), textStep("got the image")] } })

  test("starts light under COLORFGBG=0;15 and turns bracketed pastes and pasted image paths into chips sent to the model", async ({ tui, backend, fakeModel }) => {
    const prefsDir = await mkdtemp(join(tmpdir(), "hya-tui-proto-"))
    try {
      await writeFile(join(backend.dir, "shot.png"), pngBytes())
      const term = await tui(hyaTui(backend), { env: { HYA_TUI_CONFIG: join(prefsDir, "tui.json"), COLORFGBG: "0;15" } })
      await term.waitForText("Message, !shell, or @file · / commands")
      const border = (await term.find("┌"))!
      await expect.poll(async () => (await term.cell(border.row, border.col))?.fg, { intervals: pollIntervals }).toBe("#0b6f94")

      const thirty = Array.from({ length: 30 }, (_, i) => `const value${i + 1} = compute(${i + 1})`).join("\n")
      await term.paste(thirty)
      await term.waitForText("[paste #1 · 30 lines]")
      await term.press("Enter")
      await term.waitForText("got the paste", 20_000)
      const firstReq = fakeModel!.requests().at(-1) as { messages?: { role?: string; content?: unknown }[] }
      expect(String(firstReq.messages?.findLast((m) => m.role === "user")?.content)).toContain('<attachment kind="paste" id="1" lines="30">')

      await term.paste(`${backend.dir}/shot.png`)
      await term.waitForText("[image #2 shot.png]")
      await term.press("Enter")
      await term.waitForText("got the image", 20_000)
      const secondReq = fakeModel!.requests().at(-1) as { messages?: { role?: string; content?: unknown }[] }
      const secondContent = secondReq.messages?.findLast((m) => m.role === "user")?.content as { type?: string }[]
      expect(secondContent.some((part) => part.type === "image_url")).toBe(true)
    } finally { await rm(prefsDir, { recursive: true, force: true }) }
  })
})

test.describe("WebUI browser Notification and document.title", { tag: "@browser-only" }, () => {
  test.skip(terminalDriver === "pty", "Browser Notification API and document.title require Chromium")
  test.use({ model: { steps: [textStep("Notify me please.", { chunkSize: 4 })] } })

  test("maps OSC 9/777 to one deduplicated browser Notification while hidden and mirrors OSC 0 to document.title", async ({ tui, backend, page }) => {
    await page.addInitScript(() => {
      class FakeNotification {
        static permission = "granted"
        static requestPermission(): Promise<string> { return Promise.resolve("granted") }
        constructor(title: string, options?: { body?: string; tag?: string }) {
          ;(window as unknown as { notifications: Array<{ title: string; body?: string; tag?: string }> }).notifications ??= []
          ;(window as unknown as { notifications: Array<{ title: string; body?: string; tag?: string }> }).notifications.push({ title, body: options?.body, tag: options?.tag })
        }
      }
      Object.defineProperty(window, "Notification", { value: FakeNotification, writable: true })
    })
    const term = await tui(hyaTui(backend))
    await term.waitForText("Message, !shell, or @file · / commands")
    await page.evaluate(() => Object.defineProperty(document, "hidden", { value: true, configurable: true }))
    await prompt(term, "say it", { blur: true })
    await expect.poll(() => page.title(), { timeout: 20_000, intervals: pollIntervals }).toMatch(/^[●✓] /)
    await term.waitForText("Notify me please.", 20_000)
    await expect.poll(() => page.evaluate(() => (window as unknown as { notifications?: unknown[] }).notifications?.length ?? 0), { intervals: pollIntervals }).toBe(1)
    await page.waitForTimeout(300)
    expect(await page.evaluate(() => (window as unknown as { notifications?: unknown[] }).notifications?.length ?? 0)).toBe(1)
  })
})
