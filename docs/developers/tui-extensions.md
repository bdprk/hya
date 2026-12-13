# TUI Extensions (@hya/tui-sdk)

With **`@hya/tui-sdk`** (`api_version: 2`), any [`.hyabundle`](bundles.md) can add custom sidebar panels, dynamic multi-instance workspace panes, slash commands, status bar badges, and custom tool-call cards to Hya's terminal UI and browser WebUI.

Untrusted TUI extensions run inside a **QuickJS WebAssembly VM** with a 64 MiB memory limit, a 2-second per-call deadline, and no direct access to the network, shell, or environment variables. Local first-party bundles and local extensions you mark with `/extensions trust <bundle-id>` use JavaScriptCore's JIT under the same permission model. Every remote extension uses the VM, including entries the remote backend marks as first-party. When OS confinement is active, the extension host can read the SDK and the connected backend's extension cache in addition to system runtime files.

Use `/extensions sandbox required` to refuse extensions if OS isolation is unavailable.
The default `/extensions sandbox best-effort` warns and continues in that case.
`/extensions sandbox disabled` skips OS isolation. On Linux and macOS the TUI
tries the local `hya __confine` launcher first, then a Bun launcher if needed.
Both use Landlock and seccomp on Linux and the system sandbox on macOS.

## Minimal Working Extension

Add a `tui:` section (`api_version: 2`) to `bundle.yaml` and list your TypeScript entrypoint under `assets:`:

```yaml
kind: Bundle
schema_version: 2
identity:
  id: acme/worker-ui
  version: 1.0.0
  publisher: acme
assets:
  - { id: tui-entry, path: tui/main.ts }
tui:
  api_version: 2
  entry: tui/main.ts
  sdk: "2.1.0"
  permissions:
    - tui.panel
    - tui.status_item
    - tui.action
    - tui.keys
    - tui.bundle_api
    - tui.extension_state.read
    - tui.transcript.embed
```

Use `@hya/tui-sdk` and relative JavaScript, TypeScript, or JSON imports inside your extension's materialized directory. Use literal paths for dynamic imports so Bun can bundle them. When a JavaScript specifier has no matching file, `.js` can resolve to `.ts` or `.tsx`, `.jsx` to `.tsx`, `.mjs` to `.mts`, and `.cjs` to `.cts`. Import `.json` files directly or add `with { type: "json" }`. The extension host rejects all other import attributes, external imports, absolute paths, and symlinks that leave the source directory. Bun's `node_modules` macro restriction applies even when the OS sandbox is disabled.

For classic JSX in `.tsx`, `.jsx`, and `.js`, place `tsconfig.json` at the root of the materialized extension and include it in the bundle assets. The file accepts JSONC, including comments and trailing commas. Set `compilerOptions.jsx` to `"react"` and set `jsxFactory` and `jsxFragmentFactory` as needed.

The extension host applies only these JSX settings and ignores options used for type checking. It raises a build error for `experimentalDecorators: true`, `emitDecoratorMetadata: true`, and `useDefineForClassFields: false` because the bundler does not honor those settings in extension modules.

Import `defineTuiExtension` and `transcriptNode` from `@hya/tui-sdk` (bundled automatically by the extension host—no `npm install` needed at runtime):

```ts
// tui/main.ts
import { defineTuiExtension, transcriptNode } from "@hya/tui-sdk"

export default defineTuiExtension({
  activate(api) {
    // 1. Dynamic workspace pane embedding a live, host-virtualized child transcript
    api.registerPane({
      id: "viewer",
      title: "Worker Viewer",
      defaultSlot: "right",
      defaultSize: { width: "40%", minWidth: 32 },
      pinnable: true,
      closable: true,
      render: ({ instance }) => {
        const state = api.extensionState.get<{ workers?: { id: string }[] }>()
        const sessionId = instance ?? state?.workers?.[0]?.id
        if (!sessionId) {
          return { kind: "text", text: "No active worker", style: { color: "muted" } }
        }
        return {
          kind: "column",
          gap: 1,
          children: [
            { kind: "text", text: `Worker ${sessionId}`, style: { color: "heading", bold: true } },
            transcriptNode(sessionId, { follow: true, compact: true }),
          ],
        }
      },
      onKey: (key, _ctx, meta) => {
        if (key.name === "p") return { commands: [{ command: "pane.pin", pane: "viewer", instance: meta?.instance, pinned: true }] }
        if (key.name === "q") return { commands: [{ command: "pane.close", pane: "viewer", instance: meta?.instance }] }
      },
    })

    // 2. Status bar badge driven by the bundle's folded session projection
    api.registerStatusItem({
      id: "workers",
      label: "Workers",
      priority: 10,
      render: () => {
        const count = api.extensionState.get<{ workers?: unknown[] }>()?.workers?.length ?? 0
        return count > 0 ? { kind: "text", text: `${count} active`, style: { color: "activity" } } : null
      },
    })

    // 3. Slash command that calls the bundle's backend API and opens the pane
    api.registerCommand({
      name: "worker",
      description: "Inspect a worker session",
      argumentHint: "<session-id>",
      execute: async ({ args }) => {
        const id = args.trim()
        if (!id) return "Usage: /worker <session-id>"
        await api.bundleApi.post("/inspect", { sessionId: id })
        return {
          notice: `Opened worker ${id}`,
          commands: [{ command: "pane.open", pane: "viewer", instance: id, slot: "right", focus: true }],
        }
      },
    })
  },
})
```

Drop the bundle into `<project>/.hya/bundles/worker-ui/` and run `/reload-bundles` (or preview it live in the browser with `bun run dev` below).

## Building UI Surfaces

### Panels vs. Dynamic Workspace Panes

- **Static panels (`api.registerPanel`):** Persistent sidebar boxes or workspace slot replacements (`placement: "sidebar" | "pane"`, optional `replaces` for standard slots like `projects`, `sessions`, `todos`, `context`, or `jobs`).
- **Dynamic panes (`api.registerPane`):** Multi-instance named panes (`defaultSlot`: `"left" | "right" | "top" | "bottom" | "main" | "overlay"`, `defaultSize`, `pinnable`, `closable`). Open, pin, focus, or close instances dynamically by returning `HostCommand`s (`pane.open`, `pane.pin`, `pane.focus`, `pane.close`), or place any surface manually with `/layout split left extension <bundle-id>#<pane-id>`.
- **Browser-safe keys:** Keep `onKey` bindings free of browser-reserved shortcuts (`Ctrl/Cmd+W`, `Ctrl/Cmd+T`, `Ctrl/Cmd+N`, `Ctrl/Cmd+L`, `Tab`, `Ctrl+Tab`) so your pane works identically in Terminal TUI and Browser WebUI.

### Custom Tool-Call Renderers

Use `api.registerToolRenderer` (requires `tui.render`, plus `tui.transcript.read` to read arguments and results) to replace raw JSON previews for your bundle's tools:

```ts
import { asRecord, defineTuiExtension, unwrapToolOutput } from "@hya/tui-sdk"

export default defineTuiExtension({
  activate(api) {
    api.registerToolRenderer({
      id: "inspect-card",
      tools: ["inspect"],
      // Optional: re-render automatically when child sessions or bundle projection state update
      watch: ["sessions", "extension_state"],
      render(call) {
        const args = asRecord(call.input)
        const output = unwrapToolOutput(call.output)
        return {
          summary: `Inspection · ${typeof args.target === "string" ? args.target : "workspace"}`,
          statusChip: call.status === "completed" ? "Ready" : "Inspecting",
          expandedByDefault: false,
          body: {
            kind: "text",
            text: typeof output === "string" ? output : "Waiting for results…",
          },
        }
      },
    })
  },
})
```

- **Pure, flicker-free caching:** Tool cards are cached per `(input, resultJson, width)` with stale-while-revalidate during streaming deltas and are **not** re-run on 200 ms `tui/context` ticks unless `watch` (`"sessions"` or `"extension_state"`) changes or `onAction` returns `{ invalidate: true }`.
- **Helpers:** `asRecord(value)` narrows unknown JSON to `Record<string, unknown>` (or `{}`), and `unwrapToolOutput(output)` unwraps `{ output: ... }` envelopes cleanly.
- Return `null` or `undefined` from `render` to fall back to Hya's default tool card.

### Reading State & Calling Your Backend

- **Folded projection state (`api.extensionState`):** Reads `Projection::extensions[bundleId]` synchronously via `api.extensionState.get<T>()` (updated live whenever your backend emits an `extensionEvent`) or asynchronously for any session via `api.extensionState.read<T>({ sessionId })`.
- **Bundle HTTP routes (`api.bundleApi`):** Calls your bundle's own `hya.v2` `BundleApi` routes (`api.bundleApi.get("/queue")`, `api.bundleApi.post("/approve", body, { sessionId })`).
- **Strict bundle-ID confinement:** Both `api.extensionState` and `api.bundleApi` are confined to your own `bundleId` by the host process—sandboxed code cannot spoof another bundle's ID or traverse paths (`..`).

### Declarative `RenderNode` & `HostCommand` Shapes

Render callbacks return declarative `RenderNode` trees (capped at depth 32, 2,000 nodes, and 32 KiB per string):

```ts
export type RenderNode =
  | { readonly kind: "text"; readonly text: string; readonly style?: TextStyle; readonly action?: NodeAction }
  | { readonly kind: "row" | "column"; readonly children: readonly RenderNode[]; readonly gap?: number }
  | { readonly kind: "box"; readonly children: readonly RenderNode[]; readonly title?: string; readonly border?: boolean; readonly padding?: number }
  | { readonly kind: "table"; readonly columns: readonly string[]; readonly rows: readonly (readonly string[])[] }
  | { readonly kind: "progress"; readonly value: number; readonly total: number; readonly label?: string }
  | { readonly kind: "slot" }
  | {
      readonly type: "transcript"      // helper: transcriptNode(sessionId, opts)
      readonly sessionId: string
      readonly follow?: boolean        // default true
      readonly scrollOffset?: number
      readonly maxMessages?: number    // 1..1000
      readonly compact?: boolean
    }
```

Theme color tokens for `style.color`: `fg`, `muted`, `focus`, `heading`, `link`, `activity`, `success`, `warning`, `error`, `border` (or `#rrggbb`).

Action handlers (`onAction`), key handlers (`onKey`), and slash commands (`execute`) can return `{ notice?: string, commands?: readonly HostCommand[] }` to drive the host UI:

- **Pane control (`tui.panel`):** `pane.open`, `pane.pin`, `pane.close`, `pane.focus`
- **Backend calls (`tui.bundle_api`):** `bundle.api` (`GET` | `POST` | `PUT` | `PATCH` | `DELETE`, optional `token` delivered back to `onResult`)
- **Session & project navigation (`tui.session.control` / `tui.project.control`):** `session.open` (`exact: true` to open a child session directly), `session.menu`, `session.new_temporary`, `project.switch`, `project.menu`, `project.create`, `project.rename`, `project.set_roots`, `project.delete`, `fs.complete`
- **Overlay lifecycle:** `ui.open`, `ui.close`, `ui.release`

## Permissions Reference (`tui.permissions`)

Declare only the permissions your extension uses (inspect active permissions anytime with `/extensions` in the TUI):

| Permission | Grants access to |
| --- | --- |
| `tui.panel` | `registerPanel`, `registerPane`, and `pane.*` commands. |
| `tui.status_item` | `registerStatusItem` in the Context box and bottom status line. |
| `tui.render` | `registerToolRenderer`, `registerRenderer` (`tool_call`, `composer`), and `registerFormatter`. |
| `tui.action` | Clickable `NodeAction`s, `registerCommand`, and `registerInterceptor` (`submit`). |
| `tui.keys` | `onKey` keyboard events while your panel or pane is focused. |
| `tui.transcript.read` | `context.transcript` (up to 50 recent messages) and tool-call `input` / `output` / `error`. |
| `tui.transcript.embed` | Host-virtualized `{ type: "transcript", sessionId }` nodes (rendered directly by the host without copying messages over IPC). |
| `tui.extension_state.read` | `api.extensionState.get()` / `.read()` (confined to your `bundleId`). |
| `tui.bundle_api` | `api.bundleApi.*` and `{ command: "bundle.api" }` (confined to your `bundleId`). |
| `tui.session.read` / `tui.sessions.read` | Active `context.session` metadata / `context.sessions` list. |
| `tui.interactions.read` | Read-only `context.interactions` inbox of pending permissions and questions visible to the TUI. Each item has `id`, `type`, and `title`, with optional `session`, `detail`, `options`, and `followerCount` (for grouped approvals). An empty inbox is `[]`; without the permission the field is omitted. |
| `tui.workspace.read` / `tui.projects.read` | Active `context.workspace` / `context.projects` list. |
| `workspace.git.read` | `context.git` (`branch`, `HEAD`, `dirty`, `ahead`, `behind`). |
| `tui.todos.read` / `tui.status.read` | `context.todos` / `context.status`. |
| `tui.session.control` / `tui.project.control` | `session.*` / `project.*` and `fs.complete` host commands. |
| `fs.read` | Read-only `api.fs.{read, list, stat, watch}` strictly inside active Project roots (`<= 1 MiB` per file). |

Remote extensions the backend marks as first-party can start automatically. Other remote extensions start `blocked` until you run `/extensions enable <bundle-id>` while connected to that backend. Enable preferences are backend-specific, and `/extensions trust` applies only to local extensions.

The extension cache stores local sources under `tui-extensions/local/node_modules/<digest>/` and remote sources under `tui-extensions/remote/<backend-hash>/node_modules/<digest>/`. After upgrading, the TUI fetches sources into the new layout as needed.

## Live Browser Preview & Testing

### Live Preview with `bun run dev`

You can iterate on a TUI extension in your browser with instant reload—no compiled `hya` daemon or model API key required. From a Hya repository checkout (see [Architecture & Contributing](contributing.md#tui-development)):

```sh
cd packages/hya-tui
bun run dev --bundle /path/to/your-bundle
```

`bun run dev` starts an in-memory `FakeBackend` on `http://127.0.0.1:7680` and launches the browser terminal (`packages/hya-tui-web`) at **`http://127.0.0.1:7681/`** (pass `--terminal` to render in your current terminal instead). Saving changes under `packages/hya-tui/src/` or `packages/hya-tui-sdk/src/` restarts the UI while keeping session state intact.

To seed mock sessions, transcripts, or extension state for your preview, pass `--seed ./seed.ts` exporting a default `FakeBackendSeed`:

```ts
// seed.ts
import type { FakeBackendSeed } from "./test/support/mockBackend"

export default {
  extensionStates: {
    hysec_1: { "acme/worker-ui": { workers: [{ id: "hysec_child_1" }] } },
  },
} satisfies FakeBackendSeed
```

To test against the real `hya` backend in the browser:

```sh
HYA_BIN=target/debug/hya bun packages/hya-tui-web/src/main.ts --port 7681 -- \
  bun packages/hya-tui/src/main.ts --dir "$PWD"
```

### Testing with `testRender`

Write fast, deterministic in-memory UI tests in `packages/hya-tui/test` using `@opentui/solid`'s `testRender` (for isolated `RenderTree` components) or `renderApp` from `packages/hya-tui/test/support/appHarness.tsx` (which mounts the full `<App />` against `FakeBackend` with zero PTY or SQLite overhead):

```tsx
import { afterEach, expect, test } from "bun:test"
import { renderApp } from "./support/appHarness"
import { tuiCatalogEntry } from "./support/mockBackend"

let app: Awaited<ReturnType<typeof renderApp>> | undefined
afterEach(async () => { await app?.cleanup(); app = undefined })

test("worker slash command calls BundleApi and opens the viewer pane", async () => {
  app = await renderApp({
    width: 120,
    height: 36,
    backend: {
      tuiExtensions: [tuiCatalogEntry("/path/to/worker-ui")],
    },
  })
  app.backend.mockBundleApi("acme/worker-ui", "POST", "/inspect", () => ({ ok: true }))
  app.backend.setExtensionState(app.sessionId, "acme/worker-ui", {
    workers: [{ id: "hysec_child_1" }],
  })

  await app.submit("/worker hysec_child_1")
  expect(app.frame()).toContain("Worker hysec_child_1")
})
```
