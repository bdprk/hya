# hya-bus process adapter

The seven JavaScript process plugins use the host's protocol v1 transport over stdin and stdout. The adapter validates request envelopes and separates reverse replies by the absence of a method. Handlers still own business data validation, grants, streaming, and cancellation. The native binary driver is only available to native plugins.

Use `flushFrame` when a serial stream or shutdown requires a completed write. Return `true` from a request handler to close the reader. When awaiting a reverse capability call, dispatch the asynchronous task and return immediately so the reader can consume the reply. Each direction has its own request IDs.

Edit `process.ts` here. The Anthropic build imports this module directly. Each of the six source-only extras declares a generated `hya-bus.ts` asset so that an extracted package never imports files from its neighbors. Run these commands from the repository root.

```sh
bun bundle/shared/hya-bus-process/sync.ts
bun bundle/shared/hya-bus-process/sync.ts --check
bun run --cwd bundle/builtin/provider-anthropic build
bun bundle/shared/hya-bus-process/smoke.ts
```

To test trusted local archives, unpack the seven packages into separate folders named `provider-anthropic`, `disk-inspector`, `jev-model-router`, `model-fallback`, `oneshot`, `orchestrator`, and `token-summary`. Pass the parent directory to `smoke.ts`. It starts each process, checks initialization, a notification and shutdown, then interleaves a token-summary reverse request with an incoming request using the same ID.
