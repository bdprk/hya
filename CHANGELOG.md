# 0.64.1

Hya now accepts long MCP tool names and can run independent shell and file operations in parallel. This release also adds APIs for settings, provider sign-in, and bundle management.

## Fixes

- **Long MCP tool names (#492).** A tool that exceeds the 64-byte provider limit now gets a stable alias. Calls, permission checks, and exposure settings still use the original tool name. A long name no longer blocks unrelated prompts.
- **Tool scheduling and undo (#433).** Independent tools can run concurrently while conflicting operations stay ordered. Undo preserves background writes, and virtual edits no longer capture unrelated local files. Child tool events remain visible during replay.
- **Workspace tracking and shell cleanup (#427).** macOS uses kqueue to track workspace changes and cleans up shell processes more reliably. Linux avoids repeated watcher retries when the temporary directory is inside the workspace.

## Features

- **Settings and providers (#426, #428).** Clients can read and edit user settings, see which values are overridden, start provider sign-in sessions, remove providers, and configure a proxy per provider.
- **Bundle management (#434).** Clients can manage bundle registries, list provider types contributed by bundles, and update several bundles in one batch.
- **Workspace revisions (#431).** Native ABI v3 bundles can supply a `hya.workspace.v1` driver for workspace state, undo, and redo. Local sessions continue to use file snapshots.
