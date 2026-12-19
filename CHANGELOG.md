# 0.67.2

## Editor integrations

- **Keep each step of a turn separate in ACP editors (#627).** When one prompt runs several model calls, progress messages, tool calls and the final answer now appear in the order they happened instead of being merged into the first assistant message, with the tool calls left below it. Each assistant text and reasoning part has its own stable `messageId`, the same during streaming and after `session/load`.

## Performance

In a 300-round headless stress run with a scripted provider, these changes cut Hya's CPU time by about 36% and wall time by about 28%, with no change in peak memory.

- **Keep large session stores fast (#607, #608, #609, #618, #619, #626).** Session listings, session costs and usage reports, file lookups for @-mentions, file reads, LSP queries and TUI hydration no longer fold every session's full history. A session tree is read with one query instead of one per session. Cached sessions are updated in place after each write instead of being copied or re-read from disk. The first listing on a large database no longer blocks writes in other sessions. A session that keeps a removed or disabled bundle no longer holds up other sessions while that bundle's reducer runs.
- **Run headless sessions without re-reading their logs (#621).** `hya exec` no longer re-reads the whole session log when it exits or falls behind, and `hya exec --continue` finds the newest session without paging through all of them.
- **Spend less time between model rounds (#610, #611, #622, #623).** Hya no longer re-measures the transcript when a bundle only records its own state. Large tool outputs are trimmed off the async workers. Waiting for a background job to end no longer scans `/proc` every 15 ms. Background job output is split into lines in one pass.
- **Watch workspaces per directory (#624).** A change in one workspace no longer invalidates the caches of sessions in other workspaces. One 3-second deadline now bounds the scan of a whole workspace. A workspace that cannot be watched falls back to checking the files Hya already knows about, with retries at growing intervals instead of every 30 seconds. Unreadable directories are skipped instead of failing the workspace every round.
- **Keep the TUI responsive during long turns (#606, #615).** The transcript no longer pages back to the start of the turn on every refresh, and subagent transcripts are reloaded once per burst of events. Git branch and change status is read with one `git status` call, at most once per burst of finished messages.
- **Serve remote and paired clients with less overhead (#613, #614, #616, #617).** A paired relay bridge reuses one relay connection for all of its streams instead of a full handshake per connection. Remote visitor streams reload their access scope only for sessions outside it. The terminal replay buffer is trimmed in 2 MiB steps instead of on every read.
- **Start bundle commands faster (#612, #620).** Bundle CLI commands are listed from the bundle cache instead of re-verifying every installed bundle. ACP checks only retry events when it looks for retry notices.
- **Read the end of the daemon log directly (#625).** `hya server logs` reads backward from the end of the file instead of reading the whole log.

## Claude plugins

- **Run matching hooks together (#605).** Hook commands that match the same event now start at the same time, as in Claude Code, and their output is parsed in one pass. Commands can no longer rely on running in order, and one failing command no longer stops the others. For `PreToolUse`, any command that fails or blocks still blocks the tool.
