# 0.67.1

## Sessions and editor integrations

- **Send the first request without waiting on large workspaces (#601).** Before each model round, Hya checks the working directory for changes. In a large or slow directory, such as a big tree on an external disk, this check could hold a turn for several minutes before any request was sent, so ACP clients and `hya exec` appeared stuck. Each scan is now limited to 3 seconds. If a directory cannot be watched, Hya checks only the files it already knows about and retries the watch after 30 seconds.
- **See when Hya retries a failed model request (#602).** When the provider cannot be reached or returns a temporary error, Hya waits and retries the request for up to about six minutes. Each retry is now visible: the TUI shows a countdown with the error, ACP editors that support notices receive a warning, and `hya exec` prints a line to stderr. Extension consumers can read the `hya/engine` `round_retry` event. Errors that cannot succeed on retry, such as a 400 for insufficient credits, still end the turn at once with the provider's message.
