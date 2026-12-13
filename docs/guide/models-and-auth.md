# Models, Providers & Auth

Hya works with Anthropic, OpenAI, Google Gemini, xAI Grok, OpenRouter, and any local OpenAI-compatible server like Ollama, vLLM, or LM Studio—and lets you switch models mid-chat.

Before you add any credentials, Hya starts on its built-in **`hya/offline`** echo model so you can explore the interface right away without an internet connection.

Already using **Claude Code**, **Codex**, or **Pi**? Run `hya migrate --dry-run` to preview importing your existing providers, API keys, MCP servers, commands, and skills—see [Migrating from Claude Code, Codex & Pi](migrating-to-hya.md).

## Fastest setup: `/key` or `hya provider add`

Inside `hya`, run **`/key`**:

- Press **`a`** to add a provider (pick a name like `anthropic`, select its protocol, confirm the base URL, and paste your API key).
- Press **`k`** on an existing provider to save or replace its API key.
- Press **`r`** to fetch the provider's latest model list.
- Press **`Enter`** on a provider and **`t`** on any model to send a quick `"hi"` ping and confirm everything works.

Changes in `/key` apply immediately—no restart required.

Prefer setting things up from your terminal or a setup script? Use `hya provider add` or `hya auth login`:

```sh
# Guided terminal wizard (writes models.toml, stores your key, and verifies /models)
hya provider add

# Or pipe an API key straight into ~/.local/share/hya/auth.json (mode 0600)
printf '%s\n' "$ANTHROPIC_API_KEY" | hya auth login anthropic --api-key-stdin
```

| Protocol (`kind`) | When to pick it | Typical `base_url` |
| --- | --- | --- |
| `anthropic` | Anthropic Claude API, Claude subscription (via Claude Code CLI), and compatible gateways | `https://api.anthropic.com/v1` |
| `openai-response` | OpenAI Responses API (`gpt-5`, reasoning & native compaction) | `https://api.openai.com/v1` |
| `openai` | OpenAI Chat Completions (OpenRouter, Ollama, vLLM, LM Studio, DeepSeek) | `https://openrouter.ai/api/v1` or `http://127.0.0.1:11434/v1` |
| `google` | Google Gemini API | `https://generativelanguage.googleapis.com/v1beta` |

## Sign in with a subscription (Claude, ChatGPT, or Grok)

If you have a **Claude Pro / Max / Team / Enterprise** subscription, you can sign in directly from Hya via OAuth (`claude-plan`)—which stores and automatically refreshes your OAuth tokens in `auth.json` and passes them to `@anthropic-ai/claude-agent-sdk`—or reuse an existing Claude Code CLI login (`claude auth login`):

```sh
# Sign in directly via Hya OAuth (opens browser with loopback callback; add --no-browser for manual sign-in)
hya auth login anthropic --oauth claude-plan

# Or reuse an existing Claude Code CLI login without saving a key in Hya
claude auth login
hya model list --refresh
```

If you have a ChatGPT subscription or xAI Grok Build, you can also sign in through your browser instead of managing API keys:

```sh
# ChatGPT Plus / Pro / Team (ensure the official OAuth bundle is installed)
hya bundle install hya/openai-oauth
hya auth login chatgpt --oauth chatgpt-plan

# xAI SuperGrok / Grok Build
hya auth login grok --oauth grok-build

# Check signed-in providers and accounts (* marks the active account)
hya auth list
```

Add `--browser` to open the login URL automatically. For headless sign-in, use `--no-browser` with a provider that supports manual login, such as `claude-plan`. Paste the complete `code#state` value or the full callback URL with both `code` and `state` from the current login. Hya requires the returned state to match the login it started. If you keep multiple accounts on one provider, switch between them with `hya auth use chatgpt 2` (or by label, such as `hya auth use chatgpt work`), or sign out with `hya auth logout chatgpt 2` (pass `--forget` to remove the saved account slot completely).

Graphical clients run the same sign-in flows inside `hya server` through its sign-in API (see [Provider Setup & Sign-in](../developers/protocol-and-sdk.md#provider-setup--sign-in-catalog-auth)): the server waits for the browser callback or asks the client for the pasted code, and the client opens the page.

An OAuth login creates a missing `[providers.<id>]` entry in `models.toml`. Hya leaves an existing entry intact and prints a warning if its `kind` differs from the login's protocol. An explicit `--base-url` takes precedence over the account's saved endpoint override. If neither applies and the provider uses a different endpoint from the OAuth flow, Hya saves the flow's endpoint on the account. Otherwise, the account inherits the provider's endpoint.

## Multiple accounts per provider

You can store multiple API-key or OAuth accounts under a single provider—each with an optional human-readable label (`[a-z0-9][a-z0-9_-]*`, not all digits) and optional relay `base_url`:

```sh
# Add a labeled primary key
printf '%s\n' "$ANTHROPIC_WORK_KEY" | hya auth login anthropic --label work --api-key-stdin

# Add a second API-key account on a custom relay without overwriting the first
printf '%s\n' "$ANTHROPIC_RELAY_KEY" | hya auth login anthropic --new --label relay-us --base-url https://relay-us.example.com/v1 --api-key-stdin

# List saved accounts (labels and base URLs are shown; secrets are never printed)
hya auth list

# Switch the active account by label or numeric ID
hya auth use anthropic relay-us
```

For CI or declarative setups, you can also declare named accounts directly in `~/.config/hya/models.toml` under `[providers.<id>.accounts.<label>]`:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/models.json
schema_version = 1

[providers.anthropic.accounts.ci-backup]
api_key = "{env:ANTHROPIC_BACKUP_KEY}"

[providers.anthropic.accounts.relay-eu]
base_url = "https://eu-relay.example.com/v1"
api_key = "{env:ANTHROPIC_EU_KEY}"
headers = { X-Region = "eu-west" }
```

Saved accounts in `auth.json` and declarative `models.toml` accounts share one per-provider candidate list, with secrets and arbitrary endpoints kept out of the ABI v3 RPC payloads (`host.ProviderAccounts`, `provider.select_account`, `provider.attempt`, and `model.fallback`). Native ABI v3 bundles can subscribe to `provider.select_account` and `provider.attempt` to implement same-model Tier-1 account failover before Hya falls through to `[roles]` cross-model failover. Note that installed native ABI v3 bundles run in-process inside the Hya daemon's OS security boundary, so only install native bundles you trust—the zero-secret and no-arbitrary-URL guarantees scope the ABI v3 RPC interface payloads.

## Local servers & custom models (`models.toml`)

Built-in preset IDs—`anthropic`, `openai`, `google`, `openrouter`, `grok`, `ollama`, and `lmstudio`—already know their default protocol, base URL, and standard environment variables (`ANTHROPIC_API_KEY`, `OPENAI_API_KEY`, `GEMINI_API_KEY`, `OPENROUTER_API_KEY`, `XAI_API_KEY`).

To enable local Ollama or LM Studio discovery, or to declare a custom vLLM / internal gateway with explicit context limits and reasoning levels, edit `~/.config/hya/models.toml`:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/models.json
schema_version = 1

# Preset IDs need no URL—Hya auto-discovers local models on 127.0.0.1:11434
[providers.ollama]

# Custom OpenAI-compatible server (vLLM, LiteLLM, or internal gateway)
[providers.vllm]
kind = "openai"
base_url = "http://127.0.0.1:8000/v1"
api_key = "{env:VLLM_API_KEY}"
compat = { reasoning_field = "reasoning_content", require_reasoning_replay = true }

[providers.vllm.models."Qwen/Qwen3-Coder-30B"]
name = "Qwen3 Coder 30B (Local)"
limit = { context = 131072, output = 16384 }
reasoning = { default = "medium", variants = ["low", "medium", "high"] }
```

After editing `models.toml`, open **`/model`** in Hya (or run `hya model list --refresh` in your terminal) to reload your catalog without restarting the background server. Saved credentials in `auth.json` always take priority over `api_key` in `models.toml`.

## Per-provider HTTP proxy

By default Hya's requests follow the `HTTPS_PROXY` / `HTTP_PROXY` environment of the daemon. To send one provider's traffic through its own proxy, set `proxy` in its `models.toml` entry:

```toml
[providers.anthropic]
proxy = "http://127.0.0.1:7890"
```

Every HTTP request Hya makes for that provider then goes through the proxy, ahead of the environment's settings (and ignoring `NO_PROXY`): chat requests, model discovery, sign-in, token refresh and the account probe. Bundles that make their own requests receive the proxy with each call. Only `http://` and `https://` proxies are supported (not SOCKS), and a bad value fails when `models.toml` loads with an error naming the provider. Credentials can go in the URL (`http://user:pass@host:7890`); the API and logs show them as `***`. Providers without `proxy` behave as before.

You can also set it without editing the file: `hya provider add --proxy http://127.0.0.1:7890`, or the "HTTP proxy" field of a client's Add-provider form (`UpsertProvider` and `StartProviderLogin` accept `proxy`; an empty value on `UpsertProvider` removes the key).

## Switching `/model`, `/effort`, and failover routes

Inside any chat:

- **`/model`** opens a searchable model picker showing every ready provider and context window size. Hya remembers your choice for future sessions.
- **`/effort`** (or `/think`) tunes how deeply reasoning models think before replying: `none`, `low`, `medium`, `high`, `xhigh`, `max`, or `default`. You can also pass an inline suffix anywhere a model ID is accepted, such as `openai/gpt-5#high` or `hya model default anthropic/claude-sonnet-4-6#medium`.
- **`/agent`** lets you pin different models to different roles—press **`m`** to set an agent's model and **`t`** to set its thinking effort (for example, keeping `hya-scout` on a fast model while `hya-main` uses your strongest model).

### Automatic failover roles in `config.toml`

You can group ordered fallback models behind a `@role` name in `~/.config/hya/config.toml`. If your primary provider hits a rate limit or transient outage, Hya automatically falls back to the next candidate:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3
default_model = "@coding"

[roles]
coding = ["anthropic/claude-sonnet-4-6", "openai/gpt-5"]
fast = ["anthropic/claude-haiku-4-5", "google/gemini-2.5-flash"]

[agents.hya-scout]
model = "@fast"
reasoning = "low"
```

For every `models.toml` compatibility flag, pricing field, and retry setting, see the [Configuration Reference](../reference/configuration.md). To manage provider bundles in minimal or `--bare` installs, see [Profiles, Bundles & Code Mode](../advanced/profiles-and-bundles.md).
