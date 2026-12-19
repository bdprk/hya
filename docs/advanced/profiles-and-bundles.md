# Profiles, Bundles & Code Mode

Hya uses the word **profile** in two distinct places—once when installing bundle packages from a registry, and once when layering configuration overrides across environments—and pairs its `.hyabundle` package system with **Code Mode** for collapsing multi-tool workflows into a single sandboxed script.

---

## 1. Distribution profiles vs Configuration profiles

| Concept | What it controls | Where it lives | How you use it |
| --- | --- | --- | --- |
| **Distribution profile** | Which `.hyabundle` packages get downloaded and installed into your user bundle registry | Registry manifest (`/v2/profiles/<name>.json`) installed into `~/.local/share/hya/bundles/` | `hya bundle install --profile default -y` (or `install.sh --profile minimal`) |
| **Configuration profile** | Which TOML settings (`default_model`, `agents`, `mcp`, `permission_preset`, `tools`, limits) overlay your base `config.toml` | `~/.config/hya/profiles/<name>.toml` | `hya --profile <name>`, `HYA_PROFILE=<name>`, or `profile = "<name>"` in `config.toml` |

### Distribution profiles (installing official bundles)

A distribution profile is a curated list of first-party bundles fetched from the registry at install time:

| Profile | Installed bundles |
| --- | --- |
| `default` | **21** official first-party bundles (core agents/skills/commands, TUI components, Anthropic/Google/OpenAI/Grok providers + OpenAI OAuth, coding extras, workspace files, multi-agent, network, agent channels, goal, loop, workflow, plan, compaction, session title, and direct shell) |
| `minimal` | Lightweight coding setup (core agents/skills/commands, TUI components, all four model providers + OpenAI OAuth, coding extras, and workspace files) |
| `providers` | Model providers only (`hya/provider-anthropic`, `hya/provider-google`, `hya/provider-openai`, `hya/provider-grok`, `hya/openai-oauth`) |
| `tui` | Core agents, skills, commands, and `hya/basic-tui-components` |

`hya/hashline` is temporarily deprecated and disabled, including for existing installations. The built-in file tools remain available without a bundle.

Switch or populate a distribution profile anytime without reinstalling the `hya` binary:

```sh
hya bundle install --profile default -y
hya bundle install --profile minimal -y
hya bundle install --profile providers -y
hya bundle install --profile tui -y
```

### Configuration profiles (`profiles/*.toml`)

Configuration profiles let you keep named environment overlays—such as `work`, `review`, `fast`, or `airgapped`—under `~/.config/hya/profiles/` without duplicating your base `config.toml`.

A profile file accepts the same settings as `config.toml` (except `schema_version` and `profile`) plus `description` and `extends` (inheritance up to 8 levels deep). Save the following as `~/.config/hya/profiles/review.toml`:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/profile.json
description = "Strict read-heavy code review profile with Code Mode enabled"
extends = "default"
permission_preset = "review"
reasoning = "high"

[roles]
reviewer = ["anthropic/claude-opus-4-6#high", "openai/gpt-5"]

[agents.hya-main]
model = "@reviewer"

[tools.code]
mode = "with_tools"

[bundles."hya/network".webfetch]
enabled = false
```

Inspect, validate, and run with a configuration profile from the CLI or environment:

```sh
# List all profiles in ~/.config/hya/profiles/ and inspect inheritance
hya profile list
hya profile show review

# Validate and inspect the final merged config + per-key provenance
hya config validate --profile review
hya config show --profile review --effective

# Run interactive or headless Hya under that profile
hya --profile review
HYA_PROFILE=review hya exec "Review staged changes against main"
```

### Set up a profile from a bundle

A bundle can declare a dedicated configuration profile in `bundle.yaml`:

```yaml
profile:
  name: bot
  description: Background assistant
  default_agent: bot-agent
  config:
    poll_secs: 30
services:
  run_in: server
```

Run `hya bundle install ./bot.hyabundle --profile-setup -y` to create
`profiles/bot.toml` beside the active `config.toml`. Interactive user-scope
installs also offer profile setup. With `-y` alone, a user-scope install prints
a hint for `--profile-setup`. In a batch, setup applies to each user-scope
bundle that declares a profile. Existing profile files are preserved.

The generated file uses the optional `description` and `default_agent` at the
top level and writes `config` under `[bundles."<bundle id>"]`. The profile name
must be a valid configuration profile other than `default`. The bundle defaults
to enabled in `bot`, including when you create that profile yourself. To enable
it in another profile, run `hya --profile work bundle enable <bundle-id>`.
To run its server, use `hya --profile bot server start`.

For a bundle command, place `--profile` and any `--config` override before the
bundle subcommand, as in `hya --profile bot bot-run`. You can also select the
configuration profile with `HYA_PROFILE=bot`. If the command is available in
another dedicated profile, Hya lists that profile and the command to run.

Project-scope installs and removals leave the user's profile files alone.
Create a project bundle's dedicated profile with `hya profile create <name>`
if you need it.

When a user-scope bundle is removed or an upgrade drops or renames its
dedicated profile, Hya removes the old profile file only if it exactly matches
the contents generated from the old manifest and no installed user-scope
bundle still declares the profile. The profile's state directory and session
history are preserved.

For native bundles with the `services` capability, `services.run_in: server`
limits service startup to the server. The default is `all`, which also allows
services to start in short-lived CLI processes. Drivers and APIs remain
callable when the bundle is enabled in the active profile.

### One server and session history per profile

Each configuration profile keeps its own state, so you can run several background servers side by side—for example an unattended automation server next to your everyday one—and connect to any of them with `hya --profile <name>`:

| Profile | Session database, server discovery/lock/log, `tui-state.json`, `prompt-history/`, `hya.log` |
| --- | --- |
| `default` | The state directory itself (`~/.local/state/hya/`) |
| any other `<name>` | `~/.local/state/hya/profiles/<name>/` |

The state directory follows `HYA_HOME` and `XDG_STATE_HOME` as usual. The profile that selects the state is `--profile`, then `HYA_PROFILE`, then `profile` in `config.toml`; a non-default profile must exist as `profiles/<name>.toml`. A Project's `.hya/config.toml` `profile` key only chooses the config overlay of sessions in that Project and never moves state. An explicit `--db` still overrides the database path.

```sh
hya profile create auto                         # writes ~/.config/hya/profiles/auto.toml
hya --profile auto server start                 # server on ~/.local/state/hya/profiles/auto/sessions.db
hya --profile auto                              # the TUI finds and attaches to that server
hya                                             # the default profile's server and sessions
hya server list                                 # the running server of every profile
```

Sessions never mix: each server lists and resumes only the sessions in its own profile's database. `hya session list --all-profiles` reads all of them at once without starting a server. Sessions that a non-default profile created while every profile shared one database stay in the default profile's database.

`hya server list`, `hya session list --all-profiles`, cross-profile bundle refresh, and `hya update` (without `--db`) enumerate `default` and every `profiles/*.toml` under the active config directory (`--config`, `HYA_CONFIG`, or the default config directory) together with their default databases; daemons running on a custom `--db` or profiles defined only under another `--config` are outside that set (pass `--db` to target a custom database directly). Bare `hya --profile <name>` attaches the TUI to that profile's local daemon; `hya attach` connects only to an explicit HTTP(S) server URL or `hya://` relay link (it does not discover local profile daemons by name, though its local TUI state follows the active profile).

Precedence runs from lowest to highest: user `config.toml` → `extends` profile chain → trusted Project `.hya/config.toml` and `.hya/config.local.toml` → `HYA_PROFILE` / env vars → `--profile` and CLI flags.

---

## 2. Managing `.hyabundle` packages

Bundles package agents, skills, slash commands, workflows, custom JS/TS or native ABI v3 tools, model providers, and TUI extensions into a deterministic `.hyabundle` archive.

```sh
# Search remote registries or local installed bundles
hya bundle search --remote ""
hya bundle search --remote workflow

# Install from the official registry, a pinned version, or a local .hyabundle file
hya bundle install hya/workflow -y
hya bundle install acme/weather@1.0.0 --registry acme -y
hya bundle install ./acme-review-pack-1.0.0.hyabundle -y

# Install into a project's .hya/bundles/ (loaded when project trust is `all`)
hya bundle install --scope project ./acme-review-pack-1.0.0.hyabundle -y

# Inspect, toggle, upgrade, and remove installed bundles
hya bundle list
hya bundle enable acme/weather
hya bundle disable hya/network                    # in the active profile only
hya bundle disable --profile auto hya/network     # in the auto profile only
hya bundle upgrade --all -y
hya bundle remove acme/weather -y
```

One install can mix local archives, Git sources, and registry IDs. This command installs an archive and a registry target together.

```sh
hya bundle install -y ./acme-review-pack-1.0.0.hyabundle hya/network
```

Hya resolves each target's `requires` from the batch, installed bundles, and the configured registries. This includes requirements of reused bundles that were previously installed with `--no-deps`. A compatible installed bundle that declares `overrides` for the required ID also satisfies it, and so does a target in the same command. A prerequisite fetched from a registry does not provide its `overrides` during resolution, because registry metadata does not list them. If the install upgrades an installed bundle that provides a required ID through `overrides`, it stops and names the version to install first. With `--require-official`, a reused prerequisite needs verified official provenance. Project installs can use prerequisites installed in either project or user scope. Hya verifies the batch and runs its self-checks before installing it. If a required bundle cannot be found, installation fails before writing any bundles.

Use `--no-deps` to install only the requested targets, including a converted Claude plugin or Git source. A distribution profile always resolves its dependencies. Installed prerequisites disabled in the active configuration profile stay disabled. Hya warns when an installed bundle's prerequisites keep it from loading. `hya bundle list` and `hya bundle info` show `inactive (missing ...)` or `inactive (disabled ...)`. The reason names the missing or disabled bundle at the end of the dependency chain. Install the missing bundle or run `hya bundle enable <BUNDLE_ID>` in the active profile. If you call an inactive bundle's CLI command, Hya names the bundle and its unmet prerequisites. `hya doctor` reports inactive bundles in its bundle check.

Installing, upgrading, removing, enabling, or disabling a `.hyabundle` hot-reloads into a running local daemon online without restarting the server or interrupting active turns (or run `hya bundle refresh` / `hya server reload` / `/reload` after editing project-scoped bundle files on disk). Active sessions — and any subagents they spawn after the change — remain pinned to their existing bundle generation (including native ABI v3 tools, hooks, and `ProjectionReducer`s, as well as session-pinned TUI extensions) until you start a new session (`/new`), interrupt and restart the session (`Esc` then send a new prompt), or run `/reload` (see [Online hot-reload and zero-interruption upgrades](daemon-and-relay.md#online-hot-reload-and-zero-interruption-upgrades)).

Installed bundles are shared by every profile, but `enable` and `disable` apply to one profile: the active one, or the one `--profile` names. A user-scope install, upgrade, or remove, from the CLI or the API, refreshes the running default-database server of every profile in the active config directory (servers on a custom `--db` or profiles under another `--config` are outside that set). When you first run a hya with per-profile disables, each bundle you had disabled stays disabled in the default profile and in every profile that exists at that moment, and the next `hya bundle` command that reads the installed bundles (such as `list`, `enable`, or `install`) prints which ones, once. Earlier hya releases keep opening the bundle registry, but they still see the old global disables.

Hya starts stdio plugin adapters in their own sessions without a controlling terminal. Configure the adapter and any tools it starts to run without prompts on `/dev/tty`. See [Skills, Commands & MCP](../guide/skills-commands-and-mcp.md#external-tool-servers-with-mcp) for SSH-backed servers.

### Importing Claude Code plugins (`--claude`)

Already have a Claude Code plugin directory (`plugin.json` or `.claude-plugin/plugin.json`) or marketplace checkout? Convert and install it directly as a Hya bundle:

```sh
# Install a Claude Code plugin into user scope or project scope
hya bundle install --claude ./my-claude-plugin
hya bundle install --claude './marketplace#code-review'
hya bundle install --scope project --claude ./my-claude-plugin
```

Hya imports `agents/*.md`, `skills/*/SKILL.md`, `commands/*.md`, `.mcp.json`, and standard lifecycle hooks (`PreToolUse`, `PostToolUse`, `PreCompact`, `SessionStart`, `SessionEnd`) automatically.

Tool hook `matcher` values follow Claude Code: `""` or `*` matches every tool, a list of names separated by `|` or `,` matches those names exactly, and any other value is an unanchored JavaScript regular expression (`mcp__.*`, `^Notebook`). A plugin whose matcher is not a valid regular expression is rejected.

As in Claude Code, all commands that match one hook event start at once, so a command must not depend on another running first. For `PreToolUse`, any command that fails or vetoes blocks the tool call.

### Single-file catalogs (`registry.json`)

A catalog is one `registry.json` file that holds a registry's index, every bundle manifest, and its distribution profiles. When the path of a `--registry` URL, of a registry saved with `hya bundle registry add`, or of `HYA_REGISTRY_URL` ends in `/registry.json`, `install`, `upgrade`, `search`, `info`, and `mirror` read that one file instead of a Registry v2 directory. Package downloads and their checks are the same as for Registry v2.

```sh
# Install a distribution profile from a catalog
hya bundle install --registry "file://$PWD/dist/registry.json" --profile default -y

# Export pinned versions from a catalog as an offline v2 mirror
hya bundle mirror --registry "file://$PWD/dist/registry.json" \
  --bundle hya/goal@0.2.7 --target x86_64-unknown-linux-gnu --out ./bundle-mirror
```

Hya requires a signed catalog when its URL is HTTPS, when it is the official catalog, when it is the `official` registry, when it names a `release`, or when it lists an `official` bundle. `HYA_REGISTRY_URL` replaces the `official` registry, so a catalog set through it always needs this signature. The proof is `registry.json.sigstore.json` beside the catalog. It must be signed by `release-bundle.yml` in chrono-foundry/hya at the catalog's own `release.tag`. A signed catalog lists only `official` bundles and declares `"advisories_url": "advisories.json"`, with `advisories.json.sigstore.json` beside it, signed by `bundle-advisories.yml` in chrono-foundry/hya at an `advisories-v*` tag (see [Sigstore provenance](../developers/bundles.md#sigstore-provenance-advisories--testing-your-registry)). Any other catalog may be unsigned, for local previews: a `file://` or loopback `http://` catalog that is neither the official catalog nor the `official` registry, without a release or official entries, whether it is passed as a `--registry` URL or saved with `hya bundle registry add`.

Hya records the revision and SHA-256 digest of each signed catalog in its cache, under the registry's name. A catalog that is the official catalog or the `official` registry keeps this state under `official@catalog` instead, at any URL, apart from the Registry v2 `official` and from any registry name. Commands still name it by its registry name. These errors stop the command:

| Error | Cause |
| --- | --- |
| `bundle catalog signature missing` | A catalog that must be signed has no `registry.json.sigstore.json`. |
| `catalog signer tag mismatch` | The proof was signed at another tag than the catalog's `release.tag`. |
| `bundle catalog rollback` | The catalog's `revision` is lower than one this cache already accepted. |
| `bundle catalog revision changed` | The catalog's content differs from an accepted catalog with the same `revision`. |
| `inconsistent catalog entry <ID>` | An index entry disagrees with its manifest, or a signed catalog lists a bundle that is not `official`. |

---

## 3. Per-run bundle selection (`--bundles`)

When you want to run a specific mix of installed bundles for a single session, test, or server without editing `config.toml` or toggling global state, pass `--bundles <SPEC>` (or set `HYA_BUILTIN_BUNDLES=<SPEC>`):

```sh
# Load only workflow, TUI presets/components, and the OpenAI provider
hya --bundles workflow,tui,provider-openai

# Start with every enabled bundle except network tools and session auto-titling
hya --bundles full,-network,-session-title

# Run a single headless turn with only loop and Anthropic enabled
hya --bundles loop,provider-anthropic loop \
  --target "All unit tests pass" \
  --until "cargo test"
```

- **Additive specs** (`workflow,tui,provider-openai`) start from `bare` and enable only the named bundles or presets (`static`, `tui`, `providers`). Short names like `network` resolve to `hya/network`.
- **Subtractive specs** (`full,-network`) start from all enabled bundles and exclude any `-<name>` or `-<preset>` entries.
- To make a bundle selection permanent, set `[bundles.builtin]` in `~/.config/hya/config.toml` (see [Configuration Reference](../reference/configuration.md)).

---

## 4. Programmatic Code Mode (`tools.code.mode`)

Normally, if an agent needs to read ten files, grep three symbols, and query two MCP endpoints, it has to spend multiple model round-trips emitting individual tool calls—and if you connect large MCP servers, dozens of tool schemas bloat every prompt window.

**Code Mode** solves both problems by giving the agent a single in-process TypeScript sandbox (`code-mode__run`, powered by QuickJS-NG with static AST validation—no external runtime needed). Inside one script, the agent can call `await Promise.all([tools.read(...), tools.grep(...)])`, filter large outputs in TypeScript, discover MCP tools on demand with `searchTools(...)` and `describeTool(...)`, and return only the distilled result to the model context.

Enable Code Mode in `~/.config/hya/config.toml` and run `hya server restart`:

```toml
#:schema https://hya.ed-aisys.com/schema/v3/config.json
schema_version = 3

[tools.code]
mode = "with_tools"

[mcp.github]
command = ["npx", "-y", "@modelcontextprotocol/server-github"]
env = { GITHUB_PERSONAL_ACCESS_TOKEN = "{env:GITHUB_TOKEN}" }
description = "GitHub repositories, issues, and pull requests"
exposure = "code"
```

| `tools.code.mode` | Behavior |
| --- | --- |
| `"normal"` *(default)* | Code Mode is off; standard tool calls only. |
| `"with_tools"` | Offers `code-mode__run` alongside the agent's regular tools, while keeping `exposure = "code"` MCP servers tucked behind `searchTools()` / `tools.*` so their schemas don't crowd every prompt. |
| `"only"` | Offers `code-mode__run` as the agent's sole tool; all file, shell, and MCP calls execute through TypeScript scripts, while preserving every Project boundary and permission check on each nested call. |

See [Skills, Commands & MCP](../guide/skills-commands-and-mcp.md) for the full sandbox API (`tools.*`, `searchTools`, `describeTool`, `agents.run`, and `models.classify`), and [Developing & Publishing Bundles](../developers/bundles.md) to author your own `.hyabundle` packages.
