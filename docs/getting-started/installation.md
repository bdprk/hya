# Installation

Install Hya with a single command on **Linux** (`x86_64` and `ARM64` glibc) and **macOS** (Apple Silicon). On **Windows**, Hya runs at full speed inside WSL 2. No local Rust, Node, or Bun installation is required.

## Install on Linux or macOS

Open a terminal and run:

```sh
curl -fsSL https://get.hyagent.ai/install.sh | sh
```

If you cannot reach `get.hyagent.ai`, run the same installer from GitHub Pages instead:

```sh
curl -fsSL https://chrono-foundry.github.io/hya/install.sh | sh
```

The installer verifies release checksums, places `hya` under `~/.local` (`~/.local/bin/hya`), and installs the official `default` bundle profile with Sigstore verification. It never asks for `sudo` or edits your shell config files automatically.

If `~/.local/bin` is not on your `PATH` yet, add it to `~/.zshrc` (macOS) or `~/.bashrc` (Linux):

```sh
export PATH="$HOME/.local/bin:$PATH"
```

Open a new terminal tab and check your installation:

```sh
hya --version
```

> **Linux prerequisites:** Prebuilt Linux binaries target standard `glibc` distributions (Ubuntu, Debian, Fedora, Arch) and use `curl`, `tar`, `xz` (`xz-utils`), and `unzip` (or `python3`).

## Choose a bundle profile

By default, the installer sets up the **21 bundles** of the `default` profile (model providers, TUI components, subagents, `goal`/`loop`/workflows, and coding tools). If you want a lighter footprint, pass `--profile` or `--bare`:

```sh
# Lightweight coding setup (TUI presets, model providers, and file tools)
curl -fsSL https://get.hyagent.ai/install.sh | sh -s -- --profile minimal

# Minimal 8-tool core runtime only (install bundles later with `hya bundle install`)
curl -fsSL https://get.hyagent.ai/install.sh | sh -s -- --bare
```

| Profile | What gets installed |
| --- | --- |
| `default` | 21 official first-party bundles (recommended); `hya/hashline` is temporarily deprecated and disabled |
| `minimal` | Core coding extras, TUI presets, and Anthropic/OpenAI/Gemini/Grok providers |
| `--bare` | Core `hya` runtime only, with zero external bundles |

You can install, enable, or switch profiles anytime after installing—see [Profiles & Bundles](../advanced/profiles-and-bundles.md).

> **Air-gapped machines, custom install paths, or building from source?** See [Offline Mirrors & Source Builds](../advanced/offline-and-source.md) for `hya bundle mirror`, installer flags, and local Rust/Bun build steps.

## Install on Windows (WSL 2)

Hya runs inside **Windows Subsystem for Linux (WSL 2)** on Ubuntu or Debian, while still letting you use the Browser WebUI directly in Edge, Chrome, or Firefox on Windows.

1. **Enable WSL 2 with Ubuntu.** Open **PowerShell as Administrator** and run:

   ```powershell
   wsl --install -d Ubuntu
   ```

   Restart Windows if prompted, create your Linux username and password when Ubuntu opens, and verify WSL version `2` with `wsl -l -v`.

2. **Install Hya inside Ubuntu.** Open your Ubuntu terminal (Windows Terminal works best) and run:

   ```sh
   sudo apt update && sudo apt install -y curl tar xz-utils unzip ca-certificates
   curl -fsSL https://get.hyagent.ai/install.sh | sh
   echo 'export PATH="$HOME/.local/bin:$PATH"' >> ~/.bashrc
   source ~/.bashrc
   hya --version
   ```

> **Tip:** Keep your projects inside your Linux home folder (such as `~/code/my-app`) rather than `/mnt/c/...` for fast file watching and Git operations. When `hya` is running, open `http://localhost:3250` in your Windows browser anytime.

## Update Hya

Upgrade to the latest verified release—with **zero daemon downtime**, immutable versioned release directories (`<prefix>/lib/hya/releases/<version>-<digest>/`), lease-gated cleanup, and instant rollback—by running:

```sh
hya update
```

You can also check, apply, or roll back releases directly from an open TUI session using `/update` (`/update check`, `/update apply`, `/update rollback`).

Need to pin a specific release, control coordinated bundle upgrades, roll back to the previous release, or reinstall cleanly?

```sh
hya update --version v1.0.0                 # Pin or intentionally downgrade to a signed release
hya update --bundles=profile                # Default: upgrade ABI-incompatible native & official profile bundles
hya update --bundles=compat                 # Only replace ABI-incompatible native bundles
hya update --bundles=all                    # Combine host update + `hya bundle upgrade --all` in one transaction
hya update --no-bundles                     # Core binary + TUI/WebUI only (aborts if native bundles are incompatible)
hya update --rollback                       # Flip back to `previous` with reverse Tier 2 hot handoff
hya update --force                          # Reinstall even if the target version matches the running release
```

Each release lives in its own immutable directory under `<prefix>/lib/hya/releases/`, with `<prefix>/lib/hya/current` and `<prefix>/lib/hya/previous` symlinks and shared content-addressed runtimes under `<prefix>/lib/hya/runtimes/`. Running daemons and active sessions stay pinned to their old release directory (protected by OS `flock` leases) while new sessions launch immediately on the new release; once draining processes finish and exit, old unreferenced releases are garbage-collected automatically.

For official releases, `hya update` verifies `SHA256SUMS` (and `release-manifest.json` when published) before downloading an archive. It requires the keyless Sigstore `messageSignature` (`SHA256SUMS.sigstore.json` / `release-manifest.json.sigstore.json`) that hya's release workflow produces with `cosign sign-blob`. It rejects DSSE provenance attestations and releases published without the signature. To install an unsigned release, use the one-line installer with `--version`.

With no version specified, `hya update` compares the verified release tag with the running Hya version using semantic version precedence. It refuses older releases and selects only an archive for the verified tag. To downgrade intentionally to a signed release, pass `--version <VERSION>`. Mirrors set through `HYA_RELEASES_URL` or `HYA_REPO` use their own `SHA256SUMS` and are checksum-only.

## Retired official bundles

Re-running the release installer, `hya update`, and `hya bundle upgrade --all` (alias: `hya bundle update --all`) check installed, verified official bundles even when Hya is already up to date. Pass a bundle ID instead of `--all` to check and upgrade only that bundle. A bundle is retired only if both its entry in the official index and its manifest are gone. A failed lookup or removal from a profile doesn't count. `--bare`, `--no-bundles`, update checks and rollbacks skip this step.

Hya disables a newly retired bundle in existing profiles and prints a notice. The retirement check never waits for input or removes a bundle. You can act on the notice later:

```sh
hya bundle enable <BUNDLE_ID>   # Keep using it in this profile, including after future updates
hya bundle remove <BUNDLE_ID>   # Remove it for all profiles
```

Hya remembers retirement locally per profile. If the bundle returns, Hya clears that marker without changing your enable/disable choice. A later retirement will trigger a new notice.

## Uninstall

Stop the background server first, then remove the installed binary and runtime directory:

```sh
hya server stop
rm -f  ~/.local/bin/hya
rm -rf ~/.local/lib/hya
```

Your configuration (`~/.config/hya`), session history (`~/.local/state/hya`), and installed bundles (`~/.local/share/hya`) stay untouched in case you reinstall later—delete those folders too if you want a complete wipe.

Next up: head to the **[5-Minute Quickstart](quickstart.md)** to connect a model and run your first task.
