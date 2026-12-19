#!/usr/bin/env python3
"""Paired local startup probe. Only an unused, installed bundle tree is shared.

Cold includes a fresh install. Warm includes copying and rechecking a pristine
install. Report its one-time production separately. Neither clears the OS page
cache. Timings are observer wall time, not provider-side token timestamps.
"""
import argparse
from contextlib import suppress
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import resource
import shutil
import signal
import statistics
import subprocess
import tempfile
import threading
import time
from urllib.parse import urljoin, urlsplit
import uuid


def catalog(path):
    raw = path.read_bytes()
    data = json.loads(raw)
    pins = data["profiles"]["benchmark"]["bundles"]
    base = data["profiles"]["default"]["bundles"]
    extra = [pin for pin in pins if pin.startswith("hya-extra/oneshot@")]
    if len(extra) != 1 or sorted(pins) != sorted(base + extra):
        raise ValueError("expected the default profile plus hya-extra/oneshot")
    # Never rewrite an online registry or substitute its trust configuration.
    # Use the normal installer, including its ordinary integrity/signature checks.
    urls = [data.get("advisories_url", "")]
    for pin in pins:
        name, version = pin.rsplit("@", 1)
        release, = [r for r in data["bundles"][name]["versions"] if r["version"] == version]
        for item in release["artifacts"]:
            urls.extend([item["download_url"], item.get("sigstore_bundle_url", "")])
    for ref in urls:
        url = urlsplit(urljoin(path.as_uri(), ref))
        if url.scheme != "file" or url.netloc:
            raise ValueError("a local registry with local artifacts and proofs is required")
    return {"registry_sha256": hashlib.sha256(raw).hexdigest(), "pins": sorted(pins)}


def fingerprint(root):
    digest = hashlib.sha256()
    size = 0
    for path in sorted(root.rglob("*")):
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise ValueError("only plain files and directories may enter the preinstall")
        if path.is_file():
            with path.open("rb") as src:
                checksum = hashlib.file_digest(src, "sha256").hexdigest()
            size += path.stat().st_size
            digest.update(json.dumps([str(path.relative_to(root)), path.stat().st_mode, checksum]).encode())
    if not size:
        raise ValueError("empty bundle installation")
    return {"bundle_bytes": size, "tree_sha256": digest.hexdigest()}


def baseline():
    a, b = (resource.getrusage(kind) for kind in (resource.RUSAGE_SELF, resource.RUSAGE_CHILDREN))
    return {
        "wall_ms": time.monotonic_ns() / 1e6,
        "cpu_ms": 1000 * (a.ru_utime + a.ru_stime + b.ru_utime + b.ru_stime),
        "in_blocks": a.ru_inblock + b.ru_inblock, "out_blocks": a.ru_oublock + b.ru_oublock,
    }


def delta(start):
    return {k: round(n - start[k], 3) for k, n in baseline().items()}


def environment(root, registry):
    for name in ("home", "tmp", "work"):
        (root / name).mkdir(parents=True)
    return dict(
        PATH=os.environ["PATH"], HOME=str(root / "home"), HYA_HOME=str(root / "hya"),
        TMPDIR=str(root / "tmp"), BUN_INSTALL_CACHE_DIR=str(root / "bun-cache"),
        HYA_REGISTRY_URL=registry.as_uri(), HYA_DISABLE_LOCAL_DISCOVERY="1",
        HYA_DISABLE_MODELS_FETCH="1",
    )


def invoke(args, root, env, *argv, stream=False):
    # Drain stdout as JSONL is received. Never save user-like text, task ids or
    # credentials in the measurements, even when a child prints diagnostics.
    start = baseline()
    lines = []
    with tempfile.TemporaryFile(dir=root) as errors, subprocess.Popen(
        [args.hya, *argv], cwd=root / "work", env=env, start_new_session=True,
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=errors,
    ) as child:
        def expire():
            with suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGKILL)

        alarm = threading.Timer(args.time_budget + 60 if stream else 300, expire)
        alarm.start()
        try:
            for line in child.stdout:
                lines.append((round(time.monotonic_ns() / 1e6 - start["wall_ms"], 3), line))
            code = child.wait()
        except BaseException:
            expire()
            raise
        finally:
            alarm.cancel()
        stats = delta(start)
        errors.seek(0)
        err = errors.read()
        if code:
            raise RuntimeError(f"hya {argv[0]} exited {code}: {err[-1600:].decode(errors='replace')}")
        stats.update(stdout_bytes=sum(len(b) for _, b in lines), stderr_bytes=len(err))
    return stats, lines


def install(args, root, env):
    return invoke(args, root, env, "bundle", "install", "--profile", "benchmark",
                  "--registry", args.registry.as_uri(), "-y")[0]


def last_timing(path):
    if not path.is_file():
        return None
    result = None
    for line in path.read_bytes().splitlines():
        event = json.loads(line)
        timing = event.get("oneshot_timing")
        if isinstance(timing, dict):
            result = {key: n for key, n in timing.items() if type(n) in (int, float) and math.isfinite(n)}
    return result


def execute(args, root, env, sessions):
    token = uuid.uuid4().hex
    trace = root / "startup.jsonl"
    env = dict(env, HYA_STARTUP_TRACE_FILE=str(trace))
    stats, lines = invoke(args, root, env, "exec", "--ephemeral", "--json",
                          "--oneshot", "--time-budget", str(args.time_budget), token, stream=True)
    if timing := last_timing(trace):
        stats["oneshot_timing"] = timing
    messages, parts = set(), {}
    for at, line in lines:
        event = json.loads(line)["event"]
        kind = event["type"]
        if kind == "session_created":
            if event["model"] != "hya/offline" or event["session"] in sessions:
                raise ValueError("expected a fresh offline session")
            sessions.add(event["session"])
            stats["session_seen_ms"] = at
        elif kind == "message_started" and event["role"] == "assistant":
            messages.add(event["message"])
            stats.setdefault("assistant_started_ms", at)
        elif kind in ("text_delta", "text_replace") and event["message"] in messages:
            text = event.get("text") if kind == "text_replace" else event.get("delta")
            if text:
                stats.setdefault("first_assistant_text_ms", at)
                part = event["part"]
                parts[part] = text if kind == "text_replace" else parts.get(part, "") + text
        elif kind == "message_finished" and event["message"] in messages and event["finish"] == "stop":
            stats["assistant_finished_ms"] = at
    if "session_seen_ms" not in stats or "assistant_finished_ms" not in stats or token not in "".join(parts.values()):
        raise ValueError("missing offline echo, session creation or completed assistant turn")
    return stats


def summary(rows, preinstall_ms):
    def distribution(values):
        return {"median_ms": round(statistics.median(values), 3),
                "p95_ms": sorted(values)[math.ceil(len(values) * .95) - 1]}

    result = {}
    for mode in ("cold", "warm"):
        current = [row for row in rows if row["mode"] == mode]
        result[mode] = {name: distribution([row[name] for row in current])
                        for name in ("end_to_end_ms", "prepare_ms", "exec_ms", "first_text_ms")}
        total = sum(row["end_to_end_ms"] for row in current)
        result[mode]["mean_including_preinstall_ms"] = round(
            (total + (preinstall_ms if mode == "warm" else 0)) / len(current), 3)
    by_pair = {(row["pair"], row["mode"]): row["end_to_end_ms"] for row in rows}
    result["paired_cold_minus_warm"] = distribution([
        round(by_pair[i, "cold"] - by_pair[i, "warm"], 3) for i in range(len(rows) // 2)
    ])
    return result


def benchmark(args):
    info = catalog(args.registry)
    sessions, rows = set(), []
    # Keep all temporary files on the same volume as the requested results.
    with args.output.open("x", encoding="utf-8") as dest, tempfile.TemporaryDirectory(
        dir=args.output.parent, prefix=".startup-"
    ) as tmp:
        def emit(row):
            print(json.dumps(row, sort_keys=True), file=dest, flush=True)

        base = Path(tmp)
        seed = base / "seed"
        env = environment(seed, args.registry)
        version_stats, version = invoke(args, seed, env, "--version")
        emit(dict(kind="configuration", **info, pairs=args.pairs, time_budget_s=args.time_budget,
                  platform=platform.platform(), version=version[0][1].decode().strip(),
                  version_probe=version_stats))
        build = baseline()
        preparation = install(args, seed, env)
        snapshot = seed / "hya/data/bundles"
        # Validate the installed closure before freezing this unused template.
        verification, listing = invoke(args, seed, env, "bundle", "list", "--json")
        actual = sorted(r["name"] + "@" + r["version"] for r in json.loads(b"".join(b for _, b in listing)))
        if actual != info["pins"]:
            raise ValueError("installed bundle closure differs from the benchmark profile")
        # The read-only list process may create a transient SQLite WAL index.
        # It has exited. Keep the registry and WAL together, omit shared memory.
        (snapshot / "registry.sqlite3-shm").unlink(missing_ok=True)
        tree = fingerprint(snapshot)
        build_stats = delta(build)
        emit(dict(kind="preinstall", install=preparation, verify_profile=verification,
                  build=build_stats, **tree))

        for i in range(args.pairs):
            modes = ("cold", "warm") if i % 2 == 0 else ("warm", "cold")
            for mode in modes:
                with tempfile.TemporaryDirectory(dir=base) as sandbox:
                    root = Path(sandbox)
                    env = environment(root, args.registry)
                    start = baseline()
                    if mode == "cold":
                        details = {"install": install(args, root, env)}
                    else:
                        target = root / "hya/data/bundles"
                        # Prefer filesystem copy-on-write when available. A
                        # later mutation must never affect the template.
                        if hasattr(snapshot, "copy"):
                            target.parent.mkdir(parents=True)
                            snapshot.copy(target, follow_symlinks=False, preserve_metadata=True)
                        else:
                            shutil.copytree(snapshot, target, symlinks=True)
                        details = {"copy": delta(start)}
                        verify = baseline()
                        if fingerprint(target) != tree:
                            raise ValueError("changed preinstalled bundle tree")
                        details["verify"] = delta(verify)
                    prepare = delta(start)
                    run = execute(args, root, env, sessions)
                    total = delta(start)
                    row = dict(kind="sample", mode=mode, pair=i, prepare=prepare,
                               run=run, total=total, prepare_ms=prepare["wall_ms"], exec_ms=run["wall_ms"],
                               first_text_ms=round(prepare["wall_ms"] + run["first_assistant_text_ms"], 3),
                               end_to_end_ms=total["wall_ms"], **details)
                    rows.append(row)
                    emit(row)
        report = summary(rows, build_stats["wall_ms"])
        emit(dict(kind="summary", **report))
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--hya", type=Path, required=True, help="matching Hya executable")
    cli.add_argument("--registry", type=Path, required=True, help="local registry.json file")
    cli.add_argument("--output", type=Path, required=True, help="new JSONL file")
    cli.add_argument("--pairs", type=int, default=20)
    cli.add_argument("--time-budget", type=int, default=900, help="seconds per offline exec")
    options = cli.parse_args()
    if options.pairs < 1 or options.time_budget < 1:
        cli.error("--pairs and --time-budget must be positive")
    options.hya = options.hya.resolve(strict=True)
    options.registry = options.registry.resolve(strict=True)
    options.output = options.output.absolute()
    benchmark(options)
