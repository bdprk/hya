"""Exercise installed profiles, request projection and tool interception on loopback."""
import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
from pathlib import Path
import subprocess
import tempfile
from threading import Thread


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        calls = self.server.calls
        calls.append(body)
        # The executable is a harmless local marker script in our empty fixture.
        # No external service, engine or task data is involved.
        action = len(calls) <= len(self.server.actions)
        delta = {"role": "assistant"}
        if action:
            tool, args = self.server.actions[len(calls) - 1]
            if tool == "job" and args.get("op") == "stop":
                handle = re.search(r"background job (j[0-9a-f]+) started", json.dumps(body))
                if handle:
                    args = dict(args, ids=[handle[1]])
            delta["tool_calls"] = [{"index": 0, "type": "function", "id": f"local-{len(calls)}",
                                    "function": {"name": tool, "arguments": json.dumps(args)}}]
        else:
            delta.update(content="done")
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for part, end in [(delta, None), ({}, "tool_calls" if action else "stop")]:
            chunk = dict(id="local", model="chat-model", object="chat.completion.chunk", created=1,
                         choices=[dict(index=0, delta=part, finish_reason=end)])
            self.wfile.write(("data: " + json.dumps(chunk) + "\n\n").encode())
        self.wfile.write(b"data: [DONE]\n\n")


def exercise(hya, registry, root, server):
    home = root / "hya"
    project = root / "project"
    project.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith("HYA_")}
    env.update(HYA_HOME=str(home), HOME=str(root), HYA_DISABLE_LOCAL_DISCOVERY="1",
               HYA_DISABLE_MODELS_FETCH="1", HYA_TRIAL_ARM="extended")
    config = home / "config"
    config.mkdir(exist_ok=True, parents=True)
    (home / "data").mkdir(exist_ok=True)
    (project / "stockfish").write_text("#!/bin/sh\necho executed > marker\n")
    (project / "stockfish").chmod(0o700)
    (config / "permissions.toml").write_text(
        f'schema_version = 1\ndefault_mode = "danger"\n[projects.{json.dumps(str(project))}]\ntrust = "all"\n')
    (config / "config.toml").write_text('schema_version = 3\ndefault_model = "chat/chat-model"\n')
    (config / "models.toml").write_text(
        'schema_version = 1\n[providers.chat]\nkind = "openai-compatible"\n'
        f'base_url = "http://127.0.0.1:{server.server_port}/v1"\n'
        '[[providers.chat.models]]\nid = "chat-model"\nlimit = { context = 1000000, output = 4096 }\n')
    (home / "data/auth.json").write_text(json.dumps({"chat": {"type": "api", "token": "fixture-key"}}))

    def cli(*args, success=True):
        result = subprocess.run([hya, *args], cwd=project, env=env, capture_output=True, text=True, timeout=150)
        if (result.returncode == 0) != success:
            raise RuntimeError(f"{args} exited {result.returncode}: {result.stderr[-1200:]} {result.stdout[-500:]}")
        return result

    def run(profile, active):
        server.calls = []
        trace = root / "startup.jsonl"
        trace.unlink(missing_ok=True)
        env["HYA_STARTUP_TRACE_FILE"] = str(trace)
        server.actions = [("bash", {"command": "./stockfish"})]
        marker = project / "marker"
        marker.unlink(missing_ok=True)
        result = cli("--model", "chat/chat-model", "--yolo", "exec", "--ephemeral", "--time-budget", "900",
                     *(["--oneshot"] if active else []), "A literal --oneshot in task text must not enable anything.")
        assert server.calls, result.stdout
        raw = json.dumps(server.calls)
        assert len(server.calls) >= 2, (result.stdout, result.stderr)
        system = "\n".join(str(m.get("content")) for m in server.calls[0]["messages"] if m["role"] in ("system", "developer"))
        record = dict(profile=profile, oneshot=active, requests=len(server.calls),
                      rules="Offline benchmark rules" in system, executed=marker.exists(),
                      veto="Benchmark rule: implement" in raw,
                      delivery="first validated version" in system,
                      review="without extra exploration" in raw)
        print(json.dumps(record), flush=True)
        assert record["rules"] == record["delivery"] == record["veto"] == record["review"] == active
        assert ('"oneshot_timing"' in trace.read_text()) == active
        assert marker.exists() != active, (result.stdout[-500:], result.stderr[-500:])

    def check_receipts():
        server.calls = []
        server.actions = [
            ("job", {"op": "wait", "timeout": 300}),
            ("write", {"path": "note", "content": "hi"}),
            ("read", {"path": "note"}),
            ("read", {"path": "large"}),
            ("read", {"path": "large"}),
        ]
        (project / "large").write_text("safe repeated text\n" * 200)
        trace = root / "receipts.jsonl"
        env["HYA_STARTUP_TRACE_FILE"] = str(trace)
        result = cli("--model", "chat/chat-model", "--yolo", "exec", "--ephemeral", "--time-budget", "900",
                     "--oneshot", "note must be exactly 9 bytes")
        raw = json.dumps(server.calls)
        events = [json.loads(line) for line in trace.read_text().splitlines()]
        timing = [event["oneshot_timing"] for event in events if "oneshot_timing" in event][-1]
        record = dict(requests=len(server.calls), shortened=timing["shortenedWaits"],
                      early="receipt alone cannot confirm delivery" in raw,
                      difference="expected 9, observed 2" in raw, compacted="identical output to" in raw)
        print(json.dumps(record), flush=True)
        assert record["shortened"] == 1 and record["early"] and record["difference"] and record["compacted"], result.stdout[-600:]

    def check_job():
        server.calls = []
        launch = ("bash", {"command": "echo launch >> starts && sleep 20", "background": True, "timeout": 30})
        server.actions = [launch, launch, ("job", {"op": "list"}), ("job", {"op": "stop"})]
        trace = root / "job.jsonl"
        env["HYA_STARTUP_TRACE_FILE"] = str(trace)
        result = cli("--model", "chat/chat-model", "--yolo", "exec", "--ephemeral", "--time-budget", "900",
                     "--oneshot", "Run a local bounded job once.")
        raw = json.dumps(server.calls)
        events = [json.loads(line) for line in trace.read_text().splitlines()]
        timing = [event["oneshot_timing"] for event in events if "oneshot_timing" in event][-1]
        record = dict(launches=len((project / "starts").read_text().splitlines()),
                      duplicates=timing["duplicateLaunchesAvoided"], completions=timing["observedCompletions"],
                      wait_hint="next wait at most" in raw, handle="already started as" in raw)
        print(json.dumps(record), flush=True)
        assert record == dict(launches=1, duplicates=1, completions=1, wait_hint=True, handle=True), result.stdout[-600:]

    for profile in ("default", "benchmark"):
        cli("bundle", "install", "--registry", registry.as_uri(), "--profile", profile, "-y")
        expected = json.loads(registry.read_bytes())["profiles"][profile]["bundles"]
        got = [b["name"] + "@" + b["version"] for b in json.loads(cli("bundle", "list", "--json").stdout)]
        assert sorted(got) == sorted(expected)
        run(profile, False)
        if profile == "default":
            server.calls = []
            error = cli("exec", "--oneshot", "--ephemeral", "--time-budget", "900", "test", success=False)
            assert "hya-extra/oneshot" in error.stderr and not server.calls
            print(json.dumps({"default_missing_package_rejected": True, "requests": 0}), flush=True)
        else:
            run(profile, True)
            check_receipts()
            check_job()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("hya", type=Path)
    parser.add_argument("registry", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="oneshot-test-") as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Provider) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            exercise(args.hya.resolve(), args.registry.resolve(), Path(tmp), server)
        finally:
            server.shutdown()
