"""Audit the complete official inventory after both package builds."""
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys

import yaml


def require(ok, subject, message):
    if not ok:
        raise ValueError(f"{subject}: {message}")


def native_authors():
    metadata = subprocess.check_output(
        ["cargo", "metadata", "--format-version=1", "--no-deps", "--locked"]
    )
    authors = set()
    facade = Path(".abi-sdk-v3/crates/hya-bus").resolve()
    for crate in json.loads(metadata)["packages"]:
        path = Path(crate["manifest_path"]).parent
        for dep in crate["dependencies"]:
            if dep["name"] == "hya-bus" and dep["kind"] is None:
                require(dep.get("path") == str(facade), path, "use the prepared hya-bus crate")
                authors.add(path)
            if dep["name"] == "hya-native-v3-wire" and path == Path("crates/hya-bus-transport").resolve():
                continue
            require(dep["name"] not in {"hya-bundle-sdk", "hya-native-v3-wire"},
                    path, f'direct dependency on {dep["name"]}')
    return authors


def check_process(root, runtime):
    require(runtime["mode"] == "process", root, "expected a process entry")
    if runtime["entry"] == "dist/main.mjs":
        # Bun inlines this dependency in the compiled provider.
        entry = root / "src/main.ts"
        adapter = "../../../shared/hya-bus-process/process"
    else:
        entry = root / runtime["entry"]
        adapter = "hya-bus"
        require((root / "hya-bus.ts").read_bytes() ==
                Path("shared/hya-bus-process/process.ts").read_bytes(),
                root, "run bun shared/hya-bus-process/sync.ts")
    source = entry.read_text()
    require(adapter in source and "ProcessBus" in source, entry, "missing process adapter")


def main(dist):
    authors = native_authors()
    expected = {}
    for path in sorted(Path(".").glob("*/*/bundle.yaml")):
        bundle = yaml.safe_load(path.read_bytes())
        root, identity = path.parent, bundle["identity"]
        name = identity["id"]
        if name == "hya/hashline":
            continue
        require(bundle["schema_version"] == 2 and name not in expected, path, "invalid or duplicate bundle")
        runtime = bundle.get("runtime", {})
        kind = runtime.get("kind", "static")
        files = [a["path"] for a in bundle.get("assets", [])]
        if kind == "native":
            require(runtime["abi_version"] == 3 and (root / runtime["crate_dir"]).resolve() in authors,
                    name, "native entry must use hya-bus on ABI v3")
        elif kind == "js":
            check_process(root, runtime)
            if runtime["entry"].endswith(".ts"):
                require("hya-bus.ts" in files, name, "missing installed process adapter")
            files.append(runtime["entry"])
        else:
            require(not runtime, name, "unsupported runtime")
        files.extend(r["path"] for group in bundle.get("resources", {}).values() for r in group)
        files.extend(a["prompt"] for a in bundle.get("agents", []) if "prompt" in a)
        if "tui" in bundle:
            files.append(bundle["tui"]["entry"])
        require(runtime or files, name, "empty declarative bundle")
        for file in files:
            require((root / file).is_file(), name, f"missing {file}")
        expected[name] = (kind, identity["version"], str(root))

    actual = {}
    for inventory in sorted(dist.glob("inventory-*.json")):
        for row in json.loads(inventory.read_bytes()):
            name = row["id"]
            require(name not in actual and (dist / row["filename"]).is_file(),
                    name, "duplicate inventory entry or missing archive")
            actual[name] = (row["runtime_kind"], row["version"], row["subdir"])
    require(actual == expected, dist, f"inventory differences {actual.items() ^ expected.items()}")
    counts = Counter(kind for kind, _, _ in expected.values())
    require(not any(dist.glob("hya--hashline-*.hyabundle")), dist, "retired Hashline archive")
    require(counts == {"native": 18, "js": 7, "static": 7}, dist, f"unexpected coverage {counts}")
    print(f"Verified {len(actual)} bundles {dict(counts)}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
