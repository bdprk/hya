"""Exercise the shipped process entries in isolation, without the source tree."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def verify(dist: Path) -> None:
    hya = os.environ["HYA_BIN"]
    unpack = shutil.which("7z") or shutil.which("7zz")
    if not unpack:
        raise SystemExit("Install 7-Zip to check the packaged JS processes")
    inventory = json.loads((dist / "inventory-any.json").read_bytes())
    processes = [row for row in inventory if row["runtime_kind"] == "js"]
    if len(processes) != 7:
        raise ValueError("Expected seven process bundles")
    with tempfile.TemporaryDirectory(prefix="hya-process-") as directory:
        for row in processes:
            name = row["id"].split("/")[1]
            archive = dist / row["filename"]
            subprocess.run([hya, "bundle", "verify", "--strict", "--protocol-smoke", archive], check=True)
            output = Path(directory) / name
            output.mkdir()
            subprocess.run([unpack, "x", "-y", f"-o{output}", archive], stdout=subprocess.DEVNULL, check=True)
        subprocess.run(["bun", "shared/hya-bus-process/smoke.ts", directory], check=True)


if __name__ == "__main__":
    verify(Path(sys.argv[1]))
