// Source-only extra bundles must carry their own imports after installation.
import { join } from "node:path";

const root = join(import.meta.dir, "../../extra");
const source = await Bun.file(join(import.meta.dir, "process.ts")).text();
for (const name of ["disk-inspector", "jev-model-router", "model-fallback", "oneshot", "orchestrator", "token-summary"]) {
  const path = join(root, name, "hya-bus.ts");
  if (Bun.argv.includes("--check")) {
    if (await Bun.file(path).text() !== source) throw new Error("Stale process adapter in " + name);
  } else {
    await Bun.write(path, source);
  }
}
