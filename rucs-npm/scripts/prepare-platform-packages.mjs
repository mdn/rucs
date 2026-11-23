// Writes the manifests for the per-platform packages into npm/<suffix>/.
// The binaries themselves are added by the publish workflow.
import { copyFile, mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";

import packageJson from "../package.json" with { type: "json" };
import { TARGETS } from "./targets.mjs";

const root = join(import.meta.dirname, "..");
const outDir = join(root, "npm");

const DESCRIPTIONS = {
  darwin: "macOS",
  linux: "Linux",
  win32: "Windows",
};

for (const [suffix, target] of Object.entries(TARGETS)) {
  const [os, cpu] = suffix.split("-");
  const name = `@mdn/rucs-${suffix}`;
  const dir = join(outDir, suffix);
  await mkdir(join(dir, "bin"), { recursive: true });

  const manifest = {
    name,
    version: packageJson.version,
    description: `The ${DESCRIPTIONS[os]} ${cpu} binary for rucs (${target}).`,
    repository: packageJson.repository,
    homepage: packageJson.homepage,
    author: packageJson.author,
    license: packageJson.license,
    os: [os],
    cpu: [cpu],
  };
  await writeFile(
    join(dir, "package.json"),
    JSON.stringify(manifest, null, 2) + "\n",
  );

  await writeFile(
    join(dir, "README.md"),
    `# ${name}\n\nThe ${DESCRIPTIONS[os]} ${cpu} binary for [rucs](https://github.com/mdn/rucs).\n\nInstall [\`@mdn/rucs\`](https://www.npmjs.com/package/@mdn/rucs) instead of depending on this package directly.\n`,
  );

  await copyFile(join(root, "LICENSE"), join(dir, "LICENSE"));

  console.log(`Prepared ${dir}`);
}
