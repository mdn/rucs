import { createRequire } from "node:module";

const require = createRequire(import.meta.url);

const PLATFORM_PACKAGE = `@mdn/rucs-${process.platform}-${process.arch}`;

function resolveRucsBin() {
  if (process.env.RUCS_BINARY_PATH) {
    return process.env.RUCS_BINARY_PATH;
  }

  const binary = process.platform === "win32" ? "rucs.exe" : "rucs";
  try {
    return require.resolve(`${PLATFORM_PACKAGE}/bin/${binary}`);
  } catch (error) {
    throw new Error(
      `Could not find the rucs binary for ${process.platform}-${process.arch}. ` +
        `Make sure ${PLATFORM_PACKAGE} is installed: it is an optional dependency ` +
        `of @mdn/rucs, so it is missing when installing with --omit=optional, ` +
        `or when the platform is unsupported. Alternatively, set RUCS_BINARY_PATH ` +
        `to a rucs binary.`,
      { cause: error },
    );
  }
}

export const rucsBin = resolveRucsBin();
