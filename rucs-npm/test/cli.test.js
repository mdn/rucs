import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { join } from "node:path";
import process from "node:process";
import { test } from "node:test";

const cli = join(import.meta.dirname, "..", "lib", "cli.js");

// Node itself stands in for the rucs binary.
function run(args, env = { RUCS_BINARY_PATH: process.execPath }) {
  return spawnSync(process.execPath, [cli, ...args], {
    encoding: "utf8",
    env: { PATH: process.env.PATH, ...env },
  });
}

test("forwards arguments and output", () => {
  const { status, stdout } = run([
    "-p",
    "process.argv.slice(1).join()",
    "a",
    "b",
  ]);
  assert.equal(status, 0);
  assert.equal(stdout.trim(), "a,b");
});

test("forwards the exit code", () => {
  assert.equal(run(["-e", "process.exit(3)"]).status, 3);
});

test(
  "reflects a signal that ended the binary",
  { skip: process.platform === "win32" },
  () => {
    const { status, signal } = run([
      "-e",
      'process.kill(process.pid, "SIGTERM")',
    ]);
    assert.ok(signal === "SIGTERM" || status === 143, `${signal} ${status}`);
  },
);

test("reports a binary that cannot be run", () => {
  const missing = join(import.meta.dirname, "missing-binary");
  const { status, stderr } = run([], { RUCS_BINARY_PATH: missing });
  assert.equal(status, 1);
  assert.match(stderr, /rucs: failed to run .*missing-binary/);
});

test("explains a missing platform package", () => {
  const { status, stderr } = run([], {});
  assert.notEqual(status, 0);
  assert.match(stderr, /Could not find the rucs binary for/);
  assert.match(stderr, /RUCS_BINARY_PATH/);
});
