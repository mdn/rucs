#!/usr/bin/env node

import { spawn } from "node:child_process";
import os from "node:os";
import process from "node:process";
import { rucsBin } from "./index.js";

const input = process.argv.slice(2);
const forwarded = ["SIGINT", "SIGTERM", "SIGHUP"];

const child = spawn(rucsBin, input, { stdio: "inherit" });

child.on("error", (error) => {
  console.error(`rucs: failed to run ${rucsBin}: ${error.message}`);
  process.exit(1);
});

const forwarders = forwarded.map((signal) => {
  const handler = () => child.kill(signal);
  process.on(signal, handler);
  return [signal, handler];
});

child.on("exit", (code, signal) => {
  if (signal) {
    // Remove forwarders so re-raising terminates the wrapper instead.
    for (const [name, handler] of forwarders) {
      process.off(name, handler);
    }
    try {
      process.kill(process.pid, signal);
    } catch {
      // Reflect signal code in exit code.
      const signalCode = os.constants?.signals?.[signal] ?? 0;
      process.exit(128 + signalCode);
    }
  }
  process.exit(code ?? 0);
});
