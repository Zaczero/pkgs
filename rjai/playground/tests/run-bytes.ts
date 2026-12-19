/** V8 direct-byte test entrypoint. Bun's JSC need not implement Memory64. */
import { readFileSync } from "node:fs";
import { runJaiWasm64 } from "../runtime/memory64.ts";

const stdout: string[] = [];
const stderr: string[] = [];
const wasm = readFileSync(0);
if (WebAssembly.Module.customSections(new WebAssembly.Module(wasm), ".debug_info").length) {
  throw new Error("Playground builds should omit DWARF");
}
const result = await runJaiWasm64(wasm, {
  args: process.argv.slice(2),
  playNote() {},
  sleepMilliseconds() {},
  onStdout: chunk => stdout.push(chunk),
  onStderr: chunk => stderr.push(chunk),
});
if (stdout.join("") !== result.stdout || stderr.join("") !== result.stderr) {
  throw new Error("Output callbacks disagree with the complete output");
}
console.log(JSON.stringify(result));
