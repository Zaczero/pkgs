import { strictEqual } from "node:assert";
import { readFileSync } from "node:fs";
import { runJaiWasm64 } from "../../../../playground/runtime/memory64.ts";

const module = await WebAssembly.compile(readFileSync(process.argv[2]));
const writes = WebAssembly.Module.imports(module).filter(i => i.name === "wasm_write_string");
strictEqual(writes.length, 1);
const result = await runJaiWasm64(module);
process.stdout.write(result.stdout);
process.stderr.write(result.stderr);
process.exitCode = result.exitCode;
