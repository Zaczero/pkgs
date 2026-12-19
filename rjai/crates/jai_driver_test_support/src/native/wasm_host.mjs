import { readFile } from "node:fs/promises";

const [
  modulePath,
  exportName,
  memoryMode,
  initialPages,
  maximumPages,
  ...args
] =
  process.argv.slice(2);
let memory = null;
if (memoryMode === "imported") {
  memory = new WebAssembly.Memory({ address: "i64", initial: BigInt(initialPages) });
} else if (memoryMode === "shared") {
  memory = new WebAssembly.Memory({
    address: "i64",
    initial: BigInt(initialPages),
    maximum: BigInt(maximumPages),
    shared: true,
  });
}
class GuestExit {
  constructor(status) { this.status = status; }
}
const env = {
  exit(status) { throw new GuestExit(status); },
  wasm_debug_break() { debugger; },
  wasm_write_string(count, data, toStandardError) {
    if (!memory) throw new Error("wasm_write_string ran before guest memory was available");
    // Owned memory becomes visible only after instantiation; explicit imported
    // memory is already available. Copy bytes before returning to guest code.
    const bytes = new Uint8Array(memory.buffer, Number(data), Number(count));
    (toStandardError ? process.stderr : process.stdout).write(Buffer.from(bytes));
  },
};
const imports = { env };
if (memory) imports.env.memory = memory;
try {
  const { instance } = await WebAssembly.instantiate(await readFile(modulePath), imports);
  memory ??= instance.exports.memory ?? null;
  const returned = instance.exports[exportName](...args.map(BigInt));
  if (typeof returned !== "bigint") {
    throw new TypeError(`${exportName} must return an i64 (BigInt), got ${typeof returned}`);
  }
  console.log(returned.toString());
} catch (error) {
  if (!(error instanceof GuestExit)) throw error;
  process.exitCode = error.status;
}
