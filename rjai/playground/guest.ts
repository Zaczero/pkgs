/** Single-request guest entry point. The host gives us no HTTP headers or credentials. */
import { readSync, writeSync } from "node:fs";
import { compileInput, compileOnce, compilerVersion } from "./compile.ts";

function read(size: number) {
  const data = Buffer.alloc(size);
  for (let offset = 0; offset < size;) {
    const n = readSync(0, data, offset, size - offset, null);
    if (!n) throw new Error("Truncated job");
    offset += n;
  }
  return data;
}

function send(meta: unknown, artifact?: Uint8Array) {
  const json = Buffer.from(JSON.stringify(meta) + "\n");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(json.length + (artifact?.length ?? 0));
  for (const data of [header, json, artifact]) {
    if (!data) continue;
    for (let offset = 0; offset < data.length;) {
      const n = writeSync(1, data, offset, data.length - offset);
      if (!n) throw new Error("Short job write");
      offset += n;
    }
  }
}

const size = read(4).readUInt32BE();
if (!size || size > 385 * 1024) throw new Error("Invalid job size");
const request: unknown = JSON.parse(read(size).toString());
const root = import.meta.dir + "/..";
// Reserve 5 s outside the compiler for VM bring-up, I/O and cleanup; native
// work may continue up to 2 s beyond the cooperative interpreter deadline.
const wallMs = Number(process.env.PLAYGROUND_TIMEOUT_MS);
if (!Number.isSafeInteger(wallMs) || wallMs < 8000 || wallMs > 120000) throw new Error("Invalid slot budget");
const config = {
  jaiBin: root + "/bin/jai", modulesDir: root + "/modules", systemLibs: root + "/system-libs",
  timeoutMs: wallMs - 5000, ctfeTimeoutMs: wallMs - 7000, scratchRoot: "/tmp", cgroup: true,
};
if (request === null) send({ compilerVersion: await compilerVersion(config) });
else {
  const input = compileInput(request);
  if (!input) throw new Error("Invalid compiler input");
  const { status, result, failure } = await compileOnce(config, input);
  const { wasm, asm, ...body } = result;
  send({ status, body, failure }, wasm ?? asm);
}
// Never let guest PID 1 exiting race pending vsock output. The host owns teardown.
await Bun.sleep(20_000);
