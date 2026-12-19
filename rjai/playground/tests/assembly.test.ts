import { expect, test } from "bun:test";
import { asmLimit, decodeAssembly, type Assembly } from "../assembly.ts";
import { compileInput } from "../compile.ts";
import { readCompile } from "../runtime/compile.ts";
import { decodeReply } from "../slots.ts";

const input = { source: "// 🌳\nmain :: () {}", mode: "asm", opt: "release", target: "linux-x64" } as const;
const listing: Assembly = { format: "jai-assembly", version: 1, target: input.target, functions: [
  { name: "main", lines: [[0, ".L1:"], [2, 'leaq .str.1(%rip), %rax # "Sailor 🌳"']] },
] };
const bytes = Buffer.from(JSON.stringify(listing));
const body = { mode: input.mode, target: input.target, ok: true, elapsedMs: 1, diagnostics: [], stderr: "", asmBytes: bytes.length };

test("Linux ARM64 survives guest request normalization and reply framing", () => {
  const request = { ...input, target: "linux-arm64" } as const;
  expect(compileInput(request)).toEqual(request);
  const tail = Buffer.from(JSON.stringify({ ...listing, target: request.target, functions: [
    { name: "main", lines: [[2, "mov w0, #1"]] },
  ] }));
  const meta = JSON.stringify({ status: 200, body: { ...body, target: request.target, asmBytes: tail.length } });
  const reply = Buffer.concat([Buffer.from(meta + "\n"), tail]);
  expect(decodeReply(reply, request).result.asm).toEqual(new Uint8Array(tail));
  expect(() => decodeReply(reply, input)).toThrow();
});

test("guest assembly must match the request, use the right tail and map only to submitted lines", () => {
  function read(changes = {}, tail = bytes) {
    const meta = JSON.stringify({ status: 200, body: { ...body, ...changes } });
    return decodeReply(Buffer.concat([Buffer.from(meta + "\n"), tail]), input).result;
  }
  expect(read().asm).toEqual(new Uint8Array(bytes));
  expect(read({ ok: false, asmBytes: undefined }, Buffer.alloc(0))).toMatchObject({ ok: false, target: input.target });
  for (const changes of [{ target: "wasm64" }, { target: undefined }, { mode: "check" }, { ok: false },
    { wasmBytes: 8 }, { asmBytes: 1 }, { asmBytes: undefined }, { asm: {} }]) expect(() => read(changes)).toThrow();
  for (const change of [{ version: 2 }, { target: "wasm64" }, { format: "unknown" }, { source: "unsolicited" },
    { functions: [{ name: "main", lines: [[3, "ret"]] }] }]) {
    const tail = Buffer.from(JSON.stringify({ ...listing, ...change }));
    expect(() => read({ asmBytes: tail.length }, tail)).toThrow();
  }
});

test("the shared decoder bounds prebuilt and live listings and rejects malformed rows", () => {
  const decode = (tail: Uint8Array) => decodeAssembly(tail, input.target, input.source);
  expect(decode(bytes)).toEqual(listing);
  const malformed = bytes.slice(0, bytes.indexOf("🌳"));
  expect(() => decode(Buffer.concat([malformed, Buffer.from([255]), bytes.subarray(malformed.length + 4)]))).toThrow();
  expect(() => decode(new Uint8Array(asmLimit + 1))).toThrow();
  for (const lines of [[[-1, "ret"]], [[1.5, "ret"]], [[1, "a\tb"]], [[1, "ret\nlabel:"]], [[0, ""]], [[0, " ret"]],
    [[0, "ret", "extra"]], Array(16385).fill([0, "ret"])]) {
    const tail = Buffer.from(JSON.stringify({ ...listing, functions: [{ name: "main", lines }] }));
    expect(() => decode(tail)).toThrow();
  }
});

test("HTTP framing preserves a split UTF-8 assembly tail and rejects bad echoes before rendering", async () => {
  function read(changes = {}, tail = bytes) {
    const meta = JSON.stringify({ state: "done", status: 200, body: { ...body, ...changes } });
    return readCompile(new Response(new ReadableStream({ start(c) {
      const split = bytes.indexOf("🌳") + 1;
      c.enqueue(Buffer.concat([Buffer.from(meta + "\n"), tail.subarray(0, split)]));
      c.enqueue(tail.subarray(split));
      c.close();
    } })), () => {}, input);
  }
  expect((await read()).body).toEqual({ ...body, asm: new Uint8Array(bytes) });
  await expect(read({}, bytes.subarray(1))).rejects.toThrow("Incomplete");
  await expect(read({}, Buffer.concat([bytes, Buffer.of(10)]))).rejects.toThrow("Unexpected");
  for (const change of [{ target: "wasm64" }, { asmBytes: asmLimit + 1 }, { wasmBytes: 8 }]) {
    await expect(read(change)).rejects.toThrow("Invalid compiler result");
  }
});
