import { expect, test } from "bun:test";
import { readCompile } from "../runtime/compile.ts";

test("one chunk can hold several progress events and part of a UTF-8 character", async () => {
  const input = new TextEncoder().encode('{"state":"queued","position":1}\n{"state":"compiling"}\n' +
    '{"state":"done","status":200,"body":{"mode":"check","ok":true,"stderr":"é"}}\n');
  const response = new Response(new ReadableStream({
    start(controller) {
      const split = input.indexOf(0xc3) + 1;
      controller.enqueue(input.subarray(0, split));
      controller.enqueue(input.subarray(split));
      controller.close();
    },
  }));
  const states: string[] = [];
  const result = await readCompile(response, event => states.push(event.state));
  expect(states).toEqual(["queued", "compiling"]);
  expect(result).toEqual({ state: "done", status: 200, body: { mode: "check", ok: true, stderr: "é" } });
});

test("a stream ending without a complete result line fails", async () => {
  for (const tail of ["", '{"state":"done","status":200,"body":{}}']) {
    const response = new Response('{"state":"compiling"}\n' + tail);
    await expect(readCompile(response, () => {})).rejects.toThrow("Incomplete compiler response");
  }
});

test("the final newline can share a chunk with arbitrary binary; exact length required", async () => {
  const line = new TextEncoder().encode('{"state":"done","status":200,"body":{"mode":"run","ok":true,"wasmBytes":8}}\n');
  const bytes = Uint8Array.of(0, 10, 255, 254, 128, 1, 0, 10);
  function response(tail: Uint8Array) {
    return new Response(new ReadableStream({ start(c) {
      c.enqueue(Uint8Array.of(...line, ...tail.subarray(0, 4)));
      c.enqueue(tail.subarray(4));
      c.close();
    } }));
  }
  expect((await readCompile(response(bytes), () => {})).body).toEqual({ mode: "run", ok: true, wasmBytes: 8, wasm: bytes });
  await expect(readCompile(response(bytes.subarray(0, 7)), () => {})).rejects.toThrow("Incomplete");
  await expect(readCompile(response(Uint8Array.of(...bytes, 10)), () => {})).rejects.toThrow("Unexpected");
});
