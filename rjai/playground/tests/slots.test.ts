import { expect, test } from "bun:test";
import { decodeReply } from "../slots.ts";
import { readConfig, servePlayground, startCompiler } from "../server.ts";

test("queue defaults admit only batches that can start before expiry", () => {
  const pool = { PLAYGROUND_SLOTS: "/run/jobs", PLAYGROUND_TIMEOUT_MS: "15000", PLAYGROUND_MAX_CONCURRENCY: "2" };
  expect(readConfig(pool).maxQueue).toBe(2);
  expect(readConfig({ ...pool, PLAYGROUND_QUEUE_TIMEOUT_MS: "28000" }).maxQueue).toBe(0);
  expect(readConfig({ ...pool, PLAYGROUND_QUEUE_TIMEOUT_MS: "56001" }).maxQueue).toBe(4);
  expect(readConfig({ ...pool, PLAYGROUND_MAX_QUEUE: "0" }).maxQueue).toBe(0);
  expect(readConfig({}).maxQueue).toBe(4);
});

test("a public socket cannot disable job accounting or default to an unaccounted compiler", async () => {
  const env = { PLAYGROUND_SOCKET: "/run/playground.sock" };
  expect(() => readConfig({ ...env, PLAYGROUND_CGROUP: "0" })).toThrow("PLAYGROUND_CGROUP");
  if (!/^0::\/.*\/api$/m.test(await Bun.file("/proc/self/cgroup").text())) {
    await expect(startCompiler(readConfig(env))).rejects.toThrow("DelegateSubgroup=api");
  }
});

test("a missing slot pool never falls back to local compilation", async () => {
  expect(() => readConfig({ PLAYGROUND_SLOTS: "" })).toThrow("PLAYGROUND_SLOTS");
  await expect(startCompiler(readConfig({ PLAYGROUND_SLOTS: "/does-not-exist" }))).rejects.toThrow();
});

test("guest failure classification must match the verdict and cannot carry data", () => {
  const body = { mode: "check", ok: false, elapsedMs: 1, stderr: "Compiler job failed", diagnostics: [] };
  const reply = (changes = {}) => decodeReply(Buffer.from(JSON.stringify({ status: 500, body, ...changes }) + "\n"),
    { mode: "check", source: "", opt: "debug" });
  expect(reply().failure).toBeUndefined();
  expect(() => reply({ failure: { source: "guest" } })).toThrow();
  expect(() => reply({ failure: "compiler", status: 200 })).toThrow();
  expect(() => reply({ failure: "compiler", body: { ...body, limit: { kind: "timeout", ms: 1 } } })).toThrow();
});

const wasm = Buffer.from([0, 97, 115, 109, 1, 0, 0, 0]);

function readRunReply(changes = {}, bytes = wasm) {
  const body = { ok: true, mode: "run", diagnostics: [], elapsedMs: 1, stderr: "", wasmBytes: 8 };
  const metadata = JSON.stringify({ status: 200, body: { ...body, ...changes } });
  return decodeReply(Buffer.concat([Buffer.from(metadata + "\n"), bytes]), { mode: "run", source: "", opt: "debug" });
}

test("reject malformed guest metadata, paths, and mismatched or invalid artifacts", () => {
  expect(readRunReply().result.wasm).toEqual(new Uint8Array(wasm));
  expect(() => readRunReply({ wasmBytes: 2 ** 32 })).toThrow();
  expect(() => readRunReply({ unexpected: Array(17000).fill(0) })).toThrow();
  expect(() => readRunReply({ mode: "check" })).toThrow();
  expect(() => readRunReply({ stderr: "x".repeat(256 * 1024 + 1) })).toThrow();
  expect(() => readRunReply({ diagnostics: [{ report: 1, group: 2, message: "x".repeat(65537), severity: "error",
    role: "primary", range: null, code: null, path: null }] })).toThrow();
  expect(() => readRunReply({}, Buffer.alloc(8))).toThrow();
  expect(() => readRunReply({ diagnostics: [{ report: 1, group: 2, message: "error", severity: "error",
    role: "primary", range: null, code: null, path: "modules/../../file" }] })).toThrow();
});

test("project optional compiler timings without losing legacy timings or the artifact", () => {
  const legacy = { compileMs: 1, phasesMs: { codegen: 0.3, link: 0.2 } };
  expect(readRunReply(legacy).result).toMatchObject(legacy);
  expect(readRunReply(legacy).result.compilerTimingsMs).toBeUndefined();
  const result = readRunReply({ ...legacy, compilerTimingsMs: { elapsed: 0.75, parse: 0, check: 0.2, codegen: 0.3, unknown: "ignored" } }).result;
  expect(result).toMatchObject(legacy);
  expect(result.compilerTimingsMs).toStrictEqual({ elapsed: 0.75, parse: 0, check: 0.2, codegen: 0.3 });
  expect(result.wasm).toEqual(new Uint8Array(wasm));
  expect(readRunReply({ compilerTimingsMs: { elapsed: 0.75, comptimeVm: 0.025 } }).result.compilerTimingsMs)
    .toStrictEqual({ elapsed: 0.75, comptimeVm: 0.025 });
  expect(readRunReply({ compilerTimingsMs: { elapsed: 0, comptimeVm: 0, link: 0 } }).result.compilerTimingsMs)
    .toStrictEqual({ elapsed: 0, comptimeVm: 0, link: 0 });
});

test("reject malformed compiler timings from a guest", () => {
  for (const compilerTimingsMs of [null, 1, [], {}, { elapsed: -1 }, { elapsed: "1" }, { elapsed: null },
    { elapsed: 1, parse: null }, { elapsed: 1, check: "0.3" }, { elapsed: 1, codegen: {} }, { elapsed: 1, link: -1 },
    { elapsed: 1, comptimeVm: -1 }, { elapsed: 1, comptimeVm: "0.3" }, { elapsed: 1, comptimeVm: null }]) {
    expect(() => readRunReply({ compilerTimingsMs })).toThrow("Invalid guest reply");
  }
  // JSON.stringify cannot emit a number large enough to decode as Infinity.
  const frame = Buffer.from('{"status":200,"body":{"ok":true,"mode":"check","elapsedMs":1,"diagnostics":[],"stderr":"","compilerTimingsMs":{"elapsed":1e309}}}\n');
  expect(() => decodeReply(frame, { mode: "check", source: "", opt: "debug" })).toThrow("Invalid guest reply");
  const vmFrame = Buffer.from(frame.toString().replace('"elapsed":1e309', '"elapsed":1,"comptimeVm":1e309'));
  expect(() => decodeReply(vmFrame, { mode: "check", source: "", opt: "debug" })).toThrow("Invalid guest reply");
});

test("cancel half-closes a slot and waits for supervisor teardown", async () => {
  const { createServer } = await import("node:net");
  const { mkdtemp, rm } = await import("node:fs/promises");
  const root = await mkdtemp("/tmp/playground-slot-");
  const cutoff = Promise.withResolvers<void>();
  const reaped = Promise.withResolvers<void>();
  let probes = 0;
  const listener = createServer({ allowHalfOpen: true }, socket => {
    socket.on("error", () => {});
    socket.once("data", () => {
      if (++probes === 1) {
        const body = Buffer.from('{"compilerVersion":"RJAI test"}\n');
        socket.end(Buffer.concat([Buffer.from([1, 0, 0, 0, body.length]), body]));
      } else {
        socket.write(Buffer.from([1, 0, 0, 0, 2, 1]));
        socket.once("end", async () => {
          cutoff.resolve();
          await reaped.promise;
          socket.end();
        });
      }
    });
  });
  await new Promise<void>(resolve => listener.listen(root + "/0.sock", resolve));
  try {
    const compiler = await startCompiler(readConfig({ PLAYGROUND_SLOTS: root, PLAYGROUND_MAX_CONCURRENCY: "1" }));
    const controller = new AbortController();
    let settled = false;
    const pending = compiler.compile({ mode: "run", source: "", opt: "debug" }, controller.signal, () => controller.abort())
      .catch(() => { settled = true; });
    await cutoff.promise;
    await Bun.sleep(20);
    expect(settled).toBe(false);
    reaped.resolve();
    await pending;
    expect(settled).toBe(true);
  } finally {
    reaped.resolve();
    listener.close();
    await rm(root, { recursive: true, force: true });
  }
});
