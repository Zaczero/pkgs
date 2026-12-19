import { afterAll, beforeAll, expect, test } from "bun:test";
import { mkdtemp, readFile, readdir, rename, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { decodeAssembly } from "../assembly.ts";
import { compileOnce, makeCompiler, type CompileEvent, type CompileResult } from "../compile.ts";
import { generateNotices } from "../generate-notices.ts";
import { readCompile } from "../runtime/compile.ts";
import { rateLimiter, readConfig, servePlayground, startCompiler } from "../server.ts";
import { expectedStdout, ioProgram } from "./fixtures.ts";
import { expectExample } from "./example-output.ts";

let server: Awaited<ReturnType<typeof servePlayground>>;
let jobRoot: string;
const origin = "https://example.test";
let calls = 0;

beforeAll(async () => {
  jobRoot = await mkdtemp(join(tmpdir(), "playground-test-"));
  server = await servePlayground({ ...readConfig({ ...process.env, TMPDIR: jobRoot }), port: 0, maxSourceBytes: 64 * 1024,
    globalBurst: 100, maxConcurrency: 2, timeoutMs: 10_000, corsOrigin: origin }, async config => {
    const compiler = await startCompiler(config);
    return { ...compiler, compile(...args) { calls++; return compiler.compile(...args); } };
  });
});

afterAll(async () => {
  await server?.stop(true);
  if (jobRoot) await rm(jobRoot, { recursive: true, force: true });
});

function post(url: URL, body: unknown, signal?: AbortSignal) {
  return fetch(new URL("/api/compile", url), {
    method: "POST", headers: { "Content-Type": "application/json", Origin: origin }, body: JSON.stringify(body), signal,
  });
}

async function completed(response: Response, status = 200) {
  expect(response.status).toBe(200);
  expect(response.headers.get("Content-Type")).toBe("application/vnd.rjai.compile");
  const progress: CompileEvent[] = [];
  const result = await readCompile(response, event => progress.push(event));
  expect(progress).toEqual([{ state: "compiling" }]);
  expect(result.status).toBe(status);
  return result.body;
}

function compilerTimings(result: CompileResult) {
  const timings = result.compilerTimingsMs!;
  expect(timings).toBeDefined();
  expect(timings.elapsed).toBeGreaterThan(0);
  expect(timings.parse!).toBeGreaterThan(0);
  expect(timings.check!).toBeGreaterThan(0);
  return timings;
}

async function compile(source: string, mode: "check" | "run", opt: "debug" | "release") {
  const response = await post(server.url, { source, mode, opt });
  const result = await completed(response) as CompileResult;
  if (!result.ok) throw new Error(JSON.stringify(result));
  expect(result).toMatchObject({ ok: true, mode, diagnostics: [], stderr: "" });
  expect(result.elapsedMs).toBeGreaterThan(0);
  expect(result.compileMs!).toBeGreaterThan(0);
  expect(result.compileMs!).toBeLessThanOrEqual(result.elapsedMs);
  const { codegen, link } = compilerTimings(result);
  if (mode === "run") {
    expect(result.wasmBytes).toBe(result.wasm!.byteLength);
    if (codegen === undefined || link === undefined) throw new Error("Run did not report codegen and link timings");
    expect(codegen).toBeGreaterThan(0);
    expect(link).toBeGreaterThan(0);
    expect(result.phasesMs).toEqual({ codegen, link });
  } else {
    expect(result.wasmBytes).toBeUndefined();
    expect(result.phasesMs).toBeUndefined();
    expect(codegen).toBeUndefined();
    expect(link).toBeUndefined();
  }
  return result;
}

async function runBytes(wasm: Uint8Array<ArrayBuffer>, args: string[] = []) {
  const node = Bun.which("node");
  if (!node) throw new Error("Node with V8 Memory64 is required for direct-byte tests");
  const proc = Bun.spawn([node, join(import.meta.dir, "run-bytes.ts"), ...args], {
    stdin: wasm, stdout: "pipe", stderr: "pipe", timeout: 5000,
  });
  const [exit, stdout, stderr] = await Promise.all([proc.exited, new Response(proc.stdout).text(), new Response(proc.stderr).text()]);
  if (exit !== 0) throw new Error(stderr);
  return JSON.parse(stdout);
}

test("GET health exposes the running compiler; no front end is served", async () => {
  const health = await fetch(new URL("/api/health", server.url));
  expect(health.status).toBe(200);
  expect(await health.json()).toMatchObject({ ok: true, target: "wasm64", compilerVersion: expect.stringMatching(/^RJAI /) });
  const home = await fetch(server.url);
  expect(home.status).toBe(404);
  await home.text();
});

test("live Wasm links to the installed SDK notices", async () => {
  const { source } = (await publishedExamples()).find(example => example.id === "donut")!;
  const response = await post(server.url, { source, mode: "run" });
  expect((await completed(response) as CompileResult).wasm).toBeDefined();
  expect(response.headers.get("Access-Control-Expose-Headers")).toContain("Link");
  const link = response.headers.get("Link")?.match(/^<([^>]+)>; rel="license"$/);
  expect(link).toBeTruthy();
  const notices = await fetch(new URL(link![1], server.url), { headers: { Origin: origin } });
  expect(notices.headers.get("Content-Type")).toContain("text/plain");
  expect(notices.headers.get("Access-Control-Allow-Origin")).toBe(origin);
  const text = await notices.text();
  expect(text).toBe(await generateNotices(readConfig().modulesDir));
  expect(text).toContain("2007-2019 University of Illinois at Urbana-Champaign");
  for (const fragment of ["k_sin.c", "Copyright (C) 1993 by Sun Microsystems", "Copyright 2004 Sun Microsystems",
    "granted, provided that this notice is preserved", "Sean Barrett", "FreeType Project", "Rich Felker", "Developed at SunPro"]) {
    expect(text).toContain(fragment);
  }
});

async function publishedExamples() {
  const response = await fetch(new URL("/api/examples", server.url));
  expect(response.status).toBe(200);
  const examples = await response.json() as { id: string; title: string; source: string }[];
  expect(examples.map(({ id }) => id).sort()).toEqual(Object.keys(expectedStdout).sort());
  return examples;
}

async function runExample(id: string, source: string, opt: "debug" | "release") {
  const built = await compile(source, "run", opt);
  if (id === "stack") expect(built.compilerTimingsMs?.comptimeVm).toBeGreaterThan(0);
  if (!built.wasm) throw new Error(`${id} (${opt}) produced no wasm`);
  expectExample(id, await runBytes(built.wasm));
}

test("every published example checks with both opt values and runs in debug", async () => {
  for (const { id, source } of await publishedExamples()) {
    for (const opt of ["debug", "release"] as const) {
      const checked = await compile(source, "check", opt);
      expect(checked.wasm).toBeUndefined();
      if (id === "stack") expect(checked.compilerTimingsMs?.comptimeVm).toBeGreaterThan(0);
    }
    await runExample(id, source, "debug");
  }
  expect(await readdir(jobRoot)).toEqual([]);
}, 30_000);

test("every published example runs in release", async () => {
  for (const { id, source } of await publishedExamples()) await runExample(id, source, "release");
  expect(await readdir(jobRoot)).toEqual([]);
}, 30_000);

test("Assembly emits mapped user instructions without a runnable artifact for all targets and both profiles", async () => {
  // Constant prints can inline entirely into library code. The formatted call
  // in Hello keeps an instruction mapped to the submitted source in Release.
  const { source } = (await publishedExamples()).find(example => example.id === "hello")!;
  const printLine = source.split("\n").findIndex(line => line.includes("print(")) + 1;
  expect(printLine).toBeGreaterThan(0);
  for (const target of ["wasm64", "linux-x64", "linux-arm64"] as const) {
    for (const opt of ["debug", "release"]) {
      const result = await completed(await post(server.url, { source, mode: "asm", target, opt })) as CompileResult;
      expect(result).toMatchObject({ ok: true, mode: "asm", target, diagnostics: [], stderr: "" });
      expect(result.asmBytes).toBe(result.asm!.byteLength);
      expect(result.wasmBytes).toBeUndefined();
      expect(result.wasm).toBeUndefined();
      expect(result.phasesMs).toBeUndefined();
      const { codegen, link } = compilerTimings(result);
      expect(codegen!).toBeGreaterThan(0);
      expect(link).toBeUndefined();
      const { functions } = decodeAssembly(result.asm!, target, source);
      expect(functions).toHaveLength(1);
      expect(functions[0].name).toContain("main");
      expect(functions[0].lines.some(([line]) => line === printLine)).toBe(true);
    }
  }
}, 30_000);

test("compile-time prints keep unterminated stderr alongside VM timings", async () => {
  const source = '#import "Basic";\n#run print("compile-time output é");\nmain :: () {}';
  for (const job of [{ mode: "check" }, { mode: "run" }, { mode: "asm", target: "wasm64" }]) {
    const result = await completed(await post(server.url, { source, ...job })) as CompileResult;
    expect(result).toMatchObject({ ok: true, stderr: "compile-time output é" });
    expect(compilerTimings(result).comptimeVm).toBeGreaterThan(0);
  }
});

test("V8 argv lives in the Jai heap, stderr decodes split UTF-8, and explicit exit returns its status", async () => {
  const result = await compile(ioProgram, "run", "debug");
  expect(await runBytes(result.wasm!, ["playground", "🌳", ""])).toMatchObject({
    exitCode: 17, stdout: "arg=[playground]\narg=[🌳]\narg=[]\n", stderr: "é",
  });
  const returned = await compile("main :: () -> s32 { return 23; }", "run", "debug");
  expect(await runBytes(returned.wasm!)).toMatchObject({ exitCode: 23, stdout: "", stderr: "" });
});

test.each([
  ["syntax", "main :: () {\n", "missing `}`", "EXPECTED", 11, 12, "{"],
  ["type", '// é🌳\n#import "Basic";\nmain :: () { number: int = "hi"; }', "cannot convert `string` to `s64`", "JAI_CHECK", 54, 58, '"hi"'],
] as const)("%s errors return exact half-open UTF-8 byte spans and public paths", async (_kind, source, diagnostic, code, start, end, selected) => {
  for (const job of [{ mode: "check" }, { mode: "run" }, { mode: "asm", target: "linux-x64" }]) {
    const response = await post(server.url, { source, ...job });
    expect(response.status).toBe(200);
    const result = await completed(response) as CompileResult;
    const raw = JSON.stringify(result);
    expect(result).toMatchObject({ ok: false, ...job });
    expect(result.asm).toBeUndefined();
    expect(result.asmBytes).toBeUndefined();
    expect(result.diagnostics).toContainEqual(expect.objectContaining({
      report: 0, severity: "error", message: diagnostic, path: "main.jai", range: { start, end }, code, role: "primary",
      group: code === "JAI_CHECK" ? 0 : expect.any(Number),
    }));
    if (code === "JAI_CHECK") expect(result.diagnostics[0].label).toBe("expected `s64`, found `string`");
    expect(Buffer.from(source).subarray(start, end).toString()).toBe(selected);
    expect(raw).not.toContain(jobRoot);
    expect(raw).not.toContain("/work/");
    expect(raw).not.toContain("jai-playground-");
    expect(raw).not.toContain("record_type");
    expect(result.wasm).toBeUndefined();
    expect(result.wasmBytes).toBeUndefined();
    expect(result.phasesMs).toBeUndefined();
    expect(result.compilerTimingsMs).toBeUndefined();
    expect(result.stderr).not.toContain("Worker time");
  }
  expect(await readdir(jobRoot)).toEqual([]);
});

test("Check and both Run profiles reject errors in an uncalled procedure", async () => {
  const source = `// é🌳
Lib :: #system_library "env";
unused_marker :: () #foreign Lib;
unused :: () { unused_makrer(); }
main :: () -> s32 { return 23; }`;
  const typo = "unused_makrer";
  const start = Buffer.byteLength(source.slice(0, source.indexOf(typo)));
  const range = { start, end: start + typo.length };
  for (const [mode, opt] of [["check", "debug"], ["run", "debug"], ["run", "release"]] as const) {
    const result = await completed(await post(server.url, { source, mode, opt })) as CompileResult;
    expect(result).toMatchObject({ ok: false, mode, stderr: "" });
    expect(result.wasm).toBeUndefined();
    expect(result.wasmBytes).toBeUndefined();
    const primary = result.diagnostics.find(d => d.role === "primary");
    expect(primary).toMatchObject({
      severity: "error", code: "JAI_CHECK", path: "main.jai", range,
      message: `undeclared name ${typo}`,
    });
    expect(result.diagnostics).toContainEqual(expect.objectContaining({
      report: primary!.report, group: primary!.group, role: "related", severity: "help",
      message: "did you mean `unused_marker`?",
    }));

    // Applying the suggestion is enough: the uncalled body must not add an
    // unsupported Wasm import, even though its call was type-checked.
    const fixed = await compile(source.replace(typo, "unused_marker"), mode, opt);
    if (fixed.wasm) expect(await runBytes(fixed.wasm)).toMatchObject({ exitCode: 23, stdout: "", stderr: "" });
  }
});

test("Check and Run validate unused concrete members and locals, including in one-shot guests", async () => {
  const config = readConfig();
  const compiler = await makeCompiler(config);
  for (const mode of ["check", "run"] as const) {
    const source = mode === "check"
      ? "main :: () { #if true { unused :: () { missing_nested(); } } }"
      : "S :: struct { unused :: () { missing_nested(); } } main :: () {}";
    const input = { source, mode, opt: "debug" } as const;
    const job = mode === "check" ? await compiler.compile(input) : await compileOnce(config, input);
    expect(job).toMatchObject({ status: 200, result: { ok: false, mode } });
    expect(job.result.wasm).toBeUndefined();
    expect(job.result.diagnostics).toContainEqual(expect.objectContaining({
      role: "primary", severity: "error", message: "undeclared name missing_nested",
    }));
  }
});

test("invalid requests and UTF-8 source/body limits do not start a compiler", async () => {
  const before = calls;
  const url = new URL("/api/compile", server.url);
  const headers = { "Content-Type": "application/json", Origin: origin };
  for (const [body, status] of [['{"source":', 400], ['{"source":0}', 400],
    ['{"source":"","mode":"bad"}', 400], ['{"source":"","opt":null}', 400],
    ['{"source":"","mode":"asm"}', 400], ['{"source":"","mode":"asm","target":"linux-arm32"}', 400],
    ['{"source":"","mode":"run","target":"linux-x64"}', 400], ['{"source":"","target":"wasm64"}', 400],
    [JSON.stringify({ source: "é".repeat(32 * 1024 + 1) }), 413]] as const) {
    const response = await fetch(url, { method: "POST", headers, body });
    expectResponse(response, status);
    expect(await response.json()).toHaveProperty("error");
  }
  const over = await post(server.url, { source: "é".repeat(32769) });
  expect(await over.json()).toMatchObject({ limit: { kind: "source", bytes: 65538, max: 65536 } });
  const tooLarge = await fetch(url, { method: "POST", headers, body: " ".repeat(512 * 1024) });
  expectResponse(tooLarge, 413);
  expect(await tooLarge.json()).toEqual({ error: "Request body is too large" });
  const chunked = await fetch(url, { method: "POST", headers, body: new ReadableStream<Uint8Array>({
    start(controller) {
      for (let i = 0; i < 8; i++) controller.enqueue(new Uint8Array(64 * 1024).fill(32));
      controller.close();
    },
  }) });
  expectResponse(chunked, 413);
  expect(await chunked.json()).toEqual({ error: "Request body is too large" });
  const wrongOrigin = await fetch(url, { method: "POST", headers: { ...headers, Origin: "https://other.test" }, body: "{}" });
  expectResponse(wrongOrigin, 403, null);
  await wrongOrigin.text();
  for (const [response, status] of [
    [await fetch(new URL("/missing", server.url), { headers }), 404],
    [await fetch(url, { headers }), 405],
    [await fetch(url, { method: "POST", headers: { Origin: origin }, body: "{}" }), 415],
  ] as const) {
    expectResponse(response, status);
    expect(await response.json()).toHaveProperty("error");
  }
  expect(calls).toBe(before);
  const prefix = "main :: () {}\n//é";
  const exact = await post(server.url, { source: prefix + "a".repeat(64 * 1024 - Buffer.byteLength(prefix)) });
  expect(exact.status).toBe(200);
  expect(await completed(exact)).toMatchObject({ ok: true, mode: "check" });
  expect(calls).toBe(before + 1);
  expect(await readdir(jobRoot)).toEqual([]);
});

function expectResponse(response: Response, status: number, allowedOrigin: string | null = origin) {
  expect(response.status).toBe(status);
  expect(response.headers.get("Cache-Control")).toBe(status === 200 ? "no-store, no-transform" : "no-store");
  expect(response.headers.get("Access-Control-Allow-Origin")).toBe(allowedOrigin);
  expect(response.headers.get("Vary")).toBe(status === 200 ? "Origin, Accept-Encoding" : "Origin");
}

const blocking = `libc :: #system_library "c";
fopen :: (path: *u8, mode: *u8) -> *void #c_call #foreign libc;
fclose :: (file: *void) -> s32 #c_call #foreign libc;
sleep :: (seconds: u32) -> u32 #foreign libc;
#run { fclose(fopen("started", "w")); sleep(20); }
main :: () {}
`;

async function waitFor<T>(observe: () => Promise<T | undefined>): Promise<T> {
  const deadline = performance.now() + 1500;
  for (;;) {
    const value = await observe();
    if (value !== undefined) return value;
    if (performance.now() > deadline) throw new Error("Compiler job did not reach the expected state");
    await Bun.sleep(5);
  }
}

function admitted(root: string) {
  return waitFor(async () => {
    const [job] = await readdir(root);
    return job && await Bun.file(join(root, job, "started")).exists() ? job : undefined;
  });
}

test("job accounting is opt-in and rejects invalid settings", () => {
  expect(readConfig({}).cgroup).toBe(false);
  expect(readConfig({ PLAYGROUND_CGROUP: "1" }).cgroup).toBe(true);
  expect(() => readConfig({ PLAYGROUND_CGROUP: "true" })).toThrow("PLAYGROUND_CGROUP");
});

test("delegation is required when configured; jobs have independent limits and cleanup", async () => {
  const path = (await readFile("/proc/self/cgroup", "utf8")).match(/^0::(\/.*)$/m)?.[1];
  if (!path?.endsWith("/api")) {
    await expect(makeCompiler({ ...readConfig(), cgroup: true })).rejects.toThrow("DelegateSubgroup=api");
    return;
  }
  const root = join("/sys/fs/cgroup", dirname(path));
  const groups = async () => (await readdir(root)).filter(name => name.startsWith("compiler-"));
  const compiler = await makeCompiler({ ...readConfig(), cgroup: true, scratchRoot: jobRoot });
  const controller = new AbortController();
  const jobs = (["check", "run"] as const).map(mode => compiler.compile({
    source: blocking, mode, opt: "debug",
  }, controller.signal));
  try {
    await waitFor(async () => {
      const dirs = await readdir(jobRoot);
      if (dirs.length !== 2) return;
      for (const dir of dirs) if (!await Bun.file(join(jobRoot, dir, "started")).exists()) return;
      return true;
    });
    const running = await groups();
    expect(running.length).toBe(2);
    for (const group of running) {
      const read = async (file: string) => (await readFile(join(root, group, file), "utf8")).trim();
      expect(await read("memory.max")).toBe("1073741824");
      expect(await read("memory.oom.group")).toBe("1");
      expect(await read("memory.swap.max")).toBe("0");
      expect(await read("cpu.max")).toBe("100000 100000");
      expect(await read("pids.max")).toBe("64");
      expect(Number(await read("pids.current"))).toBeGreaterThan(1);
    }
  } finally {
    controller.abort();
    await Promise.all(jobs);
  }
  expect(await groups()).toEqual([]);
  expect(await readdir(jobRoot)).toEqual([]);
});

// Only the direct backend exposes its scratch tree to the test process. These
// lifecycle tests synchronize on files there, including a deliberate rename.
const localConfig = () => ({ ...readConfig(), slots: undefined });

test("a running #run holds the only slot; timeout settles the job in its own scratch root", async () => {
  const root = await mkdtemp(join(tmpdir(), "playground-timeout-"));
  let limited: Awaited<ReturnType<typeof servePlayground>> | undefined;
  let pending: Promise<Response> | undefined;
  try {
    limited = await servePlayground({ ...localConfig(), port: 0, maxQueue: 0, maxConcurrency: 1, timeoutMs: 2000, scratchRoot: root, corsOrigin: origin });
    pending = post(limited.url, { source: blocking, mode: "run" });
    await admitted(root);
    expect(await readdir(jobRoot)).toEqual([]);
    const busy = await post(limited.url, { source: "main :: () {}" });
    expectResponse(busy, 429);
    expect(busy.headers.get("Retry-After")).toBe("1");
    await busy.json();
    const timedOut = await pending;
    expectResponse(timedOut, 200);
    const result = await completed(timedOut, 504);
    expect(result).toMatchObject({ ok: false, mode: "run", limit: { kind: "timeout", ms: 2000 }, stderr: "Compilation timed out" });
    expect(await readdir(root)).toEqual([]);
    const next = await post(limited.url, { source: "main :: () {}" });
    expect(await completed(next)).toMatchObject({ ok: true });
    expect(await readdir(root)).toEqual([]);
  } finally {
    await limited?.stop(true);
    await pending?.catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
}, 8000);

test("aborting an admitted request reaps it and makes the slot available", async () => {
  const root = await mkdtemp(join(tmpdir(), "playground-abort-"));
  let api: Awaited<ReturnType<typeof servePlayground>> | undefined;
  const abort = new AbortController();
  let pending: Promise<Response> | undefined;
  try {
    api = await servePlayground({ ...localConfig(), port: 0, maxConcurrency: 1, timeoutMs: 10_000, scratchRoot: root, corsOrigin: origin });
    pending = post(api.url, { source: blocking }, abort.signal);
    await admitted(root);
    const body = (await pending).text();
    abort.abort();
    const outcome = await body.then(() => null, (cause: unknown) => cause);
    expect(outcome).toHaveProperty("name", "AbortError");
    await waitFor(async () => (await readdir(root)).length === 0 ? true : undefined);
    const next = await post(api.url, { source: "main :: () {}" });
    expect(await completed(next)).toMatchObject({ ok: true });
  } finally {
    await api?.stop(true);
    await pending?.catch(() => undefined);
    await rm(root, { recursive: true, force: true });
  }
});

test("a failed scratch cleanup does not replace the timeout or retain its permit", async () => {
  const parent = await mkdtemp(join(tmpdir(), "playground-cleanup-test-"));
  const root = await mkdtemp(join(parent, "jobs-"));
  const displaced = join(parent, "displaced");
  let api: Awaited<ReturnType<typeof servePlayground>> | undefined;
  let pending: Promise<Response> | undefined;
  try {
    api = await servePlayground({ ...localConfig(), port: 0, maxConcurrency: 1, timeoutMs: 2000, scratchRoot: root, corsOrigin: origin });
    pending = post(api.url, { source: blocking });
    const job = await admitted(root);
    // The running namespace holds its bind mount; the old host path is now
    // below a regular file, so recursive rm fails with ENOTDIR even as root.
    await rename(root, displaced);
    await Bun.write(root, "block cleanup");
    const timeout = await pending;
    expectResponse(timeout, 200);
    const result = await completed(timeout, 504);
    expect(result).toMatchObject({ ok: false, stderr: "Compilation timed out" });
    expect(JSON.stringify(result)).not.toContain(parent);
    expect(await readdir(displaced)).toEqual([job]);
    await rm(root);
    await rename(displaced, root);
    const next = await post(api.url, { source: "main :: () {}" });
    expect(await completed(next)).toMatchObject({ ok: true });
    expect(await readdir(root)).toEqual([job]);
  } finally {
    await api?.stop(true);
    await pending?.catch(() => undefined);
    await rm(parent, { recursive: true, force: true });
  }
});

test("unexpected handler errors keep CORS and no-store without leaking the failure", async () => {
  const api = await servePlayground({ ...localConfig(), port: 0, corsOrigin: origin }, async () => ({
    compilerVersion: "RJAI test",
    compile() { throw new Error("private compiler failure"); },
  }));
  try {
    const response = await post(api.url, { source: "main :: () {}" });
    expectResponse(response, 200);
    expect(await completed(response, 500)).toEqual({ error: "Internal server error" });
  } finally {
    await api.stop(true);
  }
});

test("rate limits refill continuously, charge atomically and retain outstanding client debt", () => {
  const retry = rateLimiter(readConfig({ PLAYGROUND_GLOBAL_BURST: "2", PLAYGROUND_CLIENT_BURST: "1" }));
  expect(retry("A", 0)).toBe(0);
  expect(retry("A", 1)).toBe(5);
  expect(retry("B", 1)).toBe(0);
  expect(retry("C", 499)).toBe(1);
  expect(retry("C", 500)).toBe(0);
  expect(retry("A", 5000)).toBe(0);

  const many = rateLimiter(readConfig({ PLAYGROUND_GLOBAL_BURST: "1024", PLAYGROUND_CLIENT_BURST: "1" }));
  for (let i = 0; i < 1024; i++) expect(many(String(i), 0)).toBe(0);
  expect(many("extra", 1000)).toBe(4);
  expect(many("0", 4999)).toBe(1);
  expect(many("extra", 5000)).toBe(0);
});

test("compile rate limits precede body validation and ignore untrusted identity headers", async () => {
  for (const trusted of [true, false]) {
    const api = await servePlayground({ ...readConfig(), port: 0, corsOrigin: origin,
      clientHeader: trusted ? "X-Real-IP" : undefined, clientBurst: 1, globalBurst: 2, globalPerMinute: 6 });
    const invalid = (identity: string) => fetch(new URL("/api/compile", api.url), {
      method: "POST", headers: { Origin: origin, "X-Real-IP": identity, "Content-Type": "application/json" }, body: "{",
    });
    try {
      expect((await invalid("A")).status).toBe(400);
      const again = await invalid("A");
      if (trusted) {
        expectResponse(again, 429);
        expect(again.headers.get("Retry-After")).toBe("5");
        expect((await invalid("B")).status).toBe(400);
      } else expect(again.status).toBe(400);
      const busy = await invalid("C");
      expectResponse(busy, 429);
      expect(busy.headers.get("Access-Control-Expose-Headers")).toBe("Retry-After");
      expect(busy.headers.get("Retry-After")).toBe("10");
      expect(await busy.json()).toEqual({ error: "Compiler is busy" });
    } finally {
      await api.stop(true);
    }
  }
});

test("a bounded FIFO shares slots and removes disconnected waiters without starting jobs", async () => {
  const starts: string[] = [];
  const api = await servePlayground({ ...localConfig(), port: 0, corsOrigin: origin, maxConcurrency: 1,
    maxQueue: 2, clientHeader: "X-Real-IP", globalBurst: 20, scratchRoot: jobRoot }, async config => {
    const compiler = await makeCompiler(config);
    return { ...compiler, compile(input, signal) {
      starts.push(input.source);
      return compiler.compile(input, signal);
    } };
  });
  const submit = (client: string, source: string, options?: { mode: "asm"; signal: AbortSignal }) => fetch(new URL("/api/compile", api.url), {
    method: "POST", headers: { Origin: origin, "X-Real-IP": client, "Content-Type": "application/json" },
    body: JSON.stringify(options ? { source, mode: options.mode, target: "wasm64" } : { source }), signal: options?.signal,
  });
  const active = new AbortController();
  const queued = new AbortController();
  const first = "main :: () {} //first";
  const last = "main :: () {} //last";
  function observe(response: Response) {
    const progress: CompileEvent[] = [];
    const result = readCompile(response, event => progress.push(event));
    return { progress, result };
  }
  try {
    expectResponse(await post(api.url, { source: first }), 400);
    expectResponse(await submit("A,B", first), 400);
    const held = observe(await submit("A", blocking, { mode: "asm", signal: active.signal }));
    await admitted(jobRoot);
    await waitFor(async () => held.progress[0]);
    expect(held.progress).toEqual([{ state: "compiling" }]);
    expectResponse(await submit("A", first), 429);
    const dropped = observe(await submit("B", "never compiled", { mode: "asm", signal: queued.signal }));
    expectResponse(await submit("B", first), 429);
    const before = observe(await submit("C", first));
    expectResponse(await submit("D", last), 429);
    await waitFor(async () => dropped.progress[0] && before.progress[0]);
    expect(dropped.progress).toEqual([{ state: "queued", position: 1 }]);
    expect(before.progress).toEqual([{ state: "queued", position: 2 }]);
    queued.abort();
    await expect(dropped.result).rejects.toHaveProperty("name", "AbortError");
    await waitFor(async () => before.progress[1]);
    expect(before.progress[1]).toEqual({ state: "queued", position: 1 });
    const after = observe(await submit("B", last));
    await waitFor(async () => after.progress[0]);
    expect(after.progress).toEqual([{ state: "queued", position: 2 }]);
    active.abort();
    await expect(held.result).rejects.toHaveProperty("name", "AbortError");
    for (const stream of [before, after]) {
      expect(await stream.result).toMatchObject({ status: 200, body: { ok: true } });
      expect(stream.progress).toEqual([
        { state: "queued", position: 2 }, { state: "queued", position: 1 }, { state: "compiling" },
      ]);
    }
    expect(starts).toEqual([blocking, first, last]);
  } finally {
    await api.stop(true);
  }
});

test("a waiter expires before the active compile finishes", async () => {
  const api = await servePlayground({ ...localConfig(), port: 0, corsOrigin: origin, maxConcurrency: 1,
    queueTimeoutMs: 100, scratchRoot: jobRoot });
  const abort = new AbortController();
  const held = post(api.url, { source: blocking }, abort.signal).then(r => r.text()).catch(error => error.name);
  try {
    await admitted(jobRoot);
    const start = performance.now();
    const response = await post(api.url, { source: "main :: () {}" });
    expectResponse(response, 200);
    const behind = await post(api.url, { source: "main :: () {}" });
    const expired = { state: "done", status: 429, body: { error: "Compiler is busy" }, retryAfter: 1 } as const;
    const progress: CompileEvent[] = [];
    expect(await readCompile(response, event => progress.push(event))).toEqual(expired);
    expect(progress).toEqual([{ state: "queued", position: 1 }]);
    const updates: CompileEvent[] = [];
    expect(await readCompile(behind, event => updates.push(event))).toEqual(expired);
    expect(updates).toEqual([{ state: "queued", position: 2 }, { state: "queued", position: 1 }]);
    expect(performance.now() - start).toBeGreaterThanOrEqual(90);
  } finally {
    abort.abort();
    await held;
    await api.stop(true);
  }
});

test("Unix listener reclaims a stale socket only, and has no implicit local origin", async () => {
  const dir = await mkdtemp(join(tmpdir(), "socket-"));
  const unix = join(dir, "api.sock");
  const config = readConfig({ ...process.env, PLAYGROUND_SOCKET: unix, PLAYGROUND_CORS_ORIGIN: origin });
  let api: Awaited<ReturnType<typeof servePlayground>> | undefined;
  try {
    expect(() => readConfig({ PLAYGROUND_SOCKET: unix, PORT: "0" })).toThrow("PLAYGROUND_SOCKET");
    await Bun.write(unix, "keep me");
    await expect(servePlayground(config)).rejects.toThrow("Not a socket");
    expect(await Bun.file(unix).text()).toBe("keep me");
    await rm(unix);
    // Leave the socket file behind as after an unclean shutdown.
    const child = Bun.spawnSync([process.execPath, "-e", 'Bun.serve({ unix: process.argv[1], fetch() {} }); process.exit(0)', unix]);
    expect(child.exitCode).toBe(0);
    expect((await stat(unix)).isSocket()).toBe(true);
    api = await servePlayground(config);
    expect((await stat(unix)).mode & 0o777).toBe(0o660);
    await expect(servePlayground(config)).rejects.toThrow("already in use");
    const local = await fetch("http://localhost/api/health", { unix, headers: { Origin: "http://localhost:3000" } });
    expectResponse(local, 403, null);
    const response = await fetch("http://localhost/api/compile", {
      unix, method: "POST", headers: { Origin: origin, "Content-Type": "application/json" },
      body: JSON.stringify({ source: "main :: () {}" }),
    });
    expect(response.headers.get("Access-Control-Allow-Origin")).toBe(origin);
    expect(await completed(response)).toMatchObject({ ok: true });
  } finally {
    await api?.stop(true);
    await rm(dir, { recursive: true, force: true });
  }
});

test("compile-time libc sees hard limits, no host files or environment and no socket API", async () => {
  await compile(`libc :: #system_library "c";
Limit :: struct { soft, hard: u64; }
getrlimit :: (resource: s32, value: *Limit) -> s32 #c_call #foreign libc;
access :: (path: *u8, mode: s32) -> s32 #c_call #foreign libc;
gethostname :: (name: *u8, length: u64) -> s32 #c_call #foreign libc;
strcmp :: (a: *u8, b: *u8) -> s32 #c_call #foreign libc;
private_name :: () -> bool {
    name: [64]u8;
    return gethostname(name.data, 64) == 0 && strcmp(name.data, "playground") == 0;
}
#assert #run private_name();
getenv :: (key: *u8) -> *u8 #c_call #foreign libc;
socket :: (domain: s32, kind: s32, protocol: s32) -> s32 #c_call #foreign libc;
limited :: (resource: s32, expected: u64) -> bool {
    value: Limit;
    return getrlimit(resource, *value) == 0 && value.soft == expected && value.hard == expected;
}
#assert #run limited(0, 11);
#assert #run limited(1, 33554432);
// Piped core handlers treat 1 as the recursion sentinel, not 0.
prlimit64 :: (pid: s32, resource: s32, requested: *Limit, old: *Limit) -> s32 #c_call #foreign libc;
core_limit_fixed :: () -> bool {
    current, zero: Limit;
    if prlimit64(0, 4, null, *current) != 0 || current.soft != 1 || current.hard != 1 return false;
    return prlimit64(0, 4, *zero, null) == -1 && limited(4, 1);
}
#assert #run core_limit_fixed();
#assert #run limited(7, 256);
#assert #run limited(9, 70866960384);
#assert #run access("/proc/self/status", 0) != 0;
#assert #run access("/sys", 0) != 0;
#assert #run access("/etc/passwd", 0) != 0;
#assert #run access("/dev/null", 0) == 0;
#assert #run getenv("HOME") != null;
#assert #run getenv("JAI_BIN") == null;
// AF_UNIX sockets need no network connectivity: the syscall filter is required.
#assert #run socket(1, 1, 0) == -1;
main :: () {}`, "check", "debug");
});

test("oversize address-space and file requests fail without consuming the resources", async () => {
  // One virtual reservation, no page writes; one sparse truncate, no data writes.
  await compile(`libc :: #system_library "c";
malloc :: (size: u64) -> *void #c_call #foreign libc;
#assert #run malloc(67 * 1024 * 1024 * 1024) == null;
main :: () {}`, "check", "debug");
  const response = await post(server.url, { source: `libc :: #system_library "c";
creat :: (path: *u8, mode: u32) -> s32 #c_call #foreign libc;
ftruncate :: (fd: s32, size: s64) -> s32 #c_call #foreign libc;
#run { fd := creat("sparse", 384); ftruncate(fd, 33554433); }
main :: () {}` });
  expectResponse(response, 200);
  expect(await completed(response, 500)).toMatchObject({ ok: false, stderr: "Compiler job failed" });
  expect(await readdir(jobRoot)).toEqual([]);
});

// In JSONL mode the compiler routes ordinary stdout to stderr too.
test.each([1, 2])("#run output to fd %i is bounded at 256 KiB", async fd => {
  const max = 256 * 1024;
  const response = await post(server.url, { source: `libc :: #system_library "c";
write :: (fd: s32, data: *u8, size: u64) -> s64 #c_call #foreign libc;
#run {
    text := "${"a".repeat(4096)}";
    for 1..${max / 4096 + 1} write(${fd}, text.data, 4096);
}
main :: () {}` });
  expectResponse(response, 200);
  expect(await completed(response, 500)).toMatchObject({ ok: false, stderr: "Compiler output exceeded its limit", limit: { kind: "bytes", max } });
  expect(await readdir(jobRoot)).toEqual([]);
});

test("the proxy credential protects every route before identity, rates or body validation", async () => {
  const secretFile = join(jobRoot, "key");
  const secret = crypto.randomUUID();
  const config = readConfig({ ...process.env, PORT: "0", PLAYGROUND_SECRET_FILE: secretFile,
    PLAYGROUND_CLIENT_HEADER: "X-Playground-Client", PLAYGROUND_GLOBAL_BURST: "1", PLAYGROUND_GLOBAL_PER_MINUTE: "1" });
  let api: Awaited<ReturnType<typeof servePlayground>> | undefined;
  try {
    await Bun.write(secretFile, "short");
    await expect(servePlayground(config)).rejects.toThrow("PLAYGROUND_SECRET_FILE");
    await Bun.write(secretFile, ` ${secret}\n`);
    api = await servePlayground(config);
    await rm(secretFile);
    const url = new URL("/api/compile", api.url);
    for (const path of ["/api/health", "/api/examples", "/missing"]) {
      expect((await fetch(new URL(path, api.url))).status).toBe(401);
    }
    for (const Authorization of ["", secret, `Bearer ${crypto.randomUUID()}`]) {
      const response = await fetch(url, { method: "POST", headers: { Authorization }, body: "{" });
      expect(response.status).toBe(401);
      expect(await response.text()).toBe("");
    }
    const headers = { Authorization: `Bearer ${secret}`, "X-Playground-Client": "A", "Content-Type": "application/json" };
    const response = await fetch(url, { method: "POST", headers, body: JSON.stringify({ source: "main :: () {}" }) });
    expect(await completed(response)).toMatchObject({ ok: true });
  } finally {
    await api?.stop(true);
    await rm(secretFile, { force: true });
  }
});

test("reject unsupported, invalid, over-expanded and over-source-limit uploads before compiling", async () => {
  const before = calls;
  const submit = (body: Uint8Array<ArrayBuffer>, coding = "gzip") => fetch(new URL("/api/compile", server.url), {
    method: "POST", headers: { "Content-Type": "application/json", "Content-Encoding": coding }, body,
  });
  const valid = Bun.gzipSync(JSON.stringify({ source: "main :: () {}" }));
  expect((await submit(valid, "gzip, gzip")).status).toBe(415);
  expect((await submit(valid.slice(0, -4))).status).toBe(400);
  expect((await submit(Bun.gzipSync(" ".repeat(400_000)))).status).toBe(413);
  const large = await submit(Bun.gzipSync(JSON.stringify({ source: "é".repeat(32769) })));
  expect(large.status).toBe(413);
  expect(await large.json()).toMatchObject({ limit: { kind: "source", bytes: 65538 } });
  expect(calls).toBe(before);
});

test("negotiated coding flushes progress while the compiler is still blocked", async () => {
  let release = () => {};
  const api = await servePlayground({ ...localConfig(), port: 0 }, async () => ({
    compilerVersion: "RJAI test",
    async compile({ mode }) {
      await new Promise<void>(resolve => { release = resolve; });
      return { result: { ok: true, mode, diagnostics: [], stderr: "", elapsedMs: 1 }, status: 200 };
    },
  }));
  try {
    for (const [accept, coding] of [["gzip, br", "br"], ["gzip;q=1, br;q=0.5", "gzip"], ["br;q=0, *;q=0, identity", null]] as const) {
      const response = await fetch(new URL("/api/compile", api.url), {
        method: "POST", headers: { "Content-Type": "application/json", "Accept-Encoding": accept },
        body: JSON.stringify({ source: "main :: () {}" }), signal: AbortSignal.timeout(1000),
      });
      expect(response.headers.get("Content-Encoding")).toBe(coding);
      expect(response.headers.get("Vary")).toBe("Accept-Encoding");
      expect((await readCompile(response, release)).status).toBe(200);
    }
  } finally {
    release();
    await api.stop(true);
  }
});
