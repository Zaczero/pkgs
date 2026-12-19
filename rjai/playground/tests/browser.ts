/** Test-only browser consumer: fetch real API output, then run in Chromium. */
import { compileRequest, readCompile } from "../runtime/compile.ts";
import type { CompileResult } from "../compile.ts";
import type { Update } from "../../web/worker.ts";
import { OutputLimitError, UnsupportedImport, prepareJaiBuild, runJaiWasm64, supportsMemory64, type RunResult } from "../runtime/memory64.ts";

async function checkWorkerMemoryTrap() {
  // (module (memory (export "memory") i64 1)
  //   (func (export "main") (param i32 i64) (result i32) i64.const -1 i32.load))
  const wasm = Uint8Array.of(
    0, 97, 115, 109, 1, 0, 0, 0,                   // header
    1, 7, 1, 0x60, 2, 0x7f, 0x7e, 1, 0x7f,        // type: (i32, i64) -> i32
    3, 2, 1, 0,                                   // function: type 0
    5, 3, 1, 4, 1,                                // memory: i64, one page
    7, 17, 2, 6, 109, 101, 109, 111, 114, 121, 2, 0, 4, 109, 97, 105, 110, 0, 0,
    10, 9, 1, 7, 0, 0x42, 0x7f, 0x28, 2, 0, 0x0b, // main body
  );
  const trapMessage = await runJaiWasm64(wasm).then(
    () => { throw new Error("Expected a memory access trap"); },
    error => {
      if (!(error instanceof WebAssembly.RuntimeError)) throw error;
      return error.message;
    },
  );
  const worker = new Worker(new URL("/web/worker.ts", location.href), { type: "module" });
  try {
    const result = await new Promise<Extract<Update, { status: string }>>((resolve, reject) => {
      worker.onmessage = ({ data }: MessageEvent<Update>) => { if ("status" in data) resolve(data); };
      worker.onerror = event => reject(new Error(event.message));
      worker.postMessage(wasm);
    });
    if (result.status !== "Runtime error" || result.detail !== trapMessage) {
      throw new Error(`Worker replaced the engine's memory trap: ${JSON.stringify(result)}`);
    }
  } finally {
    worker.terminate();
  }
}

async function runExamples() {
  if (!supportsMemory64()) throw new Error("Chromium did not pass the Memory64 feature probe");
  await checkWorkerMemoryTrap();
  const api = new URL(location.href).searchParams.get("api");
  if (!api) throw new Error("Missing test API origin");
  const endpoint = new URL("/api/compile", api);
  async function build(source: string) {
    const response = await fetch(endpoint, await compileRequest({ source, mode: "run", opt: "debug" }));
    if (!response.ok) throw new Error(`Compile HTTP ${response.status}`);
    let compiling = false;
    const { status, body } = await readCompile(response, event => { compiling = event.state === "compiling"; });
    const result = body as CompileResult;
    if (!compiling || status !== 200 || !result.ok || !result.wasm) throw new Error(JSON.stringify(result));
    return prepareJaiBuild(source, "debug", result.wasm);
  }
  const response = await fetch(new URL("/api/examples", api));
  if (!response.ok) throw new Error(`GET examples: ${response.status}`);
  const examples = await response.json() as { id: string; source: string }[];
  const runs: Record<string, RunResult> = {};
  for (const { id, source } of examples) {
    const last = await build(source);
    const delays: number[] = [];
    const notes: number[][] = [];
    runs[id] = await last.run({
      sleepMilliseconds: ms => delays.push(ms),
      playNote: (pitch, ms) => notes.push([delays.length, pitch, ms]),
    });
    if (id === "cats") {
      const intro = [[0, 45, 180], [2, 52, 180], [2, 64, 95], [2, 72, 95]];
      if (notes.length !== 96 || JSON.stringify(notes.slice(0, 4)) !== JSON.stringify(intro)) {
        throw new Error(`Unexpected Disco Cats score: ${notes.length} notes, first bar ${JSON.stringify(notes.slice(0, 8))}`);
      }
    }
    // Every frame of an animation is followed by one sleep of at most 250 ms.
    const frames = runs[id].stdout.split("\x1b[2J\x1b[H").length - 1;
    if (delays.length !== frames || delays.some(ms => ms < 33 || ms > 250)) {
      throw new Error(`${id}: ${frames} frames but ${delays.length} sleeps`);
    }
    if (id === "hello") {
      const limit = new TextEncoder().encode(runs[id].stdout).length;
      await last.run({ maxOutputBytes: limit });
      let prefix = "";
      await last.run({ maxOutputBytes: limit - 1, onStdout: s => prefix += s }).then(
        () => { throw new Error("Output limit not enforced"); },
        error => { if (!(error instanceof OutputLimitError)) throw error; },
      );
      if (prefix !== runs[id].stdout.slice(0, -1)) throw new Error("Output before the limit was lost");
    }
  }

  // A reused instance (rather than a reused module) would return 2 the second time.
  const source = "counter: s32; main :: () -> s32 { counter += 1; return counter; }";
  const last = await build(source);
  if (!last.matches(source, "debug") || last.matches(source + " ", "debug") || last.matches(source, "release")) {
    throw new Error("Last build must identify stale source or options");
  }
  for (let i = 0; i < 2; i++) {
    if ((await last.run()).exitCode !== 1) throw new Error("Rerun must instantiate fresh guest state");
  }
  // The host must deliver output before a fatal check, including the report
  // and debugger hook, even though no RunResult will be returned.
  const bounds = await build(`#import "Basic";
main :: () {
    write_string("A");
    write_string("B", true);
    write_string("C");
    a: [3]int; i := 3; print("%", a[i]);
}`);
  let transcript = "";
  await bounds.run({
    onStdout: s => transcript += s,
    onStderr: s => transcript += s,
    onDebugBreak: () => transcript += "<break>",
  }).then(
    () => { throw new Error("Expected a bounds trap"); },
    error => { if (!(error instanceof WebAssembly.RuntimeError)) throw error; },
  );
  if (!transcript.startsWith("ABC") || !transcript.includes("main.jai:6") || !transcript.endsWith("<break>")) {
    throw new Error(`Unexpected output before bounds trap: ${transcript}`);
  }
  const foreign = await build("getpid :: () -> s32 #foreign; main :: () -> s32 { return getpid(); }");
  await foreign.run().then(
    () => { throw new Error("Expected an unsupported import"); },
    error => { if (!(error instanceof UnsupportedImport) || !error.message.includes("env.getpid")) throw error; },
  );
  return runs;
}

const report = await runExamples().then(runs => ({ runs }), error => ({ error: String(error) }));
await fetch("/result", { method: "POST", body: JSON.stringify(report) });
