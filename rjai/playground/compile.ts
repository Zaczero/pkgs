/** Owns one compiler job: restricted execution, result collection and cleanup. */
import { constants, existsSync, realpathSync } from "node:fs";
import { mkdtemp, open, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { asmLimit, decodeAssembly, type Target } from "./assembly.ts";
import { isAssemblyTarget, wasmLimit } from "./wire.ts";
import { delegate, jobGroup } from "./cgroup.ts";
import { compilerFilter } from "./seccomp.ts";
import { splitTimingReport, type BuildPhases, type CompilerTimings } from "./timings.ts";

export const target = "wasm64";
const compilerStdoutLimit = 8 * 1024 * 1024;
const compilerStderrLimit = 256 * 1024;
const guestSource = "/work/main.jai";
const guestModules = "/tool/modules";

export interface CompilerConfig {
  jaiBin: string;
  modulesDir: string;
  systemLibs?: string;
  /** Existing host directory for job scratch; defaults to the process temp directory. */
  scratchRoot?: string;
  /** Optional compiler-side deadline; the external wall timer still bounds native calls. */
  ctfeTimeoutMs?: number;
  timeoutMs: number;
}

export type CompileInput = { source: string; opt: "debug" | "release" } & (
  | { mode: "check" | "run"; target?: never }
  | { mode: "asm"; target: Target }
);

/** Normalize HTTP defaults and keep arbitrary options out of compiler arguments. */
export function compileInput(value: unknown): CompileInput | undefined {
  if (!value || typeof value !== "object") return;
  const { source, mode = "check", opt = "debug", target } = value as Partial<CompileInput>;
  if (typeof source !== "string" || (opt !== "debug" && opt !== "release")) return;
  if (mode === "asm" && isAssemblyTarget(target)) return { source, mode, opt, target };
  if ((mode === "run" || mode === "check") && target === undefined) return { source, mode, opt };
}

/** One newline-delimited record on an accepted /api/compile response. */
export type CompileEvent =
  | { state: "queued"; position: number }
  | { state: "compiling" }
  | { state: "done"; status: number; body: unknown; retryAfter?: number };

export interface Diagnostic {
  report: number;
  label?: string;
  code: string | null;
  severity: string;
  message: string;
  group: number;
  role: string;
  path: string | null;
  range: { start: number; end: number } | null;
}

type OutputLimit = { kind: "bytes" | "lines" | "diagnostics"; max: number };
export interface CompileResult {
  limit?: OutputLimit | { kind: "timeout"; ms: number };
  ok: boolean;
  mode: CompileInput["mode"];
  /** Active job wall time, including scratch setup, artifact reading and cleanup. */
  elapsedMs: number;
  /** Compiler invocation wall time, excluding queue and artifact handling. */
  compileMs?: number;
  /** Legacy Run-only codegen and link worker times. */
  phasesMs?: BuildPhases;
  /** Successful compiler report, when present; not a partition of compileMs. */
  compilerTimingsMs?: CompilerTimings;
  diagnostics: Diagnostic[];
  stderr: string;
  wasm?: Uint8Array<ArrayBuffer>;
  wasmBytes?: number;
  /** Only asm results echo the target. On success asm is a raw jai-assembly v1 record. */
  target?: Target;
  asm?: Uint8Array<ArrayBuffer>;
  asmBytes?: number;
}

// This classification travels only as job metadata, never in the HTTP result.
export type Job = { status: 200 | 500 | 504; result: CompileResult; failure?: "compiler" };
type ChildFailure = { kind: "timeout" | "cancelled" } |
  { kind: "output"; limit: OutputLimit } |
  { kind: "failed"; cause: unknown; sandbox?: boolean };
type ChildOutcome = ChildFailure |
  { kind: "exited"; exit: number; stdout: Buffer<ArrayBuffer>; stderr: string };
type JobOutcome = ChildFailure | { kind: "compiler"; exit: number } |
  ({ kind: "completed" | "rejected"; compileMs: number; diagnostics: Diagnostic[]; stderr: string } &
    Pick<CompileResult, "phasesMs" | "compilerTimingsMs" | "wasm" | "wasmBytes" | "asm" | "asmBytes">);

function sandbox(config: CompilerConfig, trusted?: "trusted-site-examples") {
  const root = trusted === "trusted-site-examples" ? undefined : delegate();
  // The site builder masks parts of procfs. Its trusted launcher must keep
  // the matching PID view; the inner compiler still unshares all namespaces.
  const launcher = root ? ["--unshare-pid"] : [];
  const proc = root ? ["--proc", "/proc"] : ["--bind", "/proc", "/proc"];
  const bwrap = Bun.which("bwrap");
  const prlimit = Bun.which("prlimit");
  const sh = Bun.which("sh");
  const dd = Bun.which("dd");
  if (!bwrap || !prlimit || !sh || !dd) throw new Error("Compilation requires Bubblewrap, prlimit, sh and GNU dd");
  const scratchRoot = realpathSync(config.scratchRoot ?? tmpdir());
  const jai = realpathSync(config.jaiBin);
  const lld = realpathSync(join(dirname(jai), "lld-linux"));
  const modules = realpathSync(config.modulesDir);
  // RJAI reserves a sparse 64 GiB arena. Leave room for code, stacks and heap;
  // this address-space guard cannot replace the job memory cgroup.
  const limits = [prlimit, `--fsize=${wasmLimit}`, "--core=1", "--nofile=256",
    `--as=${66 * 1024 ** 3}`, "--rtprio=0", "--memlock=0", `--cpu=${Math.ceil(config.timeoutMs / 1000) + 1}`, "--"];
  const args = [bwrap,
    "--unshare-all", "--unshare-user", "--disable-userns", "--die-with-parent", "--new-session", "--clearenv",
    "--hostname", "playground", "--seccomp", "3",
    // RJAI locates its installation via readlink; it needs no real procfs.
    "--symlink", "/tool/bin/jai", "/proc/self/exe",
    "--dev-bind", "/dev/null", "/dev/null", "--size", String(wasmLimit), "--tmpfs", "/tmp",
    "--setenv", "HOME", "/tmp", "--setenv", "TMPDIR", "/tmp", "--setenv", "LC_ALL", "C",
    "--setenv", "JAI_CHECK_UNUSED", "1",
    "--ro-bind", jai, "/tool/bin/jai", "--ro-bind", lld, "/tool/bin/lld-linux",
    "--ro-bind", modules, guestModules];
  const hostPaths = [jai, lld, modules];
  const loader = "ld-linux-x86-64.so.2";
  if (config.systemLibs) {
    const libs = realpathSync(config.systemLibs);
    args.push("--ro-bind", libs, "/system-libs", "--ro-bind", realpathSync(join(libs, loader)), `/lib64/${loader}`,
      "--setenv", "LD_LIBRARY_PATH", "/system-libs");
    hostPaths.push(libs);
  } else {
    for (const dir of ["/lib", "/lib64", "/usr/lib", "/usr/lib64"]) {
      if (existsSync(dir)) args.push("--ro-bind", dir, dir);
    }
  }
  return {
    hostPaths,
    ctfeTimeoutMs: config.ctfeTimeoutMs,
    async scratch<T>(job: (dir: string) => Promise<T>) {
      const dir = await mkdtemp(join(scratchRoot, "jai-playground-"));
      try {
        return await job(dir);
      } finally {
        try {
          await rm(dir, { recursive: true, force: true });
        } catch (cause) {
          // A secondary cleanup failure must not replace the compiler verdict.
          console.error("Playground scratch cleanup failed:", dir, cause);
        }
      }
    },
    async invoke(dir: string, command: string[], input?: CompileInput, signal?: AbortSignal) {
      if (signal?.aborted) return { kind: "cancelled" } as const;
      const group = root ? jobGroup(root) : undefined;
      try {
        // Move before the first fork. No paths or source interpolated into shell code.
        const enter = 'if [ -n "$1" ]; then printf "%s" "$$" > "$1" || exit 1; fi; shift; exec "$@"';
        // RJAI publishes by rename. Keep /work on a private tmpfs until the
        // inner PID namespace exits, then export only the Wasm under the same
        // hard file limit. Only the trusted launcher sees the host tree.
        const build = `
          dd=$1; output=$2; shift 2
          "$@" 3<&0 </dev/null || exit $?
          if [ -n "$output" ]; then
            exec "$dd" if=work/program.wasm of="$output" iflag=nofollow,nonblock bs=64K status=none
          fi`;
        const work = join(dir, "work");
        return await invoke([sh, "-c", enter, "sh", group?.procs ?? "", ...limits,
          bwrap, "--unshare-user", ...launcher, "--die-with-parent", "--ro-bind", "/", "/",
          "--dev-bind", "/dev/null", "/dev/null", ...proc, "--bind", dir, dir, "--chdir", dir,
          "--size", String(128 * 1024 ** 2), "--tmpfs", work, "--",
          sh, "-c", build, "sh", dd, input?.mode === "run" ? "program.wasm" : "",
          ...args, "--bind", work, "/work",
          ...(input ? ["--ro-bind", join(dir, "main.jai"), guestSource] : []),
          "--chdir", "/work", "--remount-ro", "/", "--", "/tool/bin/jai", ...command,
        ], config.timeoutMs, signal, group);
      } finally {
        await group?.dispose();
      }
    },
  };
}

async function collect(stream: ReadableStream<Uint8Array>, limit: number, overflow: (max: number) => void) {
  const reader = stream.getReader();
  const sink = new Bun.ArrayBufferSink();
  sink.start();
  let length = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      length += value.byteLength;
      if (length > limit) {
        overflow(limit);
        await reader.cancel();
        break;
      }
      sink.write(value);
    }
    return Buffer.from(sink.end() as ArrayBuffer);
  } finally {
    reader.releaseLock();
  }
}

async function invoke(cmd: string[], timeoutMs: number, signal?: AbortSignal, group?: ReturnType<typeof jobGroup>): Promise<ChildOutcome> {
  let proc: Bun.Subprocess<Uint32Array, "pipe", "pipe">;
  try {
    proc = Bun.spawn(cmd, { stdin: compilerFilter, stdout: "pipe", stderr: "pipe", env: {} });
  } catch (cause) {
    return { kind: "failed", cause };
  }
  let stopped: ChildFailure | undefined;
  function stop(reason: ChildFailure) {
    if (stopped) return;
    stopped = reason;
    try {
      group?.kill();
    } catch (cause) {
      console.error("Playground cgroup termination failed:", cause);
    }
    try {
      // Kill the monitor, not just the compiler. --die-with-parent kills
      // Bubblewrap's PID 1; Linux then kills the entire private PID namespace.
      if (proc.exitCode === null && proc.signalCode === null) proc.kill("SIGKILL");
    } catch (cause) {
      // Keep observing the child even if the termination request failed.
      console.error("Playground compiler termination failed:", cause);
    }
  }
  const timer = setTimeout(() => stop({ kind: "timeout" }), timeoutMs);
  const abort = () => stop({ kind: "cancelled" });
  const overflow = (max: number) => stop({ kind: "output", limit: { kind: "bytes", max } });
  const captureFailure = (cause: unknown) => stop({ kind: "failed", cause });
  signal?.addEventListener("abort", abort, { once: true });
  try {
    // A pipe failure requests termination, but the job still owns the other
    // pipe and the child until all three have settled.
    const [exit, stdout, stderr] = await Promise.all([
      proc.exited.catch(captureFailure),
      collect(proc.stdout, compilerStdoutLimit, overflow).catch(captureFailure),
      collect(proc.stderr, compilerStderrLimit, overflow).catch(captureFailure),
    ]);
    if (stopped) return stopped;
    if (proc.signalCode !== null) return { kind: "failed", cause: `Compiler terminated by ${proc.signalCode}` };
    if (exit === undefined || stdout === undefined || stderr === undefined) {
      return { kind: "failed", cause: "Missing compiler exit or output" };
    }
    return { kind: "exited", exit, stdout, stderr: stderr.toString() };
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", abort);
  }
}

function sanitize(text: string, dir: string, hostPaths: string[]): string {
  // The compiler only knows namespace paths. Sandbox setup failures can name
  // bind sources on the host; report these separately from compiler output.
  return [dir, ...hostPaths].reduce((s, path) => s.replaceAll(path, "<host-path>"), text)
    .replaceAll("/work/", "")
    .replaceAll(`${guestModules}/`, "modules/");
}

function sourcePath(path: unknown): string | null {
  if (path === guestSource || path === "main.jai") return "main.jai";
  if (typeof path === "string" && path.length <= 4096 && path.startsWith(`${guestModules}/`)) return path.slice("/tool/".length);
  return null;
}

function parseDiagnostics(stdout: string, clean: (text: string) => string) {
  const paths = new Map<string, string | null>();
  const diagnostics: Diagnostic[] = [];
  // stdout is reserved for JSONL. Never pass raw records (including source
  // bytes) through to the page, or assume any particular JSON key order.
  const maxLines = 8192, maxDiagnostics = 1024;
  const lines = stdout.split("\n", maxLines + 1);
  if (lines.length > maxLines) return { kind: "lines", max: maxLines } as const;
  for (const line of lines) {
    if (!line) continue;
    let record;
    try {
      record = JSON.parse(line);
    } catch {
      throw new Error("Malformed compiler output");
    }
    if (record.format !== "jai-diagnostics-jsonl" || record.version !== 1) throw new Error("Unexpected compiler output");
    const report = record.report;
    if (!Number.isSafeInteger(report)) throw new Error("Missing compiler report number");
    if (record.record_type === "source") {
      if (!Number.isSafeInteger(record.reference)) throw new Error("Malformed source reference");
      paths.set(`${report}:${record.reference}`, sourcePath(record.path));
    } else if (record.record_type === "diagnostic") {
      if (diagnostics.length >= maxDiagnostics) return { kind: "diagnostics", max: maxDiagnostics } as const;
      if (!(record.source_ref === null || Number.isSafeInteger(record.source_ref)) ||
          typeof record.message !== "string" || typeof record.severity !== "string" ||
          !(record.code === null || typeof record.code === "string") || !Number.isSafeInteger(record.group) ||
          typeof record.role !== "string") throw new Error("Malformed diagnostic");
      diagnostics.push({
        report, code: record.code, severity: record.severity, message: clean(record.message),
        label: typeof record.label === "string" ? clean(record.label) : undefined,
        group: record.group, role: record.role, path: paths.get(`${report}:${record.source_ref}`) ?? null,
        range: Number.isSafeInteger(record.range?.start) && Number.isSafeInteger(record.range?.end)
          ? { start: record.range.start, end: record.range.end } : null,
      });
    }
  }
  return { diagnostics };
}

async function readWasm(path: string) {
  // The job owns the output directory, but its contents were written by the
  // sandbox. Never follow links out of it, or block opening a special file.
  const file = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.size < 8 || stat.size > wasmLimit) throw new Error("Invalid wasm output file");
    const data = await file.readFile();
    if (!data.subarray(0, 8).equals(Buffer.from([0, 97, 115, 109, 1, 0, 0, 0]))) {
      throw new Error("Invalid wasm header");
    }
    return { wasm: data, wasmBytes: data.byteLength };
  } finally {
    await file.close();
  }
}

async function runJob(box: ReturnType<typeof sandbox>, dir: string, input: CompileInput,
  signal?: AbortSignal): Promise<JobOutcome> {
  await Bun.write(join(dir, "main.jai"), input.source);
  const run = input.mode === "run";
  const asm = input.mode === "asm";
  const deadline = box.ctfeTimeoutMs === undefined ? [] : ["--ctfe-timeout-ms", String(box.ctfeTimeoutMs)];
  // CTFE can inspect argv. Keep Run unchanged and append timing flags in other modes.
  const build = asm
    ? ["inspect", "asm", "main.jai", "-j", "1", "--target", input.target, ...deadline,
       ...(input.opt === "release" ? ["--release"] : []), "-g", "--quiet", "--jsonl-v1", "--timings"]
    : [run ? "build" : "check", "main.jai", "-target", target, "-j", "1", "--quiet", ...deadline,
       "--diagnostics-jsonl-v1", ...(run && input.opt === "release" ? ["-release"] : []),
       ...(run ? ["-no_debug_info", "--timings", "-o", "program.wasm"] : ["--timings"])];
  const started = performance.now();
  const output = await box.invoke(dir, build, input, signal);
  const compileMs = performance.now() - started;
  if (output.kind !== "exited") return output;
  if (output.stderr.startsWith("bwrap:") || output.stderr.startsWith("prlimit:") ||
      (output.exit !== 0 && output.stderr.startsWith("sh:"))) {
    // Guest stderr is not an authenticated setup channel. Never log it verbatim.
    return { kind: "failed", cause: "Sandbox startup diagnostic", sandbox: true };
  }
  const clean = (text: string) => sanitize(text, dir, box.hostPaths);
  // Only successful inspection ends with an artifact. Keep its exact UTF-8 bytes
  // separate from the diagnostic stream (which may contain complete source files).
  const { stdout } = output;
  let end = stdout.length;
  let artifact;
  if (asm && output.exit === 0) {
    if (end < 2 || stdout[end - 1] !== 10) throw new Error("Missing assembly record");
    end = stdout.lastIndexOf(10, end - 2) + 1;
    const bytes = stdout.subarray(end, stdout.length - 1);
    if (bytes.length > asmLimit) return { kind: "output", limit: { kind: "bytes", max: asmLimit } };
    decodeAssembly(bytes, input.target, input.source);
    artifact = { asm: bytes, asmBytes: bytes.length };
  }
  const parsed = parseDiagnostics(stdout.toString("utf8", 0, end), clean);
  if (parsed.kind) return { kind: "output", limit: parsed };
  const { diagnostics } = parsed;
  const { log, compilerTimingsMs } = splitTimingReport(output.stderr);
  const stderr = clean(log.trimEnd());
  if (diagnostics.some(d => d.severity === "error" && d.role === "primary")) {
    return { kind: "rejected", compileMs, diagnostics, stderr };
  }
  if (output.exit !== 0) {
    return { kind: "compiler", exit: output.exit };
  }
  if (run) artifact = await readWasm(join(dir, "program.wasm"));
  const { codegen, link } = compilerTimingsMs ?? {};
  const phasesMs = run && codegen !== undefined && link !== undefined ? { codegen, link } : undefined;
  return { kind: "completed", compileMs, phasesMs, compilerTimingsMs, diagnostics, stderr, ...artifact };
}

function settledJob(outcome: JobOutcome, input: CompileInput, elapsedMs: number, timeoutMs: number): Job {
  const result: CompileResult = { ok: false, mode: input.mode, target: input.target, elapsedMs, diagnostics: [], stderr: "" };
  switch (outcome.kind) {
    case "completed":
    case "rejected": {
      const { kind, ...details } = outcome;
      return { status: 200, result: { ...result, ok: kind === "completed", ...details } };
    }
    case "timeout":
      return { status: 504, result: { ...result, limit: { kind: "timeout", ms: timeoutMs }, stderr: "Compilation timed out" } };
    case "cancelled":
      return { status: 500, result: { ...result, stderr: "Compilation cancelled" } };
    case "output":
      return { status: 500, result: { ...result, limit: outcome.limit, stderr: "Compiler output exceeded its limit" } };
    case "compiler":
      console.error(`Playground compiler exited ${outcome.exit} without a primary error diagnostic`);
      return { status: 500, failure: "compiler", result: { ...result, stderr: "Compiler job failed" } };
    case "failed":
      console.error("Playground compiler job failed:", outcome.cause);
      return { status: 500, result: { ...result, stderr: outcome.sandbox ? "Compiler sandbox failed" : "Compiler job failed" } };
  }
}

export async function compilerVersion(config: CompilerConfig) {
  return versionOf(sandbox(config));
}

async function versionOf(box: ReturnType<typeof sandbox>) {
  const version = await box.scratch(dir => box.invoke(dir, ["--version"]));
  if (version.kind === "failed") throw new Error("RJAI sandbox startup failed", { cause: version.cause });
  if (version.kind !== "exited") throw new Error(`RJAI sandbox startup failed: ${version.kind}`);
  const compilerVersion = version.stdout.toString().trim();
  if (version.exit !== 0 || !compilerVersion.startsWith("RJAI ")) {
    throw new Error(`RJAI sandbox startup failed: ${version.stderr.trim() || "version unavailable"}`);
  }
  return compilerVersion;
}

// A fresh guest compiles exactly one request. Version probes are separate jobs.
export async function compileOnce(config: CompilerConfig, input: CompileInput, signal?: AbortSignal): Promise<Job> {
  return launch(config)(input, signal);
}

function launch(config: CompilerConfig, box = sandbox(config)) {
  return async function compile(input: CompileInput, signal?: AbortSignal): Promise<Job> {
    const started = performance.now();
    let outcome: JobOutcome;
    try {
      outcome = signal?.aborted ? { kind: "cancelled" }
        : await box.scratch(dir => runJob(box, dir, input, signal));
    } catch (cause) {
      outcome = { kind: "failed", cause };
    }
    return settledJob(outcome, input, performance.now() - started, config.timeoutMs);
  };
}

export async function makeCompiler(config: CompilerConfig, trusted?: "trusted-site-examples") {
  const box = sandbox(config, trusted);
  return { compilerVersion: await versionOf(box), compile: launch(config, box) };
}
