/** The gateway's only job authority: fixed local sockets, never a VMM control channel. */
import { createConnection } from "node:net";
import { join } from "node:path";
import { decodeAssembly } from "./assembly.ts";
import { artifactLength, asmLimit, boundedJSON, wasmLimit } from "./wire.ts";
import type { CompileInput, CompileResult, Diagnostic, Job, makeCompiler } from "./compile.ts";
import type { CompilerTimings } from "./timings.ts";

const metaLimit = 2 * 1024 * 1024;

export class StaleTemplate extends Error {}

// SIGALRM covers host execution. Allow another 2 s for the service watchdog,
// 1 s for forced stop and 1 s for scheduling after socket activation.
export const slotGraceMs = 4000;

function exchange(path: string, input: CompileInput | null, wallMs: number, signal?: AbortSignal, ready?: () => void) {
  return new Promise<Buffer>((resolve, reject) => {
    const request = Buffer.from(JSON.stringify(input));
    if (request.length > 385 * 1024 || signal?.aborted) return reject(new Error("Invalid job"));
    const socket = createConnection(path);
    // Half-close on cancellation, but keep the permit until the trusted host
    // finishes reaping its VMM and closes our read side. Never pipeline jobs.
    let failure: Error | undefined;
    function stop(error: Error) {
      if (failure) return;
      failure = error;
      socket.end();
    }
    const abort = () => stop(new Error("Job cancelled"));
    signal?.addEventListener("abort", abort, { once: true });
    // Activation has a separate bound. On a lost supervisor, quarantine this
    // path: do not hand the listener to another visitor without seeing EOF.
    function quarantine() { failure = new StaleTemplate(); socket.destroy(); }
    let timeout = setTimeout(quarantine, slotGraceMs);
    const header = Buffer.alloc(5);
    const parts: Buffer[] = [];
    let used = 0, expected = 0, received = 0;
    socket.on("close", () => {
      clearTimeout(timeout);
      signal?.removeEventListener("abort", abort);
      if (failure) reject(failure);
      else if (!socket.readableEnded || !expected || received !== expected) reject(new Error("Incomplete job"));
      else resolve(Buffer.concat(parts, received));
    });
    socket.on("error", error => { failure ??= error; });
    socket.once("connect", () => {
      if (failure) return;
      const length = Buffer.alloc(4);
      length.writeUInt32BE(request.length);
      socket.write(length);
      socket.write(request);
    });
    socket.on("data", chunk => {
      if (failure || !chunk.length) return;
      if (typeof chunk === "string") return stop(new Error("Nonbinary job"));
      let offset = 0;
      if (used < header.length) {
        offset = chunk.copy(header, used);
        if (!used) {
          if (header[0] !== 1) return stop(header[0] === 0 ? new StaleTemplate() : new Error("Invalid acknowledgment"));
          clearTimeout(timeout);
          timeout = setTimeout(quarantine, wallMs + slotGraceMs);
          ready?.();
        }
        used += offset;
        if (used < header.length) return;
        expected = header.readUInt32BE(1);
        const limit = input?.mode === "run" ? wasmLimit : input?.mode === "asm" ? asmLimit : 0;
        if (!expected || expected > (input ? metaLimit + limit : 1024)) return stop(new Error("Invalid job size"));
      }
      // Coalesce into bounded slabs only as bytes arrive. A claimed length or
      // a sequence of one-byte reads cannot reserve a full payload or a list of millions.
      if (received + chunk.length - offset > expected) return stop(new Error("Oversized job"));
      while (offset < chunk.length) {
        const within = received % 65536;
        if (!within) parts.push(Buffer.allocUnsafe(Math.min(65536, expected - received)));
        const count = chunk.copy(parts[parts.length - 1], within, offset);
        offset += count;
        received += count;
      }
    });
  });
}

function invalid(): never { throw new Error("Invalid guest reply"); }
function numeric(x: unknown): x is number { return typeof x === "number" && Number.isFinite(x) && x >= 0; }

function decodeCompilerTimings(value: unknown): CompilerTimings {
  if (!value || typeof value !== "object" || Array.isArray(value)) invalid();
  const rows = value as Record<string, unknown>;
  const { elapsed } = rows;
  if (!numeric(elapsed)) invalid();
  const timings: CompilerTimings = { elapsed };
  for (const phase of ["parse", "check", "comptimeVm", "codegen", "link"] as const) {
    const ms = rows[phase];
    if (ms === undefined) continue;
    if (!numeric(ms)) invalid();
    timings[phase] = ms;
  }
  return timings;
}

function diagnostic(d: Diagnostic) {
  return d && typeof d.message === "string" && Buffer.byteLength(d.message) <= 65536 &&
    typeof d.severity === "string" && d.severity.length <= 64 && typeof d.role === "string" && d.role.length <= 64 &&
    Number.isSafeInteger(d.report) && Number.isSafeInteger(d.group) && (d.label === undefined || (typeof d.label === "string" && Buffer.byteLength(d.label) <= 65536)) &&
    (d.code === null || (typeof d.code === "string" && d.code.length <= 256)) && (d.path === null || d.path === "main.jai" ||
      (typeof d.path === "string" && d.path.length <= 4096 && d.path.startsWith("modules/") && !d.path.includes(".."))) &&
    (d.range === null || (Number.isSafeInteger(d.range.start) && Number.isSafeInteger(d.range.end)));
}

// A legal reply has at most 1024 diagnostics, each with a single nested range.
function metadata(bytes: Uint8Array) { return boundedJSON(bytes, 16384); }

export function decodeReply(frame: Buffer, input: CompileInput): Job {
  const end = frame.indexOf(10);
  if (end < 0 || end >= metaLimit) invalid();
  const { status, body, failure }: { status: Job["status"]; body: CompileResult; failure?: unknown } = metadata(frame.subarray(0, end));
  if (![200, 500, 504].includes(status) || !body || !numeric(body.elapsedMs) || typeof body.stderr !== "string" || Buffer.byteLength(body.stderr) > 256 * 1024 ||
      !Array.isArray(body.diagnostics) || body.diagnostics.length > 1024 || !body.diagnostics.every(diagnostic) ||
      (body.compileMs !== undefined && !numeric(body.compileMs)) || (body.phasesMs !== undefined &&
      (!numeric(body.phasesMs.codegen) || !numeric(body.phasesMs.link)))) invalid();
  const result: CompileResult = {
    mode: input.mode, target: input.target, ok: body.ok, elapsedMs: body.elapsedMs, compileMs: body.compileMs, stderr: body.stderr,
    diagnostics: body.diagnostics.map(({ report, label, code, severity, message, group, role, path, range }) =>
      ({ report, label, code, severity, message, group, role, path, range: range && { start: range.start, end: range.end } })),
  };
  if (body.phasesMs) result.phasesMs = { codegen: body.phasesMs.codegen, link: body.phasesMs.link };
  if (body.compilerTimingsMs !== undefined) result.compilerTimingsMs = decodeCompilerTimings(body.compilerTimingsMs);
  if (body.limit) {
    const { kind } = body.limit;
    if (kind === "timeout" && numeric(body.limit.ms)) result.limit = { kind, ms: body.limit.ms };
    else if (kind !== "timeout" && ["bytes", "lines", "diagnostics"].includes(kind) && numeric(body.limit.max)) {
      result.limit = { kind, max: body.limit.max };
    } else invalid();
  }
  const bytes = frame.subarray(end + 1);
  if (bytes.length !== artifactLength(body, status, input)) invalid();
  if (body.ok && input.mode === "run") {
    if (!bytes.subarray(0, 8).equals(Buffer.from([0, 97, 115, 109, 1, 0, 0, 0]))) invalid();
    result.wasm = new Uint8Array(bytes.buffer as ArrayBuffer, bytes.byteOffset, bytes.byteLength);
    result.wasmBytes = bytes.length;
  } else if (body.ok && input.mode === "asm") {
    decodeAssembly(bytes, input.target, input.source);
    result.asm = new Uint8Array(bytes.buffer as ArrayBuffer, bytes.byteOffset, bytes.byteLength);
    result.asmBytes = bytes.length;
  }
  // Older guests omit the classification. Never infer it from guest text.
  if (failure !== undefined) {
    if (failure !== "compiler" || status !== 500 || body.limit !== undefined || result.diagnostics.length) invalid();
    return { status, result, failure };
  }
  return { status, result };
}

type Local = Awaited<ReturnType<typeof makeCompiler>>;
export interface Compiler {
  compilerVersion: string;
  readonly unavailable?: boolean;
  compile(input: CompileInput, signal?: AbortSignal, ready?: () => void): ReturnType<Local["compile"]>;
}

export async function makeSlots(directory: string, count: number, wallMs: number): Promise<Compiler> {
  const available = Array.from({ length: count }, (_, n) => join(directory, `${n}.sock`));
  // Fail closed on startup. A missing pool must never select local compilation.
  let unavailable = false;
  const versions = await Promise.all(available.map(async path => {
    const { compilerVersion } = metadata(await exchange(path, null, wallMs));
    if (typeof compilerVersion !== "string" || !compilerVersion.startsWith("RJAI ")) invalid();
    return compilerVersion;
  })).catch(error => {
    if (!(error instanceof StaleTemplate)) throw error;
    unavailable = true;
    return ["unavailable"];
  });
  if (new Set(versions).size !== 1) invalid();
  return {
    compilerVersion: versions[0],
    get unavailable() { return unavailable; },
    async compile(input, signal, ready) {
      if (unavailable) throw new StaleTemplate();
      const path = available.shift();
      if (!path) throw new Error("No free slot");
      try {
        return decodeReply(await exchange(path, input, wallMs, signal, ready), input);
      } catch (error) {
        if (error instanceof StaleTemplate) unavailable = true;
        throw error;
      } finally {
        available.push(path);
      }
    },
  };
}
