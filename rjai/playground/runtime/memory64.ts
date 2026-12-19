/** Host for Jai wasm64 executables that own their memory. No WASI or DOM required. */

// Header followed by one memory (limits flag 0x04 = i64, zero initial pages).
const probe = Uint8Array.of(0, 97, 115, 109, 1, 0, 0, 0, 5, 3, 1, 4, 0);
export function wasmUnavailable(): string | undefined {
  try {
    if (globalThis.WebAssembly?.validate(probe)) return;
    if (globalThis.WebAssembly?.validate(probe.subarray(0, 8))) return "This browser lacks WebAssembly Memory64 support.";
  } catch { /* Browser policy may deny the probe itself. */ }
  return "WebAssembly is disabled or unavailable in this browser.";
}

export function supportsMemory64(): boolean {
  return !wasmUnavailable();
}

export interface RunOptions {
  /** Complete argv, including argv[0] if desired. Embedded NUL is unsupported. */
  args?: string[];
  /** Combined stdout and stderr byte budget, enforced before decoding. */
  maxOutputBytes?: number;
  /** Notification only: a break alone does not stop the program. */
  onDebugBreak?: () => void;
  /** Optional synchronous env.sleep_milliseconds host for animations. */
  sleepMilliseconds?: (milliseconds: number) => void;
  /** Non-blocking env.play_note host. MIDI key 24–96, duration 20–1000 ms. */
  playNote?: (pitch: number, milliseconds: number) => void;
  onStdout?: (chunk: string) => void;
  onStderr?: (chunk: string) => void;
}

export interface RunResult {
  exitCode: number;
  stdout: string;
  stderr: string;
  elapsedMs: number;
}

export class OutputLimitError extends RangeError {}
export class UnsupportedImport extends (globalThis.WebAssembly?.LinkError ?? Error) {}

class GuestExit {
  readonly status: number;
  constructor(status: number) { this.status = status; }
}

function guestBytes(memory: WebAssembly.Memory, count: bigint, address: bigint): Uint8Array<ArrayBuffer> {
  const buffer = memory.buffer as ArrayBuffer;
  if (typeof count !== "bigint" || typeof address !== "bigint" ||
      count < 0n || address < 0n || address + count > BigInt(buffer.byteLength)) {
    throw new RangeError("Invalid wasm64 byte range");
  }
  return new Uint8Array(buffer, Number(address), Number(count));
}

function writeArgv(memory: WebAssembly.Memory, exports: WebAssembly.Exports, args: string[]): bigint {
  if (args.length === 0) return 0n;
  if (args.length > 0x7fff_ffff) throw new RangeError("Too many command-line arguments");
  const encoder = new TextEncoder();
  const encoded = args.map(arg => {
    if (arg.includes("\0")) throw new TypeError("Command-line arguments cannot contain NUL");
    return encoder.encode(arg);
  });
  const vectorBytes = (args.length + 1) * 8;
  const size = encoded.reduce((total, arg) => total + arg.length + 1, vectorBytes);
  if (!Number.isSafeInteger(size)) throw new RangeError("Command-line arguments are too large");
  const alloc = exports.jai_runtime_default_allocator_proc;
  if (typeof alloc !== "function") throw new TypeError("The module has no argv allocator");
  // ALLOCATE is mode 0 (Preload.Allocator_Mode). Use the guest heap: freely
  // growing memory from JS would leave argv in pages the guest can allocate.
  const argv: bigint = alloc(0n, BigInt(size), 0n, 0n, 0n);
  if (argv === 0n) throw new RangeError("Could not allocate argv in guest memory");
  const bytes = guestBytes(memory, BigInt(size), argv);
  const vector = new DataView(bytes.buffer, bytes.byteOffset, vectorBytes);
  let offset = vectorBytes;
  for (const [index, arg] of encoded.entries()) {
    vector.setBigUint64(index * 8, argv + BigInt(offset), true);
    bytes.set(arg, offset);
    offset += arg.length;
    bytes[offset++] = 0;
  }
  vector.setBigUint64(args.length * 8, 0n, true);
  return argv;
}

function output(callback?: (chunk: string) => void) {
  const chunks: string[] = [];
  const decoder = new TextDecoder("utf-8", { ignoreBOM: true });
  function emit(text: string) {
    if (!text) return;
    chunks.push(text);
    callback?.(text);
  }
  return {
    write(bytes: Uint8Array<ArrayBuffer>) { emit(decoder.decode(bytes, { stream: true })); },
    finish() { emit(decoder.decode()); return chunks.join(""); },
  };
}

/** Capture one successful server build. Retain the returned object in the editor;
 * an explicit rebuild always makes a new request, even for identical source. */
export async function prepareJaiBuild(source: string, opt: "debug" | "release", wasm: Uint8Array<ArrayBuffer>) {
  const module = await WebAssembly.compile(wasm);
  return {
    matches(currentSource: string, currentOpt: "debug" | "release") {
      return source === currentSource && opt === currentOpt;
    },
    run(options?: RunOptions) { return runJaiWasm64(module, options); },
  };
}

/**
 * Instantiate and call main(argc: i32, argv: i64). A guest exit returns its
 * status. ABI errors, Wasm traps and callback exceptions reject the promise.
 * `main` runs synchronously; use a dedicated Worker to bound untrusted runs.
 */
export async function runJaiWasm64(wasm: Uint8Array | WebAssembly.Module, options: RunOptions = {}): Promise<RunResult> {
  const issue = wasmUnavailable();
  if (issue) throw new Error(issue);
  const started = performance.now();
  let remaining = options.maxOutputBytes ?? Infinity;
  const stdout = output(options.onStdout);
  const stderr = output(options.onStderr);
  const args = options.args?.slice() ?? [];
  let memory: WebAssembly.Memory | undefined;
  const env = {
    wasm_write_string(count: bigint, address: bigint, toStandardError: number) {
      if (!memory) throw new TypeError("The module wrote output before its memory was available");
      const bytes = guestBytes(memory, count, address);
      const stream = toStandardError ? stderr : stdout;
      if (bytes.byteLength > remaining) {
        stream.write(bytes.subarray(0, remaining));
        throw new OutputLimitError("Program output limit exceeded");
      }
      remaining -= bytes.byteLength;
      stream.write(bytes);
    },
    ...options.sleepMilliseconds && {
      sleep_milliseconds(ms: bigint) {
        if (ms > 0n) options.sleepMilliseconds!(Number(ms));
      },
    },
    ...options.playNote && {
      play_note(pitch: bigint, ms: bigint) {
        if (typeof pitch !== "bigint" || typeof ms !== "bigint") throw new TypeError("play_note expects two i64 arguments");
        if (pitch >= 24n && pitch <= 96n && ms >= 20n && ms <= 1000n) options.playNote!(Number(pitch), Number(ms));
      },
    },
    wasm_debug_break() {
      options.onDebugBreak?.();
    },
    exit(status: number) { throw new GuestExit(status); },
  };
  // Uint8Array can wrap shared memory, which the Wasm JS API does not accept.
  const compiled = wasm instanceof Uint8Array
    ? await WebAssembly.compile(wasm.buffer instanceof ArrayBuffer ? wasm as Uint8Array<ArrayBuffer> : wasm.slice())
    : wasm;
  for (const { module, name, kind } of WebAssembly.Module.imports(compiled)) {
    if (module !== "env" || kind !== "function" || !Object.hasOwn(env, name)) {
      throw new UnsupportedImport(`unsupported wasm64 import \`${module}.${name}\` (${kind})`);
    }
  }
  const { exports } = await WebAssembly.instantiate(compiled, { env });
  if (!(exports.memory instanceof WebAssembly.Memory) || typeof exports.main !== "function") {
    throw new TypeError("The module must export memory and main");
  }
  memory = exports.memory;
  // Unlike buffer identity or byte length, the JS grow ABI distinguishes i32 and i64 memory.
  const memory64 = memory as unknown as { grow(pages: bigint): bigint };
  try {
    if (typeof memory64.grow(0n) !== "bigint") throw new TypeError();
  } catch {
    throw new TypeError("The module must export Memory64 linear memory");
  }
  const argv = writeArgv(memory, exports, args);
  let exitCode: number;
  try {
    const result: unknown = exports.main(args.length, argv);
    if (typeof result !== "number" || (result | 0) !== result) {
      throw new TypeError("main must return an i32 exit code");
    }
    exitCode = result;
  } catch (error) {
    if (!(error instanceof GuestExit)) throw error;
    exitCode = error.status;
  }
  return { exitCode, stdout: stdout.finish(), stderr: stderr.finish(), elapsedMs: performance.now() - started };
}
