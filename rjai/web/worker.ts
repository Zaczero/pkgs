/** One guest per Worker. The page enforces wall time even during synchronous main. */
import type { Program } from "../playground/runtime/artifact.ts";
import { OutputLimitError, runJaiWasm64, UnsupportedImport } from "../playground/runtime/memory64.ts";

import { ScreenFull, Terminal, type Run } from "../playground/runtime/terminal.ts";
import { noteSender, type Note } from "./audio.ts";
import type { RunOutcome } from "./performance.ts";

export type Update = { runs: Run[] } | Note | { status: string; outcome: RunOutcome; detail?: string; runMs: number };
const maxOutputBytes = 1024 * 1024;

self.onmessage = async ({ data }: MessageEvent<Program>) => {
  const send = (update: Update) => self.postMessage(update);
  const screen = new Terminal();
  // Private to this Worker. No cross-origin isolation or sharing with the page.
  const clock = new Int32Array(new WebAssembly.Memory({ shared: true, initial: 1, maximum: 1 }).buffer);
  let dirty = false, debugBreak = false, report = false;
  let nextFrame = 0, animated = false;
  function flush() {
    if (!dirty) return;
    send({ runs: screen.snapshot() });
    dirty = false;
    nextFrame = performance.now() + 1000 / 30;
  }
  function write(text: string, stderr = false) {
    debugBreak = false;
    report = stderr;
    dirty = true;
    screen.write(text, stderr);
    // Stream ordinary prints even if main never sleeps or returns.
    if (text.includes("\x1b")) animated = true;
    if (!animated && performance.now() >= nextFrame) flush();
  }
  let end: Update;
  const started = performance.now();
  try {
    const { exitCode, elapsedMs } = await runJaiWasm64(data, {
      maxOutputBytes,
      onStdout: text => write(text),
      onStderr: text => write(text, true),
      playNote: noteSender(send),
      sleepMilliseconds(ms) {
        // Pace the producer, never publish a half-drawn animation frame.
        if (dirty) {
          Atomics.wait(clock, 0, 0, Math.max(0, nextFrame - performance.now()));
          flush();
        }
        Atomics.wait(clock, 0, 0, ms);
      },
      onDebugBreak: () => { debugBreak = true; },
    });
    end = { status: `Exit ${exitCode}`, outcome: exitCode === 0 ? "ok" : "nonzero_exit", runMs: elapsedMs };
  } catch (error) {
    const runMs = performance.now() - started;
    if (error instanceof ScreenFull) {
      end = { status: "Stopped · 65,536-character screen limit", outcome: "output_limit", runMs };
    } else if (error instanceof OutputLimitError) {
      end = { status: `Stopped · ${maxOutputBytes.toLocaleString("en-US")}-byte output limit`, outcome: "output_limit", runMs };
    } else if (error instanceof UnsupportedImport) {
      end = { status: "Cannot start program", outcome: "unsupported", runMs,
        detail: `Playground: ${error.message}\nUse a wasm64 host that provides this import` };
    } else if (debugBreak && report && error instanceof WebAssembly.RuntimeError && /unreachable/i.test(error.message)) {
      // A fatal Jai check already wrote its report before the debugger hook.
      end = { status: "Runtime error", outcome: "runtime_error", runMs };
    } else {
      end = { status: "Runtime error", outcome: "runtime_error", runMs, detail: error instanceof Error ? error.message : String(error) };
    }
  }
  flush();
  send(end);
};
