/** Embedded playground: highlighted editor, compile requests and guest execution in a Worker. */
import { readArtifact, type Program } from "../playground/runtime/artifact.ts";
import { isAssemblyTarget } from "../playground/wire.ts";
import { wasmUnavailable } from "../playground/runtime/memory64.ts";

import type { startAudio } from "./audio.ts";
import { selectPlatform } from "./platform.ts";
import { selectArchive } from "./downloads.ts";
import { installReporting } from "./reporting.ts";
import type { Outcome, PlaygroundAction } from "./performance.ts";
import type { DiagnosticMark } from "./diagnostics.ts";
import { installEditing } from "./editor.ts";
import { highlight, lineNumbers } from "./highlight.ts";
import type { Update } from "./worker.ts";
import type { Entry, Example } from "./prebuild.ts";
import type { BrowserResult } from "../playground/runtime/compile.ts";
import type { CompileInput } from "../playground/compile.ts";

declare const __COMPILE_URL__: string;
declare const __REPORTING__: Parameters<typeof installReporting>[0];
const reporting = installReporting(__REPORTING__, window);
selectPlatform();

const byId = <T extends HTMLElement = HTMLElement>(id: string) => document.getElementById(id) as T;
selectArchive(byId("download"));
const editor = byId<HTMLTextAreaElement>("source");
const numbers = byId("numbers");
const paint = byId("paint").firstElementChild as HTMLElement;
const picker = byId<HTMLSelectElement>("examples");
const examples: Entry[] = JSON.parse(picker.dataset.examples!);
const run = byId<HTMLButtonElement>("run");
const viewOutput = byId<HTMLButtonElement>("view-output");
const viewAsm = byId<HTMLButtonElement>("view-asm");
const target = byId<HTMLSelectElement>("target");
const bands = byId("bands");
const listing = byId("listing");
const opt = byId<HTMLSelectElement>("opt");
const status = byId("status");
const metrics = byId("metrics");
const split = byId("split");
const output = byId("output");
// Queue wait plus compiler timeout at the service's defaults, with a margin for the round trip.
const replyDeadlineMs = 65_000;
const drafts = new Map<string, string>();
const idleMs = 2000;
let active: { controller: AbortController; action?: PlaygroundAction } | undefined;
let debounce: ReturnType<typeof setTimeout> | undefined;
let busyUntil = 0;
let composing = false;
let lineCount = 0;
let hasDiagnosticMarks = false;
let savedAssembly: { clear?: () => void; metrics: Node[] } | undefined;
let savedOutput: { status: string; metrics: Node[] } | undefined;
let runProfile: string | undefined;

function pane() {
  return listing.hidden ? output : listing;
}

/** Each request owns its callbacks, including delayed starts, retries, audio and the Worker. */
function cancel(outcome: Outcome = "cancelled", runMs?: number) {
  clearTimeout(debounce);
  debounce = undefined;
  active?.controller.abort();
  active?.action?.finish(outcome, runMs);
  active = undefined;
  run.textContent = "Run";
  run.classList.remove("stop");
}

/** Keep just the current listing, including its scroll position, across view switches. */
function discardAssembly() {
  savedAssembly?.clear?.();
  savedAssembly = undefined;
  if (listing.hidden && listing.hasChildNodes()) listing.replaceChildren();
}

function show(state: string, text = "") {
  const panel = pane();
  panel.classList.remove("previous");
  panel.textContent = text;
  panel.scrollTop = panel.scrollLeft = 0;
  status.textContent = state;
  metrics.replaceChildren();
}

/** Leave the previous result in place during edits, without active links or colors. */
function pending(state: string) {
  const panel = pane();
  if (panel.hasChildNodes() && !panel.classList.contains("previous")) {
    panel.classList.add("previous");
    panel.querySelector(".log")?.setAttribute("inert", "");
  }
  status.textContent = state;
  metrics.replaceChildren();
}

function finish(state: string, outcome: Outcome, text?: string, runMs?: number) {
  if (text === undefined) status.textContent = state;
  else show(state, text);
  cancel(outcome, runMs);
}

const duration = (ms: number) => ms < 1 ? "<1 ms" : ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`;

function appendTiming(list: Element, label: string, ms: number) {
  const term = document.createElement("dt");
  const value = document.createElement("dd");
  term.textContent = label;
  const time = document.createElement("span");
  time.textContent = duration(ms);
  value.append(time);
  list.append(term, value);
  return value;
}

// Keep each clock with its owner. Worker spans can overlap; none is a remainder.
function showTimings(result: BrowserResult, prebuilt: boolean, requestMs: number) {
  const details = document.createElement("details");
  const summary = document.createElement("summary");
  summary.textContent = "Timings";
  const panel = document.createElement("div");
  details.append(summary, panel);
  const browserTimes = document.createElement("dl");
  panel.append(browserTimes);
  const total = appendTiming(browserTimes, prebuilt ? "Asset load" : "Request", requestMs);
  const measured = result.compilerTimingsMs;
  if (prebuilt) metrics.append("Prebuilt");
  else {
    // The browser waits through admission and response decoding. The sandbox
    // invocation contains the compiler; neither duration measures overhead.
    function nested(parent: Element, label: string, ms?: number) {
      if (ms === undefined || !Number.isFinite(ms) || ms < 0) return parent;
      const list = document.createElement("dl");
      parent.append(list);
      return appendTiming(list, label, ms);
    }
    const server = result.compileMs === undefined ? nested(total, "Active job", result.elapsedMs)
      : nested(total, "Sandbox", result.compileMs);
    nested(server, "Compiler", measured?.elapsed);
  }

  const phases = measured ?? result.phasesMs;
  const workers = document.createElement("dl");
  for (const [label, ms] of [["Parse", measured?.parse], ["Check", measured?.check], ["Compile-time VM", measured?.comptimeVm],
    ["Codegen", phases?.codegen], ["Link", phases?.link]] as const) {
    if (ms !== undefined && Number.isFinite(ms) && ms >= 0) appendTiming(workers, label, ms);
  }
  if (workers.childElementCount) {
    const heading = document.createElement("strong");
    heading.textContent = prebuilt ? "Recorded compilation" : "Compilation";
    panel.append(heading, workers);
  }
  if (result.wasmBytes !== undefined) {
    const bytes = result.wasmBytes;
    metrics.append(`${prebuilt ? " · " : ""}${bytes < 1024 ? `${bytes} B` : `${Math.round(bytes / 1024)} KiB`}`);
  }
  metrics.append(details);
  return browserTimes;
}

function closeTimings() {
  const details = metrics.querySelector("details");
  if (details) details.open = false;
}
document.addEventListener("pointerdown", event => {
  if (!metrics.contains(event.target as Node)) closeTimings();
});
document.addEventListener("keydown", event => {
  if (event.key === "Escape") closeTimings();
});

async function openAudio(signal: AbortSignal) {
  // Acquire on the gesture, not after a network round trip. Load synthesis in parallel with the build.
  try {
    const context = new AudioContext();
    signal.addEventListener("abort", () => { void context.close(); }, { once: true });
    void context.resume().catch(() => {});
    const { startAudio } = await import("./audio.ts");
    if (!signal.aborted) return startAudio(context, signal);
  } catch { /* Missing audio must not prevent execution. */ }
}

function execute(wasm: Program, signal: AbortSignal, browserTimes: Element, play?: ReturnType<typeof startAudio>) {
  const worker = new Worker(new URL("./worker.ts", import.meta.url), { type: "module" });
  const screen = document.createElement("span");
  screen.className = "screen";
  const timer = setTimeout(() => {
    if (!signal.aborted) finish("Stopped · 30 s limit", "timeout");
  }, 30_000);
  signal.addEventListener("abort", () => {
    clearTimeout(timer);
    worker.terminate();
  });
  status.textContent = "Running…";
  worker.onerror = () => {
    if (!signal.aborted) finish("Could not start the browser runtime", "worker_error");
  };
  worker.onmessage = ({ data }: MessageEvent<Update>) => {
    if (signal.aborted) return;
    if ("pitch" in data) return play?.(data.pitch, data.ms);
    if ("runs" in data) {
      if (!screen.isConnected) output.append(screen);
      screen.replaceChildren(...data.runs.map(({ color, text }) => {
        if (!color) return text;
        const span = document.createElement("span");
        span.className = color < 0 ? "stderr" : `ansi${color}`;
        span.textContent = text;
        return span;
      }));
    } else {
      if (data.detail) output.append(output.textContent ? "\n" : "", data.detail);
      else if (!output.textContent) {
        // What Zork answers to "hello, sailor".
        const quiet = document.createElement("span");
        quiet.className = "none";
        quiet.textContent = "Nothing happens here.";
        output.append(quiet);
      }
      if (data.outcome === "ok" || data.outcome === "nonzero_exit") appendTiming(browserTimes, "Wasm runtime", data.runMs);
      finish(data.status, data.outcome, undefined, data.runMs);
    }
  };
  worker.postMessage(wasm, wasm instanceof Uint8Array ? [wasm.buffer] : []);
}

// Run already has a button. A failed background request should not require a dummy edit.
function unavailable(state: string, outcome: Outcome, detail?: string) {
  const running = run.classList.contains("stop");
  finish(state, outcome, detail);
  if (running) return;
  const retry = document.createElement("button");
  retry.textContent = "Retry";
  retry.onclick = () => {
    (editor.disabled ? picker : listing.hidden ? viewOutput : viewAsm).focus({ preventScroll: true });
    if (editor.disabled) void selectExample();
    else refresh();
  };
  status.append(" ", retry);
}

/** Explain a request the service refused or a job it could not finish. */
function reject(code: number, body: any, headers: Headers) {
  const limit = body?.limit;
  const count = (n: number) => n.toLocaleString("en-US");
  if (code === 413) {
    if (limit?.kind === "source" && Number.isSafeInteger(limit.bytes) && Number.isSafeInteger(limit.max)) {
      return finish("Source too large", "invalid", `${count(limit.bytes)} UTF-8 bytes; limit ${count(limit.max)}`);
    }
    return finish("Request too large (413)", "invalid", "Send a smaller example");
  }
  if (code === 504 && limit?.kind === "timeout" && Number.isSafeInteger(limit.ms)) {
    return finish(`Compiler timed out after ${limit.ms / 1000} s`, "timeout", "Check for loops in `#run` or reduce compile-time work");
  }
  if (code === 500 && Number.isSafeInteger(limit?.max) && ["bytes", "lines", "diagnostics"].includes(limit.kind)) {
    return finish("Compiler output limit reached", "output_limit", `Limit: ${count(limit.max)} ${limit.kind}\nReduce \`#run\` output or fix earlier errors first`);
  }
  void reporting?.compilerFailure(code, headers, active?.action);
  unavailable(`Compiler unavailable (${code})`, code === 408 || code === 504 ? "timeout" : code < 500 ? "invalid" : "unavailable");
}

async function request(input: CompileInput, signal: AbortSignal, action?: PlaygroundAction) {
  const { compileRequest, readCompile } = await import("../playground/runtime/compile.ts");
  const init = await compileRequest(input);
  // Cancelling a check can overlap briefly with the new request at the server.
  // Retry one refused admission, never an accepted build or a network failure.
  for (let attempt = 0; !signal.aborted; attempt++) {
    const delay = busyUntil - Date.now();
    if (attempt || delay > 0) action?.backoff();
    if (delay > 0) {
      status.textContent = `Busy · retrying in ${Math.ceil(delay / 1000)} s`;
      await new Promise<void>(resolve => {
        const timer = setTimeout(resolve, delay);
        signal.addEventListener("abort", () => { clearTimeout(timer); resolve(); }, { once: true });
      });
      if (signal.aborted) return;
    }
    action?.fetch("api");
    const response = await fetch(__COMPILE_URL__, { ...init, signal, credentials: "omit", redirect: "error" });
    if (signal.aborted) return;
    action?.headers(response);
    const done = response.ok ? await readCompile(response, event => {
      if (!signal.aborted) status.textContent = event.state === "queued" ? `Queued · position ${event.position}` :
        input.mode === "check" ? "Checking…" : "Compiling…";
    }, input, true) : { status: response.status, body: await response.json().catch(() => null),
      retryAfter: Number(response.headers.get("Retry-After")) };
    if (signal.aborted) return;
    action?.received(done.status);
    if (done.status === 200) return done.body as BrowserResult;
    if (done.status !== 429) return reject(done.status, done.body, response.headers);
    const seconds = Number.isSafeInteger(done.retryAfter) && done.retryAfter! > 0 ? done.retryAfter! : 2;
    busyUntil = Date.now() + seconds * 1000;
    if (attempt || seconds >= replyDeadlineMs / 1000) return unavailable("Busy", "busy", `Please try again in ${seconds} s.`);
  }
}

async function compile(mode: CompileInput["mode"]) {
  if (editor.disabled || (issue && mode === "run")) return;
  cancel();
  const source = editor.value;
  const { example } = examples[picker.selectedIndex];
  const profile = opt.value === "release" ? "release" : "debug";
  const input: CompileInput = mode === "asm" ? { source, mode, opt: profile,
    target: isAssemblyTarget(target.value) ? target.value : "linux-x64" } : { source, mode, opt: profile };
  const asset = mode !== "check" && source === example?.source ? example.builds?.[input.target ?? "run"]?.[profile] : undefined;
  const action = reporting?.start(input, !!asset);
  active = { controller: new AbortController(), action };
  const { signal } = active.controller;
  const state = asset ? "Loading…" : "Sending…";
  if (mode === "run") {
    runProfile = profile;
    run.textContent = "Stop";
    run.classList.add("stop");
    show(state);
  } else pending(state);
  const timer = setTimeout(() => {
    if (!signal.aborted) unavailable(`No compiler reply after ${replyDeadlineMs / 1000} s`, "timeout");
  }, replyDeadlineMs);
  try {
    // Acquire audio on the Run gesture, never on a background check or an assembly request.
    const audio = mode === "run" && (!asset || example?.audio) ? openAudio(signal) : undefined;
    const started = performance.now();
    let prebuilt: BrowserResult | undefined;
    if (asset) {
      action?.fetch("prebuilt");
      const response = await fetch(asset.url, { signal });
      if (signal.aborted) return;
      action?.headers(response);
      if (response.ok) {
        if (!response.body) throw Error("Missing example");
        const reader = response.body.getReader();
        try {
          const first = new Uint8Array();
          const length = mode === "run" ? asset.build.wasmBytes : asset.build.asmBytes;
          if (length === undefined) throw Error("Missing example length");
          prebuilt = mode === "run"
            ? { ...asset.build, wasm: await readArtifact(reader, length, first, true) }
            : { ...asset.build, asm: await readArtifact(reader, length, first, false) };
        } catch (error) {
          await reader.cancel().catch(() => undefined);
          throw error;
        } finally {
          reader.releaseLock();
        }
      } else {
        // A stale tab may outlive its static asset after a new deployment.
        await response.body?.cancel();
      }
      if (signal.aborted) return;
      action?.received(response.status);
    }
    const result = prebuilt ?? await request(input, signal, action);
    if (!result || signal.aborted) return;
    const requestMs = performance.now() - started;
    const diagnostics = result.diagnostics.length ? import("./diagnostics.ts") : undefined;
    const assembly = input.mode === "asm" && result.ok ? import("./listing.ts") : undefined;
    const [report, view] = await Promise.all([diagnostics, assembly]);
    if (signal.aborted) return;
    if (editor.value !== source) return cancel();
    action?.render(requestMs, result.wasmBytes ?? result.asmBytes);
    const panel = pane();
    show("");
    let marks: DiagnosticMark[] = [];
    const log = report || result.stderr;
    if (log) {
      const messages = document.createElement("span");
      messages.className = "log";
      if (report) marks = report.renderDiagnostics(messages, editor, result.diagnostics);
      if (result.stderr) messages.append(report ? "\n\n" : "", "Compiler\n", result.stderr);
      panel.append(messages);
    }
    if (hasDiagnosticMarks || marks.length) repaint(marks);
    const browserTimes = showTimings(result, !!prebuilt, requestMs);
    if (!result.ok) return finish(mode === "check" ? "Check failed" : "Compile failed", "diagnostics");
    if (mode === "check") return finish("Check passed", "ok");
    if (view && input.mode === "asm") {
      const clear = view.renderListing(listing, editor, bands, result.asm!, input.target, source);
      savedAssembly = { clear, metrics: Array.from(metrics.childNodes) };
      return finish("Ready", "ok");
    }
    if (!result.wasm) return finish("Missing compiler output", "request_error");
    if (log) output.append("\n\nProgram\n");
    action?.rendered();
    const play = await audio;
    if (signal.aborted) return;
    action?.execute();
    try { execute(result.wasm, signal, browserTimes, play); }
    catch { unavailable("Request failed", "worker_error"); }
  } catch (error) {
    if (signal.aborted) return;
    if (globalThis.WebAssembly?.CompileError && error instanceof WebAssembly.CompileError) return finish("Runtime error", "runtime_error", error.message);
    unavailable("Request failed", "request_error");
  } finally {
    clearTimeout(timer);
  }
}

/** Redraw the source overlay. Repainting an edit drops marks from the old text. */
function repaint(marks: readonly DiagnosticMark[] = []) {
  hasDiagnosticMarks = marks.length > 0;
  const source = editor.value;
  const lines = source.split("\n").length;
  if (lineCount !== lines) {
    lineCount = lines;
    numbers.textContent = lineNumbers(lines);
  }
  const fragment = document.createDocumentFragment();
  highlight(source, (text, kind, severity) => {
    if (!kind && !severity) return fragment.append(text);
    const span = document.createElement("span");
    if (kind) span.className = kind;
    if (severity) span.dataset.severity = severity;
    span.textContent = text;
    fragment.append(span);
  }, marks);
  paint.replaceChildren(fragment);
  scroll();
}

function scroll() {
  numbers.scrollTop = editor.scrollTop;
  bands.style.transform = `translateY(${-editor.scrollTop}px)`;
  paint.style.transform = `translate(${-editor.scrollLeft}px, ${-editor.scrollTop}px)`;
}

/** Refresh one view. Unedited Output never needs the server, or starts a program on its own. */
function refresh(delay = 0) {
  // Selecting an example owns the fetch until its editor is enabled.
  if (editor.disabled) return;
  cancel();
  if (listing.hidden) runProfile = undefined;
  if (listing.hidden && !drafts.has(picker.value)) {
    const preview = examples[picker.selectedIndex].preview;
    if (preview !== undefined) showRecording(preview);
    else if (issue) void recorded();
    else show("Ready");
    return;
  }
  if (composing) return pending("Editing");
  if (!editor.value.trim()) return show("Ready");
  const start = () => compile(listing.hidden ? "check" : "asm");
  if (delay) {
    pending("Edited");
    debounce = setTimeout(start, delay);
  } else void start();
}

/** An obsolete Run result cannot stand in for source feedback. */
function restoreSourceOutput() {
  show("");
  refresh(idleMs);
}

function changeView(assembly: boolean) {
  if (assembly === !listing.hidden) return;
  closeTimings();
  if (assembly) {
    savedOutput = active || debounce || status.childElementCount ? undefined :
      { status: status.textContent, metrics: Array.from(metrics.childNodes) };
  }
  cancel();
  listing.hidden = target.hidden = bands.hidden = !assembly;
  output.hidden = assembly;
  viewAsm.ariaPressed = String(assembly);
  viewOutput.ariaPressed = String(!assembly);
}

function runProgram() {
  if (issue || editor.disabled || composing) return;
  changeView(false);
  void compile("run");
}

async function selectExample() {
  cancel();
  savedOutput = undefined;
  discardAssembly();
  composing = false;
  if (hasDiagnosticMarks) repaint();
  show("Loading…");
  const entry = examples[picker.selectedIndex];
  const { id } = entry;
  if (!entry.example) {
    editor.disabled = run.disabled = viewOutput.disabled = viewAsm.disabled = target.disabled = opt.disabled = true;
    active = { controller: new AbortController() };
    const { signal } = active.controller;
    try {
      const response = await fetch(entry.url!, { signal });
      if (!response.ok) throw Error("Missing example");
      const example = await response.json() as Example;
      if (signal.aborted) return;
      entry.example = example;
    } catch {
      if (!signal.aborted) unavailable("Could not load example", "request_error", "Choose another example or retry.");
      return;
    }
  }
  editor.disabled = run.disabled = viewOutput.disabled = viewAsm.disabled = target.disabled = opt.disabled = false;
  editor.value = drafts.get(id) ?? entry.example.source;
  editor.setSelectionRange(0, 0);
  editor.scrollTop = editor.scrollLeft = 0;
  repaint();
  refresh();
}

function showRecording(text: string) {
  show(issue ? "Recorded · Exit 0" : "Ready");
  const screen = document.createElement("span");
  screen.className = "screen";
  screen.textContent = text;
  output.append(screen);
}

async function recorded() {
  show("Loading…");
  active = { controller: new AbortController() };
  const { signal } = active.controller;
  try {
    const { expectedStdout } = await import("../playground/tests/fixtures.ts");
    if (signal.aborted) return;
    cancel();
    showRecording(expectedStdout[picker.value]);
  } catch {
    if (!signal.aborted) unavailable("Could not load recorded output", "request_error");
  }
}

const panes = split.parentElement!;
function resize(percent: number) {
  const width = Math.max(Number(split.ariaValueMin), Math.min(Number(split.ariaValueMax), percent));
  panes.style.setProperty("--split", `${width}%`);
  split.ariaValueNow = String(Math.round(width));
}
let offset = 0;
split.onpointerdown = event => {
  if (!event.isPrimary || event.button !== 0) return;
  const rect = split.getBoundingClientRect();
  offset = event.clientX - rect.x - rect.width / 2;
  split.setPointerCapture(event.pointerId);
};
split.onpointermove = event => {
  if (!split.hasPointerCapture(event.pointerId)) return;
  const rect = panes.getBoundingClientRect();
  resize(100 * (event.clientX - offset - rect.x) / rect.width);
};
split.onkeydown = event => {
  const current = Number(split.ariaValueNow);
  switch (event.key) {
    case "ArrowLeft": resize(current - 2); break;
    case "ArrowRight": resize(current + 2); break;
    case "Home": resize(0); break;
    case "End": resize(100); break;
    default: return;
  }
  event.preventDefault();
};

// Heights are in rem, so the separator's value survives text zoom.
const grow = byId("grow");
function heighten(rem: number) {
  const height = Math.max(Number(grow.ariaValueMin), Math.min(Number(grow.ariaValueMax), rem));
  panes.style.setProperty("--height", `${height}rem`);
  grow.ariaValueNow = String(Math.round(height));
}
const remPx = () => parseFloat(getComputedStyle(document.documentElement).fontSize);
grow.onpointerdown = event => {
  if (!event.isPrimary || event.button !== 0) return;
  offset = event.clientY - panes.getBoundingClientRect().bottom;
  grow.setPointerCapture(event.pointerId);
};
grow.onpointermove = event => {
  if (!grow.hasPointerCapture(event.pointerId)) return;
  heighten((event.clientY - offset - panes.getBoundingClientRect().top) / remPx());
};
grow.onkeydown = event => {
  const current = panes.getBoundingClientRect().height / remPx();
  switch (event.key) {
    case "ArrowUp": heighten(current - 1.5); break;
    case "ArrowDown": heighten(current + 1.5); break;
    case "Home": heighten(0); break;
    case "End": heighten(Infinity); break;
    default: return;
  }
  event.preventDefault();
};

picker.onchange = selectExample;
editor.onscroll = scroll;
editor.addEventListener("compositionstart", () => {
  if (editor.disabled) return;
  composing = true;
  discardAssembly();
  cancel();
  pending("Editing");
});
editor.addEventListener("compositionend", () => { composing = false; refresh(idleMs); });
editor.oninput = () => {
  if (editor.disabled) return;
  savedOutput = undefined;
  discardAssembly();
  if (editor.value === examples[picker.selectedIndex].example!.source) drafts.delete(picker.value);
  else drafts.set(picker.value, editor.value);
  repaint();
  refresh(idleMs);
};
viewAsm.onclick = () => {
  if (!listing.hidden) return;
  changeView(true);
  if (savedAssembly) {
    status.textContent = "Ready";
    metrics.replaceChildren(...savedAssembly.metrics);
  } else refresh();
};
viewOutput.onclick = () => {
  if (listing.hidden) return;
  changeView(false);
  if (savedOutput) {
    if (runProfile && runProfile !== opt.value) return restoreSourceOutput();
    status.textContent = savedOutput.status;
    metrics.replaceChildren(...savedOutput.metrics);
  } else {
    show("");
    refresh();
  }
};
target.onchange = () => {
  discardAssembly();
  refresh();
};
opt.onchange = () => {
  // Check has no optimization setting. Leave its timer, request or diagnostics intact.
  discardAssembly();
  if (!listing.hidden) return refresh();
  if (runProfile) restoreSourceOutput();
};
run.onclick = () => run.classList.contains("stop") ? finish("Stopped", "stopped") : runProgram();
installEditing(editor);
editor.onkeydown = event => {
  if (event.key === "Enter" && (event.ctrlKey || event.metaKey) && !event.isComposing && event.keyCode !== 229) {
    event.preventDefault();
    if (!event.repeat) runProgram();
  }
};
// Enhance the rendered example in place. Don't clear it or enter the loading state.
const issue = wasmUnavailable();
editor.readOnly = false;
if (issue) {
  run.hidden = true;
  status.textContent = "Recorded · Exit 0";
  const notice = document.createElement("p");
  notice.id = "runtime-notice";
  notice.setAttribute("role", "status");
  byId("bench").before(notice);
  notice.textContent = `Run unavailable: ${issue}`;
  editor.setAttribute("aria-describedby", `editing ${notice.id}`);
}
byId("bench").querySelectorAll<HTMLElement>("[inert]").forEach(control => control.inert = false);
reporting?.editorReady(!issue);
