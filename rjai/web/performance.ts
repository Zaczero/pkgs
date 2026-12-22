/** Browser clocks only. Neither compiler reports nor recorded example timings belong here. */
import type { Event } from "@sentry/browser";
import type { CompileInput } from "../playground/compile.ts";

type Send = (event: Event) => Promise<void>;
type Span = NonNullable<Event["spans"]>[number];
type TimedSpan = Pick<Span, "op" | "description" | "data" | "span_id"> & { startMs: number; endMs?: number; status?: string };
const id = () => crypto.randomUUID().replaceAll("-", "");
const spanId = () => id().slice(-16);
const timestamp = (clock: Performance, ms: number) => (clock.timeOrigin + ms) / 1000;
const milliseconds = (value: number) => ({ value, unit: "millisecond" });

/** Read response-only correlation, never add request headers or trust arbitrary header values. */
export function gatewayTrace(headers: Headers) {
  const trace_id = headers.get("X-RJAI-Trace");
  if (!trace_id || !/^(?!0{32})[a-f0-9]{32}$/.test(trace_id)) return;
  const client = headers.get("X-RJAI-Client-Span");
  return { trace_id, span_id: client && /^(?!0{16})[a-f0-9]{16}$/.test(client) ? client : spanId() };
}

/** Capture readiness at enhancement; defer SDK loading until after the page loads. */
export function editorReady(page: Window, send: Send, wasm: boolean) {
  const { document, performance } = page;
  const ready = performance.now();
  // Hidden tabs can defer paint indefinitely. Include visibility history from
  // before the page module ran when the browser records it.
  if (document.hidden || (globalThis.PerformanceObserver?.supportedEntryTypes?.includes("visibility-state") &&
    performance.getEntriesByType("visibility-state").some(entry => entry.name === "hidden"))) return;
  let background = false;
  const hidden = () => { background = true; };
  document.addEventListener("visibilitychange", hidden, { once: true });
  function reportPage() {
    document.removeEventListener("visibilitychange", hidden);
    if (background || document.hidden) return;
    const [navigation] = performance.getEntriesByType("navigation") as PerformanceNavigationTiming[];
    const [paint] = performance.getEntriesByName("first-contentful-paint", "paint");
    const measurements: Event["measurements"] = { editor_ready: milliseconds(ready) };
    if (navigation?.responseStart > 0) measurements.ttfb = milliseconds(navigation.responseStart);
    if (paint) measurements.fcp = milliseconds(paint.startTime);
    const loaded = Math.max(ready, navigation?.loadEventEnd || 0, paint?.startTime ?? 0);
    void send({
      type: "transaction", transaction: "Playground", transaction_info: { source: "custom" },
      start_timestamp: timestamp(performance, 0), timestamp: timestamp(performance, loaded), measurements,
      tags: { wasm: wasm ? "available" : "unavailable" },
      contexts: { trace: { trace_id: id(), span_id: spanId(), op: "pageload", status: "ok", origin: "manual" } },
    });
  }
  const schedule = () => page.setTimeout(reportPage, 0);
  if (document.readyState === "complete") schedule();
  else page.addEventListener("load", schedule, { once: true });
}

export type RunOutcome = "ok" | "nonzero_exit" | "output_limit" | "unsupported" | "runtime_error";
export type Outcome = RunOutcome | "worker_error" | "cancelled" | "stopped" | "timeout" | "diagnostics" |
  "busy" | "invalid" | "unavailable" | "request_error";

// A diagnostic or guest exit is a delivered result, not a broken website.
function status(outcome: Outcome) {
  switch (outcome) {
    case "ok": case "diagnostics": case "nonzero_exit": return "ok";
    case "cancelled": case "stopped": return "cancelled";
    case "timeout": return "deadline_exceeded";
    case "busy": case "output_limit": return "resource_exhausted";
    case "unsupported": case "invalid": return "invalid_argument";
    case "unavailable": return "unavailable";
    default: return "internal_error";
  }
}

const names = { check: "Playground Check", run: "Playground Run", asm: "Playground Assembly" };

/** One accepted UI action. Keep attempt clocks local until the final response chooses the trace. */
export class PlaygroundAction {
  private started: number;
  private readonly tags;
  private attempts = 0;
  private responseTrace?: ReturnType<typeof gatewayTrace>;
  private parent?: { trace_id: string; span_id: string };
  private spans: TimedSpan[] = [];
  private measurements: NonNullable<Event["measurements"]> = {};

  constructor(private readonly send: Send, private readonly clock: Performance, { mode, opt, target }: CompileInput, prebuilt: boolean) {
    this.started = clock.now();
    this.tags = { mode, opt, target: target ?? "wasm64", build_path: prebuilt ? "prebuilt" : "api" };
  }

  private begin(op: string, description: string, data: Span["data"] = {}) {
    this.close("ok");
    this.spans.push({ op, description, data, span_id: spanId(), startMs: this.clock.now() });
  }

  private close(status?: string) {
    const span = this.spans.at(-1);
    if (span && span.endMs === undefined) {
      span.endMs = this.clock.now();
      span.status = status;
    }
  }

  backoff() {
    // The refused request belongs to a different server trace. Retain the time
    // we spent, but not its IDs, even if cancelled before the next response.
    this.responseTrace = undefined;
    this.begin("retry.wait", "Wait for admission");
  }

  fetch(kind: "api" | "prebuilt") {
    // Relay can't infer an HTTP domain from a relative route. Use only our
    // two public destinations, never a document, artifact or response URL.
    if (kind === "prebuilt") {
      this.begin("http.client", "GET prebuilt artifact", {
        "http.request.method": "GET", "url.scheme": "https", "server.address": "rjai.monicz.dev",
      });
    } else {
      this.begin("http.client", "POST /api/compile", {
        "http.request.method": "POST", "url.scheme": "https", "server.address": "rjai-api.monicz.dev", attempt: ++this.attempts,
      });
    }
  }

  headers(response: Response) {
    const span = this.spans.at(-1)!;
    span.data["http.response.status_code"] = response.status;
    span.data.headers_ms = this.clock.now() - span.startMs;
    if (span.data.attempt) this.responseTrace = gatewayTrace(response.headers) ?? { trace_id: id(), span_id: span.span_id };
  }

  /** Error events should point to the exact HTTP span even on a legacy gateway. */
  get httpTrace() { return this.responseTrace; }

  /** Accepted streams can return a non-200 result inside HTTP 200. */
  received(code: number) {
    const { data } = this.spans.at(-1)!;
    if (Number.isInteger(code) && code >= 100 && code < 600) data.result_status = code;
    if (code >= 200 && code < 300) return this.close("ok");
    if (!data.attempt) {
      this.tags.build_path = "fallback";
      return this.close(code === 404 ? "not_found" : "unavailable");
    }
    // Close the clock now. Only refused admissions can be retried; every
    // other rejection takes its status from the UI's final classification.
    this.close(code === 429 ? "resource_exhausted" : undefined);
  }

  render(requestMs: number, bytes?: number) {
    this.measurements.browser_wait = milliseconds(requestMs);
    if (bytes !== undefined && Number.isSafeInteger(bytes) && bytes > 0) this.measurements.artifact_bytes = { value: bytes, unit: "byte" };
    this.begin("ui.render", "Render result");
  }

  rendered() { this.close("ok"); }

  /** Dispatch Run now: a slow, stopped or trapping guest must not skew build latency or outcome. */
  execute() {
    this.parent = this.finish("ok");
    this.started = this.clock.now();
    this.spans = [];
    this.measurements = {};
    this.begin("wasm.run", "Run browser Worker");
  }

  finish(outcome: Outcome, runMs?: number) {
    const result = status(outcome);
    this.close(result);
    const trace_id = this.parent?.trace_id ?? this.responseTrace?.trace_id ?? id();
    const span_id = spanId();
    const tags = { ...this.tags, outcome };
    if (runMs !== undefined && Number.isFinite(runMs) && runMs >= 0) this.measurements.wasm_runtime = milliseconds(runMs);
    const spans = this.spans.map(({ startMs, endMs, status, ...span }): Span => ({
      ...span, trace_id, parent_span_id: span_id, origin: "manual", status: status ?? result,
      start_timestamp: timestamp(this.clock, startMs), timestamp: timestamp(this.clock, endMs!),
      span_id: span.data.attempt === this.attempts && this.responseTrace ? this.responseTrace.span_id : span.span_id,
    }));
    void this.send({
      type: "transaction", transaction: this.parent ? "Playground Wasm" : names[tags.mode], transaction_info: { source: "custom" },
      start_timestamp: timestamp(this.clock, this.started), timestamp: timestamp(this.clock, this.clock.now()), tags, spans, measurements: this.measurements,
      contexts: { trace: { trace_id, span_id, parent_span_id: this.parent?.span_id, op: "interaction", status: result,
        origin: "manual", data: this.parent ? tags : { ...tags, attempts: this.attempts } } },
    });
    return { trace_id, span_id };
  }
}
