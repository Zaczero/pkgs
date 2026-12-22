/** Bounded, one-way reporting to the host. Neither the gateway nor a guest needs network access. */
import { randomBytes } from "node:crypto";
import { createConnection } from "node:net";
import { target, type CompileInput, type CompileResult } from "./compile.ts";

export type Failure = "startup" | "unavailable" | "slot" | "compiler" | "handler";
export type Delivery = "complete" | "timeout" | "cancelled" | "failed";
type Outcome = Exclude<Failure, "startup"> | "ok" | "diagnostics" | "timeout" | "output_limit" | "busy" | "invalid" | "cancelled";

interface FailureContext {
  version?: string;
  traceId?: string;
  input?: CompileInput;
  active?: number;
  queued?: number;
  queueMs?: number;
  elapsedMs?: number;
}

function profile(input: CompileInput) {
  return { mode: input.mode, opt: input.opt, target: input.target ?? target };
}

function timing(ms?: number) {
  // Guest observations, not the gateway clock. Discard implausible values
  // individually so one bad worker measurement cannot erase the request.
  return ms !== undefined && ms >= 0 && ms <= 3_600_000 && Number.isFinite(ms) ? ms : undefined;
}

function measurements(result: CompileResult) {
  const phases = result.compilerTimingsMs;
  return {
    artifactBytes: result.wasm?.byteLength ?? result.asm?.byteLength,
    diagnostics: result.diagnostics.length,
    jobMs: timing(result.elapsedMs), sandboxMs: timing(result.compileMs), compilerMs: timing(phases?.elapsed),
    parseMs: timing(phases?.parse), checkMs: timing(phases?.check), comptimeVmMs: timing(phases?.comptimeVm),
    codegenMs: timing(phases?.codegen), linkMs: timing(phases?.link),
  };
}

/** All phase offsets share one monotonic origin. A queued job may already
 * have HTTP 200 when its actual result (or a queue timeout) becomes known. */
export class RequestTrace {
  private readonly start = performance.now();
  private input?: ReturnType<typeof profile> & { sourceBytes: number };
  private admission?: { admitUs: number; active: number; queued: number };
  private dispatchUs?: number;
  private readyUs?: number;
  private resultUs?: number;
  private resultStatus?: number;
  private stats?: ReturnType<typeof measurements>;
  private outcome: Outcome = "cancelled";

  constructor(private readonly emit: (fields: object) => void) {}

  private elapsed(now = performance.now()) {
    return Math.round((now - this.start) * 1000);
  }

  submitted(input: CompileInput, sourceBytes: number) {
    this.input = { ...profile(input), sourceBytes };
  }

  admitted(now: number, active: number, queued: number) {
    this.admission = { admitUs: this.elapsed(now), active, queued };
  }

  dispatched(now: number) { this.dispatchUs = this.elapsed(now); }
  acknowledged(now: number) { this.readyUs = this.elapsed(now); }

  result(status: number, outcome: Outcome, body?: CompileResult) {
    this.resultUs = this.elapsed();
    this.resultStatus = status;
    this.outcome = outcome;
    if (body) this.stats = measurements(body);
  }

  /** Before admission the JSON response ends the request. Afterwards only
   * permit release does, including when a stale template forces a JSON 503. */
  rejected(status: number, aborted: boolean) {
    if (this.admission) return;
    this.outcome = aborted ? "cancelled" : status === 429 ? "busy" : status === 408 ? "timeout" : status === 500 ? "handler" : "invalid";
    this.finish(aborted ? undefined : status);
  }

  finish(httpStatus?: number, delivery?: Delivery) {
    // The local reporter checks freshness against wall time. Anchor at
    // completion so a clock correction since startup cannot discard all work.
    const durationUs = this.elapsed();
    this.emit({
      startUs: Date.now() * 1000 - durationUs, durationUs,
      ...this.input, ...this.admission, dispatchUs: this.dispatchUs, readyUs: this.readyUs, resultUs: this.resultUs,
      httpStatus, delivery, resultStatus: this.resultStatus, outcome: this.outcome, ...this.stats,
    });
  }
}

export class Reporter {
  private readonly next = new Map<Failure, number>();
  private pending = 0;
  private nextWarning = 0;

  constructor(private readonly path: string) {}

  /** The gateway mints both IDs. The browser adopts its HTTP span on receipt; a
   * public caller cannot select a trace or inject baggage into the gateway. */
  request(traceId: string, version: string | undefined, browserHeaders?: Headers) {
    const parentSpanId = browserHeaders && randomBytes(8).toString("hex");
    if (parentSpanId) {
      browserHeaders.set("X-RJAI-Client-Span", parentSpanId);
      browserHeaders.append("Access-Control-Expose-Headers", "X-RJAI-Client-Span");
    }
    return new RequestTrace(fields => this.post({ kind: "request", traceId, parentSpanId, version, ...fields }));
  }

  failure(reason: Failure, { version, traceId, input, active = 0, queued = 0, queueMs = 0, elapsedMs = 0 }: FailureContext = {}) {
    const now = performance.now();
    if (now < (this.next.get(reason) ?? 0)) return;
    this.next.set(reason, now + 30_000);
    // Even at six escaped bytes per input byte this fits the 395264-byte frame.
    const source = reason === "compiler" && input && Buffer.byteLength(input.source) <= 65536 ? input.source : undefined;
    this.post({ reason, active, queued, version, traceId: traceId ?? randomBytes(16).toString("hex"),
      ...(input && profile(input)), source, queueMs: Math.round(queueMs), elapsedMs: Math.round(elapsedMs) });
  }

  private unavailable() {
    const now = performance.now();
    if (now < this.nextWarning) return;
    this.nextWarning = now + 30_000;
    console.warn("Playground reporter unavailable");
  }

  private post(fields: object) {
    // Bound live trace sockets even with a stalled reporter. The independent
    // per-reason limit above reserves capacity for failures.
    if ("kind" in fields && this.pending >= 16) return this.unavailable();
    try {
      const frame = JSON.stringify({ ...fields, rssMiB: Math.ceil(process.memoryUsage.rss() / 1048576) }) + "\n";
      const socket = createConnection(this.path);
      this.pending++;
      // Socket activation can take seconds on a capped CPU. Large reproducers
      // exceed the Unix send buffer; wait for the writer, never on the HTTP path.
      const timer = setTimeout(() => { this.unavailable(); socket.destroy(); }, 5000);
      socket.once("finish", () => socket.destroy());
      socket.once("close", () => { clearTimeout(timer); this.pending--; });
      socket.once("error", () => this.unavailable());
      socket.once("connect", () => socket.end(frame));
    } catch {
      this.unavailable();
    }
  }
}
