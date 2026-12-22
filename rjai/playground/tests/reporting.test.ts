/** Drive the public gateway and inspect the exact bytes delivered to the host. */
import { expect, test } from "bun:test";
import { readCompile } from "../runtime/compile.ts";
import { decodeReply, StaleTemplate } from "../slots.ts";
import { readConfig, servePlayground } from "../server.ts";

async function captureReports(count: number, run: (path: string) => Promise<void>) {
  const { createServer } = await import("node:net");
  const { mkdtemp, rm } = await import("node:fs/promises");
  const root = await mkdtemp("/tmp/playground-report-");
  const path = root + "/events.sock";
  const lines: Buffer[] = [];
  const received = Promise.withResolvers<void>();
  const listener = createServer(socket => {
    const parts: Buffer[] = [];
    socket.on("data", bytes => { parts.push(Buffer.from(bytes)); });
    socket.on("end", () => { lines.push(Buffer.concat(parts)); if (lines.length === count) received.resolve(); });
  });
  await new Promise<void>(resolve => listener.listen(path, resolve));
  try {
    await run(path);
    const timeout = setTimeout(() => received.reject(Error(`Expected ${count} reports, received ${lines.length}`)), 1500);
    try { await received.promise; }
    finally { clearTimeout(timeout); }
    await new Promise<void>(resolve => listener.close(() => resolve()));
    expect(lines).toHaveLength(count);
    const frames = lines.map(line => {
      const frame = JSON.parse(line.toString());
      expect(line.byteLength).toBeLessThanOrEqual(frame.kind === "request" ? 4096 : 395264);
      expect(line.at(-1)).toBe(10);
      return frame;
    });
    const requests = frames.filter(event => event.kind === "request");
    const failures = frames.filter(event => event.kind !== "request");
    return { requests, failures };
  } finally {
    if (listener.listening) listener.close();
    await rm(root, { recursive: true, force: true });
  }
}

const trace = "0123456789abcdef".repeat(2);

test("one correlated transaction per delivered compile, not for preflight, health or rate-limit traffic", async () => {
  const origin = "https://example.test";
  const now = Date.now();
  let gatewayId: string | null = null, parent: string | null = null;
  const { requests, failures } = await captureReports(1, async path => {
    const config = readConfig({ PLAYGROUND_REPORT_SOCKET: path, PORT: "0", PLAYGROUND_CORS_ORIGIN: origin,
      PLAYGROUND_GLOBAL_BURST: "1", PLAYGROUND_GLOBAL_PER_MINUTE: "1" });
    const api = await servePlayground(config, async () => ({
      compilerVersion: "RJAI 1.0.0",
      async compile({ mode }) {
        return { status: 200, result: { ok: true, mode, elapsedMs: 1.3, compileMs: 1.2, stderr: "secret log", diagnostics: [],
          compilerTimingsMs: { elapsed: 1, check: 1.5, parse: 0, codegen: 1e99 }, wasmBytes: 8,
          wasm: Uint8Array.of(0, 97, 115, 109, 1, 0, 0, 0) } };
      },
    }));
    try {
      const url = new URL("/api/compile?secret", api.url);
      const preflight = await fetch(url, { method: "OPTIONS", headers: { Origin: origin, "Access-Control-Request-Method": "POST" } });
      expect(preflight.status).toBe(204);
      await (await fetch(new URL("/api/health", api.url))).json();
      const compile = () => fetch(url, { method: "POST", headers: { Origin: origin, "Content-Type": "application/json",
        "X-RJAI-Trace": trace, "X-RJAI-Client-Span": trace.slice(16), "sentry-trace": `${trace}-${trace.slice(16)}-0` },
        body: JSON.stringify({ source: "secret 🚀", mode: "run" }) });
      const response = await compile();
      expect(response.status).toBe(200);
      await response.arrayBuffer();
      gatewayId = response.headers.get("X-RJAI-Trace");
      parent = response.headers.get("X-RJAI-Client-Span");
      expect(response.headers.get("Access-Control-Expose-Headers")).toContain("X-RJAI-Client-Span");
      const throttled = await compile();
      expect(throttled.status).toBe(429);
      await throttled.text();
    } finally {
      await api.stop(true);
    }
  });
  expect(failures).toEqual([]);
  expect(gatewayId).toMatch(/^[a-f0-9]{32}$/);
  expect(gatewayId).not.toBe(trace);
  expect(parent).toMatch(/^[a-f0-9]{16}$/);
  expect(parent).not.toBe(trace.slice(16));
  const [event] = requests;
  expect(event).toMatchObject({ kind: "request", version: "1.0.0", traceId: gatewayId, parentSpanId: parent,
    outcome: "ok", delivery: "complete", mode: "run", opt: "debug", target: "wasm64", httpStatus: 200, resultStatus: 200,
    sourceBytes: 11, active: 0, queued: 0, diagnostics: 0, artifactBytes: 8, jobMs: 1.3, sandboxMs: 1.2,
    compilerMs: 1, checkMs: 1.5, parseMs: 0 });
  expect(event).not.toHaveProperty("codegenMs");
  expect(event.startUs / 1000).toBeGreaterThanOrEqual(now - 2);
  expect((event.startUs + event.durationUs) / 1000).toBeLessThanOrEqual(Date.now() + 2);
  const phases = [0, event.admitUs, event.dispatchUs, event.readyUs, event.resultUs, event.durationUs];
  expect(phases.every(Number.isSafeInteger)).toBe(true);
  expect(phases).toEqual(phases.toSorted((a, b) => a - b));
  expect(JSON.stringify(event)).not.toContain("secret");
});

test("no source on unclassified failures, no issue on ordinary errors or limits, no trust in direct headers", async () => {
  const { requests, failures } = await captureReports(6, async path => {
    const config = readConfig({ PLAYGROUND_REPORT_SOCKET: path, PORT: "0" });
    const api = await servePlayground(config, async () => ({
      compilerVersion: "RJAI test",
      async compile({ mode, source }) {
        const result = { mode, ok: false, elapsedMs: 1, stderr: source, diagnostics: [] };
        if (mode === "run") return { status: 504, result: { ...result, limit: { kind: "timeout", ms: 1 } } };
        if (source === "large") return { status: 500, result: { ...result, limit: { kind: "bytes", max: 1 } } };
        return { status: source === "rejected" ? 200 : 500, result };
      },
    }));
    try {
      for (const source of ["rejected", "large", "timeout", "private", "duplicate"]) {
        const response = await fetch(new URL("/api/compile", api.url), {
          method: "POST", headers: { "Content-Type": "application/json", "X-RJAI-Trace": trace },
          body: JSON.stringify({ mode: source === "timeout" ? "run" : "check", source }),
        });
        expect(await response.text()).toContain(source);
      }
    } finally {
      await api.stop(true);
    }
  });
  expect(failures).toHaveLength(1);
  const [event] = failures;
  expect(event).toStrictEqual({ reason: "handler", mode: "check", active: 1, queued: 0,
    traceId: expect.stringMatching(/^[a-f0-9]{32}$/), opt: "debug", target: "wasm64",
    queueMs: expect.any(Number), elapsedMs: expect.any(Number), rssMiB: expect.any(Number) });
  expect(event.traceId).not.toBe(trace);
  expect(requests.map(r => [r.outcome, r.httpStatus, r.resultStatus, r.delivery])).toEqual([
    ["diagnostics", 200, 200, "complete"], ["output_limit", 200, 500, "complete"], ["timeout", 200, 504, "complete"],
    ["handler", 200, 500, "complete"], ["handler", 200, 500, "complete"],
  ]);
  expect(requests[3].traceId).toBe(event.traceId);
  expect(new Set(requests.map(r => r.traceId)).size).toBe(5);
  expect(JSON.stringify(requests)).not.toContain("private");
});

test.each(["check", "asm"])("classified %s failures attach only the bounded gateway input", async mode => {
  const check = mode === "check";
  const source = check ? "\0".repeat(65536) : "é".repeat(32769);
  let responseTrace: string | null = null;
  const { requests, failures } = await captureReports(2, async path => {
    const config = readConfig({ PLAYGROUND_REPORT_SOCKET: path, PORT: "0",
      PLAYGROUND_MAX_SOURCE_BYTES: "70000" });
    const api = await servePlayground(config, async () => ({
      compilerVersion: mode === "asm" ? "RJAI 1.2.3, built on 19 December 2026" : "RJAI 1.2.3",
      async compile(input) {
        const body = { mode, target: input.target, ok: false, elapsedMs: 1, stderr: "guest log", diagnostics: [],
          source: "guest data", traceId: "guest trace" };
        return decodeReply(Buffer.from(JSON.stringify({ status: 500, failure: "compiler", body }) + "\n"), input);
      },
    }));
    try {
      const response = await fetch(new URL("/api/compile", api.url), {
        method: "POST", headers: { "Content-Type": "application/json", "X-RJAI-Trace": trace },
        body: JSON.stringify(check ? { source } : { source, mode, target: "linux-arm64", opt: "release" }),
      });
      responseTrace = response.headers.get("X-RJAI-Trace");
      const text = await response.text();
      expect(text).toContain('"status":500');
      expect(text).not.toContain('"failure"');
    } finally {
      await api.stop(true);
    }
  });
  expect(responseTrace).toMatch(/^[a-f0-9]{32}$/);
  expect(responseTrace).not.toBe(trace);
  expect(requests).toHaveLength(1);
  expect(requests[0]).toMatchObject({ outcome: "compiler", mode, version: "1.2.3", traceId: responseTrace,
    sourceBytes: Buffer.byteLength(source), resultStatus: 500, httpStatus: 200 });
  expect(requests[0]).not.toHaveProperty("source");
  expect(JSON.stringify(requests)).not.toContain("guest");
  expect(failures).toHaveLength(1);
  expect(failures[0]).toStrictEqual({ reason: "compiler", mode, active: 1, queued: 0, version: "1.2.3",
    traceId: responseTrace,
    ...(check ? { source, opt: "debug", target: "wasm64" } : { opt: "release", target: "linux-arm64" }),
    queueMs: expect.any(Number), elapsedMs: expect.any(Number), rssMiB: expect.any(Number) });
});

test("queue expiry, refusal and client abort are not three compiler failures", async () => {
  const ids = new Map<string, string>();
  const { requests, failures } = await captureReports(4, async path => {
    const config = readConfig({ PLAYGROUND_REPORT_SOCKET: path, PORT: "0", PLAYGROUND_MAX_CONCURRENCY: "1",
      PLAYGROUND_MAX_QUEUE: "1", PLAYGROUND_QUEUE_TIMEOUT_MS: "200" });
    const release = Promise.withResolvers<void>();
    const observedAbort = Promise.withResolvers<void>();
    const starts: string[] = [];
    const api = await servePlayground(config, async () => ({
      compilerVersion: "RJAI 1.0.0",
      async compile({ mode, source }, signal) {
        starts.push(source);
        signal!.addEventListener("abort", () => observedAbort.resolve(), { once: true });
        await release.promise;
        return { status: 200, result: { ok: true, elapsedMs: 1, mode, stderr: "", diagnostics: [] } };
      },
    }));
    async function post(name: string, signal?: AbortSignal) {
      const response = await fetch(new URL("/api/compile", api.url), {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ source: name }), signal,
      });
      ids.set(response.headers.get("X-RJAI-Trace")!, name);
      return response;
    }
    const stop = new AbortController();
    try {
      const running = readCompile(await post("running", stop.signal), () => {});
      const queued = await post("expired");
      const refused = await post("refused");
      expect(refused.status).toBe(429);
      await refused.text();
      expect(queued.status).toBe(200);
      expect((await readCompile(queued, () => {})).status).toBe(429);
      const abort = new AbortController();
      const dropped = readCompile(await post("dropped", abort.signal), () => {});
      abort.abort();
      await expect(dropped).rejects.toHaveProperty("name", "AbortError");
      stop.abort();
      await expect(running).rejects.toHaveProperty("name", "AbortError");
      // Aborting fetch doesn't establish that the gateway has seen the
      // disconnect. Keep the job in cleanup until that handoff occurs.
      await observedAbort.promise;
    } finally {
      release.resolve();
      await api.stop(true);
    }
    expect(starts).toEqual(["running"]);
  });
  expect(failures).toEqual([]);
  const events = Object.fromEntries(requests.map(event => [ids.get(event.traceId), event]));
  expect(events.expired).toMatchObject({ outcome: "busy", httpStatus: 200, resultStatus: 429, delivery: "complete", active: 1 });
  expect(events.expired.resultUs).toBeGreaterThan(events.expired.admitUs);
  expect(events.expired).not.toHaveProperty("dispatchUs");
  expect(events.refused).toMatchObject({ outcome: "busy", httpStatus: 429 });
  expect(events.refused).not.toHaveProperty("admitUs");
  expect(events.running).toMatchObject({ outcome: "cancelled", httpStatus: 200, delivery: "cancelled", readyUs: expect.any(Number) });
  expect(events.dropped).toMatchObject({ outcome: "cancelled", httpStatus: 200, delivery: "cancelled" });
  expect(events.dropped).not.toHaveProperty("dispatchUs");
});

test("a stale template before headers produces one 503 trace, not an accepted stream", async () => {
  const { requests, failures } = await captureReports(2, async path => {
    const config = readConfig({ PLAYGROUND_REPORT_SOCKET: path, PORT: "0", PLAYGROUND_SLOTS: "/unused" });
    const api = await servePlayground(config, async () => ({
      compilerVersion: "RJAI 1.0.0",
      async compile() { throw new StaleTemplate(); },
    }));
    try {
      const response = await fetch(new URL("/api/compile", api.url), {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ source: "secret" }),
      });
      expect(response.status).toBe(503);
      await response.text();
    } finally {
      await api.stop(true);
    }
  });
  expect(failures[0].reason).toBe("unavailable");
  expect(requests[0]).toMatchObject({ outcome: "unavailable", httpStatus: 503, resultStatus: 503, traceId: failures[0].traceId });
  expect(requests[0]).not.toHaveProperty("delivery");
  expect(requests[0]).not.toHaveProperty("readyUs");
});
