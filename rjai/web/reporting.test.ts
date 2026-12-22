import { expect, test } from "bun:test";
import { browserReporting, installReporting } from "./reporting.ts";

const dsn = `https://${"a".repeat(32)}@sentry.monicz.dev/42`;
const config = browserReporting(dsn, "1.2.3");
const origin = "https://example.test";
const trace = "b".repeat(32), client = "c".repeat(16);
const input = { mode: "asm", opt: "release", target: "linux-arm64", source: "secret" } as const;
const reply = (traceId = trace, spanId = client) => new Response("secret", { headers: {
  "X-RJAI-Trace": traceId, "X-RJAI-Client-Span": spanId, "X-Private": "secret",
} });

function fixture(response?: Response) {
  const posts: (RequestInit & { url: string; body: string })[] = [];
  let received: (() => void) | undefined;
  const document = Object.assign(new EventTarget(), { readyState: "interactive", hidden: false });
  let now = 40;
  const page = Object.assign(new EventTarget(), {
    location: { origin },
    document, setTimeout,
    performance: {
      now: () => now, timeOrigin: performance.timeOrigin,
      getEntriesByType: (type: string) => type === "navigation" ? [{ responseStart: 10, loadEventEnd: 50 }] : [],
      getEntriesByName: (name: string) => name.includes("secret") ? [] : [{ startTime: 30 }],
    },
    async fetch(url: string, init: RequestInit) {
      posts.push({ ...init, url, body: String(init.body) });
      received?.();
      if (response) return response;
      throw Error("Offline");
    },
  }) as unknown as Window;
  return { page, document, posts, advance(ms: number) { now += ms; }, nextPost: () => new Promise<void>(resolve => { received = resolve; }) };
}

function transaction(post: { body: string }) {
  expect(post.body).not.toContain("secret");
  const [header, item, event] = post.body.split("\n").map(line => JSON.parse(line));
  expect(header).toMatchObject({ event_id: event.event_id, sdk: { name: "sentry.javascript.browser" } });
  expect(item.type).toBe("transaction");
  expect(event).toMatchObject({ type: "transaction", platform: "javascript", release: "rjai@1.2.3", environment: "production",
    tags: { component: "website" }, sdk: { integrations: [], settings: { infer_ip: "never" } } });
  for (const field of ["exception", "request", "user", "breadcrumbs", "extra"]) expect(event).not.toHaveProperty(field);
  for (const span of event.spans ?? []) {
    expect(span.trace_id).toBe(event.contexts.trace.trace_id);
    expect(span.parent_span_id).toBe(event.contexts.trace.span_id);
    expect(span.start_timestamp).toBeGreaterThanOrEqual(event.start_timestamp);
    expect(span.timestamp).toBeGreaterThanOrEqual(span.start_timestamp);
    expect(span.timestamp).toBeLessThanOrEqual(event.timestamp);
  }
  return event;
}

test("browser reporting is optional and accepts only public ingestion DSNs", () => {
  expect(installReporting(browserReporting(undefined, "1.2.3"), fixture().page)).toBeUndefined();
  for (const bad of [dsn.replace("@", ":secret@"), dsn.replace(".dev", ".dev.example"), dsn + "?secret"]) {
    expect(() => browserReporting(bad, "1.2.3")).toThrow("VITE_SENTRY_DSN");
  }
});

test("compiler failures correlate on a valid trace without sending response headers", async () => {
  const { page, posts } = fixture();
  const report = installReporting(config, page)!.compilerFailure;
  const { headers } = reply();
  await report(429, headers);
  await report(500, headers);
  headers.set("X-RJAI-Trace", trace + "secret");
  await report(503, headers);
  expect(posts).toHaveLength(2);
  const url = new URL(posts[0].url);
  expect(url.origin + url.pathname).toBe("https://sentry.monicz.dev/api/42/envelope/");
  expect(url.searchParams.get("sentry_key")).toBe("a".repeat(32));
  expect(posts[0].method).toBe("POST");
  expect(posts[0].credentials).toBe("omit");
  expect(posts[0].referrerPolicy).toBe("no-referrer");
  expect(posts[0].redirect).toBe("error");
  expect([...new Headers(posts[0].headers)]).toEqual([]);
  const raw = posts[0].body;
  expect(raw).not.toContain("secret");
  const lines = raw.split("\n");
  expect(lines).toHaveLength(3);
  const [header, item, event] = lines.map(line => JSON.parse(line));
  expect(header).toMatchObject({ event_id: event.event_id, sdk: { name: "sentry.javascript.browser" } });
  expect(item.type).toBe("event");
  expect(event).toMatchObject({ level: "error", release: "rjai@1.2.3", environment: "production", tags: { component: "website" },
    sdk: { integrations: [], settings: { infer_ip: "never" } },
    contexts: { trace: { trace_id: trace, span_id: client } } });
  for (const field of ["request", "user", "breadcrumbs", "extra"]) expect(event).not.toHaveProperty(field);
  expect(JSON.parse(posts[1].body.split("\n")[2])).not.toHaveProperty("contexts");
});

test("pre-admission and headerless 503 errors point to their own HTTP span", async () => {
  const { page, posts, nextPost, advance } = fixture();
  const reporting = installReporting(config, page)!;
  for (const headers of [new Headers({ "X-RJAI-Trace": trace }), new Headers()]) {
    const action = reporting.start(input, false)!;
    action.fetch("api");
    advance(0.125);
    action.headers(new Response(null, { status: 503, headers }));
    action.received(503);
    await reporting.compilerFailure(503, headers, action);
    const error = JSON.parse(posts.at(-1)!.body.split("\n")[2]);
    const sent = nextPost();
    action.finish("unavailable");
    await sent;
    const [http] = transaction(posts.at(-1)!).spans;
    expect(http.data.headers_ms).toBe(0.125);
    expect(error.contexts.trace).toEqual({ trace_id: http.trace_id, span_id: http.span_id });
  }
});

test("SDK initialization failure does not permanently disable reporting", async () => {
  const { page, posts } = fixture();
  const { fetch } = page;
  const report = installReporting(config, page)!.compilerFailure;
  Object.defineProperty(page, "fetch", { configurable: true, get() { throw Error("No transport"); } });
  await report(503, new Headers());
  expect(posts).toHaveLength(0);
  Object.defineProperty(page, "fetch", { value: fetch });
  await report(503, new Headers());
  expect(posts).toHaveLength(1);
});

test("uncaught errors and rejections retain only bounded, same-site asset positions", async () => {
  const { page, posts, nextPost } = fixture();
  installReporting(config, page);
  const error = Error("secret");
  error.stack = `Error: secret\n    at https://other.example/assets/index.js:2:1\n    at ${origin}/assets/secret.js:1:2`;
  page.dispatchEvent(Object.assign(new Event("error"), { error }));
  expect(posts).toHaveLength(0);
  error.stack += `\n    at secret (${origin}/assets/index-abcd.js?secret:1:42)\nsecret@${origin}/assets/audio-123.js:2:3`;
  const postedError = nextPost();
  page.dispatchEvent(Object.assign(new Event("error"), { error }));
  await postedError;
  error.stack += `\n    at ${origin}/assets/index-abcd.js:1:2`.repeat(100);
  const postedRejection = nextPost();
  page.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: error }));
  await postedRejection;
  expect(posts).toHaveLength(2);
  const frames = (post: { body: string }) => {
    const raw = post.body;
    expect(raw).not.toContain("secret");
    return JSON.parse(raw.split("\n")[2]).exception.values[0].stacktrace.frames;
  };
  expect(frames(posts[0])).toEqual([
    { filename: "/assets/audio-123.js", lineno: 2, colno: 3, in_app: true },
    { filename: "/assets/index-abcd.js", lineno: 1, colno: 42, in_app: true },
  ]);
  expect(frames(posts[1])).toHaveLength(10);
});

test("Relay backoff and the per-page reporting cap bound failed sends", async () => {
  const relay = fixture(new Response(null, { status: 429, headers: { "Retry-After": "60" } }));
  const report = installReporting(config, relay.page)!.compilerFailure;
  await report(500, new Headers());
  await report(500, new Headers());
  expect(relay.posts).toHaveLength(1);

  const offline = fixture();
  const reportOffline = installReporting(config, offline.page)!.compilerFailure;
  for (let i = 0; i < 11; i++) await reportOffline(503, new Headers());
  expect(offline.posts).toHaveLength(10);
});

test("transaction backoff does not consume error reports", async () => {
  const { page, posts, nextPost } = fixture(new Response(null, { headers: { "X-Sentry-Rate-Limits": "60:transaction:project" } }));
  const reporting = installReporting(config, page)!;
  const sent = nextPost();
  reporting.start(input, false)!.finish("cancelled");
  await sent;
  for (let i = 0; i < 10; i++) await reporting.compilerFailure(503, new Headers());
  reporting.start(input, false)!.finish("cancelled");
  await Bun.sleep(0);
  expect(posts).toHaveLength(11);
  expect(JSON.parse(posts.at(-1)!.body.split("\n")[1]).type).toBe("event");
});

test("editor readiness waits to report until load, independently of Wasm support", async () => {
  const { page, posts, nextPost } = fixture();
  installReporting(config, page)!.editorReady(false);
  expect(posts).toHaveLength(0);
  const sent = nextPost();
  page.dispatchEvent(new Event("load"));
  await sent;
  expect(transaction(posts[0])).toMatchObject({ contexts: { trace: { op: "pageload" } }, tags: { wasm: "unavailable" },
    measurements: { editor_ready: { unit: "millisecond", value: 40 }, ttfb: { value: 10 }, fcp: { value: 30 } } });
});

test("background loads are not foreground page timings", async () => {
  for (const initiallyHidden of [true, false]) {
    const { page, posts, document } = fixture();
    document.hidden = initiallyHidden;
    installReporting(config, page)!.editorReady(true);
    document.hidden = true;
    document.dispatchEvent(new Event("visibilitychange"));
    document.hidden = false;
    page.dispatchEvent(new Event("load"));
    await new Promise(resolve => setTimeout(resolve, 0));
    expect(posts).toHaveLength(0);
  }
});

test("the action burst cap recovers without a page reload", () => {
  const { page, advance } = fixture();
  const reporting = installReporting(config, page)!;
  for (let i = 0; i < 20; i++) expect(reporting.start(input, false)).toBeDefined();
  expect(reporting.start(input, false)).toBeUndefined();
  advance(1000);
  expect(reporting.start(input, false)).toBeDefined();
  expect(reporting.start(input, false)).toBeUndefined();
});

test("one user action owns fallback, refused admission, backoff and final gateway trace", async () => {
  const { page, posts, nextPost } = fixture();
  const action = installReporting(config, page)!.start(input, true)!;
  action.fetch("prebuilt");
  action.headers(new Response(null, { status: 404 }));
  action.received(404);
  action.fetch("api");
  action.headers(reply("d".repeat(32), "e".repeat(16)));
  action.received(429);
  action.backoff();
  action.fetch("api");
  action.headers(reply());
  action.received(200);
  action.render(2, 678);
  const sent = nextPost();
  action.finish("ok");
  await sent;
  expect(posts).toHaveLength(1);
  expect(posts[0].body).not.toContain("d".repeat(32));
  expect(posts[0].body).not.toContain("e".repeat(16));
  const event = transaction(posts[0]);
  expect(event).toMatchObject({ transaction: "Playground Assembly", contexts: { trace: { trace_id: trace, op: "interaction",
    status: "ok", data: { attempts: 2 } } }, tags: { opt: "release", target: "linux-arm64", outcome: "ok", build_path: "fallback" },
    measurements: { artifact_bytes: { unit: "byte", value: 678 } } });
  const [asset, refused, wait, admitted, render] = event.spans;
  expect(asset.data).toMatchObject({ "http.request.method": "GET", "url.scheme": "https", "server.address": "rjai.monicz.dev" });
  expect(refused).toMatchObject({ status: "resource_exhausted", data: { "http.response.status_code": 200, result_status: 429 } });
  expect(wait.op).toBe("retry.wait");
  expect(admitted).toMatchObject({ op: "http.client", span_id: client, status: "ok",
    data: { attempt: 2, "url.scheme": "https", "server.address": "rjai-api.monicz.dev" } });
  expect(render.op).toBe("ui.render");
});

test("a stale asset enters fallback even if the user cancels during admission backoff", async () => {
  const { page, posts, nextPost } = fixture();
  const action = installReporting(config, page)!.start(input, true)!;
  action.fetch("prebuilt");
  action.headers(new Response(null, { status: 404 }));
  action.received(404);
  action.backoff();
  const sent = nextPost();
  action.finish("cancelled");
  await sent;
  expect(transaction(posts[0]).tags).toMatchObject({ build_path: "fallback", outcome: "cancelled" });
});

test("an in-stream compiler output limit is not a service outage", async () => {
  const { page, posts, nextPost } = fixture();
  const action = installReporting(config, page)!.start(input, false)!;
  action.fetch("api");
  action.headers(reply());
  action.received(500);
  const sent = nextPost();
  action.finish("output_limit");
  await sent;
  expect(transaction(posts[0]).spans[0]).toMatchObject({ status: "resource_exhausted",
    data: { "http.response.status_code": 200, result_status: 500 } });
});

test("a cancelled retry cannot borrow the previous trace; missing and invalid gateway IDs stay local", async () => {
  const { page, posts, nextPost } = fixture();
  const reporting = installReporting(config, page)!;
  for (const response of [undefined, reply("0".repeat(32)), reply(trace + "secret")]) {
    const action = reporting.start(input, false)!;
    action.fetch("api");
    action.headers(reply());
    action.received(429);
    action.backoff();
    action.fetch("api");
    if (response) action.headers(response);
    const sent = nextPost();
    action.finish("cancelled");
    await sent;
    const event = transaction(posts.at(-1)!);
    expect(event.contexts.trace.trace_id).toMatch(/^(?!0{32})[a-f0-9]{32}$/);
    expect(event.contexts.trace.trace_id).not.toBe(trace);
    expect(event.spans.at(-1).span_id).not.toBe(client);
    expect(event.spans.at(-1).status).toBe("cancelled");
  }
});

test("a valid trace without a usable HTTP span still correlates with the legacy gateway", async () => {
  const { page, posts, nextPost } = fixture();
  const reporting = installReporting(config, page)!;
  for (const response of [new Response(null, { headers: { "X-RJAI-Trace": trace } }), reply(trace, "0".repeat(16))]) {
    const action = reporting.start(input, false)!;
    action.fetch("api");
    action.headers(response);
    const sent = nextPost();
    action.finish("timeout");
    await sent;
    const event = transaction(posts.at(-1)!);
    expect(event.contexts.trace.trace_id).toBe(trace);
    expect(event.spans[0].span_id).toMatch(/^(?!0{16})[a-f0-9]{16}$/);
    expect(event.spans[0].status).toBe("deadline_exceeded");
  }
});

test("a prebuilt Run completes before the linked Worker reports a trap", async () => {
  const { page, posts, nextPost } = fixture();
  const action = installReporting(config, page)!.start({ mode: "run", opt: "debug", source: "secret" }, true)!;
  action.fetch("prebuilt");
  action.headers(reply());
  action.received(200);
  action.render(3, 100);
  const built = nextPost();
  action.execute();
  await built;
  const build = transaction(posts[0]);
  expect(build.contexts.trace.trace_id).not.toBe(trace);
  expect(build.tags).toMatchObject({ target: "wasm64", build_path: "prebuilt", outcome: "ok" });
  expect(build.measurements).not.toHaveProperty("wasm_runtime");
  const done = nextPost();
  action.finish("runtime_error", 7);
  await done;
  expect(transaction(posts[1])).toMatchObject({ transaction: "Playground Wasm", tags: { outcome: "runtime_error" },
    contexts: { trace: { trace_id: build.contexts.trace.trace_id, parent_span_id: build.contexts.trace.span_id } },
    measurements: { wasm_runtime: { unit: "millisecond", value: 7 } } });
});

test("a forcibly stopped live Worker keeps wall time and trace but cannot report guest time", async () => {
  const { page, posts, nextPost, advance } = fixture();
  const action = installReporting(config, page)!.start({ mode: "run", opt: "debug", source: "secret" }, false)!;
  action.fetch("api");
  action.headers(reply());
  action.received(200);
  const built = nextPost();
  action.execute();
  await built;
  const build = transaction(posts[0]);
  const stopped = nextPost();
  advance(30000);
  action.finish("timeout");
  await stopped;
  const wasm = transaction(posts[1]);
  expect(wasm.contexts.trace).toMatchObject({ trace_id: trace, parent_span_id: build.contexts.trace.span_id });
  expect(wasm.spans[0].timestamp - wasm.spans[0].start_timestamp).toBeCloseTo(30);
  expect(wasm.measurements).not.toHaveProperty("wasm_runtime");
});
