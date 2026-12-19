import { expect, test } from "bun:test";
import { browserReporting, installReporting } from "./reporting.ts";

const dsn = `https://${"a".repeat(32)}@sentry.monicz.dev/42`;
const config = browserReporting(dsn, "1.2.3");
const origin = "https://example.test";

function fixture(response?: Response) {
  const posts: (RequestInit & { url: string; body: string })[] = [];
  let received: (() => void) | undefined;
  const page = Object.assign(new EventTarget(), {
    location: { origin },
    performance: { getEntriesByName: (name: string) => name.includes("secret") ? [] : [{}] },
    async fetch(url: string, init: RequestInit) {
      posts.push({ ...init, url, body: String(init.body) });
      received?.();
      if (response) return response;
      throw Error("Offline");
    },
  }) as unknown as Window;
  return { page, posts, nextPost: () => new Promise<void>(resolve => { received = resolve; }) };
}

test("browser reporting is optional and accepts only public ingestion DSNs", () => {
  expect(installReporting(browserReporting(undefined, "1.2.3"), fixture().page)).toBeUndefined();
  for (const bad of [dsn.replace("@", ":secret@"), dsn.replace(".dev", ".dev.example"), dsn + "?secret"]) {
    expect(() => browserReporting(bad, "1.2.3")).toThrow("VITE_SENTRY_DSN");
  }
});

test("compiler failures correlate on a valid trace without sending response headers", async () => {
  const { page, posts } = fixture();
  const report = installReporting(config, page)!;
  const trace = "b".repeat(32);
  const headers = new Headers({ "X-RJAI-Trace": trace, "X-Private": "secret" });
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
    contexts: { trace: { trace_id: trace, span_id: expect.stringMatching(/^[a-f0-9]{16}$/) } } });
  for (const field of ["request", "user", "breadcrumbs", "extra"]) expect(event).not.toHaveProperty(field);
  expect(JSON.parse(posts[1].body.split("\n")[2])).not.toHaveProperty("contexts");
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
  const report = installReporting(config, relay.page)!;
  await report(500, new Headers());
  await report(500, new Headers());
  expect(relay.posts).toHaveLength(1);

  const offline = fixture();
  const reportOffline = installReporting(config, offline.page)!;
  for (let i = 0; i < 11; i++) await reportOffline(503, new Headers());
  expect(offline.posts).toHaveLength(10);
});
