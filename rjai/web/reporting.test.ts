import { expect, test } from "bun:test";
import { browserReporting, installReporting } from "./reporting.ts";

const dsn = `https://${"a".repeat(32)}@sentry.monicz.dev/42`;
const config = browserReporting(dsn, "1.2.3");
const origin = "https://example.test";

function fixture() {
  const posts: (RequestInit & { url: string; body: string })[] = [];
  const page = Object.assign(new EventTarget(), {
    location: { origin },
    performance: { getEntriesByName: (name: string) => name.includes("secret") ? [] : [{}] },
    async fetch(url: string, init: RequestInit) {
      posts.push({ ...init, url, body: String(init.body) });
      throw Error("Offline");
    },
  }) as unknown as Window;
  return { page, posts };
}

test("browser reporting is optional and accepts only public ingestion DSNs", () => {
  expect(installReporting(browserReporting(undefined, "1.2.3"), fixture().page)).toBeUndefined();
  for (const bad of [dsn.replace("@", ":secret@"), dsn.replace(".dev", ".dev.example"), dsn + "?secret"]) {
    expect(() => browserReporting(bad, "1.2.3")).toThrow("VITE_SENTRY_DSN");
  }
});

test("compiler failures correlate on a valid trace without sending response headers", () => {
  const { page, posts } = fixture();
  const report = installReporting(config, page)!;
  const trace = "b".repeat(32);
  const headers = new Headers({ "X-RJAI-Trace": trace, "X-Private": "secret" });
  report(429, headers);
  report(500, headers);
  headers.set("X-RJAI-Trace", trace + "secret");
  report(503, headers);
  expect(posts).toHaveLength(2);
  expect(posts[0].url).toBe("https://sentry.monicz.dev/api/42/envelope/");
  expect(posts[0].method).toBe("POST");
  expect(posts[0].credentials).toBe("omit");
  expect(posts[0].referrerPolicy).toBe("no-referrer");
  expect(posts[0].redirect).toBe("error");
  const raw = posts[0].body;
  expect(raw).not.toContain("secret");
  const [header, item, event] = raw.split("\n").map(line => JSON.parse(line));
  expect(header).toMatchObject({ event_id: event.event_id, dsn });
  expect(item.type).toBe("event");
  expect(event).toMatchObject({ release: "rjai@1.2.3", environment: "production", tags: { component: "website" },
    contexts: { trace: { trace_id: trace, span_id: expect.stringMatching(/^[a-f0-9]{16}$/) } } });
  expect(posts[1].body).not.toContain("secret");
});

test("uncaught errors and rejections retain only bounded, same-site asset positions", () => {
  const { page, posts } = fixture();
  installReporting(config, page);
  const error = Error("secret");
  error.stack = `Error: secret\n    at https://other.example/assets/index.js:2:1\n    at ${origin}/assets/secret.js:1:2`;
  page.dispatchEvent(Object.assign(new Event("error"), { error }));
  expect(posts).toHaveLength(0);
  error.stack += `\n    at secret (${origin}/assets/index-abcd.js?secret:1:42)\nsecret@${origin}/assets/audio-123.js:2:3`;
  page.dispatchEvent(Object.assign(new Event("error"), { error }));
  error.stack += `\n    at ${origin}/assets/index-abcd.js:1:2`.repeat(100);
  page.dispatchEvent(Object.assign(new Event("unhandledrejection"), { reason: error }));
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
