import { afterEach, expect, mock, spyOn, test } from "bun:test";
import edge from "./edge.ts";

const env = { API_ORIGIN: "https://compiler.test", PROXY_SECRET: crypto.randomUUID() };
const site = "https://site.test";
const http: { fetch(url: URL, init: RequestInit): Promise<Response> } = globalThis;
const headers = { "CF-Connecting-IP": "192.0.2.1", "Content-Type": "application/json" };
afterEach(() => mock.restore());

test("unpublished routes never go upstream, and a redirect is not followed", async () => {
  const origin = spyOn(http, "fetch").mockImplementation(async () => Response.redirect(site));
  for (const [path, status] of [["/assets/missing.js", 404], ["/api/compile", 405], ["/api/other", 404], ["/api/release?pin=old", 404]] as const) {
    const response = await edge.fetch(new Request(site + path, { headers }), env);
    expect(response.status).toBe(status);
    expect(response.headers.get("Cache-Control")).toBe("no-store");
  }
  expect(origin).not.toHaveBeenCalled();
  const catalog = await edge.fetch(new Request(site + "/api/examples", { headers }), env);
  expect(catalog.headers.get("Cache-Control")).toBe("public, max-age=300");
  expect(await catalog.json()).toContainEqual(expect.objectContaining({ id: "hello" }));
  expect(origin).not.toHaveBeenCalled();
  const health = await edge.fetch(new Request(site + "/api/health", { headers }), env);
  expect(health.status).toBe(502);
  expect(health.headers.get("Cache-Control")).toBe("no-store");
  expect(origin).toHaveBeenLastCalledWith(new URL(env.API_ORIGIN + "/api/health"),
    expect.objectContaining({ method: "GET", redirect: "manual", cache: "no-store" }));
});

test("compile relays only trusted headers, streams JSON and preserves retry timing", async () => {
  const body = JSON.stringify({ source: "main :: () {}" });
  const request = new Request(site + "/api/compile?discard", {
    method: "POST", body, headers: { ...headers, Authorization: "client", Cookie: "test", Origin: site,
      "X-Playground-Client": "client", "X-RJAI-Trace": "a".repeat(32) },
  });
  let received: Request | undefined;
  let text = "";
  spyOn(http, "fetch").mockImplementation(async (url, init) => {
    received = new Request(url, init);
    text = await received.text();
    return new Response("busy", { status: 429, headers: { "Retry-After": "5", "Set-Cookie": "test" } });
  });
  const result = await edge.fetch(request, env);
  expect(received!.url).toBe(env.API_ORIGIN + "/api/compile");
  expect(received!.method).toBe("POST");
  expect(text).toBe(body);
  expect([...received!.headers.keys()].sort()).toEqual(["accept-encoding", "authorization", "content-type", "x-playground-client", "x-rjai-trace"]);
  const trace = received!.headers.get("X-RJAI-Trace");
  expect(trace).toMatch(/^[a-f0-9]{32}$/);
  expect(trace).not.toBe("a".repeat(32));
  expect(result.headers.get("X-RJAI-Trace")).toBe(trace);
  expect(received!.headers.get("Authorization")).toBe(`Bearer ${env.PROXY_SECRET}`);
  expect(received!.headers.get("X-Playground-Client")).toBe(headers["CF-Connecting-IP"]);
  expect(result.status).toBe(429);
  expect(result.headers.get("Content-Type")).toBe("application/json");
  expect(result.headers.get("Retry-After")).toBe("5");
  expect(result.headers.get("Cache-Control")).toBe("no-store");
  expect(result.headers.has("Set-Cookie")).toBeFalse();
  expect(await result.text()).toBe("busy");
});

test("reject oversized uploads at the headers or when the stream crosses the budget", async () => {
  const origin = spyOn(http, "fetch").mockImplementation(async (_, init) => {
    await new Response(init?.body).arrayBuffer();
    return new Response();
  });
  const request = (extra: Record<string, string>) => new Request(site + "/api/compile", {
    headers: { ...headers, ...extra }, method: "POST", body: "x".repeat(400000),
  });
  expect((await edge.fetch(request({ "Content-Length": "400000" }), env)).status).toBe(413);
  expect(origin).not.toHaveBeenCalled();
  expect((await edge.fetch(request({}), env)).status).toBe(413);
  expect(origin).toHaveBeenCalledTimes(1);
});

test("compile progress crosses the edge before upstream completion", async () => {
  const stream = new TransformStream<Uint8Array, Uint8Array>();
  const writer = stream.writable.getWriter();
  spyOn(http, "fetch").mockImplementation(async () => new Response(stream.readable, {
    headers: { "Content-Type": "application/vnd.rjai.compile", "Set-Cookie": "test" },
  }));
  const result = await edge.fetch(new Request(site + "/api/compile", { method: "POST", headers }), env);
  expect(result.headers.get("Content-Type")).toBe("application/vnd.rjai.compile");
  expect(result.headers.get("X-Content-Type-Options")).toBe("nosniff");
  expect(result.headers.get("Link")).toBe('</playground-notices.txt>; rel="license"');
  expect(result.headers.has("Set-Cookie")).toBeFalse();
  const reader = result.body!.getReader();
  const progress = new TextEncoder().encode('{"state":"compiling"}\n');
  const [chunk] = await Promise.all([reader.read(), writer.write(progress)]);
  expect(chunk.value).toEqual(progress);
  await writer.close();
  expect((await reader.read()).done).toBeTrue();
});

test("the edge preserves gzip requests and the origin's flushed response encoding", async () => {
  const body = Bun.gzipSync('{"source":"main :: () {}"}');
  const request = (coding: string) => new Request(site + "/api/compile", {
    method: "POST", headers: { ...headers, "Content-Encoding": coding }, body,
  });
  const upstream = spyOn(http, "fetch").mockImplementation(async (_, init) => {
    const req = new Request(env.API_ORIGIN, init);
    expect(req.headers.get("Content-Encoding")).toBe("gzip");
    expect(req.headers.get("Accept-Encoding")).toBe("br, gzip");
    expect(new Uint8Array(await req.arrayBuffer())).toEqual(body);
    return new Response(body, { headers: { "Content-Type": "application/vnd.rjai.compile", "Content-Encoding": "gzip" } });
  });
  expect((await edge.fetch(request("gzip, gzip"), env)).status).toBe(415);
  expect(upstream).not.toHaveBeenCalled();
  const response = await edge.fetch(request("gzip"), env);
  expect(response.headers.get("Content-Encoding")).toBe("gzip");
  expect(response.headers.get("Vary")).toBe("Accept-Encoding");
  expect(response.headers.get("Cache-Control")).toBe("no-store, no-transform");
  expect(new Uint8Array(await response.arrayBuffer())).toEqual(body);
});
