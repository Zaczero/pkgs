import { afterEach, expect, mock, spyOn, test } from "bun:test";
import edge from "./edge.ts";
import { downloads, hosts, publicationAssets, type Publication } from "./github.ts";
import { releaseResponse } from "./release-cache.ts";

const env = { API_ORIGIN: "https://compiler.test", PROXY_SECRET: crypto.randomUUID() };
const site = "https://site.test";
const http: { fetch(url: URL, init: RequestInit): Promise<Response> } = globalThis;
const headers = { "CF-Connecting-IP": "192.0.2.1", "Content-Type": "application/json" };
afterEach(() => mock.restore());

test("unpublished routes never go upstream, and a redirect is not followed", async () => {
  const origin = spyOn(http, "fetch").mockImplementation(async () => Response.redirect(site));
  for (const [path, status] of [["/assets/missing.js", 404], ["/api/compile", 405], ["/api/other", 404]] as const) {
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

function publication(version: string): Publication {
  const tag = `rjai-${version}`;
  const names = hosts.map(host => tag + downloads[host].suffix).concat("SHA256SUMS");
  return {
    tag_name: tag, draft: false, prerelease: false, published_at: "2026-12-01T10:00:00Z",
    assets: names.map(name => ({ name, state: "uploaded", size: 1024, digest: "sha256:" + "a".repeat(64),
      browser_download_url: `https://github.com/Zaczero/pkgs/releases/download/${tag}/${name}` })),
  };
}

// Keep stale entries to exercise the Worker's absolute expiry check too.
function releaseCache() {
  const store = new Map<string, Response>();
  const cache = {
    async match(key: string) { return store.get(key)?.clone(); },
    async put(key: string, value: Response) { store.set(key, value); },
  };
  Reflect.set(globalThis, "caches", { default: cache });
  let now = Date.now();
  spyOn(Date, "now").mockImplementation(() => now);
  return { store, advance(seconds: number) { now += seconds * 1000; } };
}
afterEach(() => { Reflect.deleteProperty(globalThis, "caches"); });

const endpoint = `${site}/api/release`;
const github = "https://api.github.com/repos/Zaczero/pkgs/releases?per_page=100&page=";

test("GET release caches one complete publication per origin for a day, including time already spent at the edge", async () => {
  const { store, advance } = releaseCache();
  const entry = publication("10.0.0");
  const first = Array(99).fill({ draft: true }).concat(publication("9.9.9"));
  const upstream = spyOn(http, "fetch").mockImplementation(async url => Response.json(
    String(url) === github + "1" ? first : [entry, { ...publication("11.0.0"), prerelease: true }],
  ));
  const get = (query: string, init?: RequestInit) => edge.fetch(new Request(endpoint + query, init), env);
  expect((await get("", { method: "POST" })).status).toBe(405);
  expect((await get("", { headers: { Origin: "https://elsewhere.test" } })).status).toBe(403);
  expect(upstream).not.toHaveBeenCalled();
  const response = await get("?pin=old", { headers: { Cookie: "test", Authorization: "client", Origin: site } });
  expect(await response.json()).toEqual({ version: "10.0.0", date: "2026-12-01", archives: publicationAssets(entry).archives });
  expect(upstream.mock.calls.map(([url]) => String(url))).toEqual([github + "1", github + "2"]);
  for (const [, init] of upstream.mock.calls) {
    expect(init).toMatchObject({ redirect: "manual", cache: "no-store" });
    expect(init.signal).toBeInstanceOf(AbortSignal);
    expect([...new Headers(init.headers).keys()].sort()).toEqual(["accept", "user-agent"]);
  }
  expect(store.get(endpoint)?.headers.get("Cache-Control")).toBe("public, max-age=86400");
  advance(86399);
  expect((await get("?pin=new")).headers.get("Cache-Control")).toBe("private, max-age=1");
  expect(upstream).toHaveBeenCalledTimes(2);
  advance(1);
  upstream.mockResolvedValueOnce(Response.json([publication("11.0.0")]));
  expect(await (await get("")).json()).toMatchObject({ version: "11.0.0" });
});

test("a failed page cannot publish a partial selection; back off internally on GitHub rate limits", async () => {
  const { advance } = releaseCache();
  const first = Array(99).fill({ draft: true }).concat(publication("1.0.0"));
  const upstream = spyOn(http, "fetch").mockResolvedValueOnce(Response.json(first))
    .mockResolvedValueOnce(new Response(null, { status: 403, headers: {
      "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": String(Math.ceil(Date.now() / 1000) + 600),
    } })).mockImplementation(async () => Response.json(first));
  for (const seconds of [0, 599]) {
    advance(seconds);
    const response = await releaseResponse(site, {});
    expect(response.status).toBe(503);
    expect(response.headers.get("Cache-Control")).toBe("no-store");
    expect(upstream).toHaveBeenCalledTimes(2);
  }
  advance(2);
  expect((await releaseResponse(site, {})).status).toBe(503);
  expect(upstream).toHaveBeenCalledTimes(12);
});

test("recheck cached assets against the deployment pins; only same-tag changes disable the fallback", async () => {
  const { advance } = releaseCache();
  const entry = publication("1.0.0");
  const pins = Object.fromEntries(publicationAssets(entry).archives.map(a => [a.host, { ...a, version: "1.0.0" }]));
  const upstream = spyOn(http, "fetch").mockImplementation(async () => Response.json([entry]));
  expect(await (await releaseResponse(site, pins)).json()).toMatchObject({ version: "1.0.0" });
  pins["macos-x64"].sha256 = "f".repeat(64);
  expect(await (await releaseResponse(site, pins)).json()).toEqual({ unavailable: "1.0.0" });
  expect(upstream).toHaveBeenCalledTimes(1);
  advance(86400);
  entry.assets.shift();
  expect(await (await releaseResponse(site, pins)).json()).toEqual({ unavailable: "1.0.0" });
  advance(300);
  upstream.mockResolvedValueOnce(Response.json([{ ...entry, published_at: "invalid" }]));
  expect((await releaseResponse(site, pins)).status).toBe(503);
  advance(300);
  const newer = publication("2.0.0");
  newer.assets.shift();
  upstream.mockResolvedValueOnce(Response.json([entry, newer]));
  expect(await (await releaseResponse(site, pins)).json()).toEqual({ unavailable: "1.0.0" });
});

test("an incomplete higher version does not hide a complete update", async () => {
  releaseCache();
  const incomplete = publication("3.0.0");
  incomplete.assets.pop();
  spyOn(http, "fetch").mockImplementation(async () => Response.json([incomplete, publication("2.0.0"), publication("1.0.0")]));
  expect(await (await releaseResponse(site, {})).json()).toMatchObject({ version: "2.0.0" });
});

test("concurrent rate limiting never replaces a successful refresh with backoff", async () => {
  releaseCache();
  const late = Promise.withResolvers<Response>();
  const limited = spyOn(http, "fetch").mockImplementationOnce(() => late.promise)
    .mockResolvedValueOnce(Response.json([publication("2.0.0")]));
  const first = releaseResponse(site, {});
  const second = await releaseResponse(site, {});
  late.resolve(new Response(null, { status: 429 }));
  await first;
  expect(second.status).toBe(200);
  expect((await releaseResponse(site, {})).status).toBe(200);
  expect(limited).toHaveBeenCalledTimes(2);
});
