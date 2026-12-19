import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { readCompile } from "../runtime/compile.ts";
import { readConfig, servePlayground } from "../server.ts";
import type { Compiler } from "../slots.ts";
import { noticesLink, noticesPath } from "../wire.ts";

const origin = "https://rjai.monicz.dev";
const source = "main :: () {}";
const spoofedTrace = "0123456789abcdef".repeat(2);

async function start(): Promise<Compiler> {
  return {
    compilerVersion: "RJAI 1.2.3",
    async compile(input) {
      expect(input.source).toBe(source);
      return { status: 200, result: { ok: true, mode: input.mode, diagnostics: [], stderr: "", elapsedMs: 1 } };
    },
  };
}

function expectCors(response: Response, status: number, allowed = true) {
  expect(response.status).toBe(status);
  expect(response.headers.get("Access-Control-Allow-Origin")).toBe(allowed ? origin : null);
  expect(response.headers.get("Access-Control-Allow-Credentials")).toBeNull();
  expect(response.headers.get("Vary")?.split(", ")).toContain("Origin");
}

function expectTrace(response: Response) {
  const trace = response.headers.get("X-RJAI-Trace");
  expect(trace).toMatch(/^[a-f0-9]{32}$/);
  expect(trace).not.toBe(spoofedTrace);
  const exposed = response.headers.get("Access-Control-Expose-Headers")?.split(", ");
  expect(exposed).toContain("X-RJAI-Trace");
  expect(exposed).toContain("Retry-After");
  return trace;
}

const compilePath = "/api/compile";

test("exact browser CORS, gzip, trace and rate limit over private proxy socket", async () => {
  const dir = await mkdtemp(join(tmpdir(), "gateway-"));
  const unix = join(dir, "api.sock");
  const config = readConfig({ PLAYGROUND_SOCKET: unix, PLAYGROUND_CORS_ORIGIN: origin,
    PLAYGROUND_CLIENT_BURST: "1", PLAYGROUND_GLOBAL_BURST: "2", PLAYGROUND_GLOBAL_PER_MINUTE: "1" });
  let api: Awaited<ReturnType<typeof servePlayground>> | undefined;
  try {
    api = await servePlayground(config, start);
    const request = (path: string, init?: RequestInit) => fetch(`http://localhost${path}`, { ...init, unix });
    const preflight = (Origin: string, method = "POST", headers = "content-encoding, content-type") =>
      request(compilePath, { method: "OPTIONS", headers: { Origin,
        "Access-Control-Request-Method": method, "Access-Control-Request-Headers": headers } });
    const submit = (client?: string, Origin = origin, body = Bun.gzipSync(JSON.stringify({ source }))) =>
      request(compilePath, { method: "POST", body, headers: { Origin,
        "Content-Type": "application/json", "Content-Encoding": "gzip", "X-RJAI-Trace": spoofedTrace,
        ...(client === undefined ? {} : { "X-Playground-Client": client }) } });

    const health = await request("/api/health");
    expect(health.status).toBe(200);
    expect(await health.json()).toMatchObject({ ok: true, compilerVersion: "RJAI 1.2.3" });

    const options = await preflight(origin);
    expectCors(options, 204);
    expect(options.headers.get("Access-Control-Allow-Methods")).toBe("POST");
    expect(options.headers.get("Access-Control-Allow-Headers")).toBe("Content-Type, Content-Encoding");
    for (const response of [await preflight(origin, "PUT"), await preflight(origin, "POST", "authorization")]) {
      expectCors(response, 403);
      expect(response.headers.get("Access-Control-Allow-Headers")).toBeNull();
      await response.text();
    }
    for (const foreign of ["null", "http://rjai.monicz.dev", `${origin}.example`, "http://localhost:3000"]) {
      for (const response of [await preflight(foreign), await submit("192.0.2.1", foreign)]) {
        expectCors(response, 403, false);
        await response.text();
      }
    }
    for (const ip of [undefined, "not-an-ip", "192.0.2.1, 192.0.2.2"]) {
      const response = await submit(ip);
      expectCors(response, 400);
      expectTrace(response);
      expect(await response.json()).toEqual({ error: "Expected a single proxy client IP" });
    }

    const response = await submit("192.0.2.1");
    expectCors(response, 200);
    const trace = expectTrace(response);
    expect(response.headers.get("Link")).toBe(noticesLink);
    expect(response.headers.get("Access-Control-Expose-Headers")).toContain("Link");
    expect(await readCompile(response, () => {})).toMatchObject({ status: 200, body: { ok: true } });

    const license = await request(noticesPath, { headers: { Origin: origin } });
    expectCors(license, 200);
    expect(await license.text()).toContain("RJAI Playground — third-party notices");

    const throttled = await submit("192.0.2.1", origin, new Uint8Array([0]));
    expectCors(throttled, 429);
    expect(expectTrace(throttled)).not.toBe(trace);
    expect(Number(throttled.headers.get("Retry-After"))).toBeGreaterThan(0);
    await throttled.text();
    const another = await submit("2001:db8::1", origin, new Uint8Array([0]));
    expectCors(another, 400);
    expect(await another.json()).toEqual({ error: "Invalid JSON" });
    const full = await submit("192.0.2.2");
    expectCors(full, 429);
    await full.text();
  } finally {
    await api?.stop(true);
    await rm(dir, { recursive: true, force: true });
  }
});

test("loopback development uses only the global rate limit and ignores proxy identity", async () => {
  const api = await servePlayground(readConfig({ PORT: "0", PLAYGROUND_CLIENT_BURST: "1",
    PLAYGROUND_GLOBAL_BURST: "2", PLAYGROUND_GLOBAL_PER_MINUTE: "1" }), start);
  try {
    for (const status of [400, 400, 429]) {
      const response = await fetch(new URL(compilePath, api.url), { method: "POST", body: "{",
        headers: { Origin: api.url.origin, "Content-Type": "application/json", "X-Playground-Client": "192.0.2.1" } });
      expect(response.status).toBe(status);
      expect(response.headers.get("Access-Control-Allow-Origin")).toBeNull();
      await response.text();
    }
  } finally {
    await api.stop(true);
  }
});

test("CORS configuration rejects a wildcard and URL paths", () => {
  for (const invalid of ["*", `${origin}/playground`]) {
    expect(() => readConfig({ PLAYGROUND_CORS_ORIGIN: invalid })).toThrow("exact HTTP(S) origin");
  }
});
