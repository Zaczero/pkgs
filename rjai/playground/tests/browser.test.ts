import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { RunResult } from "../runtime/memory64.ts";
import { readConfig, servePlayground } from "../server.ts";
import { runChromium } from "./chromium.ts";
import { expectedStdout } from "./fixtures.ts";
import { expectExample } from "./example-output.ts";

test("headless Chromium fetches, builds and executes every example using the site-facing runtime", async () => {
  const transpiler = new Bun.Transpiler({ loader: "ts" });
  async function script(path: string) {
    return transpiler.transformSync(await Bun.file(join(import.meta.dir, path)).text());
  }
  const memory64 = await script("../runtime/memory64.ts");
  const scripts: Record<string, string> = {
    "/browser.ts": await script("browser.ts"),
    "/wire.ts": await script("../wire.ts"),
    "/runtime/compile.ts": await script("../runtime/compile.ts"),
    "/runtime/artifact.ts": await script("../runtime/artifact.ts"),
    "/runtime/memory64.ts": memory64,
    "/playground/runtime/memory64.ts": memory64,
    "/playground/runtime/terminal.ts": await script("../runtime/terminal.ts"),
    "/web/worker.ts": await script("../../web/worker.ts"),
    "/web/audio.ts": await script("../../web/audio.ts"),
  };
  type Report = { error?: string; runs?: Record<string, RunResult> };
  const report = Promise.withResolvers<Report>();
  const fixture = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    async fetch(request) {
      const { pathname } = new URL(request.url);
      if (pathname === "/") return new Response(Bun.file(join(import.meta.dir, "browser.html")));
      if (pathname === "/result" && request.method === "POST") {
        report.resolve(await request.json() as Report);
        return new Response(null, { status: 204 });
      }
      if (Object.hasOwn(scripts, pathname)) {
        return new Response(scripts[pathname], { headers: { "Content-Type": "text/javascript" } });
      }
      return new Response(null, { status: 404 });
    },
  });
  let api: Awaited<ReturnType<typeof servePlayground>> | undefined;
  let scratchRoot: string | undefined;
  try {
    scratchRoot = await mkdtemp(join(tmpdir(), "playground-api-"));
    api = await servePlayground({ ...readConfig(), port: 0, corsOrigin: fixture.url.origin, scratchRoot });
    const launch = new URL(fixture.url);
    launch.searchParams.set("api", api.url.origin);
    const result = await runChromium(launch, report.promise);
    if (!result.runs) throw new Error("Missing browser results");
    expect(Object.keys(result.runs).sort()).toEqual(Object.keys(expectedStdout).sort());
    for (const id of Object.keys(expectedStdout)) {
      expectExample(id, result.runs[id]);
    }
  } finally {
    await api?.stop(true);
    await fixture.stop(true);
    if (scratchRoot) await rm(scratchRoot, { recursive: true, force: true });
  }
}, 35_000);
