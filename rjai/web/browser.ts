/** Exercise the production build without a compiler or public network access. */
import { runChromium } from "../playground/tests/chromium.ts";
import { archiveName, hosts, repository } from "./github.ts";
import type { Example } from "./prebuild.ts";

const html = await Bun.file("dist/index.html").text();
const script = new Bun.Transpiler({ loader: "ts" }).transformSync(await Bun.file("browser-page.ts").text());
// Even when exercising a release build, no report may leave the loopback fixture.
const policy = (await Bun.file("dist/_headers").text()).match(/Content-Security-Policy: (.+)/)![1]
  .replace(" https://sentry.monicz.dev", "");
const requests: string[] = [];
const publish = Promise.withResolvers<void>();
const version = "100.10.0";
const archives = hosts.map(host => {
  const name = archiveName(host, version);
  return { host, name, url: `${repository}/releases/download/rjai-${version}/${name}`,
    bytes: 42 * 1048576, sha256: "c".repeat(64) };
});
const report = Promise.withResolvers<{ error?: string }>();
const fixture = Bun.serve({
  hostname: "127.0.0.1", port: 0,
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/") return new Response(html.replace("</body>", '<script src="/test.js"></script></body>'),
      { headers: { "Content-Type": "text/html", "Content-Security-Policy": policy } });
    if (pathname === "/test.js") return new Response(script, { headers: { "Content-Type": "text/javascript" } });
    if (pathname === "/requests") return Response.json(requests.splice(0));
    if (pathname === "/publish") {
      publish.resolve();
      return new Response(null, { status: 204 });
    }
    if (pathname === "/result" && request.method === "POST") {
      report.resolve(await request.json());
      return new Response(null, { status: 204 });
    }
    if (/\.(json|wasm)$/.test(pathname) || pathname.startsWith("/api/")) requests.push(pathname);
    if (pathname === "/api/release") {
      await publish.promise;
      return Response.json({ version, date: "2026-12-10", archives });
    }
    if (request.headers.get("Sec-Fetch-Dest") === "worker") requests.push("worker");
    if (/^\/assets\/stack-[a-f0-9]+\.json$/.test(pathname)) {
      const example: Example = await Bun.file(`dist${pathname}`).json();
      // Leave the actual debug artifacts and measurements alone; simulate one older bundle.
      const build = example.builds?.["linux-x64"]?.release?.build;
      if (!build) throw Error("Missing Tiny Language release assembly");
      delete build.compilerTimingsMs;
      delete build.phasesMs;
      return Response.json(example);
    }
    if (pathname === "/playground-notices.txt" || /^\/assets\/[\w.-]+$/.test(pathname)) return new Response(Bun.file(`dist${pathname}`));
    return new Response(null, { status: 404 });
  },
});
try {
  await runChromium(fixture.url, report.promise);
  console.log("Homepage: live downloads, prebuilt Run, assembly navigation and automatic compilation passed");
} finally {
  await fixture.stop(true);
}
