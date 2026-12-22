/** Exercise the production build without a compiler or public network access. */
import { runChromium } from "../playground/tests/chromium.ts";
import type { Example } from "./prebuild.ts";

const html = await Bun.file("dist/index.html").text();
const script = new Bun.Transpiler({
  loader: "ts", define: { __EXPECT_REPORTING__: String(!!process.env.VITE_SENTRY_DSN) },
}).transformSync(await Bun.file("browser-page.ts").text());
// Even when exercising a release build, no report may leave the loopback fixture.
const policy = (await Bun.file("dist/_headers").text()).match(/Content-Security-Policy: (.+)/)![1]
  .replace(" https://sentry.monicz.dev", "");
if (!policy.split(";").some(directive => directive.trim().startsWith("connect-src ") &&
  directive.trim().split(/\s+/).includes("https://rjai-api.monicz.dev"))) {
  throw Error("Missing compiler origin in the production connect-src policy");
}
const requests: string[] = [];
const report = Promise.withResolvers<{ error?: string }>();
const fixture = Bun.serve({
  hostname: "127.0.0.1", port: 0,
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/") return new Response(html.replace("</body>", '<script src="/test.js"></script></body>'),
      { headers: { "Content-Type": "text/html", "Content-Security-Policy": policy } });
    if (pathname === "/test.js") return new Response(script, { headers: { "Content-Type": "text/javascript" } });
    if (pathname === "/requests") return Response.json(requests.splice(0));
    if (pathname === "/result" && request.method === "POST") {
      report.resolve(await request.json());
      return new Response(null, { status: 204 });
    }
    if (/\.(json|wasm)$/.test(pathname) || pathname.startsWith("/api/")) requests.push(pathname);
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
  console.log("Homepage: static downloads, prebuilt Run, assembly navigation and automatic compilation passed");
} finally {
  await fixture.stop(true);
}
