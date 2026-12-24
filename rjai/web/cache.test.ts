import { expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { build } from "vite";
import { examples } from "../playground/examples.ts";
import { noticesPath } from "../playground/wire.ts";
import { buildExamples } from "./prebuild.ts";
import { releaseFixture } from "./release.fixture.ts";
import { siteConfig } from "./vite.config.ts";

const selected = examples[1]; // The first example is inlined; later ones have their own URL.

function buildFixture(elapsedMs = 1, wasmByte = 0) {
  return buildExamples(releaseFixture.linux, async input => {
    const changed = input.source === selected.source && input.mode === "run" && input.opt === "debug";
    const inline = input.source === examples[0].source;
    const result = { ok: true, mode: input.mode, elapsedMs: changed || inline ? elapsedMs : 1, stderr: "", diagnostics: [] };
    if (input.mode === "asm") {
      const asm = new TextEncoder().encode(JSON.stringify({ format: "jai-assembly", version: 1, target: input.target,
        functions: [{ name: "main", lines: [[1, input.opt]] }] }));
      return { status: 200, result: { ...result, target: input.target, asm, asmBytes: asm.length } };
    }
    const wasm = Uint8Array.of(0, 97, 115, 109, changed ? wasmByte : 0);
    return { status: 200, result: { ...result, wasm, wasmBytes: wasm.length } };
  }, 1);
}

async function buildSelectedExample(elapsedMs = 1, wasmByte = 0) {
  const { manifest, files } = await buildFixture(elapsedMs, wasmByte);
  const otherUrls = manifest.filter(entry => entry.url && entry.id !== selected.id).map(entry => entry.url);
  const url = manifest.find(entry => entry.id === selected.id)!.url;
  const json = files.find(file => `./${file.fileName}` === url)?.source;
  if (typeof json !== "string") throw Error(`Missing example metadata at ${url}`);
  const wasmUrl = JSON.parse(json).builds.run.debug.url;
  const wasm = files.find(file => `./${file.fileName}` === wasmUrl)?.source;
  const hash = createHash("sha256").update(json).digest("hex");
  expect(url).toBe(`./assets/${selected.id}-${hash}.json`);
  expect(wasmUrl).toMatch(/^\.\/assets\/[0-9a-f]{64}\.wasm$/);
  return { url, wasmUrl, wasm, otherUrls };
}

test("example metadata and Wasm URLs follow their own bytes", async () => {
  const baseline = await buildSelectedExample();
  expect(await buildSelectedExample()).toEqual(baseline);
  const metadataChange = await buildSelectedExample(2);
  expect(metadataChange.url).not.toBe(baseline.url);
  expect(metadataChange.wasmUrl).toBe(baseline.wasmUrl);
  expect(metadataChange.otherUrls).toEqual(baseline.otherUrls);

  const bytesChange = await buildSelectedExample(1, 1);
  expect(bytesChange.wasm).toEqual(Uint8Array.of(0, 97, 115, 109, 1));
  expect(bytesChange.wasmUrl).not.toBe(baseline.wasmUrl);
  expect(bytesChange.url).not.toBe(baseline.url);
  expect(bytesChange.otherUrls).toEqual(baseline.otherUrls);
});

test("the production browser bundles stay reusable when only recorded timing changes", async () => {
  async function bundle(elapsedMs: number) {
    const fixture = await buildFixture(elapsedMs);
    // Attribute delimiters, markup and an entity must not be interpreted by the HTML parser.
    fixture.manifest[0].title = `"' <script> &quot;`;
    const config = siteConfig(releaseFixture, fixture);
    const result = await build({ ...config, configFile: false, root: import.meta.dir, logLevel: "error",
      build: { ...config.build, write: false } });
    if (!("output" in result)) throw Error("Expected a single Vite build output");
    const html = result.output.find(file => file.fileName === "index.html");
    if (html?.type !== "asset" || typeof html.source !== "string") throw Error("Missing index.html");
    const data: (string | null)[] = [];
    new HTMLRewriter().on("select#examples", { element(el) { data.push(el.getAttribute("data-examples")); } }).transform(html.source);
    expect(data).toEqual([Bun.escapeHTML(JSON.stringify(fixture.manifest))]);
    expect(html.source).not.toContain(fixture.manifest[0].title);
    const scripts = new Map<string, string | Uint8Array>();
    for (const file of result.output) if (file.fileName.endsWith(".js")) {
      scripts.set(file.fileName, file.type === "chunk" ? file.code : file.source);
    }
    expect([...scripts.keys()].some(name => /^assets\/index-[\w-]+\.js$/.test(name))).toBe(true);
    expect([...scripts.keys()].some(name => /^assets\/worker-[\w-]+\.js$/.test(name))).toBe(true);
    return { data, scripts: Object.fromEntries(scripts) };
  }
  const first = await bundle(1);
  const second = await bundle(2);
  expect(second.data).not.toEqual(first.data);
  expect(second.scripts).toEqual(first.scripts);
});

test("the link preview image is published at its absolute URL with its real size", async () => {
  const config = siteConfig(releaseFixture, await buildFixture());
  const result = await build({ ...config, configFile: false, root: import.meta.dir, logLevel: "error",
    build: { ...config.build, write: false } });
  if (!("output" in result)) throw Error("Expected a single Vite build output");
  const html = result.output.find(file => file.fileName === "index.html");
  if (html?.type !== "asset" || typeof html.source !== "string") throw Error("Missing index.html");
  const meta: Record<string, string | null> = {};
  let canonical = "";
  new HTMLRewriter()
    .on("head meta[property], head meta[name]", { element(el) {
      meta[(el.getAttribute("property") ?? el.getAttribute("name"))!] = el.getAttribute("content");
    } })
    .on('head link[rel="canonical"]', { element(el) { canonical = el.getAttribute("href")!; } })
    .transform(html.source);
  const url = meta["og:image"]!;
  expect(url).toStartWith(`${canonical}assets/preview-`);
  const image = result.output.find(file => canonical + file.fileName === url);
  if (image?.type !== "asset" || typeof image.source === "string") throw Error(`Missing ${url}`);
  const png = Buffer.from(image.source);
  expect(png.toString("latin1", 1, 4)).toBe("PNG");
  expect([png.readUInt32BE(16), png.readUInt32BE(20)].map(String)).toEqual([meta["og:image:width"]!, meta["og:image:height"]!]);
  expect(meta["og:image:alt"]).toBeTruthy();
  expect(meta["twitter:card"]).toBe("summary_large_image");
});

test("only fingerprinted assets receive an immutable lifetime", async () => {
  const headers = await Bun.file(new URL("./public/_headers", import.meta.url)).text();
  const cacheRules: [string, string][] = [];
  let pattern = "";
  for (const line of headers.split(/\r?\n/)) {
    if (!line.trim() || line.trimStart().startsWith("#")) continue;
    if (!/^\s/.test(line)) pattern = line.trimEnd();
    const cache = /^\s+Cache-Control:\s*(.+)$/i.exec(line);
    if (cache) cacheRules.push([pattern, cache[1].trim()]);
  }
  expect(cacheRules).toEqual([
    ["/", "no-cache"],
    ["/index.html", "no-cache"],
    ["/assets/*", "public, max-age=31536000, immutable"],
  ]);
  // Root-level notices and licenses use Cloudflare Static Assets' revalidation default.
  expect(noticesPath).not.toStartWith("/assets/");
});
