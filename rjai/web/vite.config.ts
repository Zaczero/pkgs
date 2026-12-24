import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { defineConfig, type UserConfig } from "vite";
import { notices } from "../playground/notices.ts";
import { noticesPath } from "../playground/wire.ts";
import { examples } from "../playground/examples.ts";
import { expectedStdout } from "../playground/tests/fixtures.ts";
import { prebuild, type Entry } from "./prebuild.ts";
import { highlight, lineNumbers } from "./highlight.ts";
import { render, validate, version, type Releases } from "./release.ts";
import { releaseFixture } from "./release.fixture.ts";
import { browserReporting } from "./reporting.ts";

// Link previews need an absolute URL and keep an image for a long time, so its
// name follows its bytes.
const previewImage = readFileSync(new URL("./preview.png", import.meta.url));
const previewFile = `assets/preview-${createHash("sha256").update(previewImage).digest("hex").slice(0, 16)}.png`;

function playground(html: string, entries: Entry[]) {
  const { example, preview } = entries[0];
  if (!example || preview === undefined) throw Error("Missing initial source or output");
  const escape = Bun.escapeHTML;
  let paint = "";
  highlight(example.source, (text, kind) => {
    paint += kind ? `<span class="${kind}">${escape(text)}</span>` : escape(text);
  });
  const fields: Record<string, string> = {
    options: entries.map(({ id, title }) => `<option value="${escape(id)}">${escape(title)}</option>`).join(""),
    // Recorded timings and example URLs belong to the document, not the reusable JS bundle.
    examples: escape(JSON.stringify(entries)),
    notices: noticesPath,
    preview: `https://rjai.monicz.dev/${previewFile}`,
    numbers: lineNumbers(example.source.split("\n").length),
    source: escape(example.source), paint, output: escape(preview),
  };
  return html.replace(/\[\[(\w+)\]\]/g, (_, key: string) => {
    if (!Object.hasOwn(fields, key)) throw Error(`Unknown playground field ${key}`);
    return fields[key];
  });
}

const compilerOrigin = "https://rjai-api.monicz.dev";
const compilePath = "/api/compile";
// Development only. The local API accepts this origin without a CORS setting.
const target = process.env.LOCAL_API ?? "http://127.0.0.1:3000";
export default defineConfig(async ({ command }): Promise<UserConfig> => {
  const production = command === "build";
  const metadata = Bun.file("release.json");
  const hasMetadata = await metadata.exists();
  if (production && !hasMetadata) throw Error("Missing release.json: supply verified release metadata before building the site");
  const release = hasMetadata ? await metadata.json() : releaseFixture;
  validate(release);
  if (production && release.linux.version !== version) {
    throw Error(`Expected RJAI ${version} in release.json; got ${release.linux.version}`);
  }
  return siteConfig(release, production ? await prebuild(release.linux) : undefined);
});

export function siteConfig(release: Releases, built?: Awaited<ReturnType<typeof prebuild>>): UserConfig {
  const entries: Entry[] = built?.manifest ?? examples.map(({ id, title, source }) => ({ id, title, example: { source } }));
  // Inline just the opening example’s recorded output. Run still loads its Wasm on demand.
  entries[0].preview = expectedStdout[entries[0].id];
  return {
    base: "./",
    appType: "mpa",
    // Only Vite and the example compiler may populate immutable /assets/.
    // Never copy unversioned public files into that namespace.
    publicDir: false,
    define: {
      __COMPILE_URL__: JSON.stringify(built ? compilerOrigin + compilePath : compilePath),
      __REPORTING__: JSON.stringify(built ? browserReporting(process.env.VITE_SENTRY_DSN, version) : null),
    },
    plugins: [{
      name: "release",
      transformIndexHtml: (html: string) => playground(render(html, release), entries),
      buildStart() {
        for (const file of built?.files ?? []) this.emitFile(file);
        if (built) this.emitFile({ type: "asset", fileName: previewFile, source: previewImage });
      },
      async generateBundle(_, bundle) {
        this.emitFile({ type: "asset", fileName: "_headers", source: await Bun.file(new URL("./public/_headers", import.meta.url)).bytes() });
        this.emitFile({ type: "asset", fileName: noticesPath.slice(1), source: notices });
        // Vite injects runtime helpers even when no browser dependencies are imported.
        const license = Bun.file(new URL("./node_modules/vite/LICENSE.md", import.meta.url));
        this.emitFile({ type: "asset", fileName: "vite-LICENSE.md", source: await license.bytes() });
        // Include notices for the SDK packages that survive tree shaking.
        const sdkPackages = new Set<string>();
        for (const chunk of Object.values(bundle)) {
          if (chunk.type !== "chunk") continue;
          for (const [id, module] of Object.entries(chunk.modules)) {
            const name = /\/node_modules\/(@sentry\/[\w-]+)\//.exec(id)?.[1];
            if (name && module.renderedLength > 0) sdkPackages.add(name);
          }
        }
        if (sdkPackages.size) {
          const licenses = await Promise.all([...sdkPackages].sort().map(async name =>
            `${name}\n\n${(await Bun.file(new URL(`./node_modules/${name}/LICENSE`, import.meta.url)).text()).trimEnd()}\n`));
          this.emitFile({ type: "asset", fileName: "sentry-LICENSE.txt", source: licenses.join("\n-----\n\n") });
        }
      },
    }],
    build: { modulePreload: false, assetsInlineLimit: 0 },
    server: {
      proxy: { [noticesPath]: target, [compilePath]: { target, changeOrigin: true, headers: { Origin: target } } },
    },
  };
}
