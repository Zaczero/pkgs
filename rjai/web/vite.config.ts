import { defineConfig, type UserConfig } from "vite";
import { notices } from "../playground/notices.ts";
import { noticesPath } from "../playground/wire.ts";
import { examples } from "../playground/examples.ts";
import { expectedStdout } from "../playground/tests/fixtures.ts";
import { prebuild, type Entry } from "./prebuild.ts";
import { highlight, lineNumbers } from "./highlight.ts";
import { render, validate, version } from "./release.ts";
import { browserReporting } from "./reporting.ts";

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
    notices: noticesPath,
    numbers: lineNumbers(example.source.split("\n").length),
    source: escape(example.source), paint, output: escape(preview),
  };
  return html.replace(/\[\[(\w+)\]\]/g, (_, key: string) => {
    if (!Object.hasOwn(fields, key)) throw Error(`Unknown playground field ${key}`);
    return fields[key];
  });
}

// Development only. The local API accepts this origin without a CORS setting.
const target = process.env.LOCAL_API ?? "http://127.0.0.1:3000";
export default defineConfig(async ({ command, mode }): Promise<UserConfig> => {
  // Bundle the live-API site for CI, never into Wrangler's deployment directory.
  const check = command === "build" && mode === "ci";
  const rendering = check ? "serve" : command;
  const release = await Bun.file("release.json").json();
  validate(release, rendering);
  const built = rendering === "build" ? await prebuild(release.linux) : undefined;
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
      __EXAMPLES__: JSON.stringify(entries),
      __REPORTING__: JSON.stringify(command === "build" ? browserReporting(process.env.VITE_SENTRY_DSN, version) : null),
    },
    plugins: [{
      name: "release",
      transformIndexHtml: (html: string) => playground(render(html, release, rendering), entries),
      buildStart() {
        for (const file of built?.files ?? []) this.emitFile(file);
      },
      async generateBundle() {
        this.emitFile({ type: "asset", fileName: "_headers", source: await Bun.file("public/_headers").bytes() });
        this.emitFile({ type: "asset", fileName: noticesPath.slice(1), source: notices });
        // Vite injects runtime helpers even when no browser dependencies are imported.
        const license = Bun.file("node_modules/vite/LICENSE.md");
        this.emitFile({ type: "asset", fileName: "vite-LICENSE.md", source: await license.bytes() });
      },
    }],
    build: { outDir: check ? "dist-ci" : "dist", modulePreload: false, assetsInlineLimit: 0 },
    server: {
      proxy: { [noticesPath]: target, "/api/": { target, changeOrigin: true, headers: { Origin: target } } },
    },
  };
});
