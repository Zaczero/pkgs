import { expect, test } from "bun:test";
import { examples } from "../playground/examples.ts";
import keywords from "../crates/jai_parse/src/keywords.json" with { type: "json" };
import { tokens } from "./highlight.ts";
import { artifactPath, buildExamples } from "./prebuild.ts";
import { platform } from "./platform.ts";
import { render, type Releases } from "./release.ts";
import { releaseFixture } from "./release.fixture.ts";

const html = await Bun.file(`${import.meta.dir}/index.html`).text();
const base = "https://github.com/Zaczero/pkgs/releases/download/rjai-1.0.0/rjai-1.0.0";
const release = {
  version: "1.0.0", date: "2026-12-13", url: base + "-linux-x64.tar.xz", bytes: 1048576,
  sha256: "a".repeat(64), commit: "b".repeat(40),
};
const windowsRelease = {
  ...release, bytes: 2 * 1048576, url: base + "-windows-x64.zip", sha256: "c".repeat(64),
};
const macosRelease = {
  ...release, bytes: 3 * 1048576, url: base + "-macos-x64.tar.xz", sha256: "d".repeat(64),
};
const armRelease = { ...release, bytes: 4 * 1048576, url: base + "-macos-arm64.tar.xz", sha256: "e".repeat(64) };
const staged = { linux: release, windows: windowsRelease, "macos-x64": macosRelease };
const releases = { ...staged, "macos-arm64": armRelease,
  "linux-arm64": { ...release, bytes: 5 * 1048576, url: base + "-linux-arm64.tar.xz", sha256: "f".repeat(64) },
  "windows-arm64": { ...release, bytes: 6 * 1048576, url: base + "-windows-arm64.zip", sha256: "1".repeat(64) },
};

test("the page renders each archive and links to GitHub for release details", () => {
  const page = render(html, releases);
  expect(page).not.toContain("{{");
  for (const record of Object.values(releases)) {
    const [_, card, duplicate] = page.split(`href="${record.url}"`);
    expect(duplicate).toBeUndefined();
    expect(card?.split("</dl>")[0]).toContain(`<dd>${(record.bytes / 1048576).toFixed(1)} MiB</dd>`);
    expect(page).not.toContain(record.sha256);
  }
  expect(page).not.toContain(release.commit.slice(0, 12));
  expect(page).not.toContain("SHA-256");
  expect(page).not.toMatch(/data-(pin|version)=/);
  expect(page.match(/<p class="release-info">/g)).toHaveLength(3);
  for (const field of [`<time datetime="${release.date}">${release.date}</time>`, "MSVC build tools",
      "Xcode Command Line Tools", 'href="https://github.com/Zaczero/pkgs/tree/HEAD/rjai"',
      'href="https://github.com/Zaczero/pkgs/blob/HEAD/rjai/BUILD.md',
      'href="https://github.com/Zaczero/pkgs/releases/tag/rjai-1.0.0"']) {
    expect(page).toContain(field);
  }
  expect(page).not.toContain("no prebuilt archive");
  expect(page.indexOf('id="playground"')).toBeLessThan(page.indexOf('id="download"'));
  expect(() => render("{{typo}}", releases)).toThrow("typo");
});

test("the initial HTML identifies the canonical page and organizes its download guides", async () => {
  const rewriter = new HTMLRewriter();
  const read = (selector: string, attribute: string) => {
    const values: (string | null)[] = [];
    rewriter.on(selector, { element: element => { values.push(element.getAttribute(attribute)); } });
    return values;
  };
  const canonical = read('head link[rel="canonical"]', "href");
  const homeLinks = read('header a[rel="home"]', "href");
  const previewUrl = read('head meta[property="og:url"]', "content");
  const description = read('head meta[name="description"]', "content");
  const previewDescription = read('head meta[property="og:description"]', "content");
  const peerHeadings = read('#download [data-host] h2', "id");
  const guideSubheadings = read('#download [data-host] h3', "id");
  const tableHeaders = read("#download table th", "scope");
  await rewriter.transform(new Response(render(html, releases))).text();

  expect(canonical).toEqual(["https://rjai.monicz.dev/"]);
  expect(previewUrl).toEqual(canonical);
  expect(homeLinks).toEqual([canonical[0], canonical[0]]);
  expect(description).toEqual([expect.stringContaining("unofficial compiler")]);
  expect(previewDescription).toEqual(description);
  expect(peerHeadings).toHaveLength(0);
  expect(guideSubheadings).toHaveLength(6);
  expect(tableHeaders.filter(scope => scope === "row")).toHaveLength(7);
  expect(tableHeaders.filter(scope => scope === "col")).toHaveLength(9);
  expect(tableHeaders).toHaveLength(16);
});

test("requirements cover Linux, Windows and macOS downloads and source builds", () => {
  const page = render(html, releases).replace(/<[^>]+>/g, "");
  for (const text of ["apt install build-essential zlib1g libstdc++6 xz-utils", "gcc-aarch64-linux-gnu libc6-dev-arm64-cross",
      "-target wasm64", "LLVM 20 or newer with LLD", "On Ubuntu 26.04:",
      "git lld-22 rustup", "To create static libraries, install llvm-22",
      "clone --depth 1 https://github.com/Zaczero/pkgs", "pkgs/rjai", "run crates/jai_driver/tests/hello.jai",
      "Linux x64 download", "glibc 2.35", "GLIBCXX_3.4.30", "zlib and libstdc++",
      "Developer PowerShell", "-target windows-arm64", "Windows SDK", "Xcode Command Line Tools", "brew install lld",
      "Windows setup instructions", "macOS setup instructions"]) {
    expect(page).toContain(text);
  }
  expect(page.match(/cargo build --release --locked -p jai_driver --bin jai/g)).toHaveLength(3);
  expect(page.match(/target\/release\/jai run/g)).toHaveLength(2);
  expect(page).toContain(String.raw`.\target\release\jai.exe run`);
  expect(page).not.toContain("Windows and macOS are currently unsupported");
  expect(page).not.toContain("Linux-only for now");
  expect(page).not.toContain("llvm-22-dev");
  expect(page).not.toContain("llvm-config-22 --bindir");
  expect(page).not.toContain("no prebuilt archive");
});

test("each install guide separates shell setup, Jai source and run commands", () => {
  const page = render(html, releases);
  for (const host of ["linux", "windows", "macos"] as const) {
    const guide = page.split(`data-host="${host}"`)[1].split("<h3>")[0];
    const blocks = Array.from(guide.matchAll(/<pre>(.*?)<\/pre>/gs), m => m[1].replace(/<[^>]+>/g, ""));
    expect(blocks).toHaveLength(3);
    const primary = host === "macos" ? "macos-arm64" : host;
    expect(blocks[0]).toContain(new URL(releases[primary].url).pathname.split("/").at(-1)!);
    expect(blocks[0]).not.toMatch(/setup\.(cmd|sh)/);
    expect(blocks[0]).toEndWith(host === "windows"
      ? `$env:Path = "$PWD\\rjai-${release.version}\\bin;$env:Path"`
      : `export PATH="$PWD/rjai-${release.version}/bin:$PATH"`);
    const caption = guide.match(/<figure><figcaption>(.*?)<\/figcaption>/s)?.[1];
    expect(caption?.replace(/<[^>]+>/g, "").trim()).toBe("hello.jai");
    expect(blocks[1]).toStartWith('#import "Basic";');
    expect(blocks[2]).toBe("jai run hello.jai\njai help");
  }
});

test("the renderer needs all six archives and uses the same guides with a local fixture", () => {
  expect(() => render(html, {})).toThrow("linux");
  for (const host of Object.keys(releases) as (keyof Releases)[]) {
    const incomplete: Partial<Releases> = { ...releases };
    delete incomplete[host];
    expect(() => render(html, incomplete)).toThrow(`Missing ${host} release`);
  }
  const preview = render(html, releaseFixture);
  expect(preview.match(/class="fetch" href=/g)).toHaveLength(6);
  expect(preview.match(/class="[^"]*filename">rjai-0\.0\.0/g)).toHaveLength(3);
});

test("reject inconsistent or malformed publication data", () => {
  for (const change of [{ url: "http://example.org/rjai-1.0.0-linux-x64.tar.xz" }, { url: base + ".tar.xz" }, { url: base + "-linux-x64.tar.gz" },
    { date: "2026-02-29" }, { sha256: "abc" }, { bytes: -1 }, { commit: "main" }]) {
    expect(() => render(html, { ...releases, linux: { ...release, ...change } })).toThrow();
  }
  for (const change of [{ url: release.url }, { version: "0.1.0", url: windowsRelease.url.replaceAll("1.0.0", "0.1.0") },
    { date: "2026-01-01" }, { commit: "c".repeat(40) }]) {
    expect(() => render(html, { ...releases, windows: { ...windowsRelease, ...change } })).toThrow();
  }
  expect(() => render(html, { ...releases, "macos-arm64": macosRelease })).toThrow();
  const unknownHost = { ...releases, win: windowsRelease };
  expect(() => render(html, unknownHost)).toThrow("Unknown release host: win");
});

test("the editor classifies Jai tokens, nested comments and here-strings", () => {
  const classify = (source: string) => tokens(source).map(([kind, start, end]) => `${kind}:${source.slice(start, end)}`);
  expect(classify('#import "Basic"; // hi\nfor 1..n x: s64 = 0x1F + 2.5;')).toEqual([
    "directive:#import", 'string:"Basic"', "comment:// hi", "keyword:for", "number:1", "type:s64", "number:0x1F", "number:2.5",
  ]);
  expect(classify("a /* b /* c */ d */ return")).toEqual(["comment:/* b /* c */ d */", "keyword:return"]);
  expect(classify('s :: #string END\nif "x"\nEND\nif')).toEqual(["directive:#string END", 'string:\nif "x"\n', "directive:END", "keyword:if"]);
  expect(classify('"open\nx1 /* never closed')).toEqual(['string:"open', "comment:/* never closed"]);
});

test("the editor highlights joined Jai identifiers by their complete spelling", () => {
  const source = "// value\\ _threshold\nif\\\t x in\\   t int\\ _value value\\    _threshold abc\\ 42 π\\ if\n" +
    '"if\\ x" #string END\nif\\ x\nEND\n' + "ret\\ur\\ n; in\\ \r\nt else";
  expect(tokens(source).map(([kind, start, end]) => [kind, source.slice(start, end)])).toEqual([
    ["comment", "// value\\ _threshold"], ["keyword", "if\\\t x"], ["type", "in\\   t"],
    ["string", '"if\\ x"'], ["directive", "#string END"], ["string", "\nif\\ x\n"], ["directive", "END"],
    ["keyword", "ret\\ur\\ n"], ["keyword", "else"],
  ]);
});

test("every word the compiler reserves is highlighted as a keyword", () => {
  for (const word of keywords) expect(tokens(word)).toEqual([["keyword", 0, word.length]]);
});

test("prebuilt paths identify the source, optimization, distribution and emitted bytes", () => {
  const input = { mode: "run", opt: "debug", source: "main :: () {}" } as const;
  const bytes = Uint8Array.of(0, 97, 115, 109);
  const path = artifactPath(release, input, bytes);
  expect(path).toMatch(/^assets\/[0-9a-f]{64}\.wasm$/);
  expect(artifactPath(release, input, bytes.slice())).toBe(path);
  expect(artifactPath(release, { ...input, source: input.source + " " }, bytes)).not.toBe(path);
  expect(artifactPath(release, { ...input, opt: "release" }, bytes)).not.toBe(path);
  expect(artifactPath({ ...release, sha256: "c".repeat(64) }, input, bytes)).not.toBe(path);
  expect(artifactPath(release, input, bytes.slice(1))).not.toBe(path);
  const asm = { ...input, mode: "asm", target: "wasm64" } as const;
  const listing = artifactPath(release, asm, bytes);
  expect(listing).toMatch(/^assets\/[0-9a-f]{64}\.asm\.json$/);
  expect(artifactPath(release, { ...asm, target: "linux-x64" }, bytes)).not.toBe(listing);
});

test("prebuild bounds parallel compiles without reordering examples or modes", async () => {
  let active = 0, peak = 0, started = 0;
  const { manifest, files } = await buildExamples(release, async input => {
    peak = Math.max(peak, ++active);
    started++;
    await Promise.resolve();
    if (input.opt === "debug") await Promise.resolve(); // Release finishes first.
    active--;
    const result = { ok: true, mode: input.mode, elapsedMs: 1, stderr: "", diagnostics: [] };
    if (input.mode === "asm") {
      const asm = new TextEncoder().encode(JSON.stringify({ format: "jai-assembly", version: 1, target: input.target,
        functions: [{ name: "main", lines: [[1, input.opt]] }] }));
      return { status: 200, result: { ...result, target: input.target, asm, asmBytes: asm.length } };
    }
    const wasm = new TextEncoder().encode(input.source + input.opt);
    return { status: 200, result: { ...result, wasm } };
  }, 2);
  expect(peak).toBe(2);
  expect(started).toBe(8 * examples.length);
  expect(manifest.map(entry => entry.id)).toEqual(examples.map(example => example.id));
  expect(manifest[0].example?.source).toBe(examples[0].source);
  const listings = new Map(files.filter(f => f.fileName.endsWith(".asm.json")).map(f => [`./${f.fileName}`, f.source]));
  expect(listings.size).toBe(6 * examples.length);
  for (const entry of manifest) {
    const example = entry.example ?? JSON.parse(String(files.find(f => `./${f.fileName}` === entry.url)!.source));
    for (const target of ["linux-x64", "linux-arm64", "wasm64"]) for (const opt of ["debug", "release"]) {
      const asset = example.builds[target][opt];
      expect(asset.build).not.toHaveProperty("asm");
      const record = JSON.parse(new TextDecoder().decode(listings.get(asset.url) as Uint8Array));
      expect(record.target).toBe(target);
      expect(record.functions[0].lines).toEqual([[1, opt]]);
    }
  }
  expect(files.filter(file => file.fileName.endsWith(".wasm")).map(file => file.source)).toEqual(
    examples.flatMap(({ source }) => ["debug", "release"].map(opt => new TextEncoder().encode(source + opt))),
  );
});

test("prebuild drains admitted jobs on failure and reports the first error in source order", async () => {
  const finished: string[] = [];
  const build = buildExamples(release, async input => {
    if (input.opt === "debug") await Promise.resolve();
    finished.push(input.opt);
    throw Error(`failed ${input.opt}`);
  }, 2);
  await expect(build).rejects.toThrow("failed debug");
  expect(finished).toEqual(["release", "debug"]);
});

test("platform hints are local defaults, never stronger than a reader’s choice", () => {
  expect(platform("Windows NT 10.0", null)).toBe("windows");
  expect(platform("Macintosh; Intel Mac OS X", "bad")).toBe("macos");
  expect(platform("iPad; CPU OS 16 like Mac OS X", null)).toBe("linux");
  expect(platform("Macintosh Mobile", null)).toBe("linux");
  expect(platform("Windows NT 10.0", "macos")).toBe("macos");
  expect(platform("Macintosh", "linux")).toBe("linux");
});

test("each platform lists its targets and only its own downloads", () => {
  const page = render(html, releases);
  for (const host of ["windows", "macos", "linux"] as const) {
    const part = page.split(`data-host="${host}"`)[1].split("<h3>Build from source")[0];
    expect(part).toContain('<span class="directive">$PWD</span>');
    expect(part).toContain("<h3>Platforms</h3>");
    const targets = part.split("<h3>Platforms</h3>")[1].split("</table>")[0];
    const wasm = targets.split("-target wasm64")[1];
    expect(wasm).toContain(host === "linux" ? "zlib1g libstdc++6" : "LLVM and LLD");
    expect(targets).not.toContain("Memory64");
    expect(part).toContain("/blob/HEAD/rjai/BUILD.md#wasm64");
    expect(part).toContain("Memory64");
    for (const [key, record] of Object.entries(releases)) {
      const visible = key.startsWith(host);
      expect(part.includes(`href="${record.url}"`)).toBe(visible);
      if (visible && key.startsWith("macos")) expect(part).toContain(`-target ${key}`);
    }
  }
});
