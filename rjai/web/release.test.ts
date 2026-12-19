import { expect, test } from "bun:test";
import { examples } from "../playground/examples.ts";
import keywords from "../crates/jai_parse/src/keywords.json" with { type: "json" };
import { tokens } from "./highlight.ts";
import { artifactPath, buildExamples } from "./prebuild.ts";
import { platform } from "./platform.ts";
import { render, validate } from "./release.ts";

const html = await Bun.file(`${import.meta.dir}/index.html`).text();
const base = "https://github.com/Zaczero/pkgs/releases/download/rjai-1.0.0/rjai-1.0.0";
const release = {
  version: "1.0.0", date: "2026-12-13", url: base + ".tar.xz", bytes: 1048576,
  sha256: "a".repeat(64), commit: "b".repeat(40),
};
const windowsRelease = {
  ...release, url: base + "-windows-x64.zip", sha256: "c".repeat(64),
};
const macosRelease = {
  ...release, url: base + "-macos-x64.tar.xz", sha256: "d".repeat(64),
};
const armRelease = { ...release, url: base + "-macos-arm64.tar.xz", sha256: "e".repeat(64) };
const staged = { linux: release, windows: windowsRelease, "macos-x64": macosRelease };
const releases = { ...staged, "macos-arm64": armRelease,
  "linux-arm64": { ...release, url: base + "-linux-arm64.tar.xz", sha256: "f".repeat(64) },
  "windows-arm64": { ...release, url: base + "-windows-arm64.zip", sha256: "1".repeat(64) },
};

test("the page renders each archive and links to GitHub for release details", () => {
  const page = render(html, releases);
  expect(page).not.toContain("{{");
  for (const record of Object.values(releases)) {
    expect(page.split(`href="${record.url}"`)).toHaveLength(2);
    expect(page).not.toContain(record.sha256);
  }
  expect(page).not.toContain(release.commit.slice(0, 12));
  expect(page).not.toContain("SHA-256");
  expect(page).toMatch(/data-pin="[0-9a-f]{20}"/);
  for (const field of [release.date, "1.0 MiB", "MSVC build tools",
      "Xcode Command Line Tools", 'href="https://github.com/Zaczero/pkgs/tree/HEAD/rjai"',
      'href="https://github.com/Zaczero/pkgs/blob/HEAD/rjai/BUILD.md',
      'href="https://github.com/Zaczero/pkgs/releases/tag/rjai-1.0.0"']) {
    expect(page).toContain(field);
  }
  expect(page).not.toContain("no prebuilt archive");
  expect(page.indexOf('id="playground"')).toBeLessThan(page.indexOf('id="download"'));
  expect(() => render("{{typo}}", releases)).toThrow("typo");
});

test("requirements cover Linux, Windows and macOS downloads and source builds", () => {
  const page = render(html, releases).replace(/<[^>]+>/g, "");
  for (const text of ["apt install build-essential zlib1g libstdc++6 xz-utils", "gcc-aarch64-linux-gnu libc6-dev-arm64-cross",
      "-target wasm64", "LLVM 20 or newer with LLD", "On Ubuntu 26.04:",
      "git lld-22 rustup", "For static archives, install llvm-22",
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
    const guide = page.split(`data-host="${host}"`)[1].split("<h2>")[0];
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

test("local previews reserve all six slots without inventing downloads", async () => {
  const page = render(html, {}, "serve");
  const version = (await Bun.file(`${import.meta.dir}/../VERSION`).text()).trim();
  expect(page).toContain('data-pin=""');
  expect(page).toContain(`rjai-${version}.tar.xz`);
  expect(page).not.toContain("/releases/");
  for (const label of ["Linux x64", "Linux ARM64", "Windows x64", "Windows ARM64", "Apple Silicon", "Intel Mac"]) {
    expect(page).toContain(`disabled>${label}`);
  }
  expect(() => render(html, {})).toThrow("linux");
  const preview = render(html, staged, "serve");
  expect(preview).toContain("/releases/tag/rjai-1.0.0");
  for (const record of Object.values(staged)) {
    expect(preview).toContain(record.url);
    expect(preview).not.toContain(record.sha256);
  }
  expect(preview).not.toContain(release.commit.slice(0, 12));
  expect(preview).toContain("disabled>Apple Silicon");
  expect(preview).not.toContain(armRelease.url);
  expect(() => render(html, { ...staged, "macos-arm64": macosRelease }, "serve")).toThrow();
  expect(() => render(html, staged)).toThrow("linux-arm64");
  validate(await Bun.file(`${import.meta.dir}/release.json`).json(), "serve");
});

test("reject inconsistent or malformed publication data", () => {
  for (const change of [{ url: "http://example.org/rjai-1.0.0.tar.xz" }, { url: "https://example.org/rjai-0.1.0.tar.xz" },
    { url: "https://example.org/rjai-1.0.0.tar.xz" }, { url: base + ".tar.gz" },
    { date: "2026-02-29" }, { sha256: "abc" }, { bytes: -1 }, { commit: "main" }]) {
    expect(() => render(html, { ...releases, linux: { ...release, ...change } })).toThrow();
  }
  expect(() => render(html, { linux: release, "macos-x64": macosRelease })).toThrow("windows");
  const { "macos-x64": _, ...withoutIntel } = releases;
  expect(() => render(html, withoutIntel)).toThrow("macos-x64");
});

test("the release command checks archive layout and hashes the actual tarball", async () => {
  const { mkdtemp, mkdir, rm } = await import("node:fs/promises");
  const { tmpdir } = await import("node:os");
  const { inspect } = await import("./release.ts");
  const scratch = await mkdtemp(`${tmpdir()}/rjai-release-`);
  try {
    const root = `rjai-${release.version}`;
    await mkdir(`${scratch}/${root}/bin`, { recursive: true });
    const elf = Buffer.alloc(64);
    elf.set([0x7f, 69, 76, 70, 2, 1, 1]);
    elf.writeUInt16LE(3, 16);
    elf.writeUInt16LE(62, 18);
    elf.writeUInt32LE(1, 20);
    elf.writeUInt16LE(64, 52);
    await Bun.write(`${scratch}/${root}/bin/jai`, elf);
    const archive = `${scratch}/${root}.tar.xz`;
    expect(Bun.spawnSync(["tar", "-cJf", archive, "-C", scratch, root]).success).toBeTrue();
    const record = await inspect(archive, release.url, release.commit, release.date);
    const bytes = await Bun.file(archive).arrayBuffer();
    expect(record.bytes).toBe(bytes.byteLength);
    expect(record.sha256).toBe(Buffer.from(await crypto.subtle.digest("SHA-256", bytes)).toString("hex"));
    const other = `${scratch}/rjai-2.0.0.tar.xz`;
    await Bun.write(other, bytes);
    await expect(inspect(other, release.url, release.commit, release.date)).rejects.toThrow("distribution");
    expect(Bun.spawnSync(["tar", "-cf", archive, "-C", scratch, root]).success).toBeTrue();
    await expect(inspect(archive, release.url, release.commit, release.date)).rejects.toThrow("distribution");
  } finally {
    await rm(scratch, { recursive: true, force: true });
  }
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
    const part = page.split(`data-host="${host}"`)[1].split("<h2>Build from source")[0];
    expect(part).toContain('<span class="directive">$PWD</span>');
    expect(part).toContain("<h2>Platforms</h2>");
    const targets = part.split("<h2>Platforms</h2>")[1].split("</table>")[0];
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
