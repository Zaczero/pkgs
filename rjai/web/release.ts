/** The release record is public. Validate before writing it and before rendering static HTML. */
import { basename } from "node:path";
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";
import { archiveName, archiveSize, checkAssetUrl, downloads, hosts, repository as repo, validDate, validVersion, type Host } from "./github.ts";

export const version = readFileSync(new URL("../VERSION", import.meta.url), "utf8").trimEnd();
if (!validVersion(version)) throw Error("Invalid RJAI VERSION");

export interface Release {
  version: string;
  /** Publication day in UTC, YYYY-MM-DD. */
  date: string;
  url: string;
  bytes: number;
  sha256: string;
  /** Full source commit the archive was built from. */
  commit: string;
}

export type Releases = Record<Host, Release>;
type Staging = Partial<Releases>;

function checkHost(host: string): asserts host is Host {
  if (!Object.hasOwn(downloads, host)) throw Error(`Unknown release host: ${host}`);
}

function validateRecord(host: Host, r: Release) {
  if (!validVersion(r.version)) throw Error("Invalid release version");
  if (!validDate(r.date) || !Number.isSafeInteger(r.bytes) || r.bytes <= 0 ||
      typeof r.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(r.sha256) ||
      typeof r.commit !== "string" || !/^[a-f0-9]{40}$/.test(r.commit)) throw Error("Invalid release metadata");
  checkAssetUrl(r.url, `rjai-${r.version}`, archiveName(host, r.version));
}

export function validate(releases: Staging, mode: "build" | "serve" = "build") {
  if (!releases || typeof releases !== "object" || Array.isArray(releases)) throw Error("Invalid release record");
  if (mode === "serve" && !Object.keys(releases).length) return;
  for (const host of Object.keys(releases)) checkHost(host);
  for (const host of hosts) {
    const record = releases[host];
    if (mode === "serve" && host.endsWith("-arm64") && !Object.hasOwn(releases, host)) continue;
    if (!record) throw Error(`Missing ${host} release`);
    validateRecord(host, record);
    const primary = releases.linux;
    if (!primary || record.commit !== primary.commit || record.version !== primary.version || record.date !== primary.date) {
      throw Error(`${host} version, date and commit must match Linux`);
    }
  }
}

const source = `${repo}/tree/HEAD/rjai`;
const guide = `${repo}/blob/HEAD/rjai/BUILD.md`;

function download(host: Host, release: Release | undefined) {
  const { platform } = downloads[host];
  if (!release) return `<div class="release"><div class="toolbar">
          <button class="fetch" disabled>${platform}</button>
          <span>Awaiting build</span>
        </div></div>`;
  const { version, bytes, url } = release;
  return `<div class="release">
        <div class="toolbar">
          <a class="fetch" data-archive="${host}" href="${url}">
            <svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M8 1v9M4 6.5 8 10.5l4-4M2 14.5h12"/></svg>
            <span>${archiveName(host, version)}</span>
          </a>
          <dl>
            <div><dt>Platform</dt><dd>${platform}</dd></div>
            <div><dt>Size</dt><dd class="size">${archiveSize(bytes)}</dd></div>
          </dl>
        </div>
      </div>`;
}

/** Render the guides statically, including for visitors without JavaScript. */
export function render(html: string, releases: Staging, mode: "build" | "serve" = "build") {
  validate(releases, mode);
  const latest = releases.linux;
  const current = latest?.version ?? version;
  const details = latest ? `<p class="release-info" aria-live="polite">
    <a href="${repo}/releases/tag/rjai-${latest.version}">RJAI ${latest.version} on GitHub</a> · <time>${latest.date}</time>
  </p>` : "";
  const pair = (primary: Host, secondary: Host) =>
    download(primary, releases[primary]) + download(secondary, releases[secondary]) + details;
  const values: Record<string, string> = {
    build: `<span class="keyword">git</span> clone --depth 1 https://github.com/<wbr>Zaczero/pkgs
<span class="keyword">cd</span> pkgs/rjai
<span class="keyword">cargo</span> build --release --locked <span class="arg">-p jai_driver</span> <span class="arg">--bin jai</span>`,
    wasmDesktop: `<tr><td>Wasm64</td><td><code>-target wasm64</code></td><td>LLVM and LLD</td></tr>`,
    wasmNote: `<p><a href="${guide}#wasm64">Running Wasm64 in a browser</a> requires Memory64 and bindings for the module’s imports.</p>`,
    hello: `<p>Try it out:</p>
        <figure><figcaption><span>
          <svg aria-hidden="true" viewBox="0 0 16 18" fill="currentColor">
            <path fill-rule="evenodd" d="M1 0h9l5 5v13H1zM9 2H3v14h10V6H9z"/>
            <path d="M7 7h4v2h-1v5H5v-3h2v1h1V9H7z"/>
          </svg>hello.jai</span></figcaption>
        <pre><span class="directive">#import</span> <span class="string">"Basic"</span>;

main :: () {
    print(<span class="string">"Hello, Sailor!\\n"</span>);
}</pre></figure>
        <pre><span class="keyword">jai</span> run hello.jai
<span class="keyword">jai</span> help</pre>`,
    source, guide, version: current,
    // A changed fallback must not reuse a browser response checked against an older one.
    pin: mode === "build" ? createHash("sha256").update(JSON.stringify(releases)).digest("hex").slice(0, 20) : "",
    linuxFile: archiveName("linux", current), windowsFile: archiveName("windows", current),
    macosFile: archiveName("macos-arm64", current),
    linux: pair("linux", "linux-arm64"),
    windows: pair("windows", "windows-arm64"),
    macos: pair("macos-arm64", "macos-x64"),
  };
  return html.replace(/\{\{(\w+)\}\}/g, (_, name: string) => {
    if (!Object.hasOwn(values, name)) throw Error(`Unknown placeholder {{${name}}}`);
    return values[name];
  });
}

// Drain the extractor so CRC and exit failures count, retaining just the fixed
// headers. PE's second header may follow a variable-length DOS stub.
async function matchesCompiler(host: Host, command: string[]) {
  const child = Bun.spawn(command, { stdout: "pipe", stderr: "ignore", timeout: 60000 });
  const header = Buffer.alloc(64);
  const pe = Buffer.alloc(26);
  let bytes = 0;
  for await (const chunk of child.stdout) {
    if (bytes < header.length) header.set(chunk.subarray(0, header.length - bytes), bytes);
    if (host.startsWith("windows") && bytes + chunk.length >= header.length) {
      const offset = header.readUInt32LE(60) - bytes;
      if (offset < chunk.length && offset > -pe.length) {
        pe.set(chunk.subarray(Math.max(0, offset), offset + pe.length), Math.max(0, -offset));
      }
    }
    bytes += chunk.length;
  }
  if (await child.exited !== 0) return false;
  const arm = host.endsWith("-arm64");
  if (host.startsWith("windows")) {
    const offset = header.readUInt32LE(60);
    const optionalSize = pe.readUInt16LE(20);
    // PE32+ executable, not a DLL. The fixed optional header is 112 bytes before data directories.
    return header.readUInt16LE(0) === 0x5a4d && offset >= 64 && bytes >= offset + 24 + optionalSize &&
      pe.readUInt32LE(0) === 0x4550 && pe.readUInt16LE(4) === (arm ? 0xaa64 : 0x8664) &&
      (pe.readUInt16LE(22) & 0x2002) === 2 && optionalSize >= 112 && pe.readUInt16LE(24) === 0x20b;
  }
  if (host.startsWith("linux")) {
    // ELF64 little-endian, ET_EXEC or ET_DYN (PIE).
    return bytes >= 64 && header.readUInt32LE(0) === 0x464c457f && header[4] === 2 &&
      header[5] === 1 && header[6] === 1 && [2, 3].includes(header.readUInt16LE(16)) &&
      header.readUInt16LE(18) === (arm ? 183 : 62) && header.readUInt32LE(20) === 1 && header.readUInt16LE(52) === 64;
  }
  return bytes >= 32 && header.readUInt32LE(0) === 0xfeedfacf &&
    header.readUInt32LE(4) === (arm ? 0x0100000c : 0x01000007) && header.readUInt32LE(12) === 2;
}

export async function fingerprint(archive: string) {
  const hash = new Bun.CryptoHasher("sha256");
  let bytes = 0;
  for await (const chunk of Bun.file(archive).stream()) {
    hash.update(chunk);
    bytes += chunk.length;
  }
  return { bytes, sha256: hash.digest("hex") };
}

export async function inspect(archive: string, url: string, commit: string, date: string,
    host: Host = "linux", expected?: Pick<Release, "bytes" | "sha256">): Promise<Release> {
  checkHost(host);
  const name = basename(archive);
  const version = /^rjai-(\d+\.\d+\.\d+)/.exec(name)?.[1];
  if (!version || name !== `rjai-${version}${downloads[host].suffix}`) throw Error(`Expected rjai-X.Y.Z${downloads[host].suffix}`);
  const record = { version, date, url, commit, ...await fingerprint(archive) };
  if (expected && (expected.bytes !== record.bytes || expected.sha256 !== record.sha256)) {
    throw Error(`Size or digest mismatch: ${name}`);
  }
  const root = `rjai-${version}/`;
  const windows = host.startsWith("windows");
  const driver = root + (windows ? "bin/jai.exe" : "bin/jai");
  const listing = Bun.spawnSync(windows ? ["unzip", "-Z1", archive] : ["tar", "-tJf", archive], { timeout: 60000 });
  const files = listing.stdout.toString().trimEnd().split("\n");
  if (!listing.success || files.filter(name => name === driver).length !== 1 || files.some(name =>
      !name.startsWith(root) || name.includes("\\") || name.split("/").includes(".."))) {
    throw Error(`Expected a distribution under ${root} containing ${driver}`);
  }
  const marker = root + "lib/jai/external-llvm";
  if (!host.startsWith("linux") && !files.includes(marker)) {
    throw Error(`Expected ${marker} for setup-free ${host} builds`);
  }
  const extract = windows ? ["unzip", "-p", archive, driver] : ["tar", "-xJOf", archive, driver];
  if (!await matchesCompiler(host, extract) ||
      (host.startsWith("macos") && !files.includes(`${root}modules/ImGui/${host}/libImGuiBridge.a`))) {
    throw Error(`Expected ${host} compiler and native libraries`);
  }
  validateRecord(host, record);
  return record;
}
