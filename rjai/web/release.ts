/** Validate download metadata supplied to the static renderer; this module does not fetch releases. */
import { readFileSync } from "node:fs";

export const repository = "https://github.com/Zaczero/pkgs";

const downloads = {
  linux: { platform: "Linux x64", suffix: "-linux-x64.tar.xz" },
  windows: { platform: "Windows x64", suffix: "-windows-x64.zip" },
  "linux-arm64": { platform: "Linux ARM64", suffix: "-linux-arm64.tar.xz" },
  "windows-arm64": { platform: "Windows ARM64", suffix: "-windows-arm64.zip" },
  "macos-arm64": { platform: "Apple Silicon", suffix: "-macos-arm64.tar.xz" },
  "macos-x64": { platform: "Intel Mac", suffix: "-macos-x64.tar.xz" },
};
type Host = keyof typeof downloads;
export const hosts = Object.keys(downloads) as Host[];

export function archiveName(host: Host, version: string) {
  return `rjai-${version}${downloads[host].suffix}`;
}

function archiveSize(bytes: number) {
  return `${(bytes / 1048576).toFixed(1)} MiB`;
}

function checkAssetUrl(url: string, tag: string, name: string) {
  if (url !== `${repository}/releases/download/${tag}/${name}`) {
    throw Error(`Expected GitHub Release asset ${name} for ${tag}`);
  }
}

function validDate(day: string) {
  return typeof day === "string" && /^\d{4}-\d{2}-\d{2}$/.test(day) &&
    Number.isFinite(Date.parse(day)) && new Date(day).toISOString().slice(0, 10) === day;
}

// VERSION and standalone release tags use three canonical decimal u32s.
function validVersion(text: unknown): text is string {
  if (typeof text !== "string") return false;
  const parts = text.split(".");
  return parts.length === 3 && parts.every(n => /^(0|[1-9]\d*)$/.test(n) && Number(n) <= 0xffffffff);
}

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

export function validate(releases: Staging): asserts releases is Releases {
  if (!releases || typeof releases !== "object" || Array.isArray(releases)) throw Error("Invalid release record");
  for (const host of Object.keys(releases)) checkHost(host);
  for (const host of hosts) {
    const record = releases[host];
    if (!record) throw Error(`Missing ${host} release`);
    validateRecord(host, record);
    const primary = releases.linux;
    if (!primary || record.commit !== primary.commit || record.version !== primary.version || record.date !== primary.date) {
      throw Error(`${host} version, date and commit must match Linux`);
    }
  }
}

const source = `${repository}/tree/HEAD/rjai`;
const guide = `${repository}/blob/HEAD/rjai/BUILD.md`;

function download(host: Host, release: Release) {
  const { platform } = downloads[host];
  const { version, bytes, url } = release;
  return `<div class="release">
        <div class="toolbar">
          <a class="fetch" href="${url}">
            <svg viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M8 1v9M4 6.5 8 10.5l4-4M2 14.5h12"/></svg>
            <span>${archiveName(host, version)}</span>
          </a>
          <dl>
            <div><dt>Platform</dt><dd>${platform}</dd></div>
            <div><dt>Size</dt><dd>${archiveSize(bytes)}</dd></div>
          </dl>
        </div>
      </div>`;
}

/** Render the guides statically, including for visitors without JavaScript. */
export function render(html: string, releases: Staging) {
  validate(releases);
  const release = releases.linux;
  const tag = `rjai-${release.version}`;
  const details = `<p class="release-info">
    <a href="${repository}/releases/tag/${tag}">RJAI ${release.version} on GitHub</a> · <time datetime="${release.date}">${release.date}</time>
  </p>`;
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
    source, guide, tag,
    linuxFile: archiveName("linux", release.version),
    windowsFile: archiveName("windows", release.version),
    macosFile: archiveName("macos-arm64", release.version),
    linux: pair("linux", "linux-arm64"),
    windows: pair("windows", "windows-arm64"),
    macos: pair("macos-arm64", "macos-x64"),
  };
  return html.replace(/\{\{(\w+)\}\}/g, (_, name: string) => {
    if (!Object.hasOwn(values, name)) throw Error(`Unknown placeholder {{${name}}}`);
    return values[name];
  });
}
