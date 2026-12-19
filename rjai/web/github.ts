/** GitHub release contract shared by the site build, edge cache and download controls. */
export const repo = "Zaczero/pkgs";
export const repository = `https://github.com/${repo}`;

export const downloads = {
  linux: { platform: "Linux x64", suffix: ".tar.xz" },
  windows: { platform: "Windows x64", suffix: "-windows-x64.zip" },
  "linux-arm64": { platform: "Linux ARM64", suffix: "-linux-arm64.tar.xz" },
  "windows-arm64": { platform: "Windows ARM64", suffix: "-windows-arm64.zip" },
  "macos-arm64": { platform: "Apple Silicon", suffix: "-macos-arm64.tar.xz" },
  "macos-x64": { platform: "Intel Mac", suffix: "-macos-x64.tar.xz" },
};
export type Host = keyof typeof downloads;
export const hosts = Object.keys(downloads) as Host[];

/** A published tag is present, but its downloads do not match the release contract. */
export class InvalidAssets extends Error {}

export function archiveName(host: Host, version: string) {
  return `rjai-${version}${downloads[host].suffix}`;
}

export function archiveSize(bytes: number) {
  return `${(bytes / 1048576).toFixed(1)} MiB`;
}

export function checkAssetUrl(url: string, tag: string, name: string) {
  if (url !== `${repository}/releases/download/${tag}/${name}`) {
    throw new InvalidAssets(`Expected GitHub Release asset ${name} for ${tag}`);
  }
}

export function validDate(day: string) {
  return typeof day === "string" && /^\d{4}-\d{2}-\d{2}$/.test(day) &&
    Number.isFinite(Date.parse(day)) && new Date(day).toISOString().slice(0, 10) === day;
}

// VERSION and standalone release tags use three canonical decimal u32s.
export function validVersion(text: unknown): text is string {
  if (typeof text !== "string") return false;
  const parts = text.split(".");
  return parts.length === 3 && parts.every(n => /^(0|[1-9]\d*)$/.test(n) && Number(n) <= 0xffffffff);
}

export function compareVersions(a: string, b: string) {
  const [major, minor, patch] = a.split(".").map(Number);
  const [x, y, z] = b.split(".").map(Number);
  return major - x || minor - y || patch - z;
}

interface Asset {
  name: string;
  browser_download_url: string;
  size: number;
  digest: string;
  state: string;
}
export interface Publication {
  tag_name: string;
  draft: boolean;
  prerelease: boolean;
  published_at: string;
  assets: Asset[];
}

export type Get = (url: string) => Promise<Response>;

/** GitHub's repository-wide latest release can belong to any package. */
export async function* stableReleases(request: Get) {
  for (let page = 1; ; page++) {
    const response = await request(`https://api.github.com/repos/${repo}/releases?per_page=100&page=${page}`);
    const entries: Publication[] = await response.json();
    if (!Array.isArray(entries)) throw Error("Invalid releases response");
    for (const entry of entries) {
      if (entry.draft !== false || entry.prerelease !== false || !entry.published_at || typeof entry.tag_name !== "string" ||
          !entry.tag_name.startsWith("rjai-") || !validVersion(entry.tag_name.slice(5))) continue;
      yield entry;
    }
    if (entries.length < 100) break;
  }
}

export function publicationAssets({ tag_name: tag, published_at, assets }: Publication) {
  const date = published_at.slice(0, 10);
  if (!validDate(date) || new Date(published_at).toISOString().slice(0, 10) !== date) {
    throw Error(`Invalid publication date for ${tag}`);
  }
  if (!Array.isArray(assets)) throw Error(`Missing asset list for ${tag}`);
  if (assets.length !== hosts.length + 1) throw new InvalidAssets(`Unexpected asset count for ${tag}`);
  function asset(name: string) {
    const metadata = assets.find(item => item.name === name);
    if (!metadata || metadata.state !== "uploaded" || !Number.isSafeInteger(metadata.size) || metadata.size <= 0 ||
        typeof metadata.digest !== "string" || !/^sha256:[a-f0-9]{64}$/.test(metadata.digest)) {
      throw new InvalidAssets(`Missing or invalid asset: ${name}`);
    }
    checkAssetUrl(metadata.browser_download_url, tag, name);
    return { name, url: metadata.browser_download_url, bytes: metadata.size, sha256: metadata.digest.slice(7) };
  }
  const archives = hosts.map(host => ({ host, ...asset(archiveName(host, tag.slice(5))) }));
  const sums = asset("SHA256SUMS");
  return { tag, date, archives, sums };
}

export type ReleaseInfo = { version: string; date: string; archives: ReturnType<typeof publicationAssets>["archives"] };

/** Validate every destination before changing any of the six links. */
export function newerRelease(info: ReleaseInfo, current: string) {
  const { version, date, archives } = info;
  if (!validVersion(version) || compareVersions(version, current) <= 0 || !validDate(date) ||
      !Array.isArray(archives) || archives.length !== hosts.length) return;
  const files = new Map(archives.map(file => [file.host, file]));
  for (const host of hosts) {
    const file = files.get(host);
    if (!file || file.name !== archiveName(host, version) || !Number.isSafeInteger(file.bytes) || file.bytes <= 0 ||
        typeof file.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(file.sha256)) return;
    checkAssetUrl(file.url, `rjai-${version}`, file.name);
  }
  return files;
}
