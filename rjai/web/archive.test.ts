import { expect, test } from "bun:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { inspect, validate, version, type Releases } from "./release.ts";
import { newerRelease, publicationAssets } from "./github.ts";
import { latest, update } from "./update.ts";

const root = `rjai-${version}`;
const archives = { linux: `${root}.tar.xz`, windows: `${root}-windows-x64.zip`,
  "linux-arm64": `${root}-linux-arm64.tar.xz`, "windows-arm64": `${root}-windows-arm64.zip`,
  "macos-x64": `${root}-macos-x64.tar.xz`, "macos-arm64": `${root}-macos-arm64.tar.xz` };
const base = `https://github.com/Zaczero/pkgs/releases/download/${root}/`;
const url = (host: keyof Releases) => base + archives[host];
const linux = { version, date: "2026-12-14", bytes: 42, url: url("linux"),
  sha256: "a".repeat(64), commit: "b".repeat(40) };

test("all published hosts require matching source, version and host-specific filenames", () => {
  const windows = { ...linux, url: url("windows") };
  const macs = { "macos-x64": { ...linux, url: url("macos-x64") }, "macos-arm64": { ...linux, url: url("macos-arm64") } };
  const all = { linux, windows, ...macs, "linux-arm64": { ...linux, url: url("linux-arm64") },
    "windows-arm64": { ...linux, url: url("windows-arm64") } };
  validate(all);
  for (const host of Object.keys(archives) as (keyof Releases)[]) {
    const partial: Partial<Releases> = { ...all };
    delete partial[host];
    expect(() => validate(partial)).toThrow(host);
    if (host.endsWith("-arm64")) validate(partial, "serve");
    else expect(() => validate(partial, "serve")).toThrow(host);
  }
  for (const change of [{ url: linux.url }, { sha256: "" }, { commit: "c".repeat(40) },
    { date: "2026-01-01" }, { version: "0.1.0", url: windows.url.replaceAll(root, "rjai-0.1.0") }]) {
    expect(() => validate({ ...all, windows: { ...windows, ...change } })).toThrow();
  }
  expect(() => validate({ ...all, "macos-arm64": macs["macos-x64"] })).toThrow();
  expect(() => validate(JSON.parse('{"windows":{}}'))).toThrow("linux");
  expect(() => validate({ ...all, win: windows } as Releases)).toThrow("Unknown release host");
});

const publication = { tag_name: root, draft: false, prerelease: false, published_at: `${linux.date}T10:00:00Z` };

test("select the highest numeric public standalone version across pages", async () => {
  const first = Array(99).fill({ ...publication, tag_name: "other-5.0.0" });
  first.push({ ...publication, tag_name: "rjai-1.9.9" });
  const second = [{ ...publication, tag_name: "rjai-1.10.0" },
    { ...publication, tag_name: "rjai-2.0.0", draft: true },
    { ...publication, tag_name: "rjai-2.0.0", prerelease: true },
    { ...publication, tag_name: "rjai-2.0.0", published_at: null },
    ...["rjai-2.0.0-rc", "rjai/2.0.0", "rjai-02.0.0", "rjai-2.0.0.1", "rjai-4294967296.0.0"].map(tag_name => ({ ...publication, tag_name }))];
  const selected = await latest(async url => {
    const page = Number(new URL(url).searchParams.get("page"));
    expect(page).toBeLessThanOrEqual(2);
    return Response.json(page === 1 ? first : second);
  });
  expect(selected.tag_name).toBe("rjai-1.10.0");
});

test("switch all six links together, never downgrade or redirect an archive", () => {
  const assets = [...Object.values(archives), "SHA256SUMS"].map(name => ({ name, state: "uploaded",
    size: 1024, digest: "sha256:" + "a".repeat(64), browser_download_url: base + name }));
  const info = { version, ...publicationAssets({ ...publication, assets }) };
  expect(newerRelease(info, "0.0.0")?.get("windows")?.url).toBe(url("windows"));
  expect(newerRelease(info, version)).toBeUndefined();
  expect(newerRelease(info, "4294967295.0.0")).toBeUndefined();
  const files = info.archives;
  expect(newerRelease({ ...info, archives: [...files.slice(1), files[1]] }, "0.0.0")).toBeUndefined();
  files.at(-1)!.url = "https://example.org/archive.zip";
  expect(() => newerRelease(info, "0.0.0")).toThrow("GitHub Release asset");
});

test("replace the download table only after verifying all six attested archives", async () => {
  const cwd = await mkdtemp(`${tmpdir()}/rjai-downloads-`);
  try {
    const run = (...args: string[]) => Bun.spawnSync(args, { cwd, timeout: 10000 });
    const path = `${cwd}/release.json`;
    await Bun.write(path, "{}\n");
    await mkdir(`${cwd}/${root}/bin`, { recursive: true });
    await Bun.write(`${cwd}/${root}/bin/jai`, "test");
    for (const archive of [archives.linux, archives["macos-x64"]]) {
      expect(run("tar", "-cJf", archive, root).success).toBeTrue();
    }
    expect(run("zip", "-qr", archives.windows, root).success).toBeTrue();
    await expect(inspect(`${cwd}/${archives.windows}`, url("windows"), linux.commit, linux.date, "windows"))
      .rejects.toThrow("bin/jai.exe");
    await rm(`${cwd}/${archives.windows}`);
    await Bun.write(`${cwd}/${root}/bin/jai.exe`, "test");
    expect(run("zip", "-q", archives.windows, `${root}/bin/jai.exe`).success).toBeTrue();
    for (const host of ["windows", "macos-x64"] as const) {
      await expect(inspect(`${cwd}/${archives[host]}`, url(host), linux.commit, linux.date, host))
        .rejects.toThrow("lib/jai/external-llvm");
    }
    const marker = `${root}/lib/jai/external-llvm`;
    await Bun.write(`${cwd}/${marker}`, "external");
    const hosts = Object.keys(archives) as (keyof Releases)[];
    for (const host of hosts) {
      const windows = host.startsWith("windows");
      const driver = `${root}/bin/jai${windows ? ".exe" : ""}`;
      const files = [driver];
      if (!host.startsWith("linux")) files.push(marker);
      if (host.startsWith("macos")) {
        const bridge = `${root}/modules/ImGui/${host}/libImGuiBridge.a`;
        await Bun.write(`${cwd}/${bridge}`, "bridge");
        files.push(bridge);
      }
      const pack = async (header: Buffer) => {
        await Bun.write(`${cwd}/${driver}`, header);
        const command = windows ? ["zip", "-q"] : ["tar", "-cJf"];
        expect(run(...command, archives[host], ...files).success).toBeTrue();
      };
      const arm = host.endsWith("-arm64");
      const header = executable(host, arm);
      for (const invalid of [executable(host, !arm), header.subarray(0, header.length - 1)]) {
        await pack(invalid);
        await expect(inspect(`${cwd}/${archives[host]}`, url(host), linux.commit, linux.date, host))
          .rejects.toThrow(`${host} compiler`);
      }
      await pack(header);
    }
    async function metadata(name: string) {
      const bytes = await Bun.file(`${cwd}/${name}`).arrayBuffer();
      const hash = Buffer.from(await crypto.subtle.digest("SHA-256", bytes)).toString("hex");
      return { name, size: bytes.byteLength, digest: `sha256:${hash}`, state: "uploaded", browser_download_url: base + name };
    }
    const assets = await Promise.all(Object.values(archives).map(metadata));
    const sums = assets.map(a => `${a.digest.slice(7)}  ${a.name}\n`).sort().join("");
    await Bun.write(`${cwd}/SHA256SUMS`, sums);
    assets.push(await metadata("SHA256SUMS"));
    const request = async (url: string) => {
      if (url.startsWith("https://api.github.com/repos/Zaczero/pkgs/releases?")) return Response.json([{ ...publication, assets }]);
      expect(url).toStartWith(base);
      return new Response(Bun.file(`${cwd}/${url.slice(base.length)}`));
    };
    let verified = false;
    const refresh = () => update(path, linux.commit, request, (file, tag, commit) => {
      expect(file).toEndWith("/SHA256SUMS");
      expect(tag).toBe(root);
      expect(commit).toBe(linux.commit);
      verified = true;
    });
    await refresh();
    expect(verified).toBeTrue();
    const releases = await Bun.file(path).json();
    validate(releases);
    for (const host of hosts) {
      const bytes = await Bun.file(`${cwd}/${archives[host]}`).arrayBuffer();
      expect(releases[host]).toEqual({ ...linux, url: url(host), bytes: bytes.byteLength,
        sha256: Buffer.from(await crypto.subtle.digest("SHA-256", bytes)).toString("hex") });
    }
    await expect(update(path, linux.commit, request, () => { throw Error("bad attestation"); })).rejects.toThrow("bad attestation");
    await Bun.write(`${cwd}/${archives["macos-x64"]}`, "corrupt");
    await expect(refresh()).rejects.toThrow("Size or digest mismatch");
    assets[0].digest = `sha256:${"0".repeat(64)}`;
    await expect(refresh()).rejects.toThrow("attested SHA256SUMS");
    assets.pop();
    await expect(refresh()).rejects.toThrow("asset count");
    expect(await Bun.file(path).json()).toEqual(releases);
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
});

function executable(host: keyof Releases, arm: boolean) {
  if (host.startsWith("linux")) {
    const header = Buffer.alloc(64);
    header.set([127, 69, 76, 70, 2, 1, 1]);
    header.writeUInt16LE(arm ? 2 : 3, 16);
    header.writeUInt16LE(arm ? 183 : 62, 18);
    header.writeUInt32LE(1, 20);
    header.writeUInt16LE(64, 52);
    return header;
  }
  if (host.startsWith("windows")) {
    const pe = arm ? 128 : 120;
    const header = Buffer.alloc(pe + 24 + 240);
    header.write("MZ");
    header.writeUInt32LE(pe, 60);
    header.write("PE", pe);
    header.writeUInt16LE(arm ? 0xaa64 : 0x8664, pe + 4);
    header.writeUInt16LE(240, pe + 20);
    header.writeUInt16LE(0x22, pe + 22);
    header.writeUInt16LE(0x20b, pe + 24);
    return header;
  }
  const header = Buffer.alloc(32);
  header.writeUInt32LE(0xfeedfacf, 0);
  header.writeUInt32LE(arm ? 0x0100000c : 0x01000007, 4);
  header.writeUInt32LE(2, 12);
  return header;
}
