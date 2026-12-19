/** Refresh the complete download table from one attested GitHub Release. */
import { mkdtemp, rename, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { parseArgs } from "node:util";
import { fingerprint, inspect, validate, version, type Releases } from "./release.ts";
import { compareVersions, publicationAssets, repo, stableReleases, type Get, type Publication } from "./github.ts";

async function get(url: string) {
  const response = await fetch(url, { signal: AbortSignal.timeout(300000) });
  if (!response.ok) throw Error(`${url}: HTTP ${response.status}`);
  return response;
}

/** The build must fail rather than attest a fallback if the newest release is incomplete. */
export async function latest(request: Get) {
  let selected: Publication | undefined;
  for await (const entry of stableReleases(request)) {
    if (!selected || compareVersions(entry.tag_name.slice(5), selected.tag_name.slice(5)) > 0) selected = entry;
  }
  if (!selected) throw Error("No published RJAI release");
  return selected;
}

function verify(path: string, tag: string, commit: string) {
  const result = Bun.spawnSync(["gh", "attestation", "verify", path, "--repo", repo,
    "--signer-workflow", `${repo}/.github/workflows/rjai-candidates.yaml`,
    "--source-ref", `refs/tags/${tag}`, "--source-digest", commit], { stderr: "inherit", timeout: 120000 });
  if (!result.success) throw Error(`Cannot verify SHA256SUMS for ${tag} at ${commit}`);
}

export async function update(path: string, commit: string, request: Get = get, attest = verify) {
  const { tag, date, archives, sums } = publicationAssets(await latest(request));
  if (tag !== `rjai-${version}`) throw Error(`Newest release ${tag} does not match VERSION ${version}`);
  const dir = await mkdtemp(`${tmpdir()}/rjai-release-`);
  try {
    const manifest = `${dir}/${sums.name}`;
    await Bun.write(manifest, await request(sums.url));
    const actual = await fingerprint(manifest);
    if (actual.bytes !== sums.bytes || actual.sha256 !== sums.sha256) throw Error("Size or digest mismatch: SHA256SUMS");
    attest(manifest, tag, commit);
    const expected = archives.map(a => `${a.sha256}  ${a.name}`).sort().join("\n");
    const listed = (await Bun.file(manifest).text()).trimEnd().split("\n").sort().join("\n");
    if (expected !== listed) {
      throw Error("GitHub assets do not match attested SHA256SUMS");
    }
    const records: Partial<Releases> = {};
    for (const archive of archives) {
      const file = `${dir}/${archive.name}`;
      await Bun.write(file, await request(archive.url));
      records[archive.host] = await inspect(file, archive.url, commit, date, archive.host, archive);
      await rm(file);
    }
    validate(records);
    const pending = `${path}.${crypto.randomUUID()}`;
    try {
      await Bun.write(pending, JSON.stringify(records, null, 2) + "\n");
      await rename(pending, path);
    } finally {
      await rm(pending, { force: true });
    }
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

if (import.meta.main) {
  const { values: { commit } } = parseArgs({ options: { commit: { type: "string" } } });
  if (!commit || !/^[a-f0-9]{40}$/.test(commit)) throw Error("Usage: bun run release --commit <full-source-sha>");
  await update(`${import.meta.dir}/release.json`, commit);
  console.log(`Updated release.json for rjai-${version} at ${commit}`);
}
