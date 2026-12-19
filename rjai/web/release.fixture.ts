/** Complete download metadata for local preview and tests, never a deployment input. */
import { archiveName, hosts, repository } from "./github.ts";
import type { Releases } from "./release.ts";

const version = "0.0.0";
export const releaseFixture = Object.fromEntries(hosts.map((host, i) => [host, {
  version,
  date: "2000-01-01",
  url: `${repository}/releases/download/rjai-${version}/${archiveName(host, version)}`,
  bytes: (i + 1) * 1048576,
  sha256: "0".repeat(64),
  commit: "0".repeat(40),
}])) as Releases;
