/** Cache public metadata per Cloudflare data center, never the caller's headers or query. */
import { compareVersions, InvalidAssets, publicationAssets, stableReleases, type Host, type ReleaseInfo } from "./github.ts";
import records from "./release.json";

// Workers extends the web CacheStorage API with the zone's default cache.
declare const caches: { default: Pick<Cache, "match" | "put"> };
type Pins = Partial<Record<Host, { version: string; url: string; bytes: number; sha256: string }>>;
type Entry = { expires: number; result?: ReleaseInfo; incomplete?: string[] };

async function refresh(): Promise<Entry> {
  const signal = AbortSignal.timeout(8000);
  let pages = 0;
  let retry = 300;
  async function page(url: string) {
    if (++pages > 10) throw Error("Release page limit exceeded");
    const response = await fetch(url, {
      headers: { Accept: "application/vnd.github+json", "User-Agent": "rjai-site" },
      redirect: "manual", cache: "no-store", signal,
    });
    if (response.status === 200) return response;
    const headers = response.headers;
    const reset = headers.get("X-RateLimit-Remaining") === "0" ?
      Number(headers.get("X-RateLimit-Reset")) - Date.now() / 1000 : 0;
    retry = Math.min(86400, Math.max(retry, Math.ceil(reset) || 0, Number(headers.get("Retry-After")) || 0));
    await response.body?.cancel();
    throw Error(`GitHub HTTP ${response.status}`);
  }

  let result: ReleaseInfo | undefined;
  const incomplete: string[] = [];
  try {
    for await (const publication of stableReleases(page)) {
      const version = publication.tag_name.slice(5);
      if (result && compareVersions(version, result.version) <= 0) continue;
      try {
        const { date, archives } = publicationAssets(publication);
        result = { version, date, archives };
      } catch (error) {
        if (!(error instanceof InvalidAssets)) throw error;
        incomplete.push(version);
      }
    }
    return { expires: Date.now() + (result ? 86400 : retry) * 1000, result, incomplete };
  } catch {
    // A failed page invalidates the entire scan, not just its remaining entries.
    return { expires: Date.now() + retry * 1000 };
  }
}

function remaining(entry: Entry) {
  return Math.max(0, Math.floor((entry.expires - Date.now()) / 1000));
}

async function cached(key: string): Promise<Entry> {
  const cache = caches.default;
  // Don't let a late 429 overwrite a concurrent successful fill.
  const cooldown = `${key}?backoff`;
  for (const url of [key, cooldown]) {
    const hit = await cache.match(url).then(response => response?.json()).catch(() => undefined) as Entry | undefined;
    if (hit && remaining(hit)) return hit;
  }
  const entry = await refresh();
  await cache.put(entry.result ? key : cooldown, Response.json(entry, {
    headers: { "Cache-Control": `public, max-age=${remaining(entry)}` },
  })).catch(() => {});
  return entry;
}

// Recheck pins even on a hit: a deployment can change the fallback before expiry.
export async function releaseResponse(origin: string, pins: Pins = records) {
  const entry = await cached(`${origin}/api/release`);
  const result = entry.result;
  const pin = pins.linux?.version;
  const headers = { "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", Vary: "Origin" };
  if (pin && entry.incomplete?.includes(pin) && (!result || compareVersions(result.version, pin) < 0)) {
    return Response.json({ unavailable: pin }, { headers });
  }
  if (result) {
    if (result.version === pin && result.archives.some(({ host, url, bytes, sha256 }) => {
      const record = pins[host];
      return record?.url !== url || record.bytes !== bytes || record.sha256 !== sha256;
    })) return Response.json({ unavailable: pin }, { headers });
    headers["Cache-Control"] = `private, max-age=${remaining(entry)}`;
    return Response.json(result, { headers });
  }
  return new Response(null, { status: 503, headers });
}
