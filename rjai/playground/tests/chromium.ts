/** Run a loopback fixture in a fresh profile until the page posts its report. */
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export async function runChromium<T extends { error?: string }>(url: URL, report: Promise<T>): Promise<T> {
  const chromium = process.env.CHROMIUM_BIN ?? Bun.which("chromium") ?? Bun.which("chromium-browser");
  if (!chromium) throw new Error("Headless Chromium is required; set CHROMIUM_BIN if not on PATH");
  const profile = await mkdtemp(join(tmpdir(), "playground-chromium-"));
  let browser: Bun.Subprocess | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const child = Bun.spawn([chromium,
      "--headless", "--disable-gpu", "--disable-dev-shm-usage", "--disable-background-networking",
      "--no-first-run", "--window-size=1280,960", `--user-data-dir=${profile}`, url.href], { stdout: "ignore", stderr: "pipe" });
    browser = child;
    const logs = new Response(child.stderr).text();
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error("Chromium did not report within 20 s")), 20_000);
    });
    const result = await Promise.race([report, timeout,
      child.exited.then(async code => { throw new Error(`Chromium exited (${code}): ${await logs}`); })]);
    if (result.error) {
      child.kill();
      throw new Error(`${result.error}\n${await logs}`);
    }
    return result;
  } finally {
    clearTimeout(timer);
    if (browser && browser.exitCode === null && browser.signalCode === null) browser.kill();
    await browser?.exited;
    await rm(profile, { recursive: true, force: true });
  }
}
