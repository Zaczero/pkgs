/** Keep the static guide usable while checking for a newer complete GitHub release. */
import { archiveSize, newerRelease, repository, type Host, type ReleaseInfo } from "./github.ts";

export async function refreshDownloads(section: HTMLElement) {
  const { version, pin } = section.dataset;
  if (!version || !pin) return;
  const links = section.querySelectorAll<HTMLAnchorElement>("a[data-archive]");
  const details = section.querySelectorAll<HTMLElement>(".release-info");
  let downloaded = false;
  for (const link of links) {
    // Never switch the guide to a new version after a visitor chose an archive.
    const choose = () => {
      if (!link.hasAttribute("href")) return;
      downloaded = true;
      link.closest("[data-host]")!.querySelector(".filename")!.textContent = link.querySelector("span")!.textContent;
    };
    link.addEventListener("click", choose);
    link.addEventListener("auxclick", event => { if (event.button === 1) choose(); });
  }
  for (const row of details) row.ariaBusy = "true";
  try {
    const response = await fetch(`/api/release?pin=${pin}`, { credentials: "omit", signal: AbortSignal.timeout(10000) });
    if (!response.ok) return;
    const info: ReleaseInfo | { unavailable: string } = await response.json();
    if ("unavailable" in info) {
      if (info.unavailable !== version) return;
      for (const link of links) {
        link.removeAttribute("href");
        link.ariaDisabled = "true";
      }
      for (const row of details) row.querySelector("time")!.replaceWith("Unavailable");
      return;
    }
    if (downloaded) return;
    const files = newerRelease(info, version);
    if (!files) return;
    const tag = `rjai-${info.version}`;
    for (const link of links) {
      const file = files.get(link.dataset.archive as Host)!;
      link.href = file.url;
      link.querySelector("span")!.textContent = file.name;
      link.closest(".release")!.querySelector(".size")!.textContent = archiveSize(file.bytes);
    }
    for (const row of details) {
      const guide = row.closest("[data-host]")!;
      guide.querySelector(".filename")!.textContent = guide.querySelector("a[data-archive] span")!.textContent;
      guide.querySelector(".folder")!.textContent = tag;
      const link = row.querySelector("a")!;
      link.href = `${repository}/releases/tag/${tag}`;
      link.textContent = `RJAI ${info.version} on GitHub`;
      row.querySelector("time")!.textContent = info.date;
    }
    section.dataset.version = info.version;
  } catch {
    // Network failures and malformed responses leave the checked build in place.
  } finally {
    for (const row of details) row.removeAttribute("aria-busy");
  }
}
