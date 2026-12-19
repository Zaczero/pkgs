/** Pick instructions, never an architecture or an assembly target. */
export function platform(userAgent: string, override: string | null) {
  if (override === "linux" || override === "windows" || override === "macos") return override;
  if (/Windows NT/.test(userAgent)) return "windows";
  if (/Macintosh/.test(userAgent) && !/Mobile/.test(userAgent)) return "macos";
  return "linux";
}

export function selectPlatform() {
  const url = new URL(location.href);
  const host = platform(navigator.userAgent, url.searchParams.get("platform"));
  const choices = document.querySelectorAll<HTMLInputElement>('input[name="platform"]');
  for (const choice of choices) {
    if (choice.value === host) choice.checked = true;
    choice.addEventListener("change", () => {
      const current = new URL(location.href);
      current.searchParams.set("platform", choice.value);
      history.replaceState(history.state, "", current);
    });
  }
}
