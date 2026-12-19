/** Match the local install command to the archive the visitor chooses. */
export function selectArchive(section: HTMLElement) {
  for (const link of section.querySelectorAll<HTMLAnchorElement>("a.fetch")) {
    const filename = link.closest("[data-host]")!.querySelector(".filename")!;
    const archive = link.querySelector("span")!.textContent;
    const choose = () => { filename.textContent = archive; };
    link.addEventListener("click", choose);
    link.addEventListener("auxclick", event => { if (event.button === 1) choose(); });
  }
}
