/** Source and assembly share one color and one navigation target per authored line. */
import { type Assembly, decodeAssembly, type Target } from "../playground/assembly.ts";

function instruction(text: string) {
  const row = document.createElement("span");
  row.className = "instruction";
  const comment = text.indexOf(" # ");
  if (comment < 0 && text.endsWith(":")) {
    row.textContent = text;
    row.classList.add("label");
    return row;
  }
  const code = comment < 0 ? text : text.slice(0, comment);
  const space = code.indexOf(" ");
  const op = document.createElement("span");
  op.className = "op";
  op.textContent = space < 0 ? code : code.slice(0, space);
  row.append(op);
  if (space >= 0) row.append(" ", code.slice(space + 1).trimStart());
  if (comment >= 0) {
    const note = document.createElement("span");
    note.className = "literal";
    note.textContent = "  " + text.slice(comment + 1);
    row.append(note);
  }
  return row;
}

/** Optimizers reorder and repeat lines. Avoid touching colors in both panes,
 * prioritizing source neighbors if a line meets every tint in the listing. */
export function lineTints(functions: Assembly["functions"]) {
  const palette = ["tint3", "tint4", "tint5", "tint0", "tint1", "tint2"];
  const neighbors = new Map<number, Set<number>>();
  for (const fn of functions) {
    let last = 0;
    for (const [line] of fn.lines) {
      if (line === last) continue;
      if (line && !neighbors.has(line)) neighbors.set(line, new Set());
      if (line && last) {
        neighbors.get(line)!.add(last);
        neighbors.get(last)!.add(line);
      }
      last = line;
    }
  }
  const tints = new Map<number, string>();
  for (const [line, adjacent] of neighbors) {
    const used = new Set(Array.from(adjacent, n => tints.get(n)));
    let fallback: string | undefined;
    for (let i = 0; i < palette.length; i++) {
      const tint = palette[(tints.size + i) % palette.length];
      if (tint === tints.get(line - 1) || tint === tints.get(line + 1)) continue;
      fallback ??= tint;
      if (!used.has(tint)) {
        fallback = tint;
        break;
      }
    }
    tints.set(line, fallback!);
  }
  return tints;
}

/** One assembly run per contiguous source range. A line can have several disjoint runs. */
export function renderListing(pane: HTMLElement, editor: HTMLTextAreaElement, bands: HTMLElement,
  bytes: Uint8Array, target: Target, source: string) {
  const { functions } = decodeAssembly(bytes, target, source);
  if (!functions.length) {
    pane.append("No instructions remain for this file.");
    return;
  }
  const groups = new Map<number, { band: HTMLElement; runs: HTMLElement[] }>();
  const jumps: HTMLButtonElement[] = [];
  const listing = document.createElement("span");
  listing.className = `assembly ${target}`;
  const colors = document.createDocumentFragment();
  const starts = [0];
  for (let i = 0; i < source.length; i++) if (source.charCodeAt(i) === 10) starts.push(i + 1);
  listing.style.setProperty("--gutter", `${Math.max(3, String(starts.length).length + 1)}ch`);
  const tints = lineTints(functions);
  for (const fn of functions) {
    const section = document.createElement("span");
    section.className = "procedure";
    const title = document.createElement("strong");
    const name = document.createElement("span");
    name.textContent = fn.name + ":";
    title.append(name);
    section.append(title);
    let run: HTMLElement | undefined;
    let last = -1;
    for (const [line, text] of fn.lines) {
      if (!run || last !== line) {
        run = document.createElement("span");
        run.className = "range";
        section.append(run);
        last = line;
        if (line) {
          let group = groups.get(line);
          if (!group) {
            const band = document.createElement("span");
            band.className = tints.get(line)!;
            band.style.top = `${line - 1}lh`;
            colors.append(band);
            groups.set(line, group = { band, runs: [] });
          }
          group.runs.push(run);
          run.dataset.line = String(line);
          run.classList.add(group.band.className);
          const jump = document.createElement("button");
          jump.type = "button";
          jump.textContent = String(line);
          jump.title = `Go to main.jai line ${line}`;
          jump.setAttribute("aria-label", jump.title);
          jump.tabIndex = jumps.length ? -1 : 0;
          jumps.push(jump);
          run.append(jump);
        }
      }
      run.append(instruction(text));
    }
    listing.append(section);
  }
  const controller = new AbortController();
  const { signal } = controller;
  let highlighted = 0, selected = 0;
  function highlight(line: number) {
    if (line === highlighted) return;
    for (const n of [highlighted, line]) {
      const group = groups.get(n);
      if (!group) continue;
      group.band.classList.toggle("current", n === line);
      for (const run of group.runs) run.classList.toggle("current", n === line);
    }
    highlighted = line;
  }
  function reveal(run: HTMLElement) {
    const top = run.offsetTop - pane.scrollTop;
    const header = run.parentElement!.firstElementChild!.clientHeight;
    if (top < header || top > pane.clientHeight - 36) pane.scrollTop = run.offsetTop - Math.max(header, pane.clientHeight / 4);
    pane.scrollLeft = 0;
  }
  let occurrence = 0;
  function toAssembly(line: number, cycle = false) {
    const group = groups.get(line);
    occurrence = group && cycle && line === selected ? (occurrence + 1) % group.runs.length : 0;
    highlight(selected = group ? line : 0);
    if (group) reveal(group.runs[occurrence]);
  }
  function toSource(line: number, run: HTMLElement, keyboard: boolean) {
    occurrence = groups.get(line)!.runs.indexOf(run);
    highlight(selected = line);
    const style = getComputedStyle(editor);
    const height = parseFloat(style.lineHeight);
    const y = (line - 1) * height + parseFloat(style.paddingTop);
    editor.setSelectionRange(starts[line - 1], starts[line - 1]);
    if (keyboard) editor.focus({ preventScroll: true });
    // Focusing a textarea can scroll to the old caret first.
    if (y < editor.scrollTop || y + height > editor.scrollTop + editor.clientHeight) {
      editor.scrollTop = y - (editor.clientHeight - height) / 2;
    }
    editor.scrollLeft = 0;
  }
  const input = editor.parentElement!;
  function pointerLine(event: MouseEvent) {
    const style = getComputedStyle(editor);
    const y = event.clientY - editor.getBoundingClientRect().top + editor.scrollTop - parseFloat(style.paddingTop);
    return 1 + Math.floor(y / parseFloat(style.lineHeight));
  }
  const runAt = (event: Event) => (event.target as Element).closest<HTMLElement>(".range");
  const reset = () => highlight(selected);
  input.addEventListener("pointermove", event => {
    if (!pane.hidden && event.pointerType !== "touch") highlight(pointerLine(event));
  }, { signal });
  input.addEventListener("pointerleave", reset, { signal });
  input.addEventListener("click", event => {
    if (!pane.hidden) toAssembly(pointerLine(event), true);
  }, { signal });
  editor.addEventListener("keyup", event => {
    if (!pane.hidden && /^(Arrow|Page|Home|End)/.test(event.key)) toAssembly(source.slice(0, editor.selectionStart).split("\n").length);
  }, { signal });
  listing.addEventListener("pointerover", event => {
    if (event.pointerType !== "touch") highlight(Number(runAt(event)?.dataset.line ?? 0));
  }, { signal });
  listing.addEventListener("pointerleave", reset, { signal });
  listing.addEventListener("click", event => {
    const run = runAt(event);
    const line = Number(run?.dataset.line);
    if (run && line && (event.target instanceof HTMLButtonElement || window.getSelection()?.isCollapsed)) {
      toSource(line, run, event.detail === 0);
    }
  }, { signal });
  let current = 0;
  listing.addEventListener("focusin", event => {
    const button = event.target as HTMLButtonElement;
    jumps[current].tabIndex = -1;
    current = jumps.indexOf(button);
    button.tabIndex = 0;
    highlight(Number(button.parentElement!.dataset.line));
  }, { signal });
  listing.addEventListener("focusout", reset, { signal });
  listing.addEventListener("keydown", event => {
    const next = event.key === "ArrowDown" ? current + 1 : event.key === "ArrowUp" ? current - 1 :
      event.key === "Home" ? 0 : event.key === "End" ? jumps.length - 1 : undefined;
    if (next === undefined) return;
    event.preventDefault();
    const jump = jumps[next];
    if (jump) {
      reveal(jump.parentElement!);
      jump.focus({ preventScroll: true });
    }
  }, { signal });
  pane.append(listing);
  bands.replaceChildren(colors);
  // Keep the selected statement when changing targets or modes. Skip past
  // the often lengthy unmapped frame setup, but keep it accessible above.
  const caret = source.slice(0, editor.selectionStart).split("\n").length;
  const focused = (document.activeElement === editor || editor.selectionStart > 0) && groups.get(caret)?.runs[0];
  const setup = listing.querySelector<HTMLElement>(".procedure:first-child > .range:not([data-line]):nth-child(-n+3)");
  const first = setup && setup.clientHeight > pane.clientHeight * 0.45 ? setup.nextElementSibling : jumps[0]?.parentElement;
  const start = focused || first as HTMLElement | undefined;
  if (start && pane.firstElementChild === listing) {
    const top = start.offsetTop - start.parentElement!.firstElementChild!.clientHeight;
    // A skip that the short remainder would clamp hides setup rows without
    // bringing the statement to the top, so leave such a listing at its start.
    const reachable = top <= pane.scrollHeight - pane.clientHeight;
    if (focused || (reachable && top > pane.clientHeight * 0.4)) pane.scrollTop = top;
    const line = Number(start.dataset.line);
    // Opening a large example may start beyond the visible imports or constants.
    if (focused) highlight(selected = caret);
    else if (line && editor.scrollTop === 0 && document.activeElement !== editor) {
      const height = parseFloat(getComputedStyle(editor).lineHeight);
      if (line * height > editor.clientHeight) editor.scrollTop = (line - 4) * height;
    }
    const index = jumps.indexOf(start.firstElementChild as HTMLButtonElement);
    if (index > 0) {
      jumps[current].tabIndex = -1;
      current = index;
      jumps[current].tabIndex = 0;
    }
  }
  return () => {
    controller.abort();
    bands.replaceChildren();
    listing.inert = true;
  };
}
