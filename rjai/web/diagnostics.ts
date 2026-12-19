/** Convert JSONL byte spans into editor selections and numbered source excerpts. */
import type { Diagnostic } from "../playground/compile.ts";

let graphemes: Intl.Segmenter | undefined;

export function locate(source: string, diagnostic: Diagnostic, bytes = new TextEncoder().encode(source)) {
  const { path, range } = diagnostic;
  if (path !== "main.jai" || !range || range.start < 0 || range.end < range.start || range.end === 0) return;
  if (range.end > bytes.length) return;
  const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
  let before, selected;
  try {
    before = decoder.decode(bytes.subarray(0, range.start));
    selected = decoder.decode(bytes.subarray(range.start, range.end));
  } catch {
    return; // Not a UTF-8 boundary; never navigate to a guessed location.
  }
  const start = before.length, end = start + selected.length;
  const line = before.split("\n").length;
  const column = [...before.slice(before.lastIndexOf("\n") + 1)].length + 1;
  const last = line + (selected.replace(/\n$/, "").match(/\n/g)?.length ?? 0);
  function row(number: number, anchor: number) {
    const from = anchor ? source.lastIndexOf("\n", anchor - 1) + 1 : 0;
    const newline = source.indexOf("\n", anchor);
    const to = newline < 0 ? source.length : newline;
    // Bound repeated excerpts from long lines. The button still selects the full span.
    const a = Math.max(start, from), b = Math.min(end, to);
    let segments: Intl.Segments | undefined;
    function clip(at: number, toward: "left" | "right") {
      // Inside this line, consecutive ASCII code units are a grapheme boundary.
      if (source.charCodeAt(at - 1) < 128 && source.charCodeAt(at) < 128) return at;
      segments ??= (graphemes ??= new Intl.Segmenter()).segment(source.slice(from, to));
      const offset = at - from;
      const part = segments.containing(offset);
      if (!part || part.index === offset) return at;
      return from + part.index + (toward === "right" ? part.segment.length : 0);
    }
    // Round only the clipping edges inward, never the diagnostic's selection.
    const prefix = a - from > 14 ? Math.min(a, clip(a - 14, "right")) : from;
    const mark = b - a > 80 ? Math.max(a, clip(a + 80, "left")) : b;
    const suffix = to - b > 60 ? Math.max(b, clip(b + 60, "left")) : to;
    return { number, prefix: (prefix > from ? "…" : "") + source.slice(prefix, a),
      mark: source.slice(a, mark) + (mark < b ? "…" : ""),
      suffix: source.slice(b, suffix) + (suffix < to ? "…" : "") };
  }
  const rows = [row(line, start)];
  if (last !== line) rows.push(row(last, end - 1));
  return { start, end, line, column, rows };
}

/** Reveal the first line of the selection. A selection wider than the pane shows its start. */
function reveal(editor: HTMLTextAreaElement, source: string, start: number, end: number, line: number) {
  const style = getComputedStyle(editor);
  const height = parseFloat(style.lineHeight);
  editor.scrollTop = (line - 0.5) * height - editor.clientHeight / 2;
  if (editor.scrollWidth <= editor.clientWidth) return;

  // A textarea exposes no range geometry. Lay out just the first line in its
  // font so tabs, fallback glyphs and shaped text use their real widths.
  const from = start ? source.lastIndexOf("\n", start - 1) + 1 : 0;
  const newline = source.indexOf("\n", start);
  const to = newline < 0 ? source.length : newline;
  if (from === to) {
    editor.scrollLeft = 0;
    return;
  }
  const measure = document.createElement("span");
  Object.assign(measure.style, {
    position: "fixed", left: "0", top: "0", visibility: "hidden", whiteSpace: "pre",
    font: style.font, tabSize: style.tabSize, direction: style.direction,
  });
  const text = document.createTextNode(source.slice(from, to));
  measure.append(text);
  editor.after(measure);
  const range = document.createRange();
  range.setStart(text, start - from);
  range.setEnd(text, Math.min(end, to) - from);
  const rect = range.getBoundingClientRect();
  const origin = measure.getBoundingClientRect().left;
  measure.remove();
  const left = rect.left - origin, right = rect.right - origin;
  const padding = parseFloat(style.paddingLeft);
  const width = editor.clientWidth;
  if (left < editor.scrollLeft) editor.scrollLeft = Math.floor(left);
  else if (right + padding > editor.scrollLeft + width) {
    editor.scrollLeft = Math.ceil(Math.min(left, right + 2 * padding - width));
  }
}

export type DiagnosticMark = { start: number; end: number; severity: "error" | "warning" };

/** Disjoint editor ranges in UTF-16 order. Errors take precedence over warnings. */
export function mergeDiagnosticMarks(marks: DiagnosticMark[]): DiagnosticMark[] {
  const edges = marks.flatMap(({ start, end, severity }) =>
    start < end ? [{ at: start, severity, delta: 1 }, { at: end, severity, delta: -1 }] : []);
  edges.sort((a, b) => a.at - b.at);
  const active = { error: 0, warning: 0 };
  const merged: DiagnosticMark[] = [];
  let start = 0;
  for (const { at, severity, delta } of edges) {
    const kind = active.error ? "error" : active.warning ? "warning" : undefined;
    if (kind && start < at) {
      const previous = merged.at(-1);
      if (previous?.severity === kind && previous.end === start) previous.end = at;
      else merged.push({ start, end: at, severity: kind });
    }
    active[severity] += delta;
    start = at;
  }
  return merged;
}

/** Render the compiler report and collect marks from the same source locations. */
export function renderDiagnostics(output: HTMLElement, editor: HTMLTextAreaElement, diagnostics: Diagnostic[]) {
  const marks: DiagnosticMark[] = [];
  const source = editor.value;
  const bytes = new TextEncoder().encode(source);
  let previous: Diagnostic | undefined;
  for (const diagnostic of diagnostics) {
    const { severity, message, path, role } = diagnostic;
    const location = locate(source, diagnostic, bytes);
    if (location && role === "primary" && (severity === "error" || severity === "warning")) {
      marks.push({ start: location.start, end: location.end, severity });
    }
    if (previous) {
      if (!output.lastElementChild?.classList.contains("excerpt")) output.append("\n");
      if (previous.report !== diagnostic.report || previous.group !== diagnostic.group) output.append("\n");
    }
    previous = diagnostic;
    if (location) {
      const { line, column, start, end } = location;
      const button = document.createElement("button");
      button.textContent = `${path}:${line},${column}`;
      button.onclick = () => {
        if (editor.value !== source) return;
        editor.focus();
        editor.setSelectionRange(start, end);
        reveal(editor, source, start, end, line);
      };
      output.append(button, ": ");
    } else if (path) output.append(path, ": ");
    else output.append(role === "primary" ? "jai: " : "  = ");
    const label = document.createElement("strong");
    label.dataset.severity = severity;
    label.textContent = severity.charAt(0).toUpperCase() + severity.slice(1) + ": ";
    output.append(label, message);
    if (location) {
      const excerpt = document.createElement("span");
      excerpt.className = "excerpt";
      excerpt.dataset.severity = severity;
      const width = String(location.rows.at(-1)!.number).length;
      for (const { number, prefix, mark, suffix } of location.rows) {
        if (number > location.line + 1) excerpt.append("…\n");
        const gutter = document.createElement("span");
        gutter.textContent = `${String(number).padStart(width)} | `;
        const token = document.createElement("mark");
        token.textContent = mark;
        // Anchor carets to the rendered token, not a count of preceding cells.
        token.dataset.caret = /^[ -~]+$/.test(mark) ? "^".repeat(mark.length) : "^";
        excerpt.append(gutter, prefix, token, suffix);
        if (number !== location.rows.at(-1)!.number) excerpt.append("\n\n");
      }
      output.append("\n", excerpt);
    }
    if (diagnostic.label) {
      const annotation = document.createElement("strong");
      annotation.dataset.severity = severity;
      annotation.textContent = diagnostic.label;
      if (!location) output.append(" — ");
      output.append(annotation);
    }
  }
  return mergeDiagnosticMarks(marks);
}
