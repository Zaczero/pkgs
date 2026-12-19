/** Editing commands for the playground's native textarea. Offsets are UTF-16. */
import { tokens } from "./highlight.ts";

const indent = "    ";
const pairs = new Map([["(", ")"], ["[", "]"], ["{", "}"], ['"', '"']]);
const leading = (line: string) => /^[ \t]*/.exec(line)![0];

// Include a non-delimiter at the caret to distinguish an unfinished token
// from one that ends immediately before it, including nested block comments.
function context(prefix: string) {
  const span = tokens(prefix + " ").at(-1);
  return span?.[2] === prefix.length + 1 ? span[0] : undefined;
}

/** A single replacement, plus the selection to leave after it. */
export function command(source: string, start: number, end: number, key: string, shift = false) {
  if (!pairs.has(key) && !["Tab", "comment", "Enter", "Backspace", "}", ")", "]"].includes(key)) return;
  const empty = start === end;
  const line = start ? source.lastIndexOf("\n", start - 1) + 1 : 0;
  const before = source.slice(line, start);
  const base = leading(before);
  const left = source[start - 1], right = source[end];
  const insert = (text: string, caret = start + text.length) => ({ from: start, to: end, text, anchor: caret, head: caret });

  if (key === "Tab" && empty && !shift) {
    let column = 0;
    for (const ch of before) column = ch === "\t" ? 0 : (column + 1) % indent.length;
    return insert(indent.slice(column));
  }
  if (key === "Tab" || key === "comment") {
    // A selection ending at column zero doesn't include that last line.
    const last = !empty && source[end - 1] === "\n" ? end - 1 : end;
    const stop = source.indexOf("\n", last);
    const to = stop < 0 ? source.length : stop;
    const lines = source.slice(line, to).split("\n");
    const content = lines.filter(s => s.trim());
    const uncomment = key === "comment" && content.length > 0 && content.every(s => s.trimStart().startsWith("//"));
    const column = content.reduce((min, s) => Math.min(min, leading(s).length), content.length ? Infinity : lines[0].length);
    let offset = line, anchor = start, head = end;
    const text = lines.map(s => {
      let at = 0, remove = "", add = "";
      if (s.trim() || lines.length === 1) {
        if (uncomment) {
          at = leading(s).length;
          remove = s.startsWith("// ", at) ? "// " : "//";
        } else if (key === "comment") {
          at = column;
          add = "// ";
        } else if (shift) remove = /^(?:\t| {1,4})/.exec(s)?.[0] ?? "";
        else add = indent;
      }
      const delta = (pos: number) => pos < offset + at ? 0 : add.length - Math.min(remove.length, pos - offset - at);
      anchor += delta(start);
      head += delta(end);
      offset += s.length + 1;
      return s.slice(0, at) + add + s.slice(at + remove.length);
    }).join("\n");
    return { from: line, to, text, anchor, head };
  }
  if (key === "Backspace" && empty && before && before === base && left === " ") {
    const spaces = / +$/.exec(before)![0].length;
    const from = start - ((spaces - 1) % 4 + 1);
    return { ...insert("", from), from };
  }
  if (key === "Backspace" && (!empty || !right || pairs.get(left) !== right)) return;
  if (key === "Backspace") {
    if (!context(source.slice(0, start - 1))) return { ...insert("", start - 1), from: start - 1, to: end + 1 };
    return;
  }
  const inside = context(source.slice(0, start));
  if (key === "Enter") {
    const nested = !inside && left !== '"' && pairs.has(left);
    const next = "\n" + base + (nested ? indent : "");
    return insert(next + (nested && pairs.get(left) === right ? "\n" + base : ""), start + next.length);
  }
  if (inside === "comment") return;
  if (inside === "string") {
    if (key !== '"' || right !== key || /(?:^|[^\\])(?:\\\\)*\\$/.test(before)) return;
    const span = tokens(source).find(([, a, b]) => a < start && start < b);
    if (!span || source[span[1]] !== '"') return;
  }
  if (empty && key === right && (inside || !pairs.has(key))) return insert("", start + 1);
  if (inside) return;
  const close = pairs.get(key);
  if (close) {
    if (!empty) return { ...insert(key + source.slice(start, end) + close), anchor: start + 1, head: end + 1 };
    if (!right || /[\s,;:)\]}]/.test(right)) return insert(key + close, start + 1);
  } else if (empty && before === base && base) {
    const from = start - (/\t$| {1,4}$/.exec(base)?.[0].length ?? 0);
    return { ...insert(key, from + 1), from };
  }
}

export function installEditing(editor: HTMLTextAreaElement) {
  let leave = false;
  editor.addEventListener("blur", () => { leave = false; });
  editor.addEventListener("keydown", event => {
    if (editor.readOnly || editor.disabled || event.defaultPrevented || event.isComposing || event.keyCode === 229) return;
    const { key, ctrlKey, metaKey, altKey, shiftKey } = event;
    if (key === "Shift") return;
    const navigate = leave && key === "Tab";
    leave = key === "Escape";
    if (navigate || leave) return;
    const comment = (ctrlKey || metaKey) && key === "/" && !altKey;
    if (!comment && (metaKey || ((altKey || ctrlKey) && !event.getModifierState("AltGraph")))) return;
    const edit = command(editor.value, editor.selectionStart, editor.selectionEnd, comment ? "comment" : key, shiftKey);
    if (!edit) return;
    event.preventDefault();
    const { from, to, text, anchor, head } = edit;
    const direction = editor.selectionDirection;
    if (editor.value.slice(from, to) !== text) {
      editor.setSelectionRange(from, to);
      // Native editing keeps the replacement on the same undo stack as typing.
      if (!document.execCommand?.(text ? "insertText" : "delete", false, text)) {
        editor.setRangeText(text, from, to, "end");
        editor.dispatchEvent(new InputEvent("input", { bubbles: true }));
      }
    }
    editor.setSelectionRange(anchor, head, direction);
  });
}
