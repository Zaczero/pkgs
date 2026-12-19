/** Jai token classes for the editor. Lexical only, so partial input never fails to color. */
import type { DiagnosticMark } from "./diagnostics.ts";
import keywords from "../crates/jai_parse/src/keywords.json" with { type: "json" };

export type Kind = "comment" | "string" | "directive" | "number" | "keyword" | "type";

const words = (kind: Kind, list: string) => list.split(" ").map(word => [word, kind] as const);
const reserved = new Map<string, Kind>([
  ...keywords.map(word => [word, "keyword"] as const),
  // Ordinary identifiers to the lexer, but they read as part of the language.
  ...words("keyword", "xx inline no_inline size_of type_of type_info initializer_of is_constant code_of it it_index context"),
  ...words("type", "int s8 s16 s32 s64 u8 u16 u32 u64 float float32 float64 bool string void Type Any Code"),
]);

const token = new RegExp([
  /\/\/[^\n]*|\/\*/,                    // Block comments nest; the scan below finds their end.
  /"(?:[^"\\\n]|\\.)*"?/,
  /[#@][A-Za-z_]\w*/,
  /\b(?:0[xh][\da-fA-F_]+|0b[01_]+|\d[\d_]*(?:\.\d[\d_]*)?(?:[eE][+-]?\d+)?)\b/,
  /[\p{XID_Start}_](?:\p{XID_Continue}|\\[ \t]*)*/u,
].map(part => part.source).join("|"), "gu");
const hereString = /(?:,\w+)*[ \t]+(\w+)/y;

/** Classified spans as [kind, start, end) in UTF-16 units, in source order. Plain text is skipped. */
export function tokens(source: string) {
  const spans: [Kind, number, number][] = [];
  token.lastIndex = 0;
  for (let match; (match = token.exec(source));) {
    const text = match[0], start = match.index;
    let end = token.lastIndex;
    let kind: Kind | undefined;
    if (text === "/*") {
      for (let depth = 1; depth && end < source.length;) {
        if (source.startsWith("/*", end)) depth++, end += 2;
        else if (source.startsWith("*/", end)) depth--, end += 2;
        else end++;
      }
      kind = "comment";
    } else if (text[0] === "/") kind = "comment";
    else if (text[0] === '"') kind = "string";
    else if (text[0] === "#" || text[0] === "@") {
      kind = "directive";
      hereString.lastIndex = end;
      const open = text === "#string" && hereString.exec(source);
      if (open) {
        // `#string END` takes whole lines up to one that starts with END.
        const body = hereString.lastIndex;
        const close = new RegExp(`^[ \\t]*${open[1]}\\b`, "gm");
        close.lastIndex = body;
        const found = close.exec(source);
        spans.push([kind, start, body], ["string", body, found?.index ?? source.length]);
        if (!found) break;
        spans.push([kind, found.index, token.lastIndex = close.lastIndex]);
        continue;
      }
    } else if (text[0] >= "0" && text[0] <= "9") kind = "number";
    // Use the canonical spelling only for classification; paint the original source span.
    else kind = reserved.get(text.includes("\\") ? text.replace(/\\[ \t]*/g, "") : text);
    token.lastIndex = end;
    if (kind) spans.push([kind, start, end]);
  }
  return spans;
}

export const lineNumbers = (lines: number) => Array.from({ length: lines }, (_, i) => i + 1).join("\n");

/** Keep the static preview and editable overlay identical, including a final empty line. */
export function highlight(source: string,
  append: (text: string, kind?: Kind, severity?: DiagnosticMark["severity"]) => void,
  marks: readonly DiagnosticMark[] = [],
) {
  let at = 0, markIndex = 0;
  function emit(end: number, kind?: Kind) {
    while (at < end) {
      while (marks[markIndex]?.end <= at) markIndex++;
      const mark = marks[markIndex];
      const severity = mark && mark.start <= at ? mark.severity : undefined;
      const stop = mark ? Math.min(end, severity ? mark.end : mark.start) : end;
      append(source.slice(at, stop), kind, severity);
      at = stop;
    }
  }
  for (const [kind, start, end] of tokens(source)) {
    emit(start);
    emit(end, kind);
  }
  emit(source.length);
  // A textarea shows a final empty line; a `pre` drops one trailing newline.
  append("\n");
}
