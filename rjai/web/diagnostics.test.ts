import { expect, test } from "bun:test";
import { locate, mergeDiagnosticMarks } from "./diagnostics.ts";

const diagnostic = { report: 0, path: "main.jai", range: { start: 10, end: 15 }, role: "primary", severity: "error",
  group: 0, message: "unknown name", code: null };

test("byte spans select UTF-16 text but report scalar columns", () => {
  const source = "//é\n🌳\tpritn();";
  const found = locate(source, diagnostic)!;
  expect(source.slice(found.start, found.end)).toBe("pritn");
  expect(found).toMatchObject({ line: 2, column: 3, rows: [{ number: 2, prefix: "🌳\t", mark: "pritn", suffix: "();" }] });
  expect(locate(source, { ...diagnostic, path: "modules/Basic/module.jai" })).toBeUndefined();
  expect(locate(source, { ...diagnostic, range: { start: 7, end: 10 } })).toBeUndefined();
  expect(locate(source, { ...diagnostic, range: { start: 0, end: 0 } })).toBeUndefined();
});

test("a multiline range ending at the next line excludes that line", () => {
  const found = locate("a\nb\nc\nd", { ...diagnostic, range: { start: 0, end: 6 } })!;
  expect(found.rows.map(row => [row.number, row.mark])).toEqual([[1, "a"], [3, "c"]]);
});

test.each(["🙂", "e\u0301"])("prefix clipping does not split %s or move the editor selection", grapheme => {
  const before = `    /*${grapheme}*/ chosen := `;
  const token = "quanttiy";
  const source = `${before}${token};`;
  const start = new TextEncoder().encode(before).length;
  const found = locate(source, { ...diagnostic, range: { start, end: start + token.length } })!;
  expect(source.slice(found.start, found.end)).toBe(token);
  expect(found.rows).toEqual([{ number: 1, prefix: "…*/ chosen := ", mark: token, suffix: ";" }]);
});

test.each([
  ["ASCII", "m".repeat(81), "s".repeat(61), 80, 60],
  ["Unicode", "m".repeat(79) + "e\u0301!", "s".repeat(59) + "🙂!", 79, 59],
] as const)("long %s excerpts bound the mark and suffix without clipping the selection", (_name, mark, suffix, shownMark, shownSuffix) => {
  const before = "p".repeat(16);
  const source = before + mark + suffix;
  const found = locate(source, { ...diagnostic, range: { start: before.length,
    end: new TextEncoder().encode(before + mark).length } })!;
  expect(source.slice(found.start, found.end)).toBe(mark);
  expect(found.rows).toEqual([{ number: 1, prefix: "…" + "p".repeat(14),
    mark: "m".repeat(shownMark) + "…", suffix: "s".repeat(shownSuffix) + "…" }]);
});

test("editor marks cover overlapping and touching spans once, with errors above warnings", () => {
  expect(mergeDiagnosticMarks([
    { start: 5, end: 9, severity: "error" },
    { start: 2, end: 12, severity: "warning" },
    { start: 9, end: 10, severity: "error" },
    { start: 9, end: 11, severity: "warning" },
    { start: 6, end: 8, severity: "error" },
    { start: 13, end: 13, severity: "error" },
  ])).toEqual([
    { start: 2, end: 5, severity: "warning" },
    { start: 5, end: 10, severity: "error" },
    { start: 10, end: 12, severity: "warning" },
  ]);
});
