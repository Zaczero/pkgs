import { expect, test } from "bun:test";
import { command } from "./editor.ts";

// Bars delimit a selection, or mark one caret.
function edit(input: string, key: string, shift = false) {
  const start = input.indexOf("|"), end = Math.max(start, input.lastIndexOf("|") - 1);
  const value = input.replaceAll("|", "");
  const change = command(value, start, end, key, shift);
  if (!change) return;
  const { from, to, text, anchor, head } = change;
  const result = value.slice(0, from) + text + value.slice(to);
  return result.slice(0, anchor) + "|" + result.slice(anchor, head) + (anchor === head ? "" : "|") + result.slice(head);
}

test("four-space stops, backspace and whole-line indentation", () => {
  expect(edit("  |x", "Tab")).toBe("    |x");
  expect(edit("    |x", "Backspace")).toBe("|x");
  const block = "|a;\n  b;\n|c;";
  const indented = edit(block, "Tab")!;
  expect(indented).toBe("    |a;\n      b;\n|c;");
  expect(edit(indented, "Tab", true)).toBe(block);
  expect(edit("\tx|", "Tab", true)).toBe("x|");
});

test("paired delimiters wrap selections, split and delete as a unit", () => {
  expect(edit("print|;", "(")).toBe("print(|);");
  expect(edit("print(|);", ")")).toBe("print()|;");
  expect(edit("x := |a + b|;", "(")).toBe("x := (|a + b|);");
  expect(edit("    if ok {|}", "Enter")).toBe("    if ok {\n        |\n    }");
  expect(edit("x[|]", "Backspace")).toBe("x|");
  expect(edit('"|"', '"')).toBe('""|');
  expect(edit('"|"', "Backspace")).toBe("|");
});

test("punctuation in text stays literal", () => {
  for (const prefix of ['"text ', "// text ", "/* /* */ ", "#string END\n"]) {
    expect(edit(prefix + "|", "{")).toBeUndefined();
    expect(edit(prefix + "(|)", "Backspace")).toBeUndefined();
  }
  expect(edit('"a\\|"', '"')).toBeUndefined();
  expect(edit("/* done */ |", "[")).toBe("/* done */ [|]");
});

test("toggle line comments preserves relative indentation and blank lines", () => {
  const block = "  |a;\n\n    b;|";
  const muted = edit(block, "comment")!;
  expect(muted).toBe("  // |a;\n\n  //   b;|");
  expect(edit(muted, "comment")).toBe(block);
});
