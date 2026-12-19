import { expect, test } from "bun:test";
import { ScreenFull, Terminal } from "../runtime/terminal.ts";

test("split control sequences overwrite in place and snapshots stay independent", () => {
  const screen = new Terminal();
  screen.write("abc\nxyz\x1b[");
  const before = screen.snapshot();
  screen.write("H\x1b[3");
  screen.write("6m12\x1b[0m\n!\r?");
  expect(before).toEqual([{ text: "abc\nxyz", color: 0 }]);
  expect(screen.snapshot()).toEqual([{ text: "12", color: 36 }, { text: "c\n?yz", color: 0 }]);
  screen.write("\x1b[2J\x1b[H");
  screen.write("error", true);
  expect(screen.snapshot()).toEqual([{ text: "error", color: -1 }]);
});

test("screen and style budgets bound a single paint, not the number of frames", () => {
  const screen = new Terminal();
  screen.write("a".repeat(65536));
  expect(() => screen.write("\n")).toThrow(ScreenFull);
  screen.write("\x1b[2J" + "\x1b[31ma\x1b[32mb".repeat(1000));
  const runs = screen.snapshot();
  expect(runs.length).toBeLessThanOrEqual(512);
  expect(runs.map(run => run.text).join("")).toBe("ab".repeat(1000));
});
