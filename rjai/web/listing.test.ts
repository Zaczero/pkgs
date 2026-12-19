import { expect, test } from "bun:test";
import { lineTints } from "./listing.ts";

test("reordered source neighbors stay distinct after the palette wraps", () => {
  for (const [first, last] of [[22, 23], [23, 22]]) {
    const lines = [first, 30, 32, 34, 36, 38, last, last, 30, first];
    const tints = lineTints([{ name: "main", lines: lines.map(n => [n, "nop"]) }]);
    expect(tints.size).toBe(7);
    expect(tints.get(first)).not.toBe(tints.get(last));
    expect(tints.get(last)).not.toBe(tints.get(30));
  }
});
