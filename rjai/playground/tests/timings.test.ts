import { expect, test } from "bun:test";
import { splitTimingReport } from "../timings.ts";

const heading = "Phase                Count Worker time (µs)\n";
const report = heading +
  "parse                   17         2760.615\n" +
  "check                   34        77437.701\n" +
  "comptime                 3         9440.645\n" +
  "comptime_vm              3         3456.789\n" +
  "native_codegen           1       226284.874\n" +
  "link                     1        14032.876\n" +
  "Elapsed: 309.817 ms\n";

test("only the terminal report is split out, even after a print with no final newline", () => {
  const log = report + "ordinary compiler output";
  expect(splitTimingReport(log + report)).toEqual({
    log, compilerTimingsMs: {
      elapsed: 309.817,
      parse: expect.closeTo(2.760615, 9),
      check: expect.closeTo(77.437701, 9),
      comptimeVm: expect.closeTo(3.456789, 9),
      codegen: expect.closeTo(226.284874, 9),
      link: expect.closeTo(14.032876, 9),
    },
  });
});

test("absent or malformed timing reports leave the original log intact", () => {
  for (const log of [
    "compiler output", heading, report.slice(0, -1),
    report.replace("14032.876", "?"), report.replace("309.817", "-1.000"),
    report.replace("309.817", "9".repeat(310) + ".000"),
    report.replace("2760.615", "9".repeat(310) + ".000"),
    report.replace("Elapsed:", "parse 1 1.000\nElapsed:"),
  ]) {
    expect(splitTimingReport(log)).toEqual({ log });
  }
});

test("unobserved phases are omitted, while actual zero measurements are kept", () => {
  const log = "compile-time print\n";
  const legacy = log + heading + "parse 1 0.000\ncomptime 1 1234.567\n";
  const footer = "Elapsed: 12.345 ms\n";
  expect(splitTimingReport(legacy + footer)).toEqual({
    log, compilerTimingsMs: { elapsed: 12.345, parse: 0 },
  });
  expect(splitTimingReport(legacy + "comptime_vm 1 0.000\n" + footer)).toEqual({
    log, compilerTimingsMs: { elapsed: 12.345, parse: 0, comptimeVm: 0 },
  });
});

test("buffered compile-time output may flush after the report", () => {
  expect(splitTimingReport("before" + report + "after é").log).toBe("beforeafter é");
});
