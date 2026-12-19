import { expect } from "bun:test";
import { expectedStdout } from "./fixtures.ts";
import type { RunResult } from "../runtime/memory64.ts";

const clear = "\x1b[2J\x1b[H";

/** An animation is recorded by its last frame; every frame must fit the 40 by 18 screen. */
export function expectExample(id: string, result: RunResult) {
  expect(result.exitCode).toBe(0);
  expect(result.stderr).toBe("");
  const frames = result.stdout.split(clear).map(frame => frame.replace(/\x1b\[\d*m/g, ""));
  expect(frames.at(-1)).toBe(expectedStdout[id]);
  if (frames.length === 1) return;
  expect(frames.shift()).toBe("");
  expect(new Set(frames).size).toBeGreaterThan(3);
  for (const frame of frames) {
    const lines = frame.split("\n");
    expect(lines.length).toBeLessThanOrEqual(19);
    for (const line of lines) expect(line.length).toBeLessThanOrEqual(40);
  }
}
