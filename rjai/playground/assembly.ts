/** Pre-link assembly for the submitted source. All text is untrusted plain text. */
import { asmLimit, boundedJSON, type Target } from "./wire.ts";
export { asmLimit, type Target };

export interface Assembly {
  format: "jai-assembly";
  version: 1;
  target: Target;
  /** Each instruction or referenced label has a one-based source line (0 if unmapped). */
  functions: { name: string; lines: [line: number, text: string][] }[];
}

const maxFunctions = 1024, maxLines = 16384;
function text(value: unknown) {
  return typeof value === "string" && value.length > 0 && value.length <= 4096 && value.trim() === value &&
    !/[\x00-\x1f\x7f-\x9f\u2028\u2029\ud800-\udfff]/u.test(value);
}

/** Validate before using a compiler, guest or prebuilt artifact. Never resolve a row outside its source. */
export function decodeAssembly(bytes: Uint8Array, target: Target, source: string): Assembly {
  if (bytes.length > asmLimit) throw new Error("Assembly exceeds byte limit");
  // Each [line,text] uses one container and two separators; each function another four tokens.
  const value: Assembly = boundedJSON(bytes, 3 * maxLines + 4 * maxFunctions + 5);
  if (value?.format !== "jai-assembly" || value.version !== 1 || value.target !== target ||
      !Array.isArray(value.functions) || Object.keys(value).length !== 4 || value.functions.length > maxFunctions) {
    throw new Error("Invalid assembly record");
  }
  let last = 1, total = 0;
  for (let i = 0; i < source.length; i++) if (source.charCodeAt(i) === 10) last++;
  for (const fn of value.functions) {
    if (!text(fn?.name) || !Array.isArray(fn.lines) || !fn.lines.length || Object.keys(fn).length !== 2) {
      throw new Error("Invalid assembly function");
    }
    total += fn.lines.length;
    if (total > maxLines) throw new Error("Assembly exceeds line limit");
    for (const row of fn.lines) {
      if (!Array.isArray(row) || row.length !== 2 || !Number.isSafeInteger(row[0]) ||
          row[0] < 0 || row[0] > last || !text(row[1])) throw new Error("Invalid assembly row");
    }
  }
  return value;
}
