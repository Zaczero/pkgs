/** Bounds and discriminants shared by both compiler response transports. */
import type { CompileInput, CompileResult } from "./compile.ts";

export const assemblyTargets = ["linux-x64", "linux-arm64", "wasm64"] as const;
export type Target = typeof assemblyTargets[number];
export function isAssemblyTarget(value: unknown): value is Target {
  return assemblyTargets.some(target => target === value);
}

export const noticesPath = "/playground-notices.txt";
export const noticesLink = `<${noticesPath}>; rel="license"`;

export const wasmLimit = 32 * 1024 * 1024;
export const asmLimit = 2 * 1024 * 1024;

// A byte-limited JSON array of empty objects can expand far beyond the gateway
// budget. Count containers and separators outside strings before parsing.
export function boundedJSON(bytes: Uint8Array, maxTokens: number) {
  let depth = 0, tokens = 0, quoted = false;
  for (let i = 0; i < bytes.length; i++) {
    const c = bytes[i];
    if (quoted && c === 92) i++;
    else if (c === 34) quoted = !quoted;
    else if (!quoted) {
      if (c === 91 || c === 123) { depth++; tokens++; }
      if (c === 93 || c === 125) depth--;
      if (c === 44) tokens++;
      if (depth > 6 || tokens > maxTokens) throw new Error("Compiler JSON exceeds structural limits");
    }
  }
  try { return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes)); }
  catch { throw new Error("Invalid compiler JSON"); }
}

/** Validate the discriminant and exact tail size before allocating or exposing any bytes. */
export function artifactLength(body: CompileResult, status: number, input?: CompileInput): number {
  const { mode, target, wasmBytes, asmBytes } = body;
  if ((mode !== "run" && mode !== "check" && mode !== "asm") || typeof body.ok !== "boolean" ||
      (body.ok && status !== 200) || (input && (mode !== input.mode || target !== input.target)) ||
      (mode === "asm" ? !isAssemblyTarget(target) : target !== undefined) ||
      body.wasm !== undefined || body.asm !== undefined) throw new Error("Invalid compiler result");
  if (body.ok && mode === "run") {
    if (asmBytes === undefined && wasmBytes !== undefined && Number.isSafeInteger(wasmBytes) &&
        wasmBytes >= 8 && wasmBytes <= wasmLimit) return wasmBytes;
  } else if (body.ok && mode === "asm") {
    if (wasmBytes === undefined && asmBytes !== undefined && Number.isSafeInteger(asmBytes) &&
        asmBytes > 0 && asmBytes <= asmLimit) return asmBytes;
  } else if (wasmBytes === undefined && asmBytes === undefined) return 0;
  throw new Error("Invalid compiler result artifact length");
}
