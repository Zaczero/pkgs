/** Streaming browser client for accepted /api/compile responses. */
import { readArtifact, type Program } from "./artifact.ts";
import { artifactLength } from "../wire.ts";
import type { CompileEvent, CompileInput, CompileResult } from "../compile.ts";

export type BrowserResult = Omit<CompileResult, "wasm"> & { wasm?: Program };
type Done = Extract<CompileEvent, { state: "done" }>;

/** Avoid a streaming upload (not universally supported). Keep small or incompressible requests plain. */
export async function compileRequest(input: CompileInput): Promise<RequestInit> {
  const body = JSON.stringify(input);
  const headers = new Headers({ "Content-Type": "application/json" });
  if (body.length >= 1024 && typeof CompressionStream !== "undefined") {
    const blob = new Blob([body]);
    const compressed = await new Response(blob.stream().pipeThrough(new CompressionStream("gzip"))).arrayBuffer();
    if (compressed.byteLength < blob.size) {
      headers.set("Content-Encoding", "gzip");
      return { method: "POST", headers, body: compressed };
    }
  }
  return { method: "POST", headers, body };
}

/** Consume JSON lines up to done, then the exact artifact tail. With streamWasm the run payload may be a compiled module. */
export async function readCompile(response: Response, progress: (event: Exclude<CompileEvent, Done>) => void,
  input?: CompileInput, streamWasm = false): Promise<Done> {
  if (!response.body) throw new Error("Missing compiler response");
  const reader = response.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  const parts: string[] = [];
  let result: Done | undefined;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      let start = 0;
      while (!result && start < value.length) {
        const end = value.indexOf(10, start);
        if (end < 0) {
          parts.push(decoder.decode(value.subarray(start), { stream: true }));
          break;
        }
        parts.push(decoder.decode(value.subarray(start, end)));
        const event: CompileEvent = JSON.parse(parts.join(""));
        parts.length = 0;
        if (event.state === "done") {
          result = event;
          const body = event.body as CompileResult;
          // Admission and infrastructure failures need not carry a compiler result.
          if (event.status === 200 || body?.mode !== undefined) {
            const length = artifactLength(body, event.status, input);
            if (length) {
              const tail = value.subarray(end + 1);
              if (body.mode === "asm") body.asm = await readArtifact(reader, length, tail, false);
              else (body as BrowserResult).wasm = await readArtifact(reader, length, tail, streamWasm);
              return result;
            }
          }
        } else if (event.state === "compiling" || event.state === "queued") progress(event);
        else throw new Error("Unknown compiler event");
        start = end + 1;
      }
      if (result && start < value.length) throw Error("Unexpected data after compiler result");
    }
    if (!result) throw Error("Incomplete compiler response");
    return result;
  } catch (error) {
    await reader.cancel().catch(() => undefined);
    throw error;
  } finally {
    reader.releaseLock();
  }
}
