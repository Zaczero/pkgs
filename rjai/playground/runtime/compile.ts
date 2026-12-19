/** Streaming browser client for accepted /api/compile responses. */
import { artifactLength } from "../wire.ts";
import type { CompileEvent, CompileInput, CompileResult } from "../compile.ts";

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

/** Consume JSON lines up to done, then the exact artifact tail. Pass input to verify the echoed mode and target. */
export async function readCompile(response: Response, progress: (event: Exclude<CompileEvent, Done>) => void,
  input?: CompileInput): Promise<Done> {
  if (!response.body) throw new Error("Missing compiler response");
  const reader = response.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  const parts: string[] = [];
  let result: Done | undefined;
  let artifact: Uint8Array<ArrayBuffer> | undefined;
  let offset = 0;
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
              artifact = new Uint8Array(length);
              if (body.mode === "asm") body.asm = artifact;
              else body.wasm = artifact;
            }
          }
        } else if (event.state === "compiling" || event.state === "queued") progress(event);
        else throw new Error("Unknown compiler event");
        start = end + 1;
      }
      if (result && start < value.length) {
        if (!artifact || offset + value.length - start > artifact.length) throw new Error("Unexpected data after compiler result");
        artifact.set(value.subarray(start), offset);
        offset += value.length - start;
      }
    }
    if (!result || (artifact && offset !== artifact.length)) throw new Error("Incomplete compiler response");
    return result;
  } catch (error) {
    await reader.cancel().catch(() => undefined);
    throw error;
  } finally {
    reader.releaseLock();
  }
}
