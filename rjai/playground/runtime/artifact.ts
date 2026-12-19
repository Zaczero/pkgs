/** Read one exact-length binary tail. Only publish a module after EOF. */
export type Program = WebAssembly.Module | Uint8Array<ArrayBuffer>;

export function readArtifact(reader: ReadableStreamDefaultReader<Uint8Array>, length: number,
  first: Uint8Array, streamWasm: false): Promise<Uint8Array<ArrayBuffer>>;
export function readArtifact(reader: ReadableStreamDefaultReader<Uint8Array>, length: number,
  first: Uint8Array, streamWasm: boolean): Promise<Program>;
export async function readArtifact(reader: ReadableStreamDefaultReader<Uint8Array>, length: number,
  first: Uint8Array, streamWasm: boolean): Promise<Program> {
  let offset = 0;
  async function next() {
    let chunk = first;
    if (chunk.length) first = new Uint8Array();
    else {
      const { value, done } = await reader.read();
      if (done) {
        if (offset !== length) throw Error("Incomplete compiler response");
        return;
      }
      chunk = value;
    }
    offset += chunk.length;
    if (offset > length) throw Error("Unexpected data after compiler result");
    return chunk;
  }
  if (streamWasm && typeof WebAssembly.compileStreaming === "function") {
    // The transport can include a JSON prefix. Expose only the bounded Wasm
    // payload; the worker checks its imports before instantiation.
    const stream = new ReadableStream({
      async pull(controller) {
        const chunk = await next();
        if (chunk) controller.enqueue(chunk);
        else controller.close();
      },
    });
    return WebAssembly.compileStreaming(new Response(stream, { headers: { "Content-Type": "application/wasm" } }));
  }
  const bytes = new Uint8Array(length);
  for (;;) {
    const start = offset;
    const chunk = await next();
    if (!chunk) return bytes;
    bytes.set(chunk, start);
  }
}
