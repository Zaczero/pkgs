/** Cloudflare Worker for same-origin site requests. Matching static files bypass it. */
import { examples } from "../playground/examples.ts";
import { noticesLink } from "../playground/wire.ts";
import { releaseResponse } from "./release-cache.ts";

interface Env {
  API_ORIGIN: string;
  PROXY_SECRET: string;
}

// Same wire budget as playground/server.ts: JSON escapes plus request metadata.
const maxBytes = 6 * 65536 + 1024;

function reject(status: number) {
  return new Response(null, { status, headers: { "Cache-Control": "no-store" } });
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const { pathname, origin } = new URL(request.url);
    const method = pathname === "/api/compile" ? "POST" :
      pathname === "/api/examples" || pathname === "/api/health" || pathname === "/api/release" ? "GET" : null;
    if (!method) return reject(404);
    if (request.method !== method) return reject(405);
    const caller = request.headers.get("Origin");
    if (caller && caller !== origin) return reject(403);
    if (pathname === "/api/release") return releaseResponse(origin);
    if (pathname === "/api/examples") {
      return Response.json(examples, { headers: {
        "Cache-Control": "public, max-age=300", "Vary": "Origin, Accept-Encoding", "X-Content-Type-Options": "nosniff",
      } });
    }
    const ip = request.headers.get("CF-Connecting-IP");
    if (!ip || !env.PROXY_SECRET || !env.API_ORIGIN?.startsWith("https://")) return reject(503);

    // Generate at the trusted edge; never forward a visitor-selected trace.
    const trace = crypto.randomUUID().replaceAll("-", "");
    const headers = new Headers({
      Authorization: `Bearer ${env.PROXY_SECRET}`,
      "X-Playground-Client": ip,
      "X-RJAI-Trace": trace,
    });
    let body;
    let remaining = maxBytes;
    if (method === "POST") {
      if (Number(request.headers.get("Content-Length")) > maxBytes) return reject(413);
      if (request.headers.get("Content-Type")?.split(";")[0].trim().toLowerCase() !== "application/json") {
        return reject(415);
      }
      const coding = request.headers.get("Content-Encoding");
      if (coding !== null) {
        if (coding.toLowerCase() !== "gzip") return reject(415);
        headers.set("Content-Encoding", "gzip");
      }
      headers.set("Accept-Encoding", "br, gzip");
      headers.set("Content-Type", "application/json");
      body = request.body?.pipeThrough(new TransformStream<Uint8Array, Uint8Array>({
        transform(chunk, controller) {
          remaining -= chunk.byteLength;
          if (remaining < 0) throw new RangeError("Request too large");
          controller.enqueue(chunk);
        },
      }));
    }
    try {
      const response = await fetch(new URL(pathname, env.API_ORIGIN), {
        method, headers, body, signal: request.signal, redirect: "manual", cache: "no-store",
      });
      if (response.status >= 300 && response.status < 400) {
        await response.body?.cancel();
        return reject(502);
      }
      const stream = method === "POST" && response.headers.get("Content-Type") === "application/vnd.rjai.compile";
      const outgoing = new Headers({
        "X-RJAI-Trace": trace,
        "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff",
        "Content-Type": stream ? "application/vnd.rjai.compile" : "application/json",
      });
      // Workers can pass the original encoded stream through without re-encoding it.
      if (stream) {
        outgoing.set("Link", noticesLink);
        outgoing.set("Cache-Control", "no-store, no-transform");
        outgoing.set("Vary", "Accept-Encoding");
        const coding = response.headers.get("Content-Encoding");
        if (coding === "br" || coding === "gzip") outgoing.set("Content-Encoding", coding);
      }
      const retry = response.headers.get("Retry-After");
      if (retry) outgoing.set("Retry-After", retry);
      return new Response(response.body, { status: response.status, headers: outgoing });
    } catch {
      return reject(remaining < 0 ? 413 : 502);
    }
  },
};
