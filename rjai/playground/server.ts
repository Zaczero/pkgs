/** Headless HTTP interface. This server does not serve a site or execute guest Wasm. */
import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import { chmod, lstat, readFile, unlink } from "node:fs/promises";
import { createConnection } from "node:net";
import { Duplex } from "node:stream";
import { constants, createBrotliCompress, createGzip, gunzipSync } from "node:zlib";
import { dirname, isAbsolute, resolve } from "node:path";
import { compileInput, makeCompiler, target, type CompileEvent, type CompileInput, type CompilerConfig } from "./compile.ts";
import { notices } from "./notices.ts";
import { assemblyTargets, noticesLink, noticesPath } from "./wire.ts";
import { examples } from "./examples.ts";
import { type Compiler, makeSlots, slotGraceMs, StaleTemplate } from "./slots.ts";

interface ServerConfig extends CompilerConfig {
  port: number;
  socket?: string;
  slots?: string;
  secretFile?: string;
  reportSocket?: string;
  globalPerMinute: number;
  globalBurst: number;
  clientPerMinute: number;
  clientBurst: number;
  maxConcurrency: number;
  maxQueue: number;
  queueTimeoutMs: number;
  clientHeader?: string;
  maxPerClient: number;
  maxSourceBytes: number;
  corsOrigin?: string;
}

function integer(env: NodeJS.ProcessEnv, name: string, fallback: number, min: number, max: number) {
  const input = env[name];
  if (input === undefined) return fallback;
  const number = Number(input);
  if (!/^\d+$/.test(input) || !Number.isSafeInteger(number) || number < min || number > max) {
    throw new Error(`${name} must be an integer between ${min} and ${max}`);
  }
  return number;
}

const uploadMs = 5000;
const drainMs = 5000;

// A permit covers activation, execution, teardown and response delivery.
function permitMs({ slots, timeoutMs }: Pick<ServerConfig, "slots" | "timeoutMs">) {
  return timeoutMs + (slots ? 2 * slotGraceMs : 0) + drainMs;
}

export function readConfig(env = process.env): ServerConfig {
  const jaiBin = resolve(env.JAI_BIN ?? Bun.which("jai") ?? resolve(import.meta.dir, "../bin/jai"));
  const corsOrigin = env.PLAYGROUND_CORS_ORIGIN || undefined;
  if (corsOrigin && corsOrigin !== "*") {
    const url = new URL(corsOrigin);
    if (!/^https?:$/.test(url.protocol) || url.origin !== corsOrigin) {
      throw new Error("PLAYGROUND_CORS_ORIGIN must be an HTTP(S) origin or *");
    }
  }
  const clientHeader = env.PLAYGROUND_CLIENT_HEADER || undefined;
  if (clientHeader && !/^[a-zA-Z0-9-]+$/.test(clientHeader)) {
    throw new Error("PLAYGROUND_CLIENT_HEADER must be a header name");
  }
  const socket = env.PLAYGROUND_SOCKET;
  const reportSocket = env.PLAYGROUND_REPORT_SOCKET;
  if (reportSocket !== undefined && (!isAbsolute(reportSocket) || Buffer.byteLength(reportSocket) > 107)) {
    throw new Error("PLAYGROUND_REPORT_SOCKET requires an absolute Unix socket path (at most 107 bytes)");
  }
  const slots = env.PLAYGROUND_SLOTS;
  if (slots !== undefined && !isAbsolute(slots)) throw new Error("PLAYGROUND_SLOTS must be absolute");
  if (socket !== undefined && (!isAbsolute(socket) || env.PORT !== undefined || Buffer.byteLength(socket) > 107)) {
    throw new Error("PLAYGROUND_SOCKET requires an absolute Unix socket path (at most 107 bytes) and no PORT");
  }
  const timeoutMs = integer(env, "PLAYGROUND_TIMEOUT_MS", 10_000, 1, 120_000);
  const queueTimeoutMs = integer(env, "PLAYGROUND_QUEUE_TIMEOUT_MS", 45_000, 1, 120_000);
  const maxConcurrency = integer(env, "PLAYGROUND_MAX_CONCURRENCY", 2, 1, 32);
  // Admission requires strictly less than the deadline. Queue only whole
  // batches that fit, even if every preceding permit uses its full budget.
  const batches = Math.floor((queueTimeoutMs - 1) / permitMs({ slots, timeoutMs }));
  return {
    jaiBin,
    socket,
    reportSocket,
    slots,
    secretFile: env.PLAYGROUND_SECRET_FILE,
    globalPerMinute: integer(env, "PLAYGROUND_GLOBAL_PER_MINUTE", 120, 1, 60_000),
    globalBurst: integer(env, "PLAYGROUND_GLOBAL_BURST", 8, 1, 1024),
    clientPerMinute: integer(env, "PLAYGROUND_CLIENT_PER_MINUTE", 12, 1, 60_000),
    clientBurst: integer(env, "PLAYGROUND_CLIENT_BURST", 3, 1, 1024),
    clientHeader,
    maxQueue: integer(env, "PLAYGROUND_MAX_QUEUE", Math.min(64, batches * maxConcurrency), 0, 64),
    queueTimeoutMs,
    maxPerClient: integer(env, "PLAYGROUND_MAX_PER_CLIENT", 1, 1, 32),
    modulesDir: resolve(env.JAI_MODULES_DIR ?? resolve(dirname(jaiBin), "../modules")),
    systemLibs: env.PLAYGROUND_SYSTEM_LIBS,
    scratchRoot: env.TMPDIR || undefined,
    cgroup: integer(env, "PLAYGROUND_CGROUP", 0, 0, 1) === 1,
    port: integer(env, "PORT", 3000, 0, 65535),
    maxSourceBytes: integer(env, "PLAYGROUND_MAX_SOURCE_BYTES", 64 * 1024, 1, 1024 * 1024),
    timeoutMs,
    maxConcurrency,
    corsOrigin,
  };
}

class UploadTimeout extends Error {}

async function readBody(request: Request, limit: number): Promise<string | undefined> {
  if (Number(request.headers.get("Content-Length")) > limit) return undefined;
  const reader = request.body?.getReader();
  if (!reader) return "";
  // A drip feed can defeat idle timeouts and otherwise allocate one list entry
  // per byte. Bound elapsed time and storage independently of chunk boundaries.
  const storage = Buffer.allocUnsafe(limit);
  let bytes = 0, expired = false;
  const timer = setTimeout(() => {
    expired = true;
    void reader.cancel().catch(() => undefined);
  }, uploadMs);
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (expired) throw new UploadTimeout();
      if (done) break;
      if (bytes + value.byteLength > limit) {
        await reader.cancel().catch(() => undefined);
        return undefined;
      }
      storage.set(value, bytes);
      bytes += value.byteLength;
    }
  } finally {
    clearTimeout(timer);
    reader.releaseLock();
  }
  let body = storage.subarray(0, bytes);
  if (request.headers.has("Content-Encoding")) {
    try {
      body = gunzipSync(body, { maxOutputLength: limit });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ERR_BUFFER_TOO_LARGE") return undefined;
      throw error;
    }
  }
  return new TextDecoder("utf-8", { fatal: true }).decode(body);
}

// Prefer Brotli on ties. Implicit identity is a fallback, not an explicit preference.
function responseCoding(accept: string | null) {
  const weights = new Map<string, number>();
  for (const token of accept?.split(",") ?? []) {
    const match = /^(br|gzip|identity|\*)(?:\s*;\s*q=(0(?:\.\d{0,3})?|1(?:\.0{0,3})?))?$/i.exec(token.trim());
    if (match) weights.set(match[1].toLowerCase(), Number(match[2] ?? 1));
  }
  const wildcard = weights.get("*");
  const br = weights.get("br") ?? wildcard ?? 0;
  const gzip = weights.get("gzip") ?? wildcard ?? 0;
  const identity = weights.get("identity");
  if (identity && identity > Math.max(br, gzip)) return "identity";
  if (br || gzip) return br >= gzip ? "br" : "gzip";
  return identity === 0 || wildcard === 0 ? null : "identity";
}

function codedStream(stream: ReadableStream<Uint8Array>, headers: Headers, coding: string) {
  headers.set("Content-Type", "application/vnd.rjai.compile");
  headers.set("Link", noticesLink);
  headers.set("Access-Control-Expose-Headers", "Link");
  headers.set("Cache-Control", "no-store, no-transform");
  headers.append("Vary", "Accept-Encoding");
  if (coding === "identity") return stream;
  // Flush on each write: a queued or compiling event must not wait for the next event.
  const encoder = coding === "br"
    ? createBrotliCompress({ params: { [constants.BROTLI_PARAM_QUALITY]: 4 }, flush: constants.BROTLI_OPERATION_FLUSH })
    : createGzip({ level: 4, flush: constants.Z_SYNC_FLUSH });
  headers.set("Content-Encoding", coding);
  // Bun uses the same streams for node:stream/web and DOM; their BYOB overloads differ.
  const pair = Duplex.toWeb(encoder) as unknown as ReadableWritablePair<Uint8Array, Uint8Array>;
  return stream.pipeThrough(pair);
}

// A normal Response can finish pulling from a stream before the socket drains.
// Direct writes expose backpressure. Keep the job's permit until the last byte
// drains, the peer disconnects, or the absolute output deadline expires.
function deliver(stream: ReadableStream<Uint8Array>, signal: AbortSignal, released: () => void) {
  const reader = stream.getReader();
  // DOM globals omit Bun’s direct-stream constructor overload.
  const DirectStream = ReadableStream as unknown as new (source: Bun.DirectUnderlyingSource<Uint8Array>) => ReadableStream<Uint8Array>;
  return new DirectStream({
    type: "direct",
    async pull(out) {
      const stop = () => {
        void reader.cancel().catch(() => undefined);
        out.close();
      };
      signal.addEventListener("abort", stop, { once: true });
      try {
        while (!signal.aborted) {
          const { done, value } = await reader.read();
          if (done) break;
          for (let i = 0; i < value.length && !signal.aborted; i += 65536) {
            await out.write(value.subarray(i, i + 65536));
            await out.flush(true);
          }
        }
        if (!signal.aborted) await out.end();
      } finally {
        signal.removeEventListener("abort", stop);
        released();
      }
    },
    cancel: released,
  });
}

// A token bucket needs just its full-recharge time: each token consumed adds
// one interval of debt. Charge both buckets or neither, before reading JSON.
export function rateLimiter(config: ServerConfig) {
  const globalStep = 60_000 / config.globalPerMinute;
  const clientStep = 60_000 / config.clientPerMinute;
  let globalFull = 0;
  const clients = new Map<string, number>();
  let nextSweep = 0;
  return function retrySeconds(client: string | null, now: number) {
    let ready = globalFull - (config.globalBurst - 1) * globalStep;
    const full = client === null ? undefined : clients.get(client);
    if (full !== undefined) ready = Math.max(ready, full - (config.clientBurst - 1) * clientStep);
    if (client !== null && full === undefined && clients.size >= 1024) {
      // Never discard outstanding debt. Cache the earliest possible eviction
      // so requests rejected at capacity don't each scan the entire table.
      if (now >= nextSweep) {
        nextSweep = Infinity;
        for (const [key, until] of clients) {
          if (until <= now) clients.delete(key);
          else nextSweep = Math.min(nextSweep, until);
        }
      }
      if (clients.size >= 1024) ready = Math.max(ready, nextSweep);
    }
    if (ready > now) return Math.ceil((ready - now) / 1000);
    globalFull = Math.max(now, globalFull) + globalStep;
    if (client !== null) {
      const until = Math.max(now, full ?? 0) + clientStep;
      clients.set(client, until);
      nextSweep = Math.min(nextSweep, until);
    }
    return 0;
  };
}

const busyBody = { error: "Compiler is busy" };

type Failure = "startup" | "unavailable" | "slot" | "compiler" | "handler";

interface FailureContext {
  version?: string;
  traceId?: string;
  input?: CompileInput;
  active?: number;
  queued?: number;
  queueMs?: number;
  elapsedMs?: number;
}

// Only the host reporter can contact the monitoring service. Project job
// context from the admitted input, never from exceptions or compiler output.
function failureReporter(path?: string) {
  const next = new Map<Failure, number>();
  return (reason: Failure, { version, traceId, input, active = 0, queued = 0, queueMs = 0, elapsedMs = 0 }: FailureContext = {}) => {
    const now = performance.now();
    if (!path || now < (next.get(reason) ?? 0)) return;
    next.set(reason, now + 30_000);
    try {
      // Even at six escaped bytes per input byte this fits the 395264-byte frame.
      const source = reason === "compiler" && input && Buffer.byteLength(input.source) <= 65536 ? input.source : undefined;
      const frame = JSON.stringify({
        reason, active, queued, version, traceId: traceId ?? randomBytes(16).toString("hex"),
        mode: input?.mode, opt: input?.opt, target: input && (input.target ?? target), source,
        queueMs: Math.round(queueMs), elapsedMs: Math.round(elapsedMs),
        rssMiB: Math.ceil(process.memoryUsage.rss() / 1048576),
      }) + "\n";
      const socket = createConnection(path);
      const timer = setTimeout(() => socket.destroy(), 250);
      socket.once("close", () => clearTimeout(timer));
      socket.once("error", () => console.warn("Playground reporter unavailable"));
      socket.once("connect", () => socket.end(frame));
    } catch {
      console.warn("Playground reporter unavailable");
    }
  };
}

// Own the slot through compiler cleanup. Transfer it synchronously, checking
// the deadline even if a waiter's timer was delayed by the event loop.
function admission(config: ServerConfig, compiler: Compiler, report: ReturnType<typeof failureReporter>) {
  // At most maxConcurrency full replies and maxQueue progress-only streams.
  let open = 0;
  const active = new Set<{ client: string | null }>();
  const queue: {
    client: string | null;
    update: (position: number) => void;
    settle: (start: boolean) => boolean;
  }[] = [];

  function wait(job: { client: string | null }, signal: AbortSignal, update: (position: number) => void) {
    return new Promise<boolean>(resolve => {
      const deadline = performance.now() + config.queueTimeoutMs;
      const cancel = () => waiter.settle(false);
      const timer = setTimeout(cancel, config.queueTimeoutMs);
      const waiter = {
        client: job.client,
        update,
        settle(start: boolean) {
          clearTimeout(timer);
          signal.removeEventListener("abort", cancel);
          const index = queue.indexOf(waiter);
          queue.splice(index, 1);
          for (let i = index; i < queue.length; i++) queue[i].update(i + 1);
          const granted = start && !signal.aborted && performance.now() < deadline;
          if (granted) active.add(job);
          resolve(granted);
          return granted;
        },
      };
      queue.push(waiter);
      update(queue.length);
      signal.addEventListener("abort", cancel, { once: true });
    });
  }

  return async function admit(client: string | null, requestSignal: AbortSignal, input: CompileInput, context: FailureContext) {
    if (open >= config.maxConcurrency + config.maxQueue || requestSignal.aborted || (active.size >= config.maxConcurrency && queue.length >= config.maxQueue)) return null;
    if (client !== null) {
      let count = 0;
      for (const job of active) if (job.client === client && ++count >= config.maxPerClient) return null;
      for (const job of queue) if (job.client === client && ++count >= config.maxPerClient) return null;
    }

    open++;
    const job = { client };
    const cancelled = new AbortController();
    const signal = AbortSignal.any([requestSignal, cancelled.signal]);
    const first = Promise.withResolvers<boolean>();
    const drained = Promise.withResolvers<void>();
    const release = () => { cancelled.abort(); drained.resolve(); };
    const stream = new ReadableStream<Uint8Array>({
      cancel: release,
      start(controller) { void dispatch(controller); },
    });
    async function dispatch(controller: ReadableStreamDefaultController<Uint8Array>) {
      const admitted = performance.now();
      let started = admitted;
      function failed(reason: Failure) {
        report(reason, { ...context, input, active: active.size, queued: queue.length,
          queueMs: started - admitted, elapsedMs: performance.now() - started });
      }
      function send(event: CompileEvent) {
        first.resolve(true);
        if (!signal.aborted) controller.enqueue(Buffer.from(JSON.stringify(event) + "\n"));
      }
      try {
        if (active.size < config.maxConcurrency) {
          active.add(job);
        } else if (!await wait(job, signal, position => send({ state: "queued", position }))) {
          send({ state: "done", status: 429, body: busyBody, retryAfter: 1 });
          return;
        }
        if (signal.aborted) return;
        started = performance.now();
        const ready = () => send({ state: "compiling" });
        if (!config.slots) ready();
        const { result, status, failure } = await compiler.compile(input, signal, ready);
        if (status === 500 && !result.limit && !signal.aborted) {
          failed(failure === "compiler" ? "compiler" : config.slots ? "slot" : "handler");
        }
        const { wasm, asm, ...body } = result;
        const artifact = wasm ?? asm;
        send({ state: "done", status, body });
        if (artifact && !signal.aborted) controller.enqueue(artifact);
      } catch (cause) {
        if (cause instanceof StaleTemplate) {
          failed("unavailable");
          first.resolve(false);
          send({ state: "done", status: 503, body: { error: "Compiler unavailable" } });
          return;
        }
        if (signal.aborted) return;
        failed(config.slots ? "slot" : "handler");
        console.error("Playground request failed:", cause);
        send({ state: "done", status: 500, body: { error: "Internal server error" } });
      } finally {
        if (!cancelled.signal.aborted) controller.close();
        first.resolve(false);
        const timer = setTimeout(release, drainMs);
        await drained.promise;
        clearTimeout(timer);
        open--;
        if (active.delete(job)) {
          while (queue.length && !queue[0].settle(true)) { /* skip expired waiters */ }
        }
      }
    }
    // Do not commit HTTP 200 until the slot accepts the template or the client
    // receives its first queue position. Queued failures are necessarily in-band.
    if (!await first.promise) { release(); return false; }
    return { stream, signal, release };
  };
}

// One service owns the directory. Recover after a crash, but never unlink a
// regular file, a symlink, or another running listener.
async function clearStaleSocket(path: string) {
  const entry = await lstat(path).catch((cause: NodeJS.ErrnoException) => {
    if (cause.code !== "ENOENT") throw cause;
  });
  if (!entry) return;
  if (!entry.isSocket()) throw new Error(`Not a socket: ${path}`);
  await new Promise<void>((resolve, reject) => {
    const probe = createConnection(path, () => {
      probe.destroy();
      reject(new Error(`Socket is already in use: ${path}`));
    });
    probe.setTimeout(1000, () => probe.destroy(new Error("Socket probe timed out")));
    probe.once("error", error => (error as NodeJS.ErrnoException).code === "ECONNREFUSED" ? resolve() : reject(error));
  });
  await unlink(path);
}

function digest(value: string) {
  return createHash("sha256").update(value).digest();
}

async function authorizationDigest(path: string) {
  const secret = (await readFile(path, "utf8")).trim();
  if (!/^[!-~]{32,}$/.test(secret)) {
    throw new Error("PLAYGROUND_SECRET_FILE must contain at least 32 non-space printable ASCII characters");
  }
  return digest(`Bearer ${secret}`);
}

export function startCompiler(config: ServerConfig): Promise<Compiler> {
  return config.slots ? makeSlots(config.slots, config.maxConcurrency, config.timeoutMs) : makeCompiler(config);
}

export async function servePlayground(config: ServerConfig, start = startCompiler) {
  const report = failureReporter(config.reportSocket);
  try {
    return await listen(config, start, report);
  } catch (error) {
    report("startup");
    throw error;
  }
}

async function listen(config: ServerConfig, start: typeof startCompiler, report: ReturnType<typeof failureReporter>) {
  const expected = config.secretFile === undefined ? undefined : await authorizationDigest(config.secretFile);
  const compiler = await start(config);
  const version = /^RJAI ((?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*))$/.exec(compiler.compilerVersion.split(",", 1)[0])?.[1];
  if (compiler.unavailable) report("unavailable", { version });
  const admit = admission(config, compiler, report);
  const retrySeconds = rateLimiter(config);
  if (config.socket) await clearStaleSocket(config.socket);
  // A JSON-escaped ASCII byte takes up to six wire bytes. Leave room for metadata.
  const bodyLimit = 6 * config.maxSourceBytes + 1024;
  const jobSeconds = Math.ceil((permitMs(config) + config.queueTimeoutMs) / 1000);
  // Bun 1.4 resets the per-request timeout on progress writes. Its Unix socket
  // runtime honors idleTimeout even though only its TCP types declare it.
  // @ts-expect-error Bun 1.4 UnixServeOptions does not declare idleTimeout.
  const listener = Bun.serve({
    idleTimeout: jobSeconds,
    ...(config.socket ? { unix: config.socket } : { hostname: "127.0.0.1", port: config.port }),
    // Keep a finite transport backstop beyond our streaming JSON limit so
    // near-boundary errors still receive the handler's CORS and JSON headers.
    maxRequestBodySize: 2 * bodyLimit,
    development: false,
    async fetch(request, server) {
      // Keep invalid traffic stateless: no identity lookup, token use or body reads.
      if (expected && !timingSafeEqual(expected, digest(request.headers.get("Authorization") ?? ""))) {
        return new Response(null, { status: 401, headers: { "Cache-Control": "no-store", "WWW-Authenticate": "Bearer" } });
      }
      const headers = new Headers({ "Cache-Control": "no-store" });
      const origin = request.headers.get("Origin");
      // Make cross-site requests opt-in even if a browser can make one without
      // preflight. Compare against the actual listen port, not a mutable Host.
      const local = !config.socket &&
        (origin === `http://127.0.0.1:${server.port}` || origin === `http://localhost:${server.port}`);
      const allowed = config.corsOrigin === "*" || (origin !== null && origin === config.corsOrigin);
      if (config.corsOrigin) headers.set("Vary", "Origin");
      if (allowed && config.corsOrigin) headers.set("Access-Control-Allow-Origin", config.corsOrigin);
      const json = (body: unknown, status = 200) => Response.json(body, { status, headers });
      const reject = (error: string, status: number) => json({ error }, status);
      if (origin && !local && !allowed) return reject("Origin is not allowed", 403);

      // Only a credential-authenticated proxy can supply correlation IDs.
      const trace = expected && request.headers.get("X-RJAI-Trace");
      const context = { version, traceId: trace && /^[0-9a-f]{32}$/.test(trace) ? trace : undefined };
      try {
        const { pathname } = new URL(request.url);
        const methods = pathname === "/api/compile" ? "POST" :
          ["/api/health", "/api/examples", noticesPath].includes(pathname) ? "GET" : undefined;
        if (!methods) return reject("Not found", 404);
        if (request.method === "OPTIONS" && allowed) {
          headers.set("Access-Control-Allow-Methods", methods);
          headers.set("Access-Control-Allow-Headers", "Content-Type, Content-Encoding");
          return new Response(null, { status: 204, headers });
        }
        if (request.method !== methods) {
          headers.set("Allow", methods);
          return reject("Method not allowed", 405);
        }
        if (pathname === noticesPath) {
          headers.set("Content-Type", "text/plain; charset=utf-8");
          headers.set("X-Content-Type-Options", "nosniff");
          return new Response(notices, { headers });
        }
        if (compiler.unavailable && pathname !== "/api/examples") return reject("Compiler unavailable", 503);
        if (pathname === "/api/health") return json({ ok: true, target, compilerVersion: compiler.compilerVersion });
        if (pathname === "/api/examples") return json(examples);

        const client = config.clientHeader ? request.headers.get(config.clientHeader) : null;
        if (config.clientHeader && (!client || client.length > 128 || /[,\s]/.test(client))) {
          return reject("Expected a single proxy client identity", 400);
        }
        const busy = (seconds: number) => {
          headers.set("Retry-After", String(seconds));
          headers.set("Access-Control-Expose-Headers", "Retry-After");
          return json(busyBody, 429);
        };
        const retry = retrySeconds(client, performance.now());
        if (retry) return busy(retry);
        if (request.headers.get("Content-Type")?.split(";", 1)[0].trim().toLowerCase() !== "application/json") {
          return reject("Expected Content-Type: application/json", 415);
        }
        if (request.headers.has("Content-Encoding") && request.headers.get("Content-Encoding")?.toLowerCase() !== "gzip") {
          return reject("Unsupported Content-Encoding", 415);
        }
        const coding = responseCoding(request.headers.get("Accept-Encoding"));
        if (!coding) return reject("No acceptable response encoding", 406);
        let input: CompileInput | undefined;
        try {
          const text = await readBody(request, bodyLimit);
          if (text === undefined) return reject("Request body is too large", 413);
          input = compileInput(JSON.parse(text));
        } catch (error) {
          if (error instanceof UploadTimeout) return reject("Upload timed out", 408);
          return reject("Invalid JSON", 400);
        }
        if (!input) {
          return reject(`Expected source, check/run or asm with target ${assemblyTargets.join("/")}, opt debug or release`, 400);
        }
        const bytes = Buffer.byteLength(input.source);
        if (bytes > config.maxSourceBytes) {
          return json({ error: "Source is too large", limit: { kind: "source", bytes, max: config.maxSourceBytes } }, 413);
        }
        const stream = await admit(client, request.signal, input, context);
        if (stream === false) return reject("Compiler unavailable", 503);
        if (!stream) return busy(1);
        const encoded = codedStream(stream.stream, headers, coding);
        return new Response(deliver(encoded, stream.signal, stream.release), { headers });
      } catch (cause) {
        if (!request.signal.aborted) report("handler", context);
        console.error("Playground request failed:", cause);
        return reject("Internal server error", 500);
      }
    },
  });
  if (config.socket) {
    try {
      await chmod(config.socket, 0o660);
    } catch (cause) {
      await listener.stop(true);
      throw cause;
    }
  }
  return listener;
}

if (import.meta.main) {
  const config = readConfig();
  const server = await servePlayground(config);
  console.log(`Jai playground listening at ${config.socket ?? server.url}`);
}
