import type { Event as SentryEvent, StackFrame } from "@sentry/browser";
import type { CompileInput } from "../playground/compile.ts";
import { editorReady, gatewayTrace, PlaygroundAction } from "./performance.ts";

/** Optional browser telemetry. Never serialize thrown values, editor contents or compiler replies. */
export function browserReporting(dsn: string | undefined, version: string) {
  if (!dsn) return null;
  if (!/^https:\/\/[a-f0-9]{32}@sentry\.monicz\.dev\/[1-9]\d*$/.test(dsn)) {
    throw Error("Expected a public VITE_SENTRY_DSN for sentry.monicz.dev");
  }
  return { dsn, release: `rjai@${version}` };
}

// V8: at fn (url:line:col) or at url:line:col. Firefox/WebKit: fn@url:line:col.
// Keep positions in our built JS only. No function names, query strings or raw stack text.
function frames(error: unknown, page: Window) {
  const result: StackFrame[] = [];
  if (error instanceof Error && typeof error.stack === "string") {
    for (const line of error.stack.slice(0, 8192).split("\n", 32)) {
      const match = /^(?:\s*at (?:.*\()?|[^@]*@)(https?:\/\/[^/]+)(\/assets\/[\w-]{1,64}\.js)(?:[?#]\S*)?:(\d{1,8}):(\d{1,8})\)?$/.exec(line);
      // An exception message can contain lines that look like stack frames.
      if (!match || match[1] !== page.location.origin || !page.performance.getEntriesByName(match[1] + match[2], "resource").length) continue;
      result.push({ filename: match[2], lineno: +match[3], colno: +match[4], in_app: true });
      if (result.length === 10) break;
    }
  }
  return result.reverse();
}

async function browserClient(dsn: string, page: Window) {
  const { BrowserClient, makeFetchTransport } = await import("@sentry/browser");
  // The SDK treats transport factory exceptions as a permanently disabled client.
  const fetch = page.fetch.bind(page);
  // Don't install a global client or any instrumentation. Our callers supply
  // complete, allowlisted events; the SDK owns delivery and Relay backoff.
  return new BrowserClient({
    dsn,
    integrations: [],
    sendClientReports: false,
    dataCollection: { userInfo: false, cookies: false, httpHeaders: false, httpBodies: [], urlQueryParams: false },
    stackParser: () => [],
    transport: options => makeFetchTransport(options, fetch),
    transportOptions: { fetchOptions: { credentials: "omit", referrerPolicy: "no-referrer", redirect: "error" } },
  });
}

export function installReporting(config: ReturnType<typeof browserReporting>, page: Window) {
  if (!config || !globalThis.crypto?.randomUUID) return;
  let client: ReturnType<typeof browserClient> | undefined;
  let errors = 10;
  let pending = 0;
  const send = async (event: SentryEvent) => {
    // Keep an unavailable SDK chunk from accumulating an unbounded queue. Once
    // loaded, the SDK owns transport limits. Errors have a separate allowance.
    if (event.type === "transaction") {
      if (pending >= 40) return;
    } else if (!errors) return;
    else errors--;
    pending++;
    try {
      client ??= browserClient(config.dsn, page).catch(error => {
        // Do not pin a rejected initialization. A later event can try again
        // if the browser itself hasn't cached a failed module load.
        client = undefined;
        throw error;
      });
      // sendEvent takes a fully prepared event, bypassing ambient scope data.
      (await client).sendEvent({
        event_id: crypto.randomUUID().replaceAll("-", ""), platform: "javascript", release: config.release,
        environment: "production", ...event, tags: { component: "website", ...event.tags },
      });
    } catch { /* Reporting cannot interrupt the editor or report its own failures. */ }
    finally { pending--; }
  };
  function failure(type: string, value: string, stack?: StackFrame[], trace?: ReturnType<typeof gatewayTrace>) {
    return send({
      timestamp: Date.now() / 1000, level: "error", contexts: trace && { trace },
      exception: { values: [{ type, value, stacktrace: stack && { frames: stack } }] },
    });
  }
  function exception(error: unknown, value: string) {
    try {
      const stack = frames(error, page);
      if (stack.length) void failure("BrowserError", value, stack);
    } catch { /* A thrown object may itself throw on access. */ }
  }
  page.addEventListener("error", event => exception(event.error, "Uncaught exception"));
  page.addEventListener("unhandledrejection", event => exception(event.reason, "Unhandled rejection"));
  // Charge per action (not retry or Worker), replenish during normal use.
  let allowance = 20, last = page.performance.now();
  return {
    compilerFailure(status: number, headers: Headers, action?: PlaygroundAction) {
      if (Number.isInteger(status) && status >= 500 && status < 600) {
        return failure("CompilerRequestError", `Compiler unavailable (${status})`, undefined, action?.httpTrace ?? gatewayTrace(headers));
      }
    },
    editorReady: (wasm: boolean) => editorReady(page, send, wasm),
    start(input: CompileInput, prebuilt: boolean) {
      const now = page.performance.now();
      allowance = Math.min(20, allowance + (now - last) / 1000);
      last = now;
      if (allowance < 1) return;
      allowance--;
      return new PlaygroundAction(send, page.performance, input, prebuilt);
    },
  };
}
