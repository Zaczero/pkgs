import type { Event as SentryEvent, StackFrame } from "@sentry/browser";

/** Error-only browser telemetry. Never serialize thrown values, editor contents or compiler replies. */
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
  // Don't install a global client or any instrumentation. Our callers supply
  // complete, allowlisted events; the SDK owns delivery and Relay backoff.
  return new BrowserClient({
    dsn,
    integrations: [],
    sendClientReports: false,
    dataCollection: { userInfo: false, cookies: false, httpHeaders: false, httpBodies: [], urlQueryParams: false },
    stackParser: () => [],
    transport: options => makeFetchTransport(options, page.fetch.bind(page)),
    transportOptions: { fetchOptions: { credentials: "omit", referrerPolicy: "no-referrer", redirect: "error" } },
  });
}

export function installReporting(config: ReturnType<typeof browserReporting>, page: Window) {
  if (!config) return;
  let client: ReturnType<typeof browserClient> | undefined;
  let remaining = 10;
  const send = async (type: string, value: string, stack?: StackFrame[], trace?: string | null) => {
    if (!remaining) return;
    remaining--;
    try {
      const event_id = crypto.randomUUID().replaceAll("-", "");
      const event: SentryEvent = {
        event_id, timestamp: Date.now() / 1000, platform: "javascript", level: "error", release: config.release,
        environment: "production", tags: { component: "website" },
        exception: { values: [{ type, value, stacktrace: stack && { frames: stack } }] },
        contexts: trace && /^[a-f0-9]{32}$/.test(trace) ? { trace: { trace_id: trace, span_id: event_id.slice(-16) } } : undefined,
      };
      // sendEvent takes a fully prepared event, bypassing ambient scope data.
      (await (client ??= browserClient(config.dsn, page))).sendEvent(event);
    } catch { /* Reporting cannot interrupt the editor or report its own failures. */ }
  };
  function exception(error: unknown, value: string) {
    try {
      const stack = frames(error, page);
      if (stack.length) void send("BrowserError", value, stack);
    } catch { /* A thrown object may itself throw on access. */ }
  }
  page.addEventListener("error", event => exception(event.error, "Uncaught exception"));
  page.addEventListener("unhandledrejection", event => exception(event.reason, "Unhandled rejection"));
  return (status: number, headers: Headers) => {
    if (Number.isInteger(status) && status >= 500 && status < 600) {
      return send("CompilerRequestError", `Compiler unavailable (${status})`, undefined, headers.get("X-RJAI-Trace"));
    }
  };
}
