/** Error-only browser telemetry. Never serialize thrown values, editor contents or compiler replies. */
export function browserReporting(dsn: string | undefined, version: string) {
  if (!dsn) return null;
  const match = /^https:\/\/[a-f0-9]{32}@sentry\.monicz\.dev\/([1-9]\d*)$/.exec(dsn);
  if (!match) throw Error("Expected a public VITE_SENTRY_DSN for sentry.monicz.dev");
  return { dsn, release: `rjai@${version}`, url: `https://sentry.monicz.dev/api/${match[1]}/envelope/` };
}

// V8: at fn (url:line:col) or at url:line:col. Firefox/WebKit: fn@url:line:col.
// Keep positions in our built JS only. No function names, query strings or raw stack text.
function frames(error: unknown, page: Window) {
  const result = [];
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

export function installReporting(config: ReturnType<typeof browserReporting>, page: Window) {
  if (!config) return;
  let remaining = 10;
  let resume = 0;
  const send = async (type: string, value: string, stack?: ReturnType<typeof frames>, trace?: string | null) => {
    if (!remaining || Date.now() < resume) return;
    remaining--;
    try {
      const event_id = crypto.randomUUID().replaceAll("-", "");
      const sent_at = new Date().toISOString();
      const event = {
        event_id, timestamp: sent_at, platform: "javascript", level: "error", release: config.release,
        environment: "production", tags: { component: "website" },
        exception: { values: [{ type, value, stacktrace: stack && { frames: stack } }] },
        contexts: trace && /^[a-f0-9]{32}$/.test(trace) ? { trace: { trace_id: trace, span_id: event_id.slice(-16) } } : undefined,
      };
      // Relay accepts the public DSN in the envelope header. A text POST avoids CORS preflight.
      const response = await page.fetch(config.url, {
        method: "POST", credentials: "omit", referrerPolicy: "no-referrer", redirect: "error", keepalive: true,
        body: [JSON.stringify({ event_id, sent_at, dsn: config.dsn }), '{"type":"event"}', JSON.stringify(event)].join("\n"),
      });
      if (response.status === 429) resume = Date.now() + (Number(response.headers.get("Retry-After")) || 60) * 1000;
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
      void send("CompilerRequestError", `Compiler unavailable (${status})`, undefined, headers.get("X-RJAI-Trace"));
    }
  };
}
