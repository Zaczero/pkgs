/** Extract useful subphases from RJAI's `--timings` table. */
export interface BuildPhases {
  codegen: number;
  link: number;
}

/** Compiler measurements in milliseconds. Phase values are cumulative worker time, not a split of elapsed. */
export interface CompilerTimings {
  elapsed: number;
  parse?: number;
  check?: number;
  /** Execution in the compiler's VM, not the enclosing compile-time phase. */
  comptimeVm?: number;
  codegen?: number;
  link?: number;
}

const heading = "Phase                Count Worker time (µs)\n";

export function splitTimingReport(stderr: string): { log: string; compilerTimingsMs?: CompilerTimings } {
  // Compile-time prints share stderr and don't have to end with a newline.
  // Buffered output may also flush after the report at process exit.
  const start = stderr.lastIndexOf(heading);
  if (start < 0) return { log: stderr };
  const body = start + heading.length;
  const footer = /^Elapsed: (\d+\.\d{3}) ms\n/m.exec(stderr.slice(body));
  if (!footer) return { log: stderr };
  const rows = stderr.slice(body, body + footer.index).split("\n");
  rows.pop(); // empty field after the last complete row
  const elapsed = Number(footer[1]);
  if (!Number.isFinite(elapsed)) return { log: stderr };
  const times = new Map<string, number>();
  for (const row of rows) {
    const match = /^([a-z][a-z0-9_]*) +[1-9]\d* +([0-9]+\.[0-9]{3})$/.exec(row);
    if (!match || times.has(match[1])) return { log: stderr };
    const ms = Number(match[2]) / 1000;
    if (!Number.isFinite(ms)) return { log: stderr };
    times.set(match[1], ms);
  }
  const compilerTimingsMs: CompilerTimings = { elapsed };
  for (const [phase, row] of [
    ["parse", "parse"], ["check", "check"], ["comptimeVm", "comptime_vm"], ["codegen", "native_codegen"], ["link", "link"],
  ] as const) {
    const time = times.get(row);
    if (time !== undefined) compilerTimingsMs[phase] = time;
  }
  return { log: stderr.slice(0, start) + stderr.slice(body + footer.index + footer[0].length), compilerTimingsMs };
}
