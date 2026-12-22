/** Runs alongside the built page, with real layout, asset fetches and Worker. */
import type { CompileInput, CompileResult, Diagnostic } from "../playground/compile.ts";

declare const __EXPECT_REPORTING__: boolean;
const element = (id: string) => document.getElementById(id)!;
const source = element("source") as HTMLTextAreaElement;
const output = element("output");
const listing = element("listing");
const frame = () => new Promise(requestAnimationFrame);
const compileUrl = "https://rjai-api.monicz.dev/api/compile";
const unexpectedRequests: string[] = [];
const envelopes: string[] = [];
const checkTrace = "b".repeat(32), checkSpan = "c".repeat(16);
const unavailableTrace = "d".repeat(32);

// Installed before the page module runs. Only the test's compile mock may
// receive cross-origin compiler requests; never let the fixture contact it.
window.fetch = new Proxy(window.fetch, { async apply(fn, receiver, args) {
  const url = new URL(args[0] instanceof Request ? args[0].url : args[0], location.href);
  if (url.origin === location.origin) return Reflect.apply(fn, receiver, args);
  if (url.origin === "https://sentry.monicz.dev") envelopes.push(String(args[1]?.body));
  else unexpectedRequests.push(url.href);
  throw new Error("External fetch blocked by the browser fixture");
} });

function check(ok: unknown, message: string): asserts ok {
  if (!ok) throw new Error(`${message} (${element("status").textContent})`);
}

function expectTimings(expected: Record<string, string | RegExp>,
  { prebuilt = false, wasm = false, compilation }: { prebuilt?: boolean; wasm?: boolean; compilation?: "Compilation" | "Recorded compilation" } = {}) {
  const metrics = element("metrics");
  const details = metrics.querySelector("details");
  const summary = details?.querySelector("summary");
  check(details && summary?.innerText === "Timings" && !details.open, "Expected a collapsed Timings disclosure");
  const headline = `${element("status").innerText} ${metrics.innerText}`;
  check(!/\b\d+(?:\.\d+)?\s*(?:ms|s)\b/.test(headline), `Timing leaked into the status bar: ${headline}`);
  check(metrics.innerText.includes("Prebuilt") === prebuilt, `Wrong result provenance: ${headline}`);
  check(/\b\d+\s*(?:B|KiB)\b/.test(metrics.innerText) === wasm, `Wrong artifact size: ${headline}`);
  summary.click();
  check(details.open, "Timings did not expand");
  const labels = Array.from(details.querySelectorAll("dt"));
  check(labels.length === Object.keys(expected).length, `Unexpected timing rows: ${details.innerText}`);
  for (const [label, want] of Object.entries(expected)) {
    const row = labels.find(term => term.innerText === label);
    const value = row?.nextElementSibling?.firstElementChild?.textContent ?? undefined;
    check(value !== undefined && (typeof want === "string" ? value === want : want.test(value)),
      `Expected ${label} ${want}, saw ${value}`);
  }
  if ("Request" in expected) {
    const total = labels[0];
    const server = total.nextElementSibling?.querySelector("dt");
    const compiler = server?.nextElementSibling?.querySelector("dt");
    check(total.innerText === "Request" && server === labels[1] && compiler?.innerText === "Compiler",
      `Expected nested request, server and compiler times: ${details.innerText}`);
  }
  const headings = details.querySelectorAll("strong");
  check(headings.length === (compilation ? 1 : 0) && headings[0]?.textContent === compilation,
    `Expected ${compilation ?? "no compilation heading"}: ${details.innerText}`);
  if (compilation) {
    check(headings[0].previousElementSibling === labels[0].parentElement && headings[0].nextElementSibling?.tagName === "DL",
      "Worker times should be separate from browser wall clocks");
  }
  if ("Compile-time VM" in expected) {
    const vm = labels.find(term => term.innerText === "Compile-time VM");
    check(vm?.previousElementSibling?.previousElementSibling?.textContent === "Check" &&
      vm.parentElement === headings[0]?.nextElementSibling,
      "Compile-time VM should follow Check in the compilation timings");
  }
  summary.click();
  check(!details.open, "Timings did not collapse");
}

const timingUnit = /^<?\d+(?:\.\d+)?\s+(?:ms|s)$/;
const recordedCompilation = { prebuilt: true, compilation: "Recorded compilation" } as const;
const prebuiltAssemblyTimings = { "Asset load": timingUnit, Parse: timingUnit, Check: timingUnit, Codegen: timingUnit };
const prebuiltRunTimings = { ...prebuiltAssemblyTimings, Link: timingUnit, "Wasm runtime": timingUnit };

async function until(description: string, ready: () => unknown) {
  const deadline = performance.now() + 6000;
  while (!ready()) {
    check(performance.now() < deadline, `Waiting for ${description}`);
    await frame();
  }
}

async function expectDownloads(...suffixes: string[]) {
  const paths: string[] = await (await fetch("/requests")).json();
  check(paths.length === suffixes.length && paths.every((p, i) => p.endsWith(suffixes[i])),
    `Expected only ${JSON.stringify(suffixes)}, saw ${JSON.stringify(paths)}`);
}

async function runExample(streaming: boolean) {
  const compileStreaming = WebAssembly.compileStreaming;
  const Worker = window.Worker;
  const events: string[] = [];
  check(typeof compileStreaming === "function", "Expected native Wasm streaming in Chromium");
  if (streaming) {
    WebAssembly.compileStreaming = new Proxy(compileStreaming, { async apply(fn, receiver, args) {
      events.push("compileStreaming");
      const module = await Reflect.apply(fn, receiver, args);
      events.push("compiled");
      return module;
    } });
  } else {
    check(Reflect.deleteProperty(WebAssembly, "compileStreaming"), "Could not disable Wasm streaming");
  }
  window.Worker = new Proxy(Worker, { construct(target, args, newTarget) {
    events.push("worker");
    return Reflect.construct(target, args, newTarget);
  } });
  try {
    element("run").click();
    await until(streaming ? "streamed Wasm Worker exit" : "buffered Wasm Worker exit", () =>
      element("status").textContent === "Exit 0");
    const expected = streaming ? "compileStreaming,compiled,worker" : "worker";
    check(events.join(",") === expected, `Expected ${expected}, saw ${events.join(",")}`);
  } finally {
    WebAssembly.compileStreaming = compileStreaming;
    window.Worker = Worker;
  }
}

function select(name: string, value: string) {
  const control = element(name) as HTMLSelectElement;
  control.value = value;
  control.dispatchEvent(new Event("change"));
}

// This classic script runs after the markup but before the deferred page module.
function layout() {
  return JSON.stringify(["bench", "examples", "run", "source", "numbers", "paint", "output", "status", "download"]
    .map(id => element(id).getBoundingClientRect()));
}

async function examples() {
  const initial = layout();
  const section = element("download");
  const guides = () => Array.from(section.querySelectorAll("[data-host]"), guide => guide.innerHTML);
  const staticGuides = guides();
  check(section.querySelectorAll("a.fetch[href]").length === 6 && !section.querySelector("[aria-busy]"),
    "Expected all six downloads in the initial HTML");
  check(source.getAttribute("aria-describedby") === "editing" && !!document.getElementById("editing"),
    "Editor description should cover only its keyboard affordance");
  const barHeight = element("status").parentElement!.getBoundingClientRect().height;
  const controls = ["examples", "opt", "run", "view-output", "view-asm", "split", "grow"];
  check(source.readOnly && controls.every(id => element(id).closest("[inert]")), "Controls live before initialization");
  check(source.clientWidth && source.value.includes("Sailor") && element("paint").textContent === source.value + "\n" &&
    element("paint").querySelector(".string") && element("numbers").textContent ===
      source.value.split("\n").map((_, i) => i + 1).join("\n"), "Missing static editor");
  check((element("examples") as HTMLSelectElement).value === "hello" && output.textContent === "Hello, Sailor!\n" &&
    element("status").textContent === "Ready" && !element("metrics").textContent, "Missing static preview");
  await new Promise(resolve => document.addEventListener("DOMContentLoaded", resolve, { once: true }));
  check(initial === layout(), "Playground moved during initialization");
  check(controls.every(id => !element(id).closest("[inert]")), "Controls still inert");
  check(source.value.includes("Sailor") && !source.readOnly && !source.disabled, "Expected editable Hello");
  check(!listing.clientWidth && output.clientWidth && source.getBoundingClientRect().right <= output.getBoundingClientRect().left,
    "Output should open beside the editor");
  const draft = source.value;
  const preview = output.textContent;
  keyboard(draft);
  check(preview === "Hello, Sailor!\n" && element("status").textContent === "Ready" &&
    element("run").textContent === "Run", "Expected Hello output before Run");
  edit(draft.replace("Sailor", "Captain"));
  check(!element("metrics").textContent && output.classList.contains("previous"), "Draft still claims the preview as its output");
  edit(draft);
  check(!output.classList.contains("previous") && output.textContent === preview, "Lost preview after undo");
  check(guides().every((guide, index) => guide === staticGuides[index]) && !section.querySelector("[aria-busy]"),
    "Page startup changed the static downloads");
  section.querySelector<HTMLInputElement>("[value=windows]")!.click();
  const commands = section.querySelector('[data-host="windows"] pre')!;
  for (const width of ["288px", "324px", ""]) {
    section.style.width = width;
    check(commands.scrollWidth === commands.clientWidth, "Install command overflow");
  }
  const link = document.querySelector<HTMLAnchorElement>('footer a[rel="license"]');
  check(link?.checkVisibility(), "Missing Playground notices link");
  const notices = await fetch(link!.href);
  check(notices.ok && (await notices.text()).includes("Developed at SunSoft"), "Missing FDLIBM notices");
  for (const [platform, expected] of [["windows", "Developer PowerShell"], ["macos", "Xcode"], ["linux", "Ubuntu"]]) {
    const choice = document.querySelector<HTMLInputElement>(`input[name=platform][value=${platform}]`)!;
    choice.click();
    const visible = Array.from(document.querySelectorAll<HTMLElement>("[data-host]")).filter(el => el.checkVisibility());
    check(choice.checked && visible.length === 1 && visible[0].dataset.host === platform &&
      visible[0].innerText.includes(expected) && new URL(location.href).searchParams.get("platform") === platform,
      `Wrong instructions for ${platform}`);
    const packages = visible[0].querySelector("table")!;
    if (platform === "linux") {
      const row = Array.from(packages.rows).find(row => row.cells[0].innerText === "Void");
      check(row?.cells[1].innerText === "xbps-install gcc xz", "Missing Void setup");
    } else if (platform === "windows") {
      const cell = packages.rows[0].cells[1];
      const override = '"--add Microsoft.VisualStudio.Workload.VCTools --includeRecommended"';
      check(packages.rows.length === 1 && cell.innerText ===
        `winget install -e LLVM.LLVM -s winget\nwinget install -e vs2022-buildtools -s winget --override ${override}`,
        "WinGet must present both commands as one copyable setup");
      check(cell.querySelector(".string")?.textContent === override, "Highlight the entire WinGet string");
    } else if (platform === "macos") {
      check(packages.rows.length === 2 && packages.rows[0].innerText.includes("brew install lld") &&
        packages.rows[1].innerText.includes("pixi exec -s llvmdev -s lld -- zsh"), "Expected one setup per Mac architecture");
    }
    const links = Array.from(visible[0].querySelectorAll<HTMLAnchorElement>("a.fetch"));
    const labels = platform === "macos" ? ["Apple Silicon", "Intel Mac"] :
      platform === "windows" ? ["Windows x64", "Windows ARM64"] : ["Linux x64", "Linux ARM64"];
    check(links.length === labels.length && links.every((link, index) => {
      const card = link.closest(".release")!;
      return link.pathname.endsWith("/" + link.textContent.trim()) && card.querySelector("dd")?.textContent === labels[index] &&
        /\d+\.\d MiB/.test(card.textContent);
    }), `Wrong downloads for ${platform}`);
    const tags = visible[0].querySelectorAll<HTMLAnchorElement>('a[href*="/releases/tag/"]');
    const tag = links[0].pathname.split("/").at(-2)!;
    const install = visible[0].querySelector("pre")!;
    const time = visible[0].querySelector("time");
    check(/^rjai-\d+\.\d+\.\d+$/.test(tag) && time?.textContent === time?.dateTime && /^\d{4}-\d\d-\d\d$/.test(time?.dateTime ?? "") &&
      install.querySelector(".filename")?.textContent === links[0].textContent.trim() && install.textContent.includes(tag),
      `Installation guide did not match the baked release for ${platform}`);
    const hrefs = links.map(link => link.href);
    links[1].addEventListener("click", e => e.preventDefault(), { once: true });
    links[1].click();
    check(install.querySelector(".filename")?.textContent === links[1].textContent.trim(), `Wrong alternate archive for ${platform}`);
    links[0].addEventListener("auxclick", e => e.preventDefault(), { once: true });
    links[0].dispatchEvent(new MouseEvent("auxclick", { button: 1, cancelable: true }));
    check(install.querySelector(".filename")?.textContent === links[0].textContent.trim() &&
      links.every((link, index) => link.href === hrefs[index]), `Wrong middle-click archive for ${platform}`);
    check(tags.length === 1 && tags[0].pathname.endsWith("/" + tag) && tags[0].textContent.includes(tag.slice(5)),
      `Expected a single release link for ${platform}`);
    check(links[0].getBoundingClientRect().bottom < links[1].getBoundingClientRect().top,
      `Expected stacked downloads for ${platform}`);
    check(source.value === draft && !listing.clientWidth, "Platform choice changed the playground");
  }
  await expectDownloads();
  await runExample(true);
  check(element("status").parentElement!.getBoundingClientRect().height === barHeight, "Timings resized the status bar");
  check(output.textContent === preview, `Preview differs from actual output ${JSON.stringify(output.textContent)}`);
  expectTimings(prebuiltRunTimings, { ...recordedCompilation, wasm: true });
  await expectDownloads(".wasm", "worker");
  element("view-asm").click();
  await until("inline greeting", () => listing.textContent.includes('  # "Sailor"'));
  check(listing.querySelectorAll(".procedure").length === 1, "Library bodies in Hello");
  expectTimings(prebuiltAssemblyTimings, recordedCompilation);
  await expectDownloads(".asm.json");
  listing.scrollTop = 90;
  const top = listing.scrollTop;
  element("view-output").click();
  check(!element("bands").checkVisibility(), "Source bands still visible in Output");
  check(output.textContent === "Hello, Sailor!\n" && element("status").textContent.includes("Exit 0"),
    "Switching back discarded the result");
  expectTimings(prebuiltRunTimings, { ...recordedCompilation, wasm: true });

  element("view-asm").click();
  check(listing.textContent.includes('  # "Sailor"') && element("status").textContent === "Ready",
    "Returning to a completed listing requested a new build");
  check(listing.scrollTop === top && element("bands").checkVisibility(), "Lost position or source bands");
  expectTimings(prebuiltAssemblyTimings, recordedCompilation);
  await expectDownloads();
  // The formatter should have disappeared, not the observable write or
  // the source location of the fully rendered bytes.
  for (const [control, value, write] of [
    ["opt", "release", "__jai_write_bytes"],
    ["target", "linux-arm64", "bl __jai_write_bytes"],
    ["target", "wasm64", "wasm_write_string"],
  ] as const) {
    select(control, value);
    await until(`${value} assembly`, () => element("status").textContent === "Ready" && listing.textContent.includes(write));
    const greeting = Array.from(listing.querySelectorAll(".instruction")).find(row => row.textContent.includes('  # "Hello, Sailor!\\n"'));
    const line = Number(greeting?.parentElement?.dataset.line);
    check(line && source.value.split("\n")[line - 1]?.includes("print(") && !listing.textContent.includes("print_to_builder"),
      `Expected a constant greeting linked to the print statement for ${value}`);
    await expectDownloads(".asm.json");
  }
  element("view-output").click();
  select("target", "linux-x64");
  select("opt", "debug");
  select("examples", "stack");
  await until("Tiny Language source", () => !source.disabled && source.value.includes("#insert EXPR"));
  await expectDownloads(".json");
  await runExample(false);
  check(output.textContent.includes("f(5) = 30"), "Unexpected Tiny Language output");
  expectTimings({ ...prebuiltRunTimings, "Compile-time VM": timingUnit }, { ...recordedCompilation, wasm: true });
  await expectDownloads(".wasm", "worker");
  element("view-asm").click();
  await until("Tiny Language listing", () => element("status").textContent === "Ready" && listing.querySelector(".instruction"));
  expectTimings({ ...prebuiltAssemblyTimings, "Compile-time VM": timingUnit }, recordedCompilation);
  await expectDownloads(".asm.json");
  select("opt", "release");
  await until("Tiny Language listing without measurements", () => element("status").textContent === "Ready" && listing.querySelector(".instruction"));
  expectTimings({ "Asset load": timingUnit }, { prebuilt: true });
  await expectDownloads(".asm.json");
  element("view-output").click();
  select("opt", "debug");
  select("examples", "sokoban");
  await until("Sokoban source", () => !source.disabled && source.value.includes("LEVEL"));
  check(!output.textContent, "Hello preview carried over to a different example");
  await expectDownloads(".json");
  element("view-asm").click();
  await until("source links", () => listing.querySelector("button"));
  await expectDownloads(".asm.json");
}

async function navigate() {
  // Use a mapped statement well below both folds, not a hardcoded compiler offset.
  const links = Array.from(listing.querySelectorAll("button"));
  const link = links.find(b => Number(b.textContent) > 70 &&
    links.some(other => other !== b && other.textContent === b.textContent));
  check(link, "Expected a late Sokoban statement with multiple instruction ranges");
  const next = links.find(b => b !== link && b.textContent === link.textContent)!;
  const line = Number(link.textContent);
  const range = link.parentElement!;
  const rect = () => source.getBoundingClientRect();
  const style = getComputedStyle(source);
  const height = parseFloat(style.lineHeight);
  const y = () => rect().top + parseFloat(style.paddingTop) + (line - 0.5) * height - source.scrollTop;
  const color = (node: Element) => getComputedStyle(node).backgroundColor;
  const tint = color(range);
  check(y() > rect().bottom && link.getBoundingClientRect().top > listing.getBoundingClientRect().bottom,
    `Expected line ${line} offscreen in both panes`);
  link.scrollIntoView({ block: "center" });
  // An existing text selection should not turn an explicit jump into a no-op.
  const selection = window.getSelection()!;
  selection.selectAllChildren(range.querySelector(".instruction")!);
  link.dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 1 }));
  check(source.selectionStart > 0, "Selected text blocked the jump button");
  selection.removeAllRanges();
  link.click();
  await frame();
  const band = Array.from(element("bands").children).find(node =>
    Math.abs(node.getBoundingClientRect().top + height / 2 - y()) < 2);
  check(document.activeElement === source && source.value.slice(0, source.selectionStart).split("\n").length === line &&
    y() > rect().top && y() < rect().bottom, `Assembly did not reveal source line ${line}`);
  check(band?.checkVisibility({ visibilityProperty: true }) && band.clientWidth >= source.clientWidth && range.clientWidth >= listing.clientWidth &&
    tint !== "rgba(0, 0, 0, 0)" && color(range) !== tint && color(band) === color(range) &&
    color(next.parentElement!) === color(range),
    `Expected matching full-width highlights on line ${line}`);

  // Different bold metrics must not shift later source rows away from their bands.
  const paint = element("paint").firstElementChild!;
  const keywords = Array.from(paint.querySelectorAll<HTMLElement>(".keyword"));
  check(keywords.length > 0, "Expected highlighted keywords");
  const before = paint.getBoundingClientRect().height;
  for (const word of keywords) {
    word.style.fontSize = "75%";
    word.style.lineHeight = `${height}px`;
  }
  check(Math.abs(paint.getBoundingClientRect().height - before) < 1,
    "Keyword baselines changed source row spacing");
  for (const word of keywords) word.removeAttribute("style");

  const clickSource = () => {
    listing.scrollTop = 0;
    source.dispatchEvent(new MouseEvent("click", { bubbles: true, clientY: y() }));
  };
  clickSource();
  // Repeated selection advances to the next range mapped to that statement.
  // Hit-test the first numeral, where the resize divider could intercept it.
  const button = next.getBoundingClientRect();
  check(document.elementFromPoint(button.x + 3, button.y + button.height / 2) === next,
    `Source click did not reveal assembly for line ${line}`);
  const nextTop = listing.scrollTop;
  check(nextTop > 0 && nextTop < listing.scrollHeight - listing.clientHeight,
    "Expected a distinct scroll position for the second range");

  // Choose the first range again after cycling to the second. The next
  // source click must resume from that choice, not from the old cursor.
  const sourceStart = source.selectionStart;
  source.setSelectionRange(0, 0);
  link.scrollIntoView({ block: "center" });
  range.querySelector(".instruction")!.dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 1 }));
  check(source.selectionStart === sourceStart, "Instruction click did not reveal its source");
  clickSource();
  check(listing.scrollTop === nextTop, `Source click did not advance from the chosen range on line ${line}`);
}

function keyboard(draft: string) {
  const key = (key: string, options: KeyboardEventInit = {}) =>
    source.dispatchEvent(new KeyboardEvent("keydown", { key, cancelable: true, bubbles: true, ...options }));
  source.focus({ preventScroll: true });
  const start = draft.indexOf("    who");
  source.setSelectionRange(start, start);
  check(!key("Tab") && source.value === draft.slice(0, start) + "    " + draft.slice(start) &&
    source.selectionStart === start + 4 && !element("metrics").textContent, "Tab did not indent");
  check(document.execCommand("undo") && source.value === draft, "Indent broke native undo");
  source.setSelectionRange(start, start);
  check(!key("{") && !key("Enter") && source.value.slice(start, start + 8) === "{\n    \n}" &&
    source.selectionStart === start + 6, "Block indentation or caret misplaced");
  check(element("paint").textContent === source.value + "\n", "Keyboard edits lost highlighting");
  check(key("Tab", { isComposing: true }), "Intercepted composition");
  key("Escape");
  check(key("Tab"), "No keyboard exit");
  edit(draft);
  source.setSelectionRange(0, 0);
  source.blur();
}

// Observe the requested idle delay, not wall time on a loaded machine. Let the real timers fire.
function scheduledDelay(action: () => void) {
  const schedule = window.setTimeout;
  let delay = 0;
  window.setTimeout = new Proxy(schedule, { apply(fn, receiver, args) {
    delay = args[1];
    return Reflect.apply(fn, receiver, args);
  } });
  try {
    action();
    return delay;
  } finally {
    window.setTimeout = schedule;
  }
}

function edit(value: string) {
  return scheduledDelay(() => {
    source.value = value;
    source.dispatchEvent(new InputEvent("input", { bubbles: true }));
  });
}

function mockCompiler() {
  // Hold replies past cancellation, as if their bytes were already queued for delivery.
  type Reply = string | number | Diagnostic[] | { timingFixture: "check" | "asm" };
  const calls: { input: CompileInput; request: Request; signal: AbortSignal; reply: (message: Reply) => void }[] = [];
  window.fetch = new Proxy(window.fetch, { async apply(fn, receiver, args) {
    const [url, init] = args;
    if (url !== compileUrl) return Reflect.apply(fn, receiver, args);
    const request = new Request(url, init);
    check(request.method === "POST" && request.credentials === "omit" && request.redirect === "error" &&
      request.headers.get("Content-Type") === "application/json" &&
      [...request.headers.keys()].every(name => name === "content-type" || name === "content-encoding"),
      "Expected a direct compile POST without client credentials or proxy headers");
    const compressed = request.headers.get("Content-Encoding") === "gzip";
    const input: CompileInput = await (compressed ?
      new Response(request.body!.pipeThrough(new DecompressionStream("gzip"))).json() : request.json());
    const pending = Promise.withResolvers<Reply>();
    calls.push({ input, request, signal: request.signal, reply: pending.resolve });
    const answer = await pending.promise;
    if (typeof answer === "number") return new Response(null, { status: answer, headers: { "X-RJAI-Trace": unavailableTrace } });
    const body: CompileResult = { mode: input.mode, target: input.target, ok: false, elapsedMs: 1,
      stderr: typeof answer === "string" ? answer : "", diagnostics: Array.isArray(answer) ? answer : [] };
    if (typeof answer === "object" && "timingFixture" in answer) {
      const asm = answer.timingFixture === "asm" ? new TextEncoder().encode(JSON.stringify({
        format: "jai-assembly", version: 1, target: input.target, functions: [{ name: "main", lines: [[1, "ret"]] }],
      })) : undefined;
      const timed = { ...body, ok: true, elapsedMs: 590, compileMs: asm ? 460 : undefined, asmBytes: asm?.byteLength,
        compilerTimingsMs: { elapsed: 210, parse: 1, check: 12, ...(asm ? { codegen: 180 } : { comptimeVm: 7 }) } };
      const header = JSON.stringify({ state: "done", status: 200, body: timed }) + "\n";
      return new Response(asm ? new Blob([header, asm]) : header, asm ? {} : {
        headers: { "X-RJAI-Trace": checkTrace, "X-RJAI-Client-Span": checkSpan },
      });
    }
    return new Response(JSON.stringify({ state: "done", status: 200, body }) + "\n");
  } });
  return calls;
}

async function edits() {
  const calls = mockCompiler();
  const asmDelay = edit("main :: () { missing(); }");
  check(!element("bands").childElementCount && !listing.querySelector("button")?.checkVisibility({ visibilityProperty: true }),
    "Stale source links after edit");
  await until("automatic assembly", () => calls.length);
  check(calls[0].input.mode === "asm" && calls[0].input.source === source.value, "Expected assembly of the draft");
  element("view-output").click();
  await until("check on switching back", () => calls.length >= 2);
  check(calls[0].signal.aborted && calls[1].input.mode === "check", "View change did not supersede assembly");
  edit("main :: () { mis");
  const delay = edit("main :: () { typo(); }");
  check(calls[1].signal.aborted, "Editing did not cancel the previous check");
  check(delay > 0 && delay < 6000 && delay === asmDelay, `Expected shared idle delay, got ${delay} and ${asmDelay}`);
  await until("automatic check", () => calls.length >= 3);
  check(calls[2].input.mode === "check" && calls[2].input.source === source.value, "Expected one check of latest edit");
  select("opt", "release");
  check(!calls[2].signal.aborted, "Profile change should not restart a source check");
  calls[2].reply("latest error");
  await until("latest compiler message", () => output.textContent.includes("latest error"));
  calls[0].reply("obsolete assembly");
  calls[1].reply("obsolete check");
  await frame();
  check(output.textContent.includes("latest error") && !output.textContent.includes("obsolete") && calls.length === 3,
    `Stale reply or extra request: ${output.textContent}, ${calls.map(c => c.input.mode)}`);
  // Server unavailable after a view switch: offer a retry, never auto-run.
  element("view-asm").click();
  await until("failed request", () => calls.length >= 4);
  calls[3].reply(503);
  await until("retry", () => element("status").querySelector("button"));
  element("status").querySelector("button")!.click();
  await until("retry sent", () => calls.length >= 5);
  check(calls[4].input.mode === "asm" && calls[4].input.opt === "release", "Retry changed the requested operation");
  calls[4].reply("assembly error");
  await until("retry result", () => listing.textContent.includes("assembly error"));
  check(!element("status").querySelector("button") && !element("metrics").textContent.includes("Built"),
    "Source errors should not invite a retry or claim a successful build");
  // A Run supersedes the Check, but changing its profile must resume checking the draft.
  const next = calls.length;
  element("view-output").click();
  edit("main :: () { another_typo(); }");
  await until("check before Run", () => calls[next]);
  const oldCheck = calls[next];
  check(oldCheck.input.mode === "check" && oldCheck.input.source === source.value,
    "Expected a check of the draft before Run");
  element("run").click();
  await until("draft Run", () => calls[next + 1]);
  const oldRun = calls[next + 1];
  check(oldCheck.signal.aborted && oldRun.input.mode === "run" && oldRun.input.opt === "release" &&
    oldRun.input.source === source.value, "Run did not supersede the draft check");
  select("opt", "debug");
  check(oldRun.signal.aborted && element("run").textContent === "Run", "Profile change did not stop Run");
  await until("draft check after interrupted Run", () => calls[next + 2]);
  const resumed = calls[next + 2];
  check(resumed.input.mode === "check" && resumed.input.source === source.value,
    "Profile change should check the draft, not run it");
  resumed.reply("resumed check error");
  await until("resumed check result", () => output.textContent.includes("resumed check error"));
  oldCheck.reply("canceled check error");
  oldRun.reply("canceled run error");
  await frame();
  check(output.textContent.includes("resumed check error") && !output.textContent.includes("canceled") &&
    calls.length === next + 3, "Canceled work replaced the resumed check or started an extra request");
  // Stop itself should stay idle, but returning from Assembly with a new profile
  // must not restore the stopped Run in place of feedback on the draft.
  const afterResume = calls.length;
  element("run").click();
  await until("Run before Stop", () => calls[afterResume]);
  const stopped = calls[afterResume];
  check(stopped.input.mode === "run" && stopped.input.opt === "debug", "Expected a Debug Run");
  check(!scheduledDelay(() => element("run").click()) && stopped.signal.aborted &&
    element("status").textContent === "Stopped", "Stop should cancel Run without scheduling work");
  stopped.reply("stopped run error");
  await frame();
  check(calls.length === afterResume + 1 && element("status").textContent === "Stopped" &&
    !output.textContent.includes("stopped run error"), "Stop did not leave Output idle");

  element("view-asm").click();
  await until("Debug assembly", () => calls[afterResume + 1]);
  const debugAsm = calls[afterResume + 1];
  select("opt", "release");
  await until("Release assembly", () => calls[afterResume + 2]);
  const releaseAsm = calls[afterResume + 2];
  check(debugAsm.signal.aborted && releaseAsm.input.mode === "asm" && releaseAsm.input.opt === "release",
    "Profile change did not replace assembly");
  element("view-output").click();
  await until("draft check on returning from Assembly", () => calls[afterResume + 3]);
  const restored = calls[afterResume + 3];
  check(releaseAsm.signal.aborted && restored.input.mode === "check" && restored.input.source === source.value,
    "Returning to Output should check the draft, not run it");
  debugAsm.reply("obsolete Debug assembly");
  releaseAsm.reply("obsolete Release assembly");
  restored.reply({ timingFixture: "check" });
  await until("restored check result", () => element("status").textContent === "Check passed");

  // Distinct request, sandbox, compiler and phase clocks must not trade labels.
  const compilerTimings = { Request: timingUnit, Compiler: "210 ms", Parse: "1 ms", Check: "12 ms" };
  const checkTimings = { ...compilerTimings, "Active job": "590 ms", "Compile-time VM": "7 ms" };
  // Keep the older assembly reply, where the VM timing was not reported.
  const assemblyTimings = { ...compilerTimings, Sandbox: "460 ms", Codegen: "180 ms" };
  const liveCompilation = { compilation: "Compilation" } as const;
  expectTimings(checkTimings, liveCompilation);
  const timingCall = calls.length;
  element("view-asm").click();
  check(!element("metrics").querySelector("details"), "Prior timings visible while compiling Assembly");
  await until("live assembly for timings", () => calls[timingCall]?.input.mode === "asm");
  calls[timingCall].reply({ timingFixture: "asm" });
  await until("successful live assembly", () => listing.querySelector(".instruction")?.textContent === "ret");
  expectTimings(assemblyTimings, liveCompilation);
  element("view-output").click();
  expectTimings(checkTimings, liveCompilation);
  element("view-asm").click();
  expectTimings(assemblyTimings, liveCompilation);
  element("view-output").click();
  check(calls.length === timingCall + 1, "Restored timings started a new compile");

  const diagnosticCall = calls.length;
  const prefix = `\t/*${"long ".repeat(240)}🙂*/ `;
  const token = "pritn", short = "again";
  const draft = `${prefix}${token}();\n${short}();`;
  const bytes = new TextEncoder();
  const diagnostics = [token, short].map((word): Diagnostic => {
    const start = bytes.encode(draft.slice(0, draft.indexOf(word))).length;
    return { report: 0, group: 0, role: "primary", code: null, severity: word === short ? "warning" : "error",
      message: "unknown name", path: "main.jai", range: { start, end: start + word.length } };
  });
  diagnostics.push(
    { report: 0, group: 0, role: "related", code: null, severity: "note", message: "candidate declaration",
      path: "modules/Example/module.jai", range: { start: 0, end: 5 }, label: "expects an integer" },
    { report: 0, group: 0, role: "related", code: null, severity: "note", message: "generated declaration",
      path: null, range: { start: 0, end: 5 }, label: "inferred by the generator" },
  );
  edit(draft);
  check(!element("metrics").querySelector("details"), "Prior timings survived a source edit");
  await until("check of the diagnostic draft", () => calls[diagnosticCall]);
  const report = calls[diagnosticCall];
  check(report.input.mode === "check" && report.input.source === draft &&
    report.request.headers.get("Content-Encoding") === "gzip", "Expected a compressed check of the diagnostic draft");
  report.reply(diagnostics);
  await until("source diagnostic links", () => output.querySelectorAll("button").length === 2);
  check(output.innerText.includes("modules/Example/module.jai: Note: candidate declaration — expects an integer") &&
    output.innerText.includes("Note: generated declaration — inferred by the generator"),
    "Non-editor diagnostics lost their labels");
  check(output.querySelectorAll(".excerpt").length === 2, "Non-editor diagnostics produced source excerpts");
  const [far, near] = output.querySelectorAll<HTMLButtonElement>("button");
  const paint = element("paint");
  const mark = paint.querySelector('[data-severity="error"]')!;
  const warning = paint.querySelector('[data-severity="warning"]')!;
  check(mark.textContent === token && warning.textContent === short && paint.textContent === draft + "\n" &&
    getComputedStyle(mark).textDecorationStyle === "wavy", "Compiler marks did not preserve the highlighted source");
  source.scrollLeft = 0;
  near.click();
  check(source.scrollLeft === 0, "A visible diagnostic scrolled horizontally");
  far.click();
  await frame();
  check(document.activeElement === source && source.selectionStart === prefix.length &&
    source.selectionEnd === prefix.length + token.length, "Diagnostic lost its exact UTF-16 selection");
  const { left, right } = mark.getBoundingClientRect();
  const pane = source.getBoundingClientRect();
  check(left >= pane.left && right <= pane.left + source.clientWidth, "Selected diagnostic is clipped");
  near.click();
  check(Number(source.scrollLeft) === 0, "A diagnostic to the left remained offscreen");
  source.value += " "; // Keep the old DOM to exercise the handler's own stale-source guard.
  near.focus();
  far.click();
  check(document.activeElement === near && source.selectionStart === source.value.length &&
    source.selectionEnd === source.value.length && source.scrollLeft === 0, "Stale diagnostic changed editor state");
  edit(draft.replace(token, "print"));
  check(!paint.querySelector("[data-severity]"), "Stale marks after source edit");
  await expectDownloads();
  check(!unexpectedRequests.length, `Unexpected external requests: ${unexpectedRequests.join(", ")}`);
  if (__EXPECT_REPORTING__) check(envelopes.length, "Expected reporting from the production build");
  if (envelopes.length) checkReporting();
}

/** Production bundles may omit reporting. When enabled, verify real UI actions, not just SDK helpers. */
function checkReporting() {
  check(!/Sailor|another_typo|assembly error|compilerTimingsMs|latest error/.test(envelopes.join("")), "Leaked Playground content");
  const events = envelopes.map(body => JSON.parse(body.split("\n")[2]));
  const traces = events.filter(event => event.type === "transaction");
  const pages = traces.filter(event => event.contexts.trace.op === "pageload");
  check(pages.length === 1 && pages[0].measurements.editor_ready.value >= 0, "Expected one page load with editor readiness");
  const run = traces.find(event => event.transaction === "Playground Run" && event.tags.build_path === "prebuilt");
  check(run?.tags.outcome === "ok" && run.spans[0].data["http.request.method"] === "GET", "Missing prebuilt asset timing");
  const wasm = traces.find(event => event.contexts.trace.parent_span_id === run.contexts.trace.span_id);
  check(wasm?.measurements.wasm_runtime.value >= 0 && wasm.spans[0].op === "wasm.run", "Missing linked Worker timing");
  const live = traces.filter(event => event.contexts.trace.trace_id === checkTrace);
  check(live.length === 1 && live[0].spans[0].span_id === checkSpan && live[0].tags.mode === "check",
    "Expected one correlated live Check");
  const canonical = document.querySelector<HTMLLinkElement>('link[rel="canonical"]')!.href;
  check(run.spans[0].data["server.address"] === new URL(canonical).hostname &&
    live[0].spans[0].data["server.address"] === new URL(compileUrl).hostname, "Wrong request domains");
  const failed = traces.find(event => event.contexts.trace.trace_id === unavailableTrace);
  const error = events.find(event => event.exception && event.contexts?.trace?.trace_id === unavailableTrace);
  check(failed?.tags.outcome === "unavailable" && failed.spans[0].span_id === error?.contexts.trace.span_id,
    "Expected the 503 to reference the failed HTTP span");
  check(traces.some(event => event.tags.mode === "asm" && event.tags.outcome === "cancelled") &&
    traces.some(event => event.tags.mode === "run" && event.tags.outcome === "stopped"), "Lost interrupted actions");
}

async function withoutWasm() {
  // Remove the API before the deferred page module is evaluated.
  Reflect.deleteProperty(window, "WebAssembly");
  await until("WebAssembly notice", () => element("runtime-notice"));
  const notice = element("runtime-notice");
  check(notice.innerText.includes("WebAssembly") && !source.readOnly && element("run").hidden,
    "Only execution should be disabled without WebAssembly");
  select("examples", "stack");
  await until("recording", () => output.textContent.includes("f(5) = 30"));
  element("view-asm").click();
  await until("prebuilt assembly without Wasm", () => listing.querySelector(".procedure"));
  check(notice.checkVisibility() && !unexpectedRequests.length, "Lost runtime notice or requested live build");
  const calls = mockCompiler();
  edit("main :: () {}");
  await until("edited assembly without Wasm", () => calls[0]);
  check(calls[0].input.mode === "asm", "Expected assembly");
  calls[0].reply({ timingFixture: "asm" });
  await until("assembly ready", () => listing.textContent.includes("ret") && element("status").textContent === "Ready");
  element("view-output").click();
  await until("check without Wasm", () => calls[1]);
  check(calls[1].input.mode === "check", "Expected a check");
  calls[1].reply({ timingFixture: "check" });
  await until("draft checked", () => element("status").textContent === "Check passed");
  source.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", ctrlKey: true }));
  check(notice.checkVisibility() && element("status").textContent === "Check passed", "Shortcut started Run");
}

const noWasm = location.search === "?no-wasm";
const exercise = noWasm ? withoutWasm() : examples().then(navigate).then(edits);
void exercise.then(() => ({}), error => ({ error: error.stack ?? String(error) })).then(result => {
  if (!noWasm && !("error" in result)) location.search = "?no-wasm";
  else return fetch("/result", { method: "POST", body: JSON.stringify(result) });
});
