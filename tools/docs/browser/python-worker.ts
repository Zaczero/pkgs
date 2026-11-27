import { loadPyodide, type PyodideInterface } from "pyodide";
import type { PyProxy } from "pyodide/ffi";
import type { PythonRequest, PythonResponse } from "./python-messages";

declare const PYTHON_RUNTIME_URL: string;
declare const PYTHON_PACKAGE_URLS: string[];
declare const PYTHON_IMPORT_HINTS: Record<string, string>;

const IMPORT_HINTS: Array<[string, RegExp]> = Object.entries(PYTHON_IMPORT_HINTS).map(
    ([name, pattern]) => [name, new RegExp(pattern)],
);
const CORE_PACKAGES = PYTHON_PACKAGE_URLS.map((path) =>
    path.startsWith(".") ? new URL(path, import.meta.url).href : path,
);
const loadedHints = new Set<string>();

type ReadyRuntime = {
    pyodide: PyodideInterface;
    runExample: PyProxy;
    runPrelude: PyProxy;
};

let runtimePromise: Promise<ReadyRuntime> | undefined;

/** Publish a response admitted by the editor's shared message contract. */
function respond(message: PythonResponse) {
    self.postMessage(message);
}

function ensureRuntime(reportStatus: boolean): Promise<ReadyRuntime> {
    if (!runtimePromise) {
        if (reportStatus) {
            respond({ type: "status", text: "Loading Python packages…" });
        }
        runtimePromise = (async () => {
            const pyodide = await loadPyodide({
                indexURL: new URL(PYTHON_RUNTIME_URL, import.meta.url).href,
                packages: CORE_PACKAGES,
            });
            pyodide.setStdout({ batched: () => {} });
            pyodide.setStderr({ batched: () => {} });
            const runExample = pyodide.runPython(`
import ast
import inspect
import sys

async def _run_example(source, namespace):
    svg = None

    def display(value):
        nonlocal svg
        if value is None:
            return
        render = getattr(value, "_repr_svg_", None)
        if callable(render):
            svg = render()
        else:
            print(repr(value))

    previous_display = sys.displayhook
    try:
        sys.displayhook = display
        statements = ast.Interactive(body=ast.parse(source).body)
        executable = compile(
            statements,
            "<example>",
            "single",
            flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT,
        )
        pending = eval(executable, namespace)
        if inspect.isawaitable(pending):
            await pending
    finally:
        sys.displayhook = previous_display
    return svg

_run_example
`) as PyProxy;
            const runPrelude = pyodide.runPython(`
import ast
import inspect

async def _run_prelude(source, namespace):
    executable = compile(
        source,
        "<prelude>",
        "exec",
        flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT,
    )
    pending = eval(executable, namespace)
    if inspect.isawaitable(pending):
        await pending

_run_prelude
`) as PyProxy;
            respond({ type: "ready" });
            return { pyodide, runExample, runPrelude };
        })().catch((error) => {
            runtimePromise = undefined;
            throw error;
        });
    }
    return runtimePromise;
}

self.onmessage = async ({ data }: MessageEvent<PythonRequest>) => {
    if (data.type === "warmup") {
        try {
            await ensureRuntime(false);
        } catch {
            // Silent warmup failure; an explicit Run will surface errors cleanly.
        }
        return;
    }

    const { code, prelude } = data;
    const fullSource = prelude ? `${prelude}\n${code}` : code;
    let globals: PyProxy | undefined;
    let result: unknown;
    try {
        const { pyodide, runExample, runPrelude } = await ensureRuntime(true);
        pyodide.setStdout({ batched: () => {} });
        pyodide.setStderr({ batched: () => {} });
        const pendingHints = IMPORT_HINTS.filter(
            ([name, pattern]) => !loadedHints.has(name) && pattern.test(fullSource),
        ).map(([name]) => name);
        if (pendingHints.length) {
            respond({ type: "status", text: "Loading optional packages…" });
            await pyodide.loadPackage(pendingHints, { messageCallback: () => {} });
            for (const name of pendingHints) loadedHints.add(name);
        }
        await pyodide.loadPackagesFromImports(fullSource, {
            messageCallback: () => {},
        });
        const namespace = pyodide.toPy({ __name__: "__main__" });
        globals = namespace;
        respond({ type: "status", text: "Running…" });
        if (prelude) {
            await (
                runPrelude as unknown as (s: string, g: PyProxy) => Promise<void>
            )(prelude, namespace);
        }
        pyodide.setStdout({
            batched: (text) => respond({ type: "output", text }),
        });
        pyodide.setStderr({
            batched: (text) => respond({ type: "output", text }),
        });
        result = await (runExample as unknown as (s: string, g: PyProxy) => Promise<unknown>)(
            code,
            namespace,
        );
        if (result != null) {
            respond({ type: "svg", text: String(result) });
        }
        respond({ type: "done" });
    } catch (error) {
        respond({ type: "error", text: String(error) });
    } finally {
        if (runtimePromise) {
            try {
                const { pyodide } = await runtimePromise;
                if (result instanceof pyodide.ffi.PyProxy) result.destroy();
            } catch {
                // Runtime failed during init; nothing to destroy.
            }
        }
        globals?.destroy();
    }
};
