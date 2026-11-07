import { loadPyodide, type PyodideInterface } from "pyodide";
import type { PyProxy } from "pyodide/ffi";
import type { PythonRequest, PythonResponse } from "./python-messages";

declare const PYTHON_RUNTIME_URL: string;
declare const PYTHON_PACKAGE_URLS: string[];
declare const PYTHON_IMPORT_HINTS: Record<string, string>;
let runtime: PyodideInterface | undefined;

/** Publish a response admitted by the editor's shared message contract. */
function respond(message: PythonResponse) {
    self.postMessage(message);
}

self.onmessage = async ({ data: { code } }: MessageEvent<PythonRequest>) => {
    let globals: PyProxy | undefined;
    let evaluation: PyProxy | undefined;
    let result: unknown;
    try {
        if (!runtime) {
            respond({ type: "status", text: "Loading Python packages…" });
            const loaded = await loadPyodide({
                indexURL: new URL(PYTHON_RUNTIME_URL, import.meta.url).href,
            });
            await loaded.loadPackage(
                PYTHON_PACKAGE_URLS.map((path) =>
                    path.startsWith(".") ? new URL(path, import.meta.url).href : path,
                ),
            );
            runtime = loaded;
        }
        runtime.setStdout({ batched: () => {} });
        runtime.setStderr({ batched: () => {} });
        const packages = Object.entries(PYTHON_IMPORT_HINTS)
            .filter(([, pattern]) => new RegExp(pattern).test(code))
            .map(([name]) => name);
        if (packages.length)
            await runtime.loadPackage(packages, { messageCallback: () => {} });
        await runtime.loadPackagesFromImports(code, { messageCallback: () => {} });
        globals = runtime.toPy({ __name__: "__main__" });
        runtime.setStdout({
            batched: (text) => respond({ type: "output", text }),
        });
        runtime.setStderr({
            batched: (text) => respond({ type: "output", text }),
        });
        respond({ type: "status", text: "Running…" });
        evaluation = runtime.toPy({ source: code, namespace: globals });
        result = await runtime.runPythonAsync(
            `
import ast
import inspect
import sys

svg = None
def display(value):
    global svg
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
        statements, "<example>", "single",
        flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT,
    )
    pending = eval(executable, namespace)
    if inspect.isawaitable(pending):
        await pending
finally:
    sys.displayhook = previous_display
svg
`,
            { globals: evaluation },
        );
        if (result != null) {
            respond({ type: "svg", text: String(result) });
        }
        respond({ type: "done" });
    } catch (error) {
        respond({ type: "error", text: String(error) });
    } finally {
        if (runtime && result instanceof runtime.ffi.PyProxy) result.destroy();
        evaluation?.destroy();
        globals?.destroy();
    }
};
