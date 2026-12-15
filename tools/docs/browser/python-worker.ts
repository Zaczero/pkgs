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

class PackageLoadError extends Error {}

type PackageLoadOptions = NonNullable<Parameters<PyodideInterface["loadPackage"]>[1]>;

async function loadNamedPackages(load: (options: PackageLoadOptions) => Promise<unknown>) {
    let failed = false;
    await load({
        messageCallback: () => {},
        // Pyodide reports failed installs (including dependencies) to the
        // callback without rejecting. These loads use distribution names, not
        // custom URLs, so they cannot trigger a custom URL conflict warning.
        errorCallback: (detail) => {
            failed = true;
            console.error(detail);
        },
    });
    if (failed) throw new PackageLoadError();
}

function ensureRuntime(): Promise<ReadyRuntime> {
    if (!runtimePromise) {
        respond({ type: "status", text: "Loading Python packages…" });
        runtimePromise = (async () => {
            const pyodide = await loadPyodide({
                indexURL: new URL(PYTHON_RUNTIME_URL, import.meta.url).href,
                packages: CORE_PACKAGES,
            });
            // Startup downloads overlap runtime initialization. A resolved
            // bootstrap still does not guarantee that its packages installed.
            for (const specifier of CORE_PACKAGES) {
                const wheel = specifier.endsWith(".whl");
                const installed = wheel
                    ? Object.values(pyodide.loadedPackages).includes(specifier)
                    : Object.hasOwn(pyodide.loadedPackages, specifier);
                if (!installed) {
                    const name = wheel
                        ? specifier.slice(specifier.lastIndexOf("/") + 1).split("-")[0]
                        : specifier;
                    throw new PackageLoadError(`Could not load the ${name} package.`);
                }
            }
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
    const { code, prelude } = data;
    const fullSource = prelude ? `${prelude}\n${code}` : code;
    let pyodide: PyodideInterface | undefined;
    let loadFailure: string | undefined = "Could not load the Python runtime.";
    let globals: PyProxy | undefined;
    let result: unknown;
    try {
        const { pyodide: ready, runExample, runPrelude } = await ensureRuntime();
        pyodide = ready;
        pyodide.setStdout({ batched: () => {} });
        pyodide.setStderr({ batched: () => {} });
        const { loadedPackages } = pyodide;
        const pendingHints = IMPORT_HINTS.filter(
            ([name, pattern]) => !Object.hasOwn(loadedPackages, name) && pattern.test(fullSource),
        ).map(([name]) => name);
        if (pendingHints.length) {
            respond({ type: "status", text: "Loading optional packages…" });
            loadFailure = `Could not load the optional Python ${pendingHints.length === 1 ? "package" : "packages"}: ${pendingHints.join(", ")}.`;
            await loadNamedPackages((options) => ready.loadPackage(pendingHints, options));
        }
        loadFailure = "Could not load a Python package imported by the example.";
        await loadNamedPackages((options) => ready.loadPackagesFromImports(fullSource, options));
        loadFailure = undefined;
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
        // The import scan itself parses Python source (e.g. it can raise SyntaxError).
        if (loadFailure && !(pyodide && error instanceof pyodide.ffi.PythonError)) {
            if (!(error instanceof PackageLoadError)) console.error(error);
            const text = error instanceof PackageLoadError && error.message
                ? error.message
                : loadFailure;
            respond({ type: "load-error", text });
        } else {
            respond({ type: "error", text: String(error) });
        }
    } finally {
        if (pyodide && result instanceof pyodide.ffi.PyProxy) result.destroy();
        globals?.destroy();
    }
};
