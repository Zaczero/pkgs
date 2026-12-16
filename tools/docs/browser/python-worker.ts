import { loadPyodide, type PyodideInterface } from "pyodide";
import type { PyProxy } from "pyodide/ffi";
import type { PythonRequest, PythonResponse } from "./python-messages";

declare const PYTHON_RUNTIME_URL: string;
declare const PYTHON_PACKAGE_URLS: string[];
declare const PYTHON_IMPORT_HINTS: Record<string, string[]>;
declare const PYTHON_RUNNER: string;

const CORE_PACKAGES = PYTHON_PACKAGE_URLS.map((path) =>
    path.startsWith(".") ? new URL(path, import.meta.url).href : path,
);

type ReadyRuntime = {
    pyodide: PyodideInterface;
    prepare: (source: string) => string[] | "restart";
    runExample: (
        source: string,
        namespace: PyProxy,
        mode: PythonRequest["mode"] | "prelude",
    ) => Promise<unknown>;
};

let runtimePromise: Promise<ReadyRuntime> | undefined;

/** Publish a response admitted by the editor's shared message contract. */
function respond(message: PythonResponse) {
    self.postMessage(message);
}

// A Wasm trap in a Pyodide callback can reject a separate promise, leaving
// the awaited Python call pending. Let the page retire this worker either way.
self.addEventListener("unhandledrejection", (event) => {
    if (event.reason instanceof WebAssembly.RuntimeError) {
        event.preventDefault();
        reportError(event.reason);
    }
});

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
            pyodide.runPython(PYTHON_RUNNER, { filename: "<runner>" });
            const hints = pyodide.toPy(PYTHON_IMPORT_HINTS);
            const prepare = pyodide.globals.get("prepare_example");
            respond({ type: "ready" });
            return {
                pyodide,
                prepare: (source: string) =>
                    prepare(source, hints, Object.hasOwn(pyodide.loadedPackages, "pyarrow")),
                runExample: pyodide.globals.get("run_example"),
            };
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
        const { pyodide: ready, runExample, prepare } = await ensureRuntime();
        pyodide = ready;
        pyodide.setStdout({ batched: () => {} });
        pyodide.setStderr({ batched: () => {} });
        // A fresh worker may take over only before installation and execution.
        const packages = prepare(fullSource);
        if (packages === "restart") {
            respond({ type: "restart" });
            return;
        }
        const pendingHints = packages.filter((name) => !Object.hasOwn(ready.loadedPackages, name));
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
        if (prelude) await runExample(prelude, namespace, "prelude");
        pyodide.setStdout({
            batched: (text) => respond({ type: "output", text }),
        });
        pyodide.setStderr({
            batched: (text) => respond({ type: "output", text }),
        });
        result = await runExample(code, namespace, data.mode);
        if (result != null) {
            respond({ type: "svg", text: String(result) });
        }
        respond({ type: "done" });
    } catch (error) {
        if (error instanceof WebAssembly.RuntimeError) {
            // A stopped runtime cannot service proxy cleanup calls either.
            pyodide = undefined;
            globals = undefined;
            reportError(error);
            return;
        }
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
