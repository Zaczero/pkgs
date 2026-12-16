/** Bind the already-rendered examples. Editing and executing load independently. */
import type { editExample } from "./python-editor";
import type { PythonRequest, PythonResponse } from "./python-messages";

declare const PYTHON_WORKER_URL: string;
declare const PYTHON_EDITOR_URL: string;

(() => {
    const base = (document.currentScript as HTMLScriptElement).src;
    const workerURL = new URL(PYTHON_WORKER_URL, base);
    const editorURL = new URL(PYTHON_EDITOR_URL, base);
    let worker: Worker | undefined;
    let workerReady = false;
    let running:
        | {
              element: Element;
              finish: (message: string) => void;
              receive: (data: PythonResponse) => void;
          }
        | undefined;
    const discardWorker = () => {
        worker?.terminate();
        worker = undefined;
        workerReady = false;
    };
    const stopExecution = (message = "Stopped.") => {
        discardWorker();
        running?.finish(message);
    };
    const ensureWorker = () => {
        if (!worker) {
            const created = new Worker(workerURL, { type: "module" });
            worker = created;
            workerReady = false;
            created.onmessage = ({ data }: MessageEvent<PythonResponse>) => {
                if (worker !== created) return;
                if (data.type === "ready") {
                    workerReady = true;
                    return;
                }
                running?.receive(data);
            };
            created.onerror = () => {
                if (worker === created)
                    stopExecution(
                        workerReady
                            ? "Python stopped unexpectedly. Run to retry."
                            : "Python could not start. Run to retry.",
                    );
            };
        }
        return worker;
    };
    function mountExample(form: HTMLFormElement) {
        const source = form.querySelector<HTMLElement>(".python-example-source")!;
        const controls = form.querySelector(".python-example-controls")!;
        const run = controls.querySelector<HTMLButtonElement>("[type=submit]")!;
        const edit = controls.querySelector<HTMLButtonElement>("[type=button]")!;
        const status = form.querySelector<HTMLElement>("[role=status]")!;
        const results = form.querySelector<HTMLElement>(".python-example-results")!;
        const output = results.querySelector("pre")!;
        const initialOutput = output.textContent;
        const initialStatus = status.textContent;
        const prelude = form.dataset.pythonPrelude;
        let editor: ReturnType<typeof editExample> | undefined;
        let picture: HTMLImageElement | undefined;

        function setPicture(next?: HTMLImageElement) {
            picture?.remove();
            picture = next;
            if (next) results.append(next);
        }

        const finish = (message: string) => {
            status.textContent = message;
            running = undefined;
            run.textContent = "Run";
            results.removeAttribute("aria-busy");
            results.style.minHeight = "";
            results.classList.remove("python-example-stale");
        };
        edit.onclick = async () => {
            if (editor) {
                if (running?.element === form) stopExecution();
                editor.dom.replaceWith(source);
                editor.destroy();
                editor = undefined;
                edit.textContent = "Edit";
                output.textContent = initialOutput;
                output.hidden = !initialOutput;
                setPicture();
                status.textContent = "Example reset.";
                run.focus({ preventScroll: true });
                return;
            }
            if (edit.ariaBusy === "true") return;
            edit.focus({ preventScroll: true });
            edit.ariaBusy = "true";
            const previous = status.textContent;
            const loading = "Loading editor…";
            if (running?.element !== form) status.textContent = loading;
            try {
                const module: typeof import("./python-editor") = await import(editorURL.href);
                // Reading, selecting or navigating away must not bring up a keyboard.
                if (document.activeElement !== edit) return;
                editor = module.editExample(form, source.textContent);
                source.replaceWith(editor.dom);
                edit.textContent = "Reset";
                editor.focus();
                editor.contentDOM.firstElementChild?.scrollIntoView({ block: "nearest" });
            } catch {
                if (running?.element !== form)
                    status.textContent = "Editor unavailable. You can still run the example.";
            } finally {
                if (status.textContent === loading)
                    status.textContent = editor ? initialStatus : previous;
                edit.removeAttribute("aria-busy");
            }
        };
        form.onsubmit = (event) => {
            event.preventDefault();
            if (running?.element === form) {
                stopExecution();
                return;
            }
            if (running) stopExecution("Stopped to run another example.");
            const original = source.textContent;
            const code = editor?.state.doc.toString() ?? original;
            const request: PythonRequest = {
                code,
                prelude,
                mode: form.hasAttribute("data-python-console")
                    ? "console"
                    : code === original
                      ? "script"
                      : "cell",
            };
            let restarted = false;
            function submit() {
                status.textContent = workerReady ? "Running…" : "Loading Python…";
                try {
                    ensureWorker().postMessage(request);
                } catch (error) {
                    stopExecution(
                        `${error instanceof Error ? error.message : String(error)}. Run to retry.`,
                    );
                }
            }
            let hasOutput = false;
            let rendering: Promise<HTMLImageElement | null> | undefined;
            // Until this run actually produces something, Stop and failed
            // downloads leave the previous result intact.
            const appendOutput = (text: string) => {
                if (!hasOutput) {
                    setPicture();
                    output.textContent = text;
                    output.hidden = false;
                    results.classList.remove("python-example-stale");
                    hasOutput = true;
                } else output.append("\n", text);
            };
            const execution = {
                element: form,
                finish,
                receive: (data: PythonResponse) => {
                    switch (data.type) {
                        case "ready":
                            break;
                        case "restart":
                            if (restarted) {
                                stopExecution("Python could not start. Run to retry.");
                                break;
                            }
                            restarted = true;
                            discardWorker();
                            submit();
                            break;
                        case "status":
                            status.textContent = data.text;
                            break;
                        case "load-error":
                            stopExecution(`${data.text} Run to retry.`);
                            break;
                        case "output":
                            appendOutput(data.text);
                            break;
                        case "svg": {
                            const next = new Image();
                            next.alt = "Visual output from the Python example";
                            next.src = `data:image/svg+xml;charset=utf-8,${encodeURIComponent(data.text)}`;
                            rendering = next.decode().then(
                                () => next,
                                () => null,
                            );
                            break;
                        }
                        case "done":
                            void Promise.resolve(rendering).then((decoded) => {
                                if (running !== execution) return;
                                if (decoded === null) {
                                    finish(
                                        "The visual output could not be displayed. Run to retry.",
                                    );
                                    return;
                                }
                                if (!hasOutput) {
                                    output.textContent = "";
                                    output.hidden = true;
                                }
                                setPicture(decoded);
                                finish("Finished.");
                            });
                            break;
                        case "error":
                            appendOutput(data.text.trimEnd());
                            // Keep the warm Pyodide worker alive after user code errors.
                            finish(
                                "Python reported an error. Edit the example and run again.",
                            );
                            break;
                        default: {
                            const unsupported: never = data;
                            throw new Error(
                                `Unexpected Python response: ${unsupported}`,
                            );
                        }
                    }
                },
            };
            running = execution;
            run.textContent = "Stop";
            results.style.minHeight = `${results.getBoundingClientRect().height}px`;
            results.setAttribute("aria-busy", "true");
            results.classList.add("python-example-stale");
            submit();
        };
        run.disabled = edit.disabled = false;
    }

    // A cached page can resume on Back. Keep edits and completed results,
    // but don't leave code running after the reader has left the page.
    window.addEventListener("pagehide", () => {
        if (running) stopExecution();
    });
    for (const form of document.querySelectorAll<HTMLFormElement>("form.python-example"))
        mountExample(form);
})();
