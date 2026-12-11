import { defaultKeymap, history, historyKeymap } from "@codemirror/commands";
import { python } from "@codemirror/lang-python";
import { HighlightStyle, indentUnit, syntaxHighlighting } from "@codemirror/language";
import { EditorView, keymap } from "@codemirror/view";
import { tags } from "@lezer/highlight";
import type { PythonRequest, PythonResponse } from "./python-messages";

declare const PYTHON_WORKER_URL: string;

(() => {
    const workerURL = new URL(
        PYTHON_WORKER_URL,
        (document.currentScript as HTMLScriptElement).src,
    );
    const active = new Map<Element, () => void>();
    let observer: IntersectionObserver | undefined;
    let worker: Worker | undefined;
    let workerReady = false;
    let running:
        | {
              element: Element;
              finish: (message: string) => void;
              receive: (data: PythonResponse) => void;
          }
        | undefined;
    const stopExecution = (message = "Stopped.") => {
        worker?.terminate();
        worker = undefined;
        workerReady = false;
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
                    stopExecution("Python could not start. Run to retry.");
            };
        }
        return worker;
    };
    const warmupWorker = () => {
        if (worker) return;
        const connection = (
            navigator as Navigator & { connection?: { saveData?: boolean } }
        ).connection;
        if (connection?.saveData) return;
        try {
            ensureWorker().postMessage({ type: "warmup" } satisfies PythonRequest);
        } catch {
            // Defer error reporting until the user explicitly clicks Run.
        }
    };
    const highlighting = HighlightStyle.define([
        { tag: tags.keyword, color: "var(--md-code-hl-keyword-color)" },
        { tag: tags.comment, color: "var(--md-code-hl-comment-color)" },
        { tag: tags.string, color: "var(--md-code-hl-string-color)" },
        { tag: tags.number, color: "var(--md-code-hl-number-color)" },
        { tag: [tags.bool, tags.null], color: "var(--md-code-hl-constant-color)" },
        { tag: tags.operator, color: "var(--md-code-hl-operator-color)" },
        {
            tag: tags.function(tags.variableName),
            color: "var(--md-code-hl-function-color)",
        },
        {
            tag: tags.standard(tags.variableName),
            color: "var(--md-code-hl-name-color)",
        },
        { tag: tags.className, color: "var(--md-code-hl-function-color)" },
        {
            tag: tags.definition(tags.variableName),
            color: "var(--md-code-hl-variable-color)",
        },
        { tag: tags.propertyName, color: "var(--md-code-hl-name-color)" },
        { tag: tags.punctuation, color: "var(--md-code-hl-punctuation-color)" },
    ]);

    function mountExample(example: Element, headings: Element[]) {
        const source = example.querySelector("pre code");
        if (!source || example.querySelector("form")) return;

        const form = document.createElement("form");
        form.className = "python-example";
        const heading = headings.findLast(
            (candidate) =>
                candidate.compareDocumentPosition(example) &
                Node.DOCUMENT_POSITION_FOLLOWING,
        );
        if (heading) form.setAttribute("aria-labelledby", heading.id);
        else form.setAttribute("aria-label", "Python example");
        const originalCode = (
            example.getAttribute("data-python-code") ?? source.textContent
        ).trimEnd();
        const prelude = example.getAttribute("data-python-prelude") || undefined;
        const controls = document.createElement("div");
        controls.className = "python-example-controls";
        const run = document.createElement("button");
        run.type = "submit";
        run.textContent = "Run";
        run.title = "Run example (Ctrl/Cmd+Enter)";
        const reset = document.createElement("button");
        reset.type = "button";
        reset.textContent = "Reset";
        reset.hidden = true;
        const submitFromEditor = () => {
            form.requestSubmit();
            return true;
        };
        const editor = new EditorView({
            doc: originalCode,
            extensions: [
                python(),
                indentUnit.of("    "),
                history(),
                keymap.of([
                    { key: "Mod-Enter", run: submitFromEditor },
                    { key: "Shift-Enter", run: submitFromEditor },
                    ...defaultKeymap,
                    ...historyKeymap,
                ]),
                syntaxHighlighting(highlighting),
                EditorView.lineWrapping,
                EditorView.contentAttributes.of({
                    "aria-label": "Python code",
                    autocapitalize: "off",
                    spellcheck: "false",
                }),
                EditorView.domEventHandlers({
                    focus: () => {
                        warmupWorker();
                    },
                }),
                EditorView.updateListener.of((update) => {
                    if (update.docChanged) {
                        reset.hidden =
                            update.state.doc.toString() === originalCode;
                        warmupWorker();
                    }
                }),
            ],
            parent: form,
        });
        run.addEventListener("pointerenter", warmupWorker, { once: true });
        run.addEventListener("focus", warmupWorker, { once: true });
        controls.append(run, reset);
        const status = document.createElement("p");
        status.setAttribute("role", "status");
        status.textContent = example.hasAttribute("data-python-intro")
            ? workerReady
                ? "Runs locally in your browser."
                : "Runs locally in your browser. Python downloads on first run."
            : "";
        status.hidden = !status.textContent;
        const toolbar = document.createElement("div");
        toolbar.className = "python-example-toolbar";
        toolbar.append(controls, status);
        const output = document.createElement("pre");
        output.setAttribute("aria-label", "Python output");
        const initialOutput = (
            example.getAttribute("data-python-output") ??
            [...example.querySelectorAll("pre")]
                .filter((block) => !block.contains(source))
                .map((block) => block.textContent)
                .join("\n")
        ).trimEnd();
        output.textContent = initialOutput;
        output.hidden = !initialOutput;
        let picture = document.createElement("img");
        picture.alt = "Visual output from the Python example";
        picture.hidden = true;
        const results = document.createElement("div");
        results.className = "python-example-results";
        results.append(output, picture);
        form.append(toolbar, results);
        example.replaceChildren(form);

        const finish = (message: string) => {
            status.textContent = message;
            status.hidden = !message;
            running = undefined;
            run.textContent = "Run";
            if (
                !output.classList.contains("python-example-stale") ||
                !picture.classList.contains("python-example-stale")
            ) {
                if (output.classList.contains("python-example-stale"))
                    output.hidden = true;
                if (picture.classList.contains("python-example-stale"))
                    picture.hidden = true;
            }
            results.removeAttribute("aria-busy");
            results.style.minHeight = "";
            output.classList.remove("python-example-stale");
            picture.classList.remove("python-example-stale");
        };
        active.set(example, () => {
            if (running?.element === example) stopExecution();
            editor.destroy();
        });
        const appendOutput = (text: string) => {
            output.append(`${output.hidden ? "" : "\n"}${text}`);
            output.hidden = false;
        };
        reset.onclick = () => {
            if (running?.element === example) stopExecution();
            editor.dispatch({
                changes: {
                    from: 0,
                    to: editor.state.doc.length,
                    insert: originalCode,
                },
                selection: { anchor: 0 },
            });
            output.textContent = initialOutput;
            output.hidden = !initialOutput;
            picture.hidden = true;
            picture.removeAttribute("src");
            status.textContent = "Example reset.";
            status.hidden = false;
            // Reset disappears. Keep focus in the toolbar without reopening the keyboard.
            run.focus({ preventScroll: true });
        };
        form.onsubmit = (event) => {
            event.preventDefault();
            if (running?.element === example) {
                stopExecution();
                return;
            }
            if (running) stopExecution("Stopped to run another example.");
            const code = editor.state.doc.toString();
            let hasOutput = false;
            let rendering: Promise<boolean> | undefined;
            const execution = {
                element: example,
                finish,
                receive: (data: PythonResponse) => {
                    switch (data.type) {
                        case "ready":
                            break;
                        case "status":
                            status.textContent = data.text;
                            break;
                        case "output":
                            if (!hasOutput) {
                                output.textContent = "";
                                output.hidden = true;
                                output.classList.remove("python-example-stale");
                                hasOutput = true;
                            }
                            appendOutput(data.text);
                            break;
                        case "svg":
                            {
                                const next = new Image();
                                next.alt = picture.alt;
                                next.src = `data:image/svg+xml;charset=utf-8,${encodeURIComponent(data.text)}`;
                                rendering = next.decode().then(
                                    () => {
                                        if (running === execution) {
                                            picture.replaceWith(next);
                                            picture = next;
                                        }
                                        return true;
                                    },
                                    () => false,
                                );
                            }
                            break;
                        case "done":
                            void Promise.resolve(rendering).then((decoded) => {
                                if (running !== execution) return;
                                if (decoded === false) {
                                    picture.hidden = true;
                                    finish(
                                        "The visual output could not be displayed. Run to retry.",
                                    );
                                    return;
                                }
                                if (!hasOutput) {
                                    output.textContent = "";
                                    output.hidden = true;
                                }
                                if (!rendering) picture.hidden = true;
                                finish("Finished.");
                            });
                            break;
                        case "error":
                            if (!hasOutput) {
                                output.textContent = "";
                                output.hidden = true;
                            }
                            picture.hidden = true;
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
            output.classList.add("python-example-stale");
            picture.classList.add("python-example-stale");
            status.textContent = workerReady ? "Running…" : "Loading Python…";
            status.hidden = false;
            try {
                ensureWorker().postMessage({
                    type: "run",
                    code,
                    ...(prelude ? { prelude } : {}),
                } satisfies PythonRequest);
            } catch (error) {
                stopExecution(
                    `${error instanceof Error ? error.message : String(error)}. Run to retry.`,
                );
            }
        };
    }

    function enhance() {
        observer?.disconnect();
        observer = undefined;
        for (const [example, dispose] of active) {
            if (!example.isConnected) {
                dispose();
                active.delete(example);
            }
        }
        const headings = [
            ...document.querySelectorAll("article :is(h1, h2, h3, h4, h5, h6)[id]"),
        ];
        const examples = [...document.querySelectorAll("[data-python-example]")].filter(
            (example) => !example.querySelector("form"),
        );
        if (!examples.length) return;
        if (typeof IntersectionObserver === "undefined") {
            for (const example of examples) mountExample(example, headings);
            return;
        }
        observer = new IntersectionObserver(
            (entries, current) => {
                for (const entry of entries) {
                    if (!entry.isIntersecting) continue;
                    current.unobserve(entry.target);
                    mountExample(entry.target, headings);
                }
            },
            { rootMargin: "300px 0px" },
        );
        for (const example of examples) observer.observe(example);
    }

    if (typeof document$ !== "undefined") document$.subscribe(enhance);
    else enhance();
})();
