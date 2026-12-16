/** Messages exchanged by the Python example editor and its dedicated worker. */
export type PythonRequest = {
    code: string;
    prelude?: string;
    mode: "script" | "cell" | "console";
};

/** A load error needs a fresh worker; a Python error does not. */
export type PythonResponse =
    | { type: "ready" }
    /** Request a fresh interpreter before any part of this example has run. */
    | { type: "restart" }
    | { type: "status"; text: string }
    | { type: "output"; text: string }
    | { type: "svg"; text: string }
    | { type: "load-error"; text: string }
    | { type: "error"; text: string }
    | { type: "done" };
