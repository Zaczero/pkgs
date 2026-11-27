/** Messages exchanged by the Python example editor and its dedicated worker. */
export type PythonRequest =
    | { type: "warmup" }
    | { type: "run"; code: string; prelude?: string };

/** Completion has no text payload; all other responses carry displayable text. */
export type PythonResponse =
    | { type: "ready" }
    | { type: "status"; text: string }
    | { type: "output"; text: string }
    | { type: "svg"; text: string }
    | { type: "error"; text: string }
    | { type: "done" };
