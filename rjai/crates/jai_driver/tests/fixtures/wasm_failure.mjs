import { readFileSync } from "node:fs";
import { runJaiWasm64 } from "../../../../playground/runtime/memory64.ts";

try {
    await runJaiWasm64(readFileSync(process.argv[2]), {
        onStdout: chunk => process.stdout.write(chunk),
        onStderr: chunk => process.stderr.write(chunk),
    });
    throw new Error("failed check returned");
} catch (error) {
    if (!(error instanceof WebAssembly.RuntimeError)) throw error;
}
