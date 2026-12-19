/** Compile only the site's published, trusted examples; never cache visitor programs. */
import { createHash } from "node:crypto";
import { availableParallelism } from "node:os";
import { makeCompiler, type CompileInput, type CompileResult } from "../playground/compile.ts";
import { decodeAssembly, type Target } from "../playground/assembly.ts";
import { generateNotices } from "../playground/generate-notices.ts";
import { notices } from "../playground/notices.ts";
import { assemblyTargets } from "../playground/wire.ts";
import { examples } from "../playground/examples.ts";
import { readConfig } from "../playground/server.ts";
import type { Release } from "./release.ts";

type Asset = { url: string; build: Omit<CompileResult, "wasm" | "asm"> };
type Builds = Partial<Record<CompileInput["opt"], Asset>>;
export interface Example {
  source: string;
  audio?: boolean;
  builds?: Partial<Record<"run" | Target, Builds>>;
}
export interface Entry {
  id: string;
  title: string;
  preview?: string;
  example?: Example;
  url?: string;
}

export function artifactPath(release: Release, input: CompileInput, bytes: Uint8Array) {
  const key = createHash("sha256").update(JSON.stringify([release.sha256, input])).update(bytes).digest("hex");
  return `assets/${key}.${input.mode === "asm" ? "asm.json" : "wasm"}`;
}

export async function prebuild(release: Release) {
  if (!process.env.JAI_BIN || !await Bun.file(process.env.JAI_BIN).exists()) {
    throw Error(`Set JAI_BIN to bin/jai from the RJAI ${release.version} archive before building the site`);
  }
  const config = readConfig();
  // Vite bundles its config in a temporary directory. Resolve sibling license
  // files relative to the web project, not the location of that bundle.
  if (await generateNotices(config.modulesDir, process.cwd()) !== notices) {
    throw Error("Stale Playground notices: regenerate with bun ../playground/generate-notices.ts /path/to/sdk/modules");
  }
  const compiler = await makeCompiler(config, "trusted-site-examples");
  if (compiler.compilerVersion.split(",")[0] !== `RJAI ${release.version}`) {
    throw Error(`Expected RJAI ${release.version} from release.json; got ${compiler.compilerVersion}`);
  }
  return buildExamples(release, compiler.compile, Math.min(config.maxConcurrency, availableParallelism()));
}

type Compile = Awaited<ReturnType<typeof makeCompiler>>["compile"];

/** Each compile owns a fresh sandbox. Publish results in source order, not finish order. */
export async function buildExamples(release: Release, compile: Compile, concurrency: number) {
  if (!Number.isSafeInteger(concurrency) || concurrency < 1) throw Error("Expected a positive build concurrency");
  const modes = ["debug", "release"] as const;
  const variants = ["run", ...assemblyTargets] as const;
  const jobs = examples.flatMap(({ id, source }) => variants.flatMap(variant => modes.map(opt => {
    const input: CompileInput = variant === "run" ? { mode: "run", source, opt } : { mode: "asm", target: variant, source, opt };
    return { id, input };
  })));
  async function buildOne({ id, input }: typeof jobs[number]) {
    const { result } = await compile(input);
    const { wasm, asm, ...build } = result;
    const bytes = input.mode === "asm" ? asm : wasm;
    if (!result.ok || !bytes || result.stderr || result.diagnostics.length) {
      const hint = input.mode === "asm" ? " (requires jai inspect asm --jsonl-v1)" : "";
      throw Error(`${id} (${input.target ?? input.mode}, ${input.opt}) failed to build cleanly${hint}: ${result.stderr} ${JSON.stringify(result.diagnostics)}`);
    }
    if (input.mode === "asm") {
      const { functions } = decodeAssembly(bytes, input.target, input.source);
      if (!functions.some(fn => fn.lines.some(([line]) => line))) throw Error(`${id}: no source locations in ${input.target} ${input.opt}`);
    }
    return { input, bytes, build };
  }

  const results: Awaited<ReturnType<typeof buildOne>>[] = [];
  let next = 0;
  let failure: { index: number; cause: unknown } | undefined;
  async function worker() {
    while (next < jobs.length) {
      const index = next++;
      try {
        results[index] = await buildOne(jobs[index]);
      } catch (cause) {
        // Stop admission, but let in-flight jobs clean up before reporting the first failure.
        next = jobs.length;
        if (!failure || index < failure.index) failure = { index, cause };
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, jobs.length) }, worker));
  if (failure) throw failure.cause;

  const manifest: Entry[] = [];
  const files = [];
  let current = 0;
  for (const { id, title, source } of examples) {
    const builds: NonNullable<Example["builds"]> = {};
    const example: Example = { source, builds };
    for (const variant of variants) {
      const assets: Builds = {};
      for (const opt of modes) {
        const { input, bytes, build } = results[current++];
        const fileName = artifactPath(release, input, bytes);
        // A Wasm import always includes its name verbatim. False positives only open audio early.
        if (input.mode === "run" && Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).includes("play_note")) example.audio = true;
        assets[opt] = { url: `./${fileName}`, build };
        files.push({ type: "asset" as const, fileName, source: bytes });
      }
      builds[variant] = assets;
    }
    if (!manifest.length) manifest.push({ id, title, example });
    else {
      const json = JSON.stringify(example);
      const fileName = `assets/${id}-${createHash("sha256").update(json).digest("hex")}.json`;
      files.push({ type: "asset" as const, fileName, source: json });
      manifest.push({ id, title, url: `./${fileName}` });
    }
  }
  return { manifest, files };
}
