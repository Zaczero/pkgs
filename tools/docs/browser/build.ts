import { mkdir, unlink } from "node:fs/promises";
import { basename, dirname, join, relative, resolve } from "node:path";
import { finalizeAssets } from "./assets";

type Configuration = {
    site: string;
    siteURL: string;
    fonts?: boolean;
    stylesheets?: Record<string, string>;
    python?: {
        wheels: string[];
        packages: string[];
        optionalPackages?: string[];
        importHints?: Record<string, string>;
    };
};
type Package = {
    file_name: string;
    sha256: string;
    depends: string[];
};

const config: Configuration = JSON.parse(Bun.argv[2]);
const destination = resolve(config.site);
for (const name of config.python ? ["pyodide", "cpython"] : []) {
    await Bun.write(
        join(destination, "assets/licenses", `${name}.txt`),
        Bun.file(join(import.meta.dir, "licenses", `${name}.txt`)),
    );
}
for (const name of config.fonts ? ["inter", "jetbrains-mono"] : []) {
    await Bun.write(
        join(destination, "assets/licenses", `${name}.txt`),
        Bun.file(
            resolve(
                import.meta.dir,
                "../../../node_modules/@fontsource-variable",
                name,
                "LICENSE",
            ),
        ),
    );
}
if (config.python) {
    const root = resolve(import.meta.dir, "../../..");
    const manifest = await Bun.file(join(root, "package.json")).json();
    const packages = new Set(
        Object.keys(manifest.devDependencies).filter(
            (name) => name.startsWith("@codemirror/") || name.startsWith("@lezer/"),
        ),
    );
    const notices: string[] = [];
    for (const name of packages) {
        const directory = join(root, "node_modules", name);
        const metadata = await Bun.file(join(directory, "package.json")).json();
        notices.push(
            `${name} ${metadata.version}\n\n${await Bun.file(join(directory, "LICENSE")).text()}`,
        );
        for (const dependency of Object.keys(metadata.dependencies ?? {}))
            packages.add(dependency);
    }
    await Bun.write(
        join(destination, "assets/licenses/python-editor.txt"),
        notices.join("\n\n"),
    );
}

async function publish(outputs: Bun.BuildArtifact[]) {
    const renamed = new Map<string, string>();
    const ordered = [
        ...outputs.filter((output) => !/\.(js|css)$/.test(output.path)),
        ...outputs.filter((output) => /\.(js|css)$/.test(output.path)),
    ];
    for (const output of ordered) {
        let bytes = new Uint8Array(await output.arrayBuffer());
        if (/\.(js|css)$/.test(output.path)) {
            let text = new TextDecoder().decode(bytes);
            for (const [original, target] of renamed)
                text = text.replaceAll(original, target);
            bytes = new TextEncoder().encode(text);
        }
        const digest = new Bun.CryptoHasher("sha256")
            .update(bytes)
            .digest("hex")
            .slice(0, 16);
        const name = basename(output.path).replace(/\.[^.]+(\.[^.]+)$/, `.${digest}$1`);
        await Bun.write(join(dirname(output.path), name), bytes);
        if (basename(output.path) !== name) await unlink(output.path);
        renamed.set(basename(output.path), name);
    }
    return renamed;
}
async function stagePython(config: NonNullable<Configuration["python"]>) {
    const pyodideRoot = resolve(import.meta.dir, "../../../node_modules/pyodide");
    const { version } = await Bun.file(join(pyodideRoot, "package.json")).json();
    const lock: { packages: Record<string, Package> } = await Bun.file(
        join(pyodideRoot, "pyodide-lock.json"),
    ).json();

    const selected = new Set<string>();
    function include(name: string) {
        if (selected.has(name)) return;
        const entry = lock.packages[name];
        if (!entry) throw new Error(`Unknown Pyodide package: ${name}`);
        selected.add(name);
        for (const dependency of entry.depends) include(dependency);
    }
    for (const name of [...config.packages, ...(config.optionalPackages ?? [])])
        include(name);

    const cache = resolve(
        import.meta.dir,
        "../../../node_modules/.cache/pyodide",
        version,
    );
    await mkdir(cache, { recursive: true });
    const entries = await Promise.all(
        [...selected].map(async (name) => {
            const entry = lock.packages[name];
            const cached = Bun.file(join(cache, entry.file_name));
            let bytes: ArrayBuffer;
            if (await cached.exists()) {
                bytes = await cached.arrayBuffer();
            } else {
                const response = await fetch(
                    `https://cdn.jsdelivr.net/pyodide/v${version}/full/${entry.file_name}`,
                );
                if (!response.ok)
                    throw new Error(`Downloading ${name}: HTTP ${response.status}`);
                bytes = await response.arrayBuffer();
            }
            const digest = new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
            if (digest !== entry.sha256)
                throw new Error(`Invalid Pyodide package digest: ${name}`);
            await Bun.write(cached, bytes);
            const path = `assets/python/${digest}/${entry.file_name}`;
            await Bun.write(join(destination, path), bytes);
            return [
                name,
                { ...entry, file_name: `../${digest}/${entry.file_name}` },
            ] as const;
        }),
    );
    lock.packages = Object.fromEntries(entries);
    const manifest = JSON.stringify(lock);
    const runtimeFiles = [
        "pyodide.mjs",
        "pyodide.asm.mjs",
        "pyodide.asm.wasm",
        "python_stdlib.zip",
    ];
    const runtimeHash = new Bun.CryptoHasher("sha256");
    for (const file of runtimeFiles) {
        runtimeHash
            .update(file)
            .update(await Bun.file(join(pyodideRoot, file)).arrayBuffer());
    }
    runtimeHash.update("pyodide-lock.json").update(manifest);
    const runtimePath = `assets/python/${runtimeHash.digest("hex")}`;
    for (const file of runtimeFiles) {
        await Bun.write(
            join(destination, runtimePath, file),
            Bun.file(join(pyodideRoot, file)),
        );
    }
    await Bun.write(join(destination, runtimePath, "pyodide-lock.json"), manifest);
    const packages = [...config.packages];

    for (const wheel of config.wheels) {
        const bytes = await Bun.file(wheel).arrayBuffer();
        const digest = new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
        await Bun.write(
            join(destination, `assets/python/${digest}/${basename(wheel)}`),
            bytes,
        );
        packages.push(`../python/${digest}/${basename(wheel)}`);
    }
    return { runtime: `../python/${basename(runtimePath)}/`, packages };
}

const sharedDirectory = join(destination, "assets/shared");
const naming = { entry: "[name].[hash].[ext]", asset: "[name].[hash].[ext]" };
let workerPath: string | undefined;
let editorPath: string | undefined;
if (config.python) {
    const python = await stagePython(config.python);
    // Both modules are loaded by URL, not static imports of the page controller.
    const modules = await Bun.build({
        entrypoints: [
            join(import.meta.dir, "python-worker.ts"),
            join(import.meta.dir, "python-editor.ts"),
        ],
        outdir: sharedDirectory,
        target: "browser",
        minify: true,
        naming,
        define: {
            PYTHON_RUNTIME_URL: JSON.stringify(python.runtime),
            PYTHON_PACKAGE_URLS: JSON.stringify(python.packages),
            PYTHON_IMPORT_HINTS: JSON.stringify(config.python.importHints ?? {}),
        },
        plugins: [
            {
                name: "self-hosted-python",
                setup(build) {
                    build.onResolve({ filter: /^pyodide$/ }, () => ({
                        path: `${python.runtime}pyodide.mjs`,
                        external: true,
                    }));
                },
            },
        ],
    });
    if (!modules.success)
        throw new AggregateError(modules.logs, "Python example build failed");
    const published = await publish(modules.outputs);
    for (const [name, path] of published) {
        if (name.startsWith("python-worker.")) workerPath = path;
        if (name.startsWith("python-editor.")) editorPath = path;
    }
    if (!workerPath || !editorPath) throw new Error("Missing Python example module");
}

const result = await Bun.build({
    loader: { ".woff2": "file" },
    entrypoints: [
        join(import.meta.dir, "common.ts"),
        join(import.meta.dir, "common.css"),
        ...Object.values(config.stylesheets ?? {}),
        ...(config.python
            ? [
                  join(import.meta.dir, "python-examples.ts"),
                  join(import.meta.dir, "python-examples.css"),
              ]
            : []),
    ],
    outdir: sharedDirectory,
    target: "browser",
    minify: true,
    naming,
    define: {
        PYTHON_WORKER_URL: JSON.stringify(workerPath ?? ""),
        PYTHON_EDITOR_URL: JSON.stringify(editorPath ?? ""),
    },
});
if (!result.success)
    throw new AggregateError(result.logs, "Browser asset build failed");

const mapping: Record<string, string> = {};
let fontHead = "";
if (config.fonts) {
    const fontRoot = resolve(
        import.meta.dir,
        "../../../node_modules/@fontsource-variable",
    );
    const fontSpecs = [
        {
            family: "Inter Variable",
            pkg: "inter",
            file: "inter-latin-wght-normal.woff2",
            range: "U+0000-00FF,U+0131,U+0152-0153,U+02BB-02BC,U+02C6,U+02DA,U+02DC,U+0304,U+0308,U+0329,U+2000-206F,U+20AC,U+2122,U+2191,U+2193,U+2212,U+2215,U+FEFF,U+FFFD",
        },
        {
            family: "Inter Variable",
            pkg: "inter",
            file: "inter-latin-ext-wght-normal.woff2",
            range: "U+0100-02BA,U+02BD-02C5,U+02C7-02CC,U+02CE-02D7,U+02DD-02FF,U+0304,U+0308,U+0329,U+1D00-1DBF,U+1E00-1E9F,U+1EF2-1EFF,U+2020,U+20A0-20AB,U+20AD-20C0,U+2113,U+2C60-2C7F,U+A720-A7FF",
        },
        {
            family: "JetBrains Mono Variable",
            pkg: "jetbrains-mono",
            file: "jetbrains-mono-latin-wght-normal.woff2",
            range: "U+0000-00FF,U+0131,U+0152-0153,U+02BB-02BC,U+02C6,U+02DA,U+02DC,U+0304,U+0308,U+0329,U+2000-206F,U+20AC,U+2122,U+2191,U+2193,U+2212,U+2215,U+FEFF,U+FFFD",
        },
        {
            family: "JetBrains Mono Variable",
            pkg: "jetbrains-mono",
            file: "jetbrains-mono-latin-ext-wght-normal.woff2",
            range: "U+0100-02BA,U+02BD-02C5,U+02C7-02CC,U+02CE-02D7,U+02DD-02FF,U+0304,U+0308,U+0329,U+1D00-1DBF,U+1E00-1E9F,U+1EF2-1EFF,U+2020,U+20A0-20AB,U+20AD-20C0,U+2113,U+2C60-2C7F,U+A720-A7FF",
        },
    ];
    await mkdir(sharedDirectory, { recursive: true });
    const rules: string[] = [];
    for (const spec of fontSpecs) {
        const bytes = await Bun.file(
            join(fontRoot, spec.pkg, "files", spec.file),
        ).arrayBuffer();
        const digest = new Bun.CryptoHasher("sha256")
            .update(bytes)
            .digest("hex")
            .slice(0, 16);
        const hashed = spec.file.replace(/\.woff2$/, `.${digest}.woff2`);
        await Bun.write(join(sharedDirectory, hashed), bytes);
        // Discover the fonts with the document, without waiting for another stylesheet.
        const url = new URL(`assets/shared/${hashed}`, config.siteURL).pathname;
        if (spec.file === "inter-latin-wght-normal.woff2") {
            fontHead = `<link rel="preload" as="font" type="font/woff2" crossorigin fetchpriority="low" href="${url}">`;
        }
        rules.push(
            `@font-face{font-family:"${spec.family}";font-style:normal;font-display:optional;font-weight:100 900;src:url("${url}") format("woff2-variations");unicode-range:${spec.range}}`,
        );
    }
    rules.push(
        ':root{--md-text-font:"Inter Variable",system-ui,sans-serif;--md-code-font:"JetBrains Mono Variable",ui-monospace,monospace}',
    );
    fontHead += `<style>${rules.join("")}</style>`;
}
const published = await publish(result.outputs);
for (const output of result.outputs.filter(
    (output) => output.kind === "entry-point" || output.loader === "css",
)) {
    const name = basename(output.path).replace(/\.[^.]+\.(js|css)$/, ".$1");
    const authored = Object.entries(config.stylesheets ?? {}).find(
        ([, path]) => basename(path) === name,
    );
    mapping[authored?.[0] ?? `assets/shared/${name}`] = relative(
        destination,
        join(dirname(output.path), published.get(basename(output.path))!),
    );
}
await finalizeAssets(
    destination,
    config.siteURL,
    mapping,
    Object.keys(config.stylesheets ?? {}),
    fontHead,
);
