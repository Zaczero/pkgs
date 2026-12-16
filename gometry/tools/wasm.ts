import { mkdir, mkdtemp, rename, rm } from "node:fs/promises";
import { join, resolve } from "node:path";

const root = resolve(import.meta.dir, "..");
const repository = resolve(root, "..");
const output = join(root, "dist/wasm");
const cargoTarget = resolve(
    root,
    process.env.CARGO_TARGET_DIR ?? join(repository, "target-pyodide"),
);
const { version } = await Bun.file(
    join(repository, "node_modules/pyodide/package.json"),
).json();

/** SQLite callbacks can be imported as globals, not just as functions. */
async function checkPrivateSQLite(wheel: string) {
    const image = Bun.spawn(
        [
            "python",
            "-Ic",
            [
                "import sys, zipfile",
                "with zipfile.ZipFile(sys.argv[1]) as wheel:",
                "    lib, = (n for n in wheel.namelist() if n.startswith('gometry/_lib.') and n.endswith('.so'))",
                "    sys.stdout.buffer.write(wheel.read(lib))",
            ].join("\n"),
            wheel,
        ],
        { stdout: "pipe", stderr: "inherit" },
    );
    const bytes = await new Response(image.stdout).arrayBuffer();
    if (await image.exited) throw new Error("Cannot inspect WebAssembly wheel");
    const module = new WebAssembly.Module(bytes);
    const shared = [
        ...WebAssembly.Module.imports(module),
        ...WebAssembly.Module.exports(module),
    ].find(({ name }) => name.startsWith("sqlite3_"));
    if (shared) throw new Error(`Bundled SQLite symbol is not private: ${shared.name}`);
}

const identity = Bun.spawn(
    [
        "python",
        "-c",
        [
            "import json,sys",
            "from pathlib import Path",
            "sys.path.insert(0,'tools')",
            "from artifact_content import python_member_hashes,source_input_digests",
            "print(json.dumps([source_input_digests(),python_member_hashes(Path('python/gometry'))],sort_keys=True))",
        ].join(";"),
    ],
    { cwd: root, stdout: "pipe", stderr: "inherit" },
);
const source = await new Response(identity.stdout).text();
if (await identity.exited)
    throw new Error("Could not identify WebAssembly source inputs");
const hash = new Bun.CryptoHasher("sha256").update(source).update(version);
const compiler = Bun.spawnSync(["rustc", "-vV"], {
    cwd: repository,
    stderr: "inherit",
});
if (compiler.exitCode) throw new Error("Could not identify WebAssembly compiler");
hash.update(compiler.stdout);
for (const file of [
    import.meta.path,
    join(root, "Cargo.toml"),
    join(root, "pyproject.toml"),
    join(repository, "Cargo.toml"),
    join(repository, "Cargo.lock"),
    join(repository, "rust-toolchain.toml"),
])
    hash.update(await Bun.file(file).arrayBuffer());
const fingerprint = hash.digest("hex");
const receipt = Bun.file(join(output, "build.json"));
if (await receipt.exists()) {
    const previous = await receipt.json();
    const wheel = Bun.file(join(output, previous.wheel));
    if (
        previous.source === fingerprint &&
        (await wheel.exists()) &&
        new Bun.CryptoHasher("sha256")
            .update(await wheel.arrayBuffer())
            .digest("hex") === previous.sha256
    ) {
        console.log(JSON.stringify({ wheels: [wheel.name] }));
        process.exit(0);
    }
}

await mkdir(output, { recursive: true });
const staging = await mkdtemp(join(root, "dist/wasm-build-"));
const tool = [
    "uv",
    "tool",
    "run",
    "--python",
    "3.14",
    "--from",
    "pyodide-cli==0.5.0",
    "--with",
    "pyodide-build==0.39.1",
    "--with",
    "maturin==1.15.0",
    "pyodide",
];
try {
    for (const arguments_ of [
        ["xbuildenv", "install", version],
        [
            "build",
            root,
            "--no-isolation",
            "-C",
            "build-args=--profile release-dist",
            "--outdir",
            staging,
        ],
    ]) {
        const child = Bun.spawn([...tool, ...arguments_], {
            cwd: root,
            env: {
                ...process.env,
                PYTHONPATH: undefined,
                CARGO_UNSTABLE_BUILD_STD: "std,panic_abort",
                CARGO_TARGET_DIR: cargoTarget,
                CARGO_BUILD_BUILD_DIR: process.env.CARGO_BUILD_BUILD_DIR
                    ? resolve(root, process.env.CARGO_BUILD_BUILD_DIR)
                    : undefined,
                EM_FROZEN_CACHE: "1",
                // Pyodide also embeds SQLite. PROJ's callbacks must resolve to
                // the same SQLite instance that created its database handles.
                LIBSQLITE3_FLAGS: 'SQLITE_API=__attribute__((visibility("hidden")))',
            },
            stdout: Bun.stderr,
            stderr: "inherit",
        });
        if (await child.exited)
            throw new Error(`WebAssembly build failed: ${arguments_[0]}`);
    }
    const wheels = [...new Bun.Glob("*.whl").scanSync({ cwd: staging })];
    if (wheels.length !== 1)
        throw new Error("The WebAssembly build must produce one wheel");
    const wheel = wheels[0];
    await checkPrivateSQLite(join(staging, wheel));
    const sha256 = new Bun.CryptoHasher("sha256")
        .update(await Bun.file(join(staging, wheel)).arrayBuffer())
        .digest("hex");
    const artifact = join(sha256, wheel);
    await mkdir(join(output, sha256), { recursive: true });
    // A concurrent publisher at this path can only publish the same wheel bytes.
    await rename(join(staging, wheel), join(output, artifact));
    await Bun.write(
        join(staging, "build.json"),
        JSON.stringify({
            source: fingerprint,
            wheel: artifact,
            sha256,
        }),
    );
    await rename(join(staging, "build.json"), join(output, "build.json"));
    console.log(JSON.stringify({ wheels: [join(output, artifact)] }));
} finally {
    await rm(staging, { recursive: true, force: true });
}
