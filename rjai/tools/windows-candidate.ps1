#Requires -Version 7.4
# Run from the CI checkout root with ARCH=x64 or arm64. PowerShell 7.4+
# preserves raw bytes in the tar pipeline and in Cargo JSON redirection.
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$arch = $env:ARCH
switch -CaseSensitive ($arch) {
    'arm64' {
        $triple = 'aarch64-pc-windows-msvc'
        $vsArch = 'arm64'
        $machine = 0xaa64
        $digest = '2e4f02678e1c895e9fcc86b2da544fb35b3622d8b2dc46a591b54980ed462d7b'
    }
    'x64' {
        $triple = 'x86_64-pc-windows-msvc'
        $vsArch = 'amd64'
        $machine = 0x8664
        $digest = '525654af41500b4ead89a02f1657d23fc1351ffb3950a936155fd19bf77c5322'
    }
    default { throw "Unsupported Windows architecture: $arch" }
}
if (!$IsWindows -or [Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString() -ne $arch) {
    throw "Expected native Windows $arch"
}
if ((git rev-parse HEAD) -cne $env:GITHUB_SHA) { throw 'Unexpected source revision' }

# An x64 executable can run on ARM64 Windows. Check PE machine types, not
# just whether a tool or the newly compiled consumer can print a version.
function Assert-NativeImage([string]$Path) {
    $reader = [IO.BinaryReader]::new([IO.File]::OpenRead($Path))
    try {
        $reader.BaseStream.Position = 0x3c
        $reader.BaseStream.Position = $reader.ReadUInt32()
        if ($reader.ReadUInt32() -ne 0x4550 -or $reader.ReadUInt16() -ne $machine) {
            throw "Expected $arch PE image: $Path"
        }
    } finally { $reader.Dispose() }
}

$vs = & "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe" -latest -products * -property installationPath
if (!$vs) { throw 'Missing Visual Studio' }
# Pass the architecture to VsDevCmd as in LLVM's native Windows build. Some
# Launch-VsDevShell versions only accept x86 and amd64 for -HostArch.
Import-Module "$vs\Common7\Tools\Microsoft.VisualStudio.DevShell.dll"
Enter-VsDevShell -VsInstallPath $vs -DevCmdArguments "-arch=$vsArch" -SkipAutomaticLocation
if ($env:VSCMD_ARG_TGT_ARCH -ne $arch) { throw "Expected $arch MSVC developer environment" }
Get-Command cl.exe, link.exe, lib.exe, rc.exe, python.exe, ninja.exe, cmake.exe, zstd.exe
$handoff = Join-Path $PWD candidate
$work = (New-Item -ItemType Directory -Path "$env:RUNNER_TEMP\rjai").FullName
Push-Location $work
try {
    New-Item -ItemType Directory -Path src, out, consumer, llvm | Out-Null
    # Keep compiler, sources, dependencies and build products outside user homes.
    git -C $env:GITHUB_WORKSPACE -c core.autocrlf=false archive --format=tar "--output=$work\src.tar" HEAD:rjai
    tar.exe -xf src.tar -C src
    Remove-Item src.tar
    $package = "clang+llvm-23.1.7-$triple"
    curl.exe -fsSL --retry 3 "https://github.com/llvm/llvm-project/releases/download/llvmorg-23.1.7/$package.tar.zst" -o llvm.tar.zst
    if ((Get-FileHash llvm.tar.zst).Hash -ne $digest) { throw 'LLVM archive SHA-256 mismatch' }
    zstd.exe -dc --long=30 llvm.tar.zst | tar.exe -xf - -C llvm --strip-components=1 "$package/bin" "$package/lib/clang"
    Remove-Item llvm.tar.zst
    $bin = "$work\llvm\bin"
    foreach ($file in 'LLVM-C.dll','libclang.dll','clang.exe','clang-cl.exe','llvm-lib.exe','lld-link.exe','llvm-ar.exe') {
        Assert-NativeImage "$bin\$file"
    }
    $sdkPath = "$bin;$env:PATH"
    $env:PATH = $sdkPath
    clang.exe --version
    lld-link.exe --version

    $env:TEMP = $env:TMP = $work
    $env:RUSTUP_HOME = "$work\rustup"
    $env:CARGO_HOME = "$work\cargo"
    $env:RUSTUP_TOOLCHAIN = "nightly-2026-12-15-$triple"
    rustup toolchain install $env:RUSTUP_TOOLCHAIN --profile minimal --component 'rust-src' --no-self-update
    $env:PATH = "$(Split-Path (rustup which rustc));$sdkPath"
    rustc -vV
    cargo -vV
    if ((rustc -vV) -notcontains "host: $triple") { throw 'Expected a native Rust toolchain' }
    $env:CARGO_BUILD_JOBS = '2'
    $env:CARGO_INCREMENTAL = '0'
    $env:PYTHONDONTWRITEBYTECODE = '1'
    $env:PYTHONUTF8 = '1'
    $env:JAI_CLANG = "$bin\clang.exe"
    $env:JAI_LIBLLVM = "$bin\LLVM-C.dll"
    $env:LIBCLANG_PATH = "$bin\libclang.dll"
    $cc = $triple.Replace('-', '_')
    Set-Item "Env:CC_$cc" "$bin\clang-cl.exe"
    Set-Item "Env:CFLAGS_$cc" "/clang:-ffile-prefix-map=$work=C:\rjai"
    Set-Location src
    python tools/setup_source.py --wasm64
    $env:CARGO_BUILD_SBOM = 'true'
    $env:RUSTFLAGS = "--remap-path-prefix=$work=C:\rjai -C link-arg=/PDBALTPATH:%_PDB%"
    if ($arch -eq 'x64') { $env:RUSTFLAGS += ' -C target-cpu=x86-64' }
    cargo build -Zsbom --locked --release -p jai_driver -p jai_packaging --bin jai --bin stage-dist `
        --message-format=json-render-diagnostics > "$work\build.jsonl"
    python tools/stage_desktop.py "$work\build.jsonl" "$work\out"
    $name = python tools/release_name.py --archive --host "windows-$arch"
    $release = python tools/release_name.py
    $version = (Get-Content VERSION -Raw).Trim()
    $archive = "$work\out\$name"
    $hash = (Get-FileHash $archive).Hash.ToLowerInvariant()
    Copy-Item crates/jai_driver/tests/hello.jai ../consumer/hello.jai
    Copy-Item crates/jai_native_providers/tests/fixtures/use_bundled.jai ../consumer
    Copy-Item modules/freetype/tests/accept.jai, modules/freetype/tests/aliases.jai, modules/ImGui/tests/target_binding.jai ../consumer

    # Use only the relocated ZIP, host SDK and external LLVM, before setup.cmd.
    Set-Location ../consumer
    $env:PYTHONPATH = $PSScriptRoot
    Remove-Item Env:JAI_CLANG, Env:JAI_LIBLLVM, Env:LIBCLANG_PATH, "Env:CC_$cc", "Env:CFLAGS_$cc"
    Remove-Item -Recurse -Force ../src, "../out/$release"
    [IO.Compression.ZipFile]::ExtractToDirectory($archive, $PWD.Path)
    $prefix = "$PWD\Jai 雪"
    Move-Item $release $prefix
    $env:PATH = "$prefix\bin;$sdkPath"
    $jai = "$prefix\bin\jai.exe"
    Assert-NativeImage $jai
    if (!(Test-Path "$prefix\lib\jai\external-llvm") -or (Test-Path "$prefix\bin\lld.exe") -or (Test-Path "$prefix\bin\llvm-ar.exe")) {
        throw 'Expected external LLVM installation'
    }
    if (((& $jai --version) -join "`n") -cne "RJAI $version") { throw 'Wrong compiler version' }
    if (((& $jai run hello.jai -q -j 1) -join "`n") -cne 'Hello, world!') { throw 'Hello failed' }
    python "$PSScriptRoot\qualify_host.py" $jai --host "windows-$arch"
    & $jai check target_binding.jai
    & $jai run use_bundled.jai -q -j 1
    & $jai build accept.jai -o freetype.exe
    Assert-NativeImage "$PWD\freetype.exe"
    .\freetype.exe
    & "$prefix\setup.cmd"
    & "$prefix\bin\lld.exe" -flavor link --version
    & "$prefix\bin\llvm-ar.exe" --version
    Remove-Item "$prefix\bin\lld.exe", "$prefix\bin\llvm-ar.exe"

    New-Item -ItemType Directory -Path $handoff | Out-Null
    python "$PSScriptRoot\desktop_metadata.py" $prefix $archive $triple $handoff
    if ((Get-FileHash "$handoff\$name").Hash -ne $hash) { throw 'Candidate changed after extraction' }
    "$hash  $name" | Set-Content -Encoding ascii "$handoff\$name.sha256"
} finally {
    Pop-Location
    Remove-Item -LiteralPath $work -Recurse -Force
}
