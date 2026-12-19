#!/usr/bin/env python3
"""Check staged LLD COFF/EFI linking and the exported-only Jai object path."""

from __future__ import annotations

import importlib.util
import os
import pathlib
import re
import shlex
import shutil
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1]
HARNESS_PATH = ROOT / 'tools' / 'test-staged-lld.py'
COFF_FIXTURES = ROOT / 'crates' / 'jai_driver' / 'tests' / 'fixtures'
STAGE_TIMEOUT_SECONDS = 2400
IMAGE_BASE = 0x200000
EXPECTED_MARKER = 0x12345678

COFF_SOURCE = (COFF_FIXTURES / 'coff_efi_main.jai').read_text(encoding='utf-8')
RUNTIME_SUPPORT_SOURCE = (COFF_FIXTURES / 'coff_efi_runtime_support.jai').read_text(
    encoding='utf-8'
)

C_SOURCE = """\
__declspec(dllexport) unsigned long long efi_marker = EFI_MARKER_VALUE;

__declspec(dllexport) unsigned long long EfiMain(void *loaded_image, void *system_table) {
    (void)loaded_image;
    (void)system_table;
    return efi_marker == 0x12345678ULL ? 0 : 1;
}

__declspec(dllexport) unsigned long long WrongEntry(void *loaded_image, void *system_table) {
    (void)loaded_image;
    (void)system_table;
    return 0;
}
"""


def load_harness():
    spec = importlib.util.spec_from_file_location('staged_lld_harness', HARNESS_PATH)
    if spec is None or spec.loader is None:
        raise RuntimeError(
            f'cannot load staged GNU harness helpers from {HARNESS_PATH}'
        )
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


harness = load_harness()
run = harness.run
require = harness.require


def stage_compiler_home(root: pathlib.Path) -> pathlib.Path:
    before_move = root / 'compiler-home-before-move'
    after_move = root / 'compiler-home-relocated'
    environment = os.environ.copy()
    environment.pop('JAI_LLD', None)
    result = run(
        'stage compiler home for focused COFF acceptance',
        [str(harness.STAGE_DIST), str(before_move), 'gate'],
        ROOT,
        environment,
        timeout=STAGE_TIMEOUT_SECONDS,
    )
    require(result.returncode == 0, 'stage-dist failed')
    require(
        result.stdout == f'{before_move}\n',
        f'stage-dist stdout was not one tree path: {result.stdout!r}',
    )
    require(before_move.is_dir(), 'staged compiler home is missing')
    require(not after_move.exists(), 'compiler-home relocation destination exists')
    shutil.move(str(before_move), str(after_move))
    require(not before_move.exists(), 'compiler home remained at its original path')
    require((after_move / 'bin' / 'jai').is_file(), 'staged Jai compiler is missing')
    require((after_move / 'bin' / 'lld-linux').is_file(), 'staged LLD is missing')
    return after_move


def coff_export_rva(output: str, name: str) -> int:
    rvas: list[int] = []
    for export in re.findall(r'Export\s*\{(.*?)\}', output, re.DOTALL):
        export_name = re.search(r'^\s*Name:\s*(.*?)\s*$', export, re.MULTILINE)
        if export_name is None or export_name.group(1) != name:
            continue
        rva = re.search(r'^\s*RVA:\s*(0x[0-9a-fA-F]+)\s*$', export, re.MULTILINE)
        require(rva is not None, f'COFF export {name!r} omitted its RVA')
        rvas.append(int(rva.group(1), 16))
    require(len(rvas) == 1, f'COFF image had {len(rvas)} exports named {name!r}')
    return rvas[0]


def coff_data_sections(output: str) -> list[tuple[str, int, int]]:
    sections: list[tuple[str, int, int]] = []
    for section in re.findall(r'Section\s*\{(.*?)\}', output, re.DOTALL):
        name = re.search(r'^\s*Name:\s*(\S+)', section, re.MULTILINE)
        address = re.search(
            r'^\s*VirtualAddress:\s*(0x[0-9a-fA-F]+)\s*$',
            section,
            re.MULTILINE,
        )
        size = re.search(
            r'^\s*VirtualSize:\s*(0x[0-9a-fA-F]+)\s*$',
            section,
            re.MULTILINE,
        )
        if (
            name is not None
            and name.group(1).startswith('.data')
            and address is not None
            and size is not None
        ):
            sections.append((
                name.group(1),
                int(address.group(1), 16),
                int(size.group(1), 16),
            ))
    return sections


def coff_section_for_rva(output: str, rva: int) -> str:
    sections = [
        name
        for name, address, size in coff_data_sections(output)
        if address <= rva < address + size
    ]
    require(
        len(sections) == 1,
        f'COFF marker RVA 0x{rva:X} belonged to {len(sections)} data sections',
    )
    return sections[0]


def coff_hex_dump_bytes(output: str, section: str) -> dict[int, int]:
    heading = f"Hex dump of section '{section}':"
    require(heading in output, f'llvm-readobj omitted the {section!r} data dump')
    data_dump = output.split(heading, maxsplit=1)[1]
    memory: dict[int, int] = {}
    for line in data_dump.splitlines():
        row = re.match(
            r'^\s*0x([0-9a-fA-F]+)\s+((?:[0-9a-fA-F]{8}(?:\s+|$))+)',
            line,
        )
        if row is None:
            if memory:
                break
            continue
        address = int(row.group(1), 16)
        data = bytes.fromhex(row.group(2))
        memory.update((address + offset, byte) for offset, byte in enumerate(data))
    require(memory, f'llvm-readobj returned no bytes for {section!r}')
    return memory


def validate_efi_image(output: str, expected_marker: int) -> None:
    for expected in (
        'IMAGE_FILE_MACHINE_AMD64',
        'IMAGE_SUBSYSTEM_EFI_APPLICATION',
        f'ImageBase: 0x{IMAGE_BASE:X}',
        'SectionAlignment: 16',
        '.text',
        '.data',
    ):
        require(expected in output, f'COFF image omitted {expected!r}')

    entry_point = re.search(
        r'^\s*AddressOfEntryPoint:\s*(0x[0-9a-fA-F]+)\s*$',
        output,
        re.MULTILINE,
    )
    require(entry_point is not None, 'COFF image omitted AddressOfEntryPoint')
    entry_rva = int(entry_point.group(1), 16)
    efi_main_rva = coff_export_rva(output, 'EfiMain')
    require(
        efi_main_rva == entry_rva,
        f'EfiMain export RVA 0x{efi_main_rva:X} differs from entry RVA 0x{entry_rva:X}',
    )

    image_base = re.search(
        r'^\s*ImageBase:\s*(0x[0-9a-fA-F]+)\s*$',
        output,
        re.MULTILINE,
    )
    require(image_base is not None, 'COFF image omitted ImageBase')
    marker_rva = coff_export_rva(output, 'efi_marker')
    marker_address = int(image_base.group(1), 16) + marker_rva
    marker_section = coff_section_for_rva(output, marker_rva)
    marker_memory = coff_hex_dump_bytes(output, marker_section)
    marker_bytes = [marker_memory.get(marker_address + offset) for offset in range(8)]
    expected_bytes = list(expected_marker.to_bytes(8, byteorder='little'))
    require(
        marker_bytes == expected_bytes,
        f'COFF efi_marker at RVA 0x{marker_rva:X} had bytes {marker_bytes!r}, '
        f'expected {expected_bytes!r}',
    )


def inspect_efi_image(
    label: str,
    image: pathlib.Path,
    cwd: pathlib.Path,
    environment: dict[str, str],
) -> str:
    readobj = shutil.which('llvm-readobj')
    require(readobj is not None, '`llvm-readobj` is required to inspect COFF images')
    inspection = run(
        label,
        [readobj, '--file-header', '--sections', '--coff-exports', str(image)],
        cwd,
        environment,
        timeout=30,
    )
    require(inspection.returncode == 0, f'llvm-readobj could not inspect {image}')
    output = inspection.stdout
    for section, _, _ in coff_data_sections(output):
        data_dump = run(
            f'dump {section} from {label}',
            [readobj, f'--hex-dump={section}', str(image)],
            cwd,
            environment,
            timeout=30,
        )
        require(
            data_dump.returncode == 0,
            f'llvm-readobj could not dump {section!r} from {image}',
        )
        output += data_dump.stdout
    return output


def inspect_coff_object(
    label: str,
    object_file: pathlib.Path,
    cwd: pathlib.Path,
    environment: dict[str, str],
) -> tuple[str, str]:
    objdump = shutil.which('llvm-objdump')
    readobj = shutil.which('llvm-readobj')
    require(objdump is not None, '`llvm-objdump` is required to inspect COFF objects')
    require(
        readobj is not None, '`llvm-readobj` is required to inspect COFF directives'
    )
    symbols = run(
        f'inspect COFF symbols for {label}',
        [objdump, '-t', str(object_file)],
        cwd,
        environment,
        timeout=30,
    )
    require(symbols.returncode == 0, f'llvm-objdump could not inspect {object_file}')
    directives = run(
        f'inspect COFF directives for {label}',
        [readobj, '--coff-directives', str(object_file)],
        cwd,
        environment,
        timeout=30,
    )
    require(
        directives.returncode == 0,
        f'llvm-readobj could not inspect directives in {object_file}',
    )
    return symbols.stdout, directives.stdout


def inspect_pe_exports(
    label: str,
    image: pathlib.Path,
    cwd: pathlib.Path,
    environment: dict[str, str],
) -> None:
    objdump = shutil.which('llvm-objdump')
    require(objdump is not None, '`llvm-objdump` is required to inspect PE exports')
    inspection = run(
        f'inspect PE headers and exports for {label}',
        [objdump, '-p', str(image)],
        cwd,
        environment,
        timeout=30,
    )
    require(inspection.returncode == 0, f'llvm-objdump could not inspect {image}')


def link_c_image(
    label: str,
    lld: pathlib.Path,
    object_file: pathlib.Path,
    entry: str,
    output: pathlib.Path,
    cwd: pathlib.Path,
    environment: dict[str, str],
) -> pathlib.Path:
    result = run(
        label,
        [
            str(lld),
            '-flavor',
            'link',
            '-subsystem:efi_application',
            '-driver',
            '-align:16',
            f'-base:0x{IMAGE_BASE:X}',
            f'-entry:{entry}',
            f'-out:{output}',
            str(object_file),
        ],
        cwd,
        environment,
        timeout=30,
    )
    require(result.returncode == 0, f'{label} failed')
    require(output.is_file(), f'{label} did not produce {output}')
    return output


def expect_parser_rejection(
    label: str,
    output: str,
    expected_marker: int,
    diagnostic: str,
) -> None:
    try:
        validate_efi_image(output, expected_marker)
    except AssertionError as error:
        require(
            diagnostic in str(error),
            f'{label} was rejected for the wrong reason: {error}',
        )
        print(f'PASS {label}: rejected with {error}', file=sys.stderr, flush=True)
        return
    raise AssertionError(f'{label} unexpectedly passed the COFF parser')


def check_c_oracle_controls(
    root: pathlib.Path,
    home: pathlib.Path,
    cwd: pathlib.Path,
    environment: dict[str, str],
) -> None:
    clang = shutil.which('clang')
    require(clang is not None, '`clang` is required to build C COFF oracle controls')
    lld = home / 'bin' / 'lld-linux'
    oracle = root / 'c-coff-oracle'
    oracle.mkdir()

    source = oracle / 'efi_oracle.c'
    source.write_text(C_SOURCE, encoding='utf-8')
    objects: dict[int, pathlib.Path] = {}
    for marker in (EXPECTED_MARKER, 0x87654321):
        object_file = oracle / f'efi_oracle_{marker:08x}.obj'
        result = run(
            f'compile real C COFF oracle marker 0x{marker:08X}',
            [
                clang,
                '--target=x86_64-pc-windows-msvc',
                '-ffreestanding',
                '-fno-stack-protector',
                f'-DEFI_MARKER_VALUE=0x{marker:08X}ULL',
                '-c',
                str(source),
                '-o',
                str(object_file),
            ],
            cwd,
            environment,
            timeout=30,
        )
        require(result.returncode == 0, 'Clang could not compile the C COFF oracle')
        require(object_file.is_file(), 'Clang produced no C COFF object')
        objects[marker] = object_file

    c_symbols, c_directives = inspect_coff_object(
        'C-generated positive oracle',
        objects[EXPECTED_MARKER],
        cwd,
        environment,
    )
    require(
        'EfiMain' in c_symbols and 'efi_marker' in c_symbols,
        'C COFF oracle did not define both exported symbols',
    )
    require(
        '/EXPORT:EfiMain' in c_directives and '/EXPORT:efi_marker,DATA' in c_directives,
        'C COFF oracle omitted its independent export directives',
    )
    positive = link_c_image(
        'link C-generated positive EFI oracle',
        lld,
        objects[EXPECTED_MARKER],
        'EfiMain',
        oracle / 'positive.efi',
        cwd,
        environment,
    )
    inspect_pe_exports('C-generated positive oracle', positive, cwd, environment)
    positive_output = inspect_efi_image(
        'inspect C-generated positive EFI oracle', positive, cwd, environment
    )
    validate_efi_image(positive_output, EXPECTED_MARKER)
    print('PASS C-generated COFF parser positive', file=sys.stderr, flush=True)

    wrong_entry = link_c_image(
        'link C-generated wrong-entry control',
        lld,
        objects[EXPECTED_MARKER],
        'WrongEntry',
        oracle / 'wrong-entry.efi',
        cwd,
        environment,
    )
    wrong_entry_output = inspect_efi_image(
        'inspect C-generated wrong-entry control', wrong_entry, cwd, environment
    )
    expect_parser_rejection(
        'C-generated wrong-entry control',
        wrong_entry_output,
        EXPECTED_MARKER,
        'differs from entry RVA',
    )

    wrong_marker = link_c_image(
        'link C-generated wrong-marker control',
        lld,
        objects[0x87654321],
        'EfiMain',
        oracle / 'wrong-marker.efi',
        cwd,
        environment,
    )
    wrong_marker_output = inspect_efi_image(
        'inspect C-generated wrong-marker control', wrong_marker, cwd, environment
    )
    expect_parser_rejection(
        'C-generated wrong-marker control',
        wrong_marker_output,
        EXPECTED_MARKER,
        'efi_marker at RVA',
    )


def run_jai_witness(
    root: pathlib.Path,
    home: pathlib.Path,
    cwd: pathlib.Path,
    environment: dict[str, str],
) -> None:
    project = root / 'jai-coff-project'
    source_file = project / 'main.jai'
    meta = harness.meta_source(
        workspace='staged-lld-coff',
        source_file=source_file,
        output_directory=project,
        output_name='bootloader',
        entry='',
        output_type='OBJECT_FILE',
        link_output='tprint("%1%2", options.output_path, "bootx64.efi")',
        operating_system='WINDOWS',
        # Exercise explicit omission of runtime support for a freestanding entry.
        runtime_support='options.runtime_support_definitions = .OMIT;',
        flavor='link',
        link_options="""
                array_add(*link_args, "-subsystem:efi_application");
                array_add(*link_args, "-driver");
                array_add(*link_args, "-align:16");
                array_add(*link_args, "-base:0x200000");
                array_add(*link_args, "-entry:EfiMain");
        """,
        output_option="""
                array_add(*link_args, tprint("-out:%", link_output));
        """,
        crt_start_objects='',
        crt_end_objects='',
        system_library_options='',
        target_options=f"""
    options.llvm_options.target_system_triple = "x86_64-unknown-windows";
    options.disable_redzone = true;
    options.dead_code_elimination = .ALL;
    module_import_paths: [..] string;
    array_add(*module_import_paths, {harness.jai_string(str(project / 'modules'))});
    array_add(*module_import_paths, ..options.import_path);
    options.import_path = module_import_paths;
        """,
    )
    entry, build = harness.write_project(
        root,
        label='jai-coff-project',
        main_source=COFF_SOURCE,
        build_source=meta,
    )
    runtime_support = project / 'modules' / 'Runtime_Support'
    runtime_support.mkdir(parents=True)
    (runtime_support / 'module.jai').write_text(
        RUNTIME_SUPPORT_SOURCE,
        encoding='utf-8',
    )
    result = harness.public_build(
        'Jai exported-only COFF positive witness',
        home / 'bin' / 'jai',
        entry,
        build,
        cwd,
        environment,
    )
    output = project / 'bootx64.efi'
    if result.returncode != 0:
        require(
            not output.exists(),
            f'failed Jai COFF build left a success artifact at {output}',
        )
        raise AssertionError(
            'Jai exported-only COFF positive witness failed before successful '
            'compiler/link acknowledgement'
        )

    image = harness.assert_public_link_success(
        'Jai COFF custom link', result, home, 'link'
    )
    link_args = shlex.split(harness.output_field(result.stdout, 'link-command'))
    object_files = [
        pathlib.Path(argument) for argument in link_args if argument.endswith('.obj')
    ]
    require(object_files, 'Jai custom-link request contained no COFF object files')
    for object_file in object_files:
        jai_symbols, jai_directives = inspect_coff_object(
            'Jai-generated COFF object',
            object_file,
            cwd,
            environment,
        )
        require('EfiMain' in jai_symbols, 'Jai COFF object omitted EfiMain')
        require(
            '/EXPORT:EfiMain' in jai_directives,
            'Jai COFF object omitted the EfiMain export directive',
        )
        require(
            '/EXPORT:efi_marker,DATA' in jai_directives,
            'Jai COFF object omitted the efi_marker data export directive',
        )
    inspect_pe_exports('Jai-generated EFI image', image, cwd, environment)
    inspection = inspect_efi_image(
        'inspect Jai-generated EFI image', image, cwd, environment
    )
    validate_efi_image(inspection, EXPECTED_MARKER)
    print(
        'PASS Jai exported-only COFF acceptance: compiler objects, link '
        'acknowledgement, AMD64 EFI image, entry RVA, and exported marker',
        file=sys.stderr,
        flush=True,
    )


def main() -> int:
    if len(sys.argv) != 1:
        print('usage: python3 tools/test-staged-lld-coff.py', file=sys.stderr)
        return 2

    return acceptance()


def acceptance(*, compiler_home: pathlib.Path | None = None) -> int:
    """Check COFF/EFI using a relocated installation and private project scratch."""
    try:
        with tempfile.TemporaryDirectory(prefix='jai-staged-lld-coff-') as temporary:
            root = pathlib.Path(temporary).resolve()
            cwd = root / 'unrelated-runtime-cwd'
            cwd.mkdir()
            environment = harness.clean_environment(root, 'coff-cli')
            home = (
                compiler_home
                if compiler_home is not None
                else stage_compiler_home(root)
            )
            check_c_oracle_controls(root, home, cwd, environment)
            run_jai_witness(root, home, cwd, environment)
    except (AssertionError, OSError, RuntimeError) as error:
        print(f'FAIL staged LLD COFF acceptance: {error}', file=sys.stderr, flush=True)
        return 1
    print('PASS staged LLD COFF acceptance', file=sys.stderr, flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
