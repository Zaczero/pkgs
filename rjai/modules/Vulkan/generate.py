"""Regenerate the Vulkan core declarations from the pinned Khronos inputs."""

from __future__ import annotations

import argparse
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

MODULE_DIR = Path(__file__).resolve().parent
MODULES_DIR = MODULE_DIR.parent
INPUT_SHA256 = {
    'LICENSE.txt': 'b6e7e5158a59b2027b1cf1842f1a1c2081625299580669b8246ab24e6feebe42',
    'source/vk.xml': 'e7d8761b09a76c85d5f949bf6c930407dcea34f679b09ed6b4bf1398bd2e7742',
    'source/vk_platform.h': '924eb66e62a53afa5ee731dfa92151e54a092fbd35c87da57b072e0cfaf9eace',
    'source/vulkan.h': 'b78de6b810b205e215d2cd52494958e37f2cd33b8fdb5be1bfa57c5aefc61d7c',
    'source/vulkan_core.h': 'f90aa639ad377ee1c4442ae9d34dbba6b71e41a8cf99ff733de9345f10863869',
}


def verify_inputs(module_dir: Path) -> None:
    mismatches = []
    for relative, expected in INPUT_SHA256.items():
        path = module_dir / relative
        actual = hashlib.sha256(path.read_bytes()).hexdigest()
        if actual != expected:
            mismatches.append(f'{relative}: expected sha256 {expected}, found {actual}')
    header = (module_dir / 'source/vulkan_core.h').read_text()
    if not re.search(r'^#define\s+VK_HEADER_VERSION\s+85\s*$', header, re.MULTILINE):
        mismatches.append('source/vulkan_core.h does not declare VK_HEADER_VERSION 85')
    if mismatches:
        raise ValueError(
            'pinned Vulkan inputs do not match the accepted closure:\n  '
            + '\n  '.join(mismatches)
        )


def s_type_defaults(module_dir: Path) -> str:
    header = (module_dir / 'source/vulkan_core.h').read_text()
    records = dict(
        re.findall(
            r'typedef\s+struct\s+(Vk\w+)\s*\{([^}]*)\}\s*Vk\w+\s*;',
            header,
            re.DOTALL,
        )
    )
    header_records = {
        name
        for name, body in records.items()
        if re.search(r'\bVkStructureType\s+sType\s*;', body)
    }
    xml = ET.parse(module_dir / 'source/vk.xml').getroot()  # ruff: ignore[suspicious-xml-element-tree-usage] - pinned Khronos registry
    defaults = {}
    for record in xml.findall('./types/type'):
        name = record.get('name') or record.findtext('name')
        member = record.find("./member[name='sType']")
        value = member.get('values') if member is not None else None
        if name in header_records and value:
            defaults[name] = value

    generic_base_records = {'VkBaseInStructure', 'VkBaseOutStructure'}
    missing = sorted(header_records - defaults.keys() - generic_base_records)
    if missing:
        raise ValueError(
            f'pinned vk.xml has no concrete sType default for: {", ".join(missing)}'
        )
    if (
        header_records - defaults.keys() != generic_base_records
        or len(header_records) != 251
        or len(defaults) != 249
    ):
        raise ValueError(
            f'pinned record closure changed: {len(header_records)} sType records, '
            f'{len(defaults)} concrete defaults; expected 251 and 249'
        )
    if set(defaults.values()) - set(
        re.findall(r'\b(VK_STRUCTURE_TYPE_\w+)\s*=', header)
    ):
        raise ValueError('pinned vk.xml references an sType absent from vulkan_core.h')

    rows = [
        '// Generated from the pinned Vulkan-Headers 1.1.85 registry; do not edit.',
        'VULKAN_S_TYPE_DEFAULTS :: Vulkan_S_Type_Default.[',
    ]
    rows.extend(f'    .{{"{name}", "{value}"}},' for name, value in defaults.items())
    rows.extend(['];', ''])
    return '\n'.join(rows)


def run_jai(module_dir: Path, jai: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [jai, 'run', 'generate.jai', '-import_dir', str(MODULES_DIR)],
        cwd=module_dir,
        capture_output=True,
        text=True,
        check=False,
    )


def report_process(result: subprocess.CompletedProcess[str]) -> None:
    if result.stdout:
        sys.stderr.write(result.stdout)
    if result.stderr:
        sys.stderr.write(result.stderr)


def atomic_write(destination: Path, content: bytes) -> None:
    temporary = destination.with_name(f'.{destination.name}.{os.getpid()}.tmp')
    temporary.write_bytes(content)
    os.replace(temporary, destination)


def generate(module_dir: Path, jai: str) -> tuple[bytes, bytes]:
    verify_inputs(module_dir)
    mapping = s_type_defaults(module_dir).encode()
    (module_dir / 'source/s_type_defaults.jai').write_bytes(mapping)
    output = module_dir / 'generated.jai'
    # The staged copy may contain an older output; only this invocation can supply it.
    output.unlink(missing_ok=True)
    result = run_jai(module_dir, jai)
    report_process(result)
    if result.returncode:
        raise RuntimeError(
            f'Jai binding generation failed with exit code {result.returncode}'
        )
    generated = output.read_bytes()
    if not generated.strip():
        raise ValueError('Jai binding generation produced an empty generated.jai')
    return mapping, generated


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            'Regenerate modules/Vulkan/generated.jai and source/s_type_defaults.jai '
            'from the checked-in Vulkan-Headers sdk-1.1.85.0 inputs.'
        ),
        epilog='Uses the bundled Bindings_Generator. No Vulkan SDK or loader required.',
    )
    parser.add_argument(
        '--check',
        action='store_true',
        help='regenerate in a temporary copy and fail if checked-in outputs differ',
    )
    parser.add_argument(
        '--jai',
        metavar='PATH',
        help='RJAI compiler executable (default: jai on PATH)',
    )
    args = parser.parse_args()
    jai = args.jai or shutil.which('jai')
    if not jai:
        parser.error('jai was not found on PATH; pass --jai PATH')
    jai = str(Path(jai).resolve())

    try:
        with tempfile.TemporaryDirectory(prefix='vulkan-bindings-') as temporary:
            work = Path(temporary) / 'Vulkan'
            shutil.copytree(
                MODULE_DIR,
                work,
                ignore=shutil.ignore_patterns('__pycache__', '*.pyc'),
            )
            mapping, generated = generate(work, jai)
        if args.check:
            expected_mapping = (MODULE_DIR / 'source/s_type_defaults.jai').read_bytes()
            expected_generated = (MODULE_DIR / 'generated.jai').read_bytes()
            if mapping != expected_mapping or generated != expected_generated:
                raise ValueError(
                    'Vulkan generated outputs are stale; rerun without --check'
                )
            print(
                'Vulkan 1.1.85 generated declarations and sType defaults are current.',
                file=sys.stderr,
            )
            return 0

        atomic_write(MODULE_DIR / 'source/s_type_defaults.jai', mapping)
        atomic_write(MODULE_DIR / 'generated.jai', generated)
        print(
            'Generated modules/Vulkan/generated.jai and '
            'modules/Vulkan/source/s_type_defaults.jai from Vulkan-Headers 1.1.85.',
            file=sys.stderr,
        )
    except (OSError, ET.ParseError, ValueError, RuntimeError) as error:
        print(f'Vulkan generation failed: {error}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
