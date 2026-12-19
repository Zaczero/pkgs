"""Fresh distribution payload, output ownership, and archive controls."""

import hashlib
import importlib.util
import io
import json
import os
import shlex
import shutil
import socket
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

SPEC = importlib.util.spec_from_file_location(
    'jai_stage_dist', Path(__file__).with_name('stage_dist.py')
)
STAGE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = STAGE
SPEC.loader.exec_module(STAGE)
ARM_RECEIPT = (
    b'target=aarch64-unknown-linux-gnu\n'
    b'source_hash_xxh3=1111111111111111\n'
    b'runtime_archive_identity='
    + b'a' * 64
    + b'\n'
    + b'runtime_source_identity='
    + b'b' * 64
    + b'\n'
    + b'runtime=libjai_runtime.a\n'
    b'foreign_support=libjai_foreign_support.a\n'
    b'i128_builtins=libjai_i128_builtins.a\n'
)
TAR = shutil.which('tar')
XZ = shutil.which('xz')


def write(path, data=b'fixture data\n', mode=0o644):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data)
    path.chmod(mode)
    return path


class StageFixture:
    def __init__(self):
        self.temporary = tempfile.TemporaryDirectory(prefix='jai-fresh-dist-')
        self.root = Path(self.temporary.name)
        self.repository = self.root / 'repository'
        self.compiler = write(self.root / 'compiler', b'compiler image', 0o755)
        self.lld_package = self.root / 'lld-23.1.0'
        self.lld_source = write(
            self.lld_package / 'bin/ld.lld',
            b'#!/bin/sh\n[ "$1" = "-flavor" ] && { [ "$2" = "Gnu" ] || [ "$2" = "link" ] || [ "$2" = "wasm" ] || [ "$2" = "darwin" ]; }\n',
            0o755,
        )
        self.archive_tool = archive_wrapper(self.root / 'archive-tool/bin/llvm-ar')
        self.runtime_archive = write(self.root / 'runtime.a')
        self.runtime_output = self.root / 'runtime'
        for name in ('libjai_foreign_support.a', 'libjai_i128_builtins.a'):
            write(self.runtime_output / name, name.encode())
        for relative in (
            'modules/Preload/module.jai',
            'modules/Compiler/module.jai',
            'modules/stb_image/module.jai',
            'crates/jai_compiler_schema/generated/compiler_module.jai',
            'crates/jai_driver/debugger/jai_gdb.py',
            'crates/jai_driver/debugger/jai_lldb.py',
            'licenses/LLVM.txt',
            'licenses/Clang.txt',
        ):
            write(self.repository / relative, relative.encode())
        for name in ('jai-gdb', 'jai-lldb'):
            write(
                self.repository / 'crates/jai_driver/debugger' / name,
                b'#!/bin/sh\n',
                0o755,
            )
        (self.repository / 'modules/empty').mkdir()
        write(self.repository / 'modules/empty/empty.jai', b'')
        self.provider_records = []
        for destination in (
            'modules/stb_image/module.jai',
            'modules/stb_image/include/stb_image.h',
            'modules/stb_image/notices/README.md',
            'modules/stb_image/linux/stb_image',
            'modules/stb_image/linux/stb_image.so',
            'modules/stb_image/providers/configuration.json',
            'lib/jai/native-providers.json',
        ):
            data = destination.encode()
            if destination == STAGE.PROVIDER_INVENTORY:
                notice = {'relative_path': 'modules/stb_image/notices/README.md'}
                data = json.dumps({
                    'providers': [{'build': {'notices': [notice]}}]
                }).encode()
            source = write(
                self.root / 'provider' / str(len(self.provider_records)),
                data,
                0o400,
            )
            self.provider_records.append((source, destination))
        self.provider_transport = self.root / 'provider-plan.json'
        self.write_provider_plan()

    def write_provider_plan(self):
        self.provider_transport.write_text(
            json.dumps({
                'file_mode': 0o644,
                'files': [
                    {
                        'source': list(os.fsencode(source)),
                        'destination': list(os.fsencode(destination)),
                        'blake3': [0] * 32,
                    }
                    for source, destination in self.provider_records
                ],
            })
        )

    def plan(self, target=None):
        return STAGE.create_payload_plan(
            self.repository,
            self.compiler,
            STAGE.DistributionTools(self.lld_source, self.archive_tool),
            self.runtime_archive,
            self.runtime_output,
            self.provider_transport,
            target,
        )

    def stage(self, destination, target=None, archive=None, binding_parser=None):
        STAGE.stage(
            destination,
            self.repository,
            self.compiler,
            STAGE.DistributionTools(self.lld_source, self.archive_tool),
            self.runtime_archive,
            self.runtime_output,
            self.provider_transport,
            target,
            archive,
            binding_parser=binding_parser,
        )

    def close(self):
        self.temporary.cleanup()


def native_tool(name):
    found = shutil.which(name)
    if found is None:
        raise AssertionError(f'release admission tests require {name}')
    # Multicall tools such as ld.lld select their flavor from argv[0].
    return Path(found).absolute()


def archive_wrapper(path, archive_format='default'):
    # Use the actual archiver even in tests with an empty PATH.
    command = shlex.join([str(native_tool('llvm-ar')), f'--format={archive_format}'])
    return write(path, os.fsencode(f'#!/bin/sh\nexec {command} "$@"\n'), 0o755)


def link_release_shape(
    root,
    *,
    arm64=False,
    interpreter=None,
    glibc='GLIBC_2.35',
    needed='libc.so.6',
    cxx=None,
    shared=False,
    writable_code=False,
    options=(),
):
    """Make a readelf-only fixture, independent of this host's actual glibc."""
    executable = root / 'jai'
    if arm64:
        assembler = ['-triple=aarch64-linux-gnu', '-filetype=obj']
        emulation = 'aarch64linux'
        interpreter = interpreter or '/lib/ld-linux-aarch64.so.1'
        call = b'bl imported'
    else:
        assembler = ['-triple=x86_64-linux-gnu', '-filetype=obj']
        emulation = 'elf_x86_64'
        interpreter = interpreter or '/lib64/ld-linux-x86-64.so.2'
        call = b'call imported@PLT'
    entry = write(
        root / 'entry.s',
        (b'.section .code,"awx",@progbits\n' if writable_code else b'')
        + b'.global _start, LLVMPrivate\n_start: '
        + call
        + b'\nLLVMPrivate: ret\n'
        + (call.replace(b'imported', b'cxx') + b'\n' if cxx else b''),
    )
    library = write(
        root / 'library.s',
        b'.global imported\nimported: ret\n.section .note.GNU-stack,"",@progbits\n',
    )
    version = write(root / 'versions', f'{glibc} {{ global: imported; }};\n'.encode())
    mc, linker = native_tool('llvm-mc'), native_tool('ld.lld')
    if cxx:
        obj = root / 'cxx.o'
        assembly = write(root / 'cxx.s', b'.global cxx\ncxx: ret\n')
        versions = write(root / 'cxx.map', f'{cxx} {{ global: cxx; }};\n'.encode())
        subprocess.run([mc, *assembler, '-o', obj, assembly], check=True, timeout=20)
        subprocess.run(
            [
                linker,
                '-shared',
                '-soname',
                'libstdc++.so.6',
                '--version-script',
                versions,
                '-o',
                root / 'libstdc++.so.6',
                obj,
            ],
            check=True,
            timeout=20,
        )
    for program, arguments in (
        (mc, [*assembler, '-o', root / 'entry.o', entry]),
        (mc, [*assembler, '-o', root / 'library.o', library]),
        (
            linker,
            [
                '-m',
                emulation,
                '-shared',
                '-soname',
                needed,
                '--version-script',
                version,
                '-o',
                root / needed,
                root / 'library.o',
            ],
        ),
        (
            linker,
            [
                '-m',
                emulation,
                *(['-shared'] if shared else ['-pie', '--dynamic-linker', interpreter]),
                '-z',
                'relro',
                '-z',
                'now',
                *options,
                '-o',
                executable,
                root / 'entry.o',
                root / needed,
                *([root / 'libstdc++.so.6'] if cxx else []),
            ],
        ),
    ):
        subprocess.run(
            [program, *arguments], check=True, capture_output=True, timeout=20
        )
    return executable


class ReleaseAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.fixture = StageFixture()
        self.addCleanup(self.fixture.close)
        self.readelf = native_tool('readelf').resolve(strict=True)
        machine = mock.patch.object(STAGE, 'linux_arm64', return_value=False)
        machine.start()
        self.addCleanup(machine.stop)

    def source(self, binary):
        fixture = self.fixture
        tools = fixture.root / 'stock-tools/bin'
        lld = write(tools / 'lld', fixture.lld_source.read_bytes(), 0o755)
        ar = write(tools / 'llvm-ar', fixture.archive_tool.read_bytes(), 0o755)
        notice = (
            Path(__file__).resolve().parents[1] / 'licenses' / STAGE.RELEASE_LLD_NOTICE
        )
        write(fixture.repository / 'licenses' / notice.name, notice.read_bytes())
        llvm_root = fixture.root / 'llvm'
        parser = write(llvm_root / STAGE.BINDING_PARSER_LIBRARY, b'selected parser')
        header = write(
            llvm_root / STAGE.BINDING_PARSER_RESOURCES / 'include/stddef.h',
            b'selected header',
        )
        clang = write(llvm_root / 'Clang-license', b'Clang notice')
        llvm = write(llvm_root / 'LLVM-license', b'LLVM backend notice')
        identities = mock.patch.multiple(
            STAGE,
            _strip_llvm=mock.Mock(),  # Shell scripts, not the ELF cases below.
            BINDING_PARSER_SHA256=STAGE.digest(parser).hex(),
            BINDING_HEADERS_SHA256=hashlib.sha256(
                b'stddef.h\0' + STAGE.digest(header)
            ).hexdigest(),
            BINDING_PARSER_NOTICE_SHA256=STAGE.digest(clang).hex(),
            RELEASE_LLVM_NOTICE_SHA256=STAGE.digest(llvm).hex(),
            RELEASE_CHILD_TOOLS={
                'lld-linux': STAGE.digest(lld).hex(),
                'llvm-ar': STAGE.digest(ar).hex(),
            },
        )
        # The synthetic compiler is a readelf fixture, not executable Jai.
        probe = mock.patch.object(STAGE, '_probe_static_backend')
        probe.start()
        self.addCleanup(probe.stop)
        identities.start()
        self.addCleanup(identities.stop)
        runtime = fixture.root / 'release-host-archives'
        artifacts = [STAGE.BuildArtifact(binary, STAGE.digest(binary))]
        for name in STAGE.HOST_ARCHIVES:
            path = runtime / name
            runtime.mkdir(exist_ok=True)
            subprocess.run(
                [native_tool('llvm-ar'), 'rcsD', path, binary.parent / 'library.o'],
                check=True,
                capture_output=True,
                timeout=20,
            )
            artifacts.append(STAGE.BuildArtifact(path, STAGE.digest(path)))
        target = fixture.root / 'aarch64'
        write(target / 'runtime.receipt', ARM_RECEIPT)
        for artifact in artifacts[1:]:
            write(target / artifact.path.name, artifact.path.read_bytes())
        for arch in ('x64', 'arm64'):
            write(
                fixture.repository / f'modules/ImGui/linux-{arch}/libImGuiBridge.a',
                artifacts[1].path.read_bytes(),
            )
        for path in STAGE.MODULE_NOTICES:
            write(fixture.repository / path)
        notices = fixture.root / 'notices'
        native = {
            'libz.a': {'package': 'zlib1g-dev'},
            'libstdc++.a': {'package': 'libstdc++-11-dev'},
            'libzstd.a': {'package': 'libzstd-dev'},
        }
        for name in STAGE.REQUIRED_NOTICES:
            write(notices / name)
        for component in native.values():
            write(notices / 'jammy' / (component['package'] + '.txt'))
        write(notices / 'crates.json', b'{"imbl@7.0.2":"MPL-2.0+"}')
        write(notices / 'crates/imbl-7.0.2.txt')
        mpl = write(notices / 'crates/imbl-7.0.2.crate', b'source')
        index = {
            'crates': {'imbl@7.0.2': STAGE.digest(mpl).hex()},
            'native': native,
            'products': {
                k: STAGE.digest(
                    binary if k == 'bin/jai' else runtime / 'libjai_runtime.a'
                ).hex()
                for k in STAGE.NOTICE_PRODUCTS
            },
            'files': {
                p.relative_to(notices).as_posix(): STAGE.digest(p).hex()
                for p in notices.rglob('*')
                if p.is_file()
            },
        }
        write(notices / 'inventory.json', json.dumps(index).encode())
        return STAGE.ReleasePayloadSource(
            STAGE.ReleaseBuild(*artifacts),
            STAGE.BindingParserSource(llvm_root, clang),
            llvm,
            notices,
            target,
            STAGE.DistributionTools(lld, ar),
            self.readelf,
        )

    def test_native_arm_release_has_one_runtime_and_authenticated_llvm(self):
        fixture = self.fixture
        root = fixture.root
        compiler = link_release_shape(root / 'arm', arm64=True)
        with self.assertRaisesRegex(STAGE.StageError, 'Machine'):
            STAGE.validate_release_elf(compiler, self.readelf)
        with mock.patch.object(STAGE, 'linux_arm64', return_value=True):
            with self.assertRaisesRegex(STAGE.StageError, 'Machine'):
                STAGE.validate_release_elf(
                    link_release_shape(root / 'x64'), self.readelf
                )
            with self.assertRaisesRegex(STAGE.StageError, 'interpreter'):
                STAGE.validate_release_elf(
                    link_release_shape(
                        root / 'bad',
                        arm64=True,
                        interpreter='/lib64/ld-linux-x86-64.so.2',
                    ),
                    self.readelf,
                )
            source = self.source(compiler)
            with (
                self.assertRaisesRegex(STAGE.StageError, 'unexpected cross runtime'),
                STAGE.admit_release_payload(fixture.repository, source),
            ):
                self.fail('accepted extra runtime')
            source = replace(source, aarch64_runtime=None)
            index = source.notices / 'inventory.json'
            data = json.loads(index.read_bytes())
            del data['products'][f'{STAGE.AARCH64_PREFIX}/libjai_runtime.a']
            index.write_text(json.dumps(data))
            llvm = source.binding_parser.llvm_root
            receipt = llvm / 'linux-arm64.sha256'
            receipt.write_text(
                ''.join(
                    f'{STAGE.digest(path).hex()}  {name}\n'
                    for path, name in (
                        (source.tools.lld, 'bin/lld'),
                        (source.tools.archive_tool, 'bin/llvm-ar'),
                        (
                            llvm / STAGE.BINDING_PARSER_LIBRARY,
                            STAGE.BINDING_PARSER_LIBRARY,
                        ),
                    )
                )
            )
            fixture.provider_records = [
                (path, dest.replace('/linux/', '/providers/linux-aarch64-gnu/'))
                for path, dest in fixture.provider_records
            ]
            manifest = next(
                path
                for path, dest in fixture.provider_records
                if dest == STAGE.PROVIDER_INVENTORY
            )
            providers = [
                {
                    'build': {
                        'abi': abi,
                        'provider': 'StbImage',
                        'notices': [
                            {'relative_path': 'modules/stb_image/notices/README.md'}
                        ],
                    }
                }
                for abi in ('LinuxAarch64Gnu', 'Wasm64')
            ]
            manifest.chmod(0o600)
            write(manifest, json.dumps({'providers': providers}).encode())
            fixture.write_provider_plan()
            home = root / 'arm-home'
            with STAGE.admit_release_payload(fixture.repository, source) as admitted:
                admitted.publish(home, fixture.provider_transport)
            STAGE.preflight_release(home)
            self.assertFalse((home / STAGE.AARCH64_PREFIX).exists())
            self.assertFalse((home / 'modules/ImGui/linux-x64').exists())
            self.assertTrue(
                (home / 'modules/ImGui/linux-arm64/libImGuiBridge.a').is_file()
            )
            unexpected = write(home / 'modules/stb_image/linux/stb_image.so')
            with self.assertRaisesRegex(STAGE.StageError, 'x64'):
                STAGE.preflight_release(home)
            unexpected.unlink()
            write(
                home / STAGE.PROVIDER_INVENTORY,
                json.dumps({'providers': providers[:1]}).encode(),
            )
            with self.assertRaisesRegex(STAGE.StageError, 'wasm64 providers'):
                STAGE.preflight_release(home)
            source.tools.lld.write_bytes(b'changed tool')
            with (
                self.assertRaisesRegex(STAGE.StageError, 'lld-linux does not match'),
                STAGE.admit_release_payload(fixture.repository, source),
            ):
                self.fail('accepted changed ARM64 tool')
            receipt.write_bytes(
                receipt.read_bytes().replace(b'bin/llvm-ar', b'bin/lld')
            )
            with self.assertRaisesRegex(STAGE.StageError, 'extraction receipt'):
                STAGE.llvm_digests(llvm)

    def test_release_excludes_development_inputs_but_keeps_runtime_assets(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        excluded = (
            'modules/GetRect/tests/fixtures/widget.ttf',
            'modules/GetRect/assets/fixtures/test-data',
            'modules/GetRect/examples/example.jai',
            'modules/Vulkan/source/vk.xml',
            'modules/Vulkan/source/vulkan_core.h',
        )
        excluded_files = (
            'modules/Curl/generate.jai',
            'modules/Curl/generate_provider.jai',
            'modules/Curl/reference.c',
            'modules/GL/generate.py',
            'modules/Vulkan/generate.py',
            'modules/Vulkan/generate.jai',
            'modules/ImGui/abi_oracle.cpp',
            'modules/ImGui/backend_abi_oracle.cpp',
            'modules/ImGui/abi-linux-x86_64.txt',
            'modules/ImGui/backend-abi-linux-x86_64.txt',
            'modules/X11/candidate.jai',
        )
        retained = (
            'modules/Curl/module.jai',
            'modules/Curl/generated.jai',
            'modules/Curl/provider.md',
            'modules/GL/gl_all.jai',
            'modules/GL/gl_core.jai',
            'modules/GL/LICENSE.txt',
            'modules/GL/provider.md',
            'modules/Mail/module.jai',
            'modules/Memory/module.jai',
            'modules/GetRect/module.jai',
            'modules/GetRect/assets/InterVariable.ttf',
            'modules/GetRect/assets/LICENSE.txt',
            'modules/GetRect/regen/manifest.toml',
            'modules/GetRect/include/renderer.h',
            'modules/Vulkan/generated.jai',
            'modules/Vulkan/LICENSE.txt',
            'modules/SDL/generated.jai',
            'modules/SDL/provider.md',
            'modules/ImGui/bridge/dcimgui.cpp',
        )
        for path in (*excluded, *excluded_files, *retained):
            write(fixture.repository / path, path.encode())
        install = fixture.root / 'jai-release'
        with STAGE.admit_release_payload(fixture.repository, source) as admitted:
            admitted.publish(install, fixture.provider_transport)
        for path in excluded:
            self.assertFalse((install / path).parent.exists(), path)
        for path in excluded_files:
            self.assertFalse((install / path).exists(), path)
        for path in retained:
            self.assertEqual((install / path).read_bytes(), path.encode())
        development = fixture.root / 'jai-development'
        fixture.stage(development)
        for path in (*excluded, *excluded_files):
            self.assertEqual((development / path).read_bytes(), path.encode())

    def test_gnu_inputs_are_build_only_and_cannot_reenter_through_modules(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        write(source.aarch64_runtime / 'sysroot/lib/libc.so.6', b'private SDK')
        home = fixture.root / 'installed'
        with STAGE.admit_release_payload(fixture.repository, source) as admitted:
            admitted.publish(home, fixture.provider_transport)
        self.assertFalse((home / STAGE.AARCH64_PREFIX / 'sysroot').exists())
        for name, data in (
            ('libc.so', b'GROUP (...)'),
            ('crtbeginS.o', b'object'),
            ('libgcc.a', b'archive'),
            ('renamed', b'\x7fELF'),
            ('libstdc++.so.6', b'shared'),
        ):
            file = write(home / 'modules' / name, data)
            with (
                self.subTest(name=name),
                self.assertRaisesRegex(STAGE.StageError, 'unexpected library'),
            ):
                STAGE.preflight_release(home)
            file.unlink()
        write(fixture.repository / 'modules/libc.a', b'archive')
        with (
            STAGE.admit_release_payload(fixture.repository, source) as admitted,
            self.assertRaisesRegex(STAGE.StageError, 'unexpected library'),
        ):
            admitted.publish(fixture.root / 'other', fixture.provider_transport)

    def test_release_elf_checks_actual_linker_output_not_build_lineage(self):
        root = self.fixture.root
        STAGE.validate_release_elf(link_release_shape(root / 'good'), self.readelf)
        for case, options, diagnostic in (
            (
                'loader',
                {'interpreter': '/nix/store/old/ld-linux-x86-64.so.2'},
                'interpreter',
            ),
            (
                'runpath',
                {'options': ('--enable-new-dtags', '-rpath', '$ORIGIN')},
                'RUNPATH',
            ),
            (
                'rpath',
                {'options': ('--disable-new-dtags', '-rpath', '$ORIGIN')},
                'RPATH',
            ),
            ('fixed', {'options': ('-no-pie',)}, 'ET_DYN'),
            ('lazy', {'options': ('-z', 'lazy')}, 'BIND_NOW'),
            ('no-relro', {'options': ('-z', 'norelro')}, 'GNU_RELRO'),
            ('exec-stack', {'options': ('-z', 'execstack')}, 'GNU_STACK'),
            ('no-stack', {'options': ('-z', 'nognustack')}, 'GNU_STACK'),
            ('rwe', {'writable_code': True}, 'writable executable segment'),
            ('needed', {'needed': 'libLLVM.so.23'}, 'DT_NEEDED.*libLLVM'),
            ('glibc', {'glibc': 'GLIBC_2.36'}, 'GLIBC_2.36'),
            ('relr', {'glibc': 'GLIBC_ABI_DT_RELR'}, 'GLIBC_ABI_DT_RELR'),
            ('private', {'glibc': 'GLIBC_PRIVATE'}, 'GLIBC_PRIVATE'),
            ('export', {'options': ('--export-dynamic',)}, 'LLVMPrivate'),
        ):
            with self.subTest(case=case):
                binary = link_release_shape(root / case, **options)
                with self.assertRaisesRegex(STAGE.StageError, diagnostic):
                    STAGE.validate_release_elf(binary, self.readelf)

    def test_llvm_tools_obey_host_floor_and_parser_has_no_interpreter(self):
        member = Path('bin/lld-linux')
        root = self.fixture.root
        good = link_release_shape(
            root / 'good',
            cxx='GLIBCXX_3.4.30',
            options=(
                '-rpath',
                '$ORIGIN/../lib:$ORIGIN/../lib/x86_64-unknown-linux-gnu',
            ),
        )
        STAGE.validate_release_elf(good, self.readelf, llvm_member=member)
        with self.assertRaisesRegex(STAGE.StageError, 'interpreter'):
            STAGE.validate_release_elf(
                good, self.readelf, llvm_member=STAGE.BINDING_PARSER_INSTALLED_LIBRARY
            )
        for case, options, diagnostic in (
            ('path', {'options': ('-rpath', '/build/lib')}, 'RUNPATH'),
            ('glibc', {'glibc': 'GLIBC_2.36'}, 'GLIBC_2.36'),
            ('cxx', {'cxx': 'GLIBCXX_3.4.31'}, 'GLIBCXX_3.4.31'),
            ('needed', {'needed': 'libLLVM.so.23'}, 'DT_NEEDED.*libLLVM'),
        ):
            with self.subTest(case=case):
                binary = link_release_shape(root / case, **options)
                with self.assertRaisesRegex(STAGE.StageError, diagnostic):
                    STAGE.validate_release_elf(binary, self.readelf, llvm_member=member)

    def test_strip_preserves_dynamic_exports_and_excludes_compiler(self):
        root = self.fixture.root
        home = root / 'home'
        objcopy = native_tool('llvm-objcopy')
        compiler = write(home / 'bin/jai', b'compiler line tables')
        llvm = root / 'llvm'
        (llvm / 'bin').mkdir(parents=True)
        (llvm / 'bin/llvm-objcopy').symlink_to(objcopy)
        for member in STAGE.STRIPPED_LLVM_MIB:
            source = link_release_shape(
                root / member.name,
                shared=member == STAGE.BINDING_PARSER_INSTALLED_LIBRARY,
                options=('--emit-relocs',),
            )
            write(home / member, source.read_bytes())
        noop = root / 'noop'
        write(noop / 'bin/llvm-objcopy', b'#!/bin/sh\nexit 0\n', 0o755)
        with self.assertRaisesRegex(STAGE.StageError, 'unstripped ELF'):
            STAGE._strip_llvm(home, noop, self.readelf)
        STAGE._strip_llvm(home, llvm, self.readelf)
        self.assertEqual(compiler.read_bytes(), b'compiler line tables')
        for member in STAGE.STRIPPED_LLVM_MIB:
            binary = home / member
            sections = subprocess.check_output(
                [self.readelf, '-WS', binary], timeout=20
            )
            self.assertNotIn(b'.symtab', sections)
            self.assertNotIn(b'.rela.text', sections)
            if member == STAGE.BINDING_PARSER_INSTALLED_LIBRARY:
                self.assertIn(
                    b'LLVMPrivate',
                    subprocess.check_output(
                        [self.readelf, '--dyn-syms', binary], timeout=20
                    ),
                )

    def test_checker_cli_applies_the_requested_floor(self):
        binary = link_release_shape(
            self.fixture.root / 'patch-level',
            arm64=STAGE.platform.machine() == 'aarch64',
            glibc='GLIBC_2.35.1',
        )
        check = [
            sys.executable,
            Path(__file__).with_name('check_release_elf.py'),
            binary,
        ]
        rejected = subprocess.run(check, check=False, capture_output=True)
        self.assertEqual(rejected.returncode, 1)
        self.assertIn(b'GLIBC_2.35.1', rejected.stderr)
        subprocess.run([*check, '--glibc-floor', '2.35.1'], check=True)

    def test_partial_inputs_and_changed_artifacts_fail_before_bootstrap(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        for case, candidate, diagnostic in (
            ('no-target', replace(source, aarch64_runtime=None), 'requires.*AArch64'),
            (
                'wrong-notice',
                replace(source, llvm_notice=source.binding_parser.clang_notice),
                'backend and archiver notice',
            ),
            (
                'wrong-host-archive',
                replace(
                    source,
                    build=replace(
                        source.build,
                        foreign_support=replace(
                            source.build.foreign_support,
                            path=write(
                                fixture.root / 'copied-archive',
                                b'!<arch>\nother archive',
                            ),
                        ),
                    ),
                ),
                'differs from the release build capture',
            ),
        ):
            with (
                self.subTest(case=case),
                self.assertRaisesRegex(STAGE.StageError, diagnostic),
                STAGE.admit_release_payload(fixture.repository, candidate),
            ):
                self.fail('incomplete release admitted')
        lld_notice = fixture.repository / 'licenses' / STAGE.RELEASE_LLD_NOTICE
        original_notice = lld_notice.read_bytes()
        lld_notice.write_bytes(b'different LLD notice')
        with (
            self.assertRaisesRegex(STAGE.StageError, 'LLD notice does not match LLVM'),
            STAGE.admit_release_payload(fixture.repository, source),
        ):
            self.fail('release admitted the wrong LLD notice')
        lld_notice.write_bytes(original_notice)
        for path in (
            source.build.i128_builtins.path,
            source.aarch64_runtime / 'runtime.receipt',
            source.aarch64_runtime / 'libjai_runtime.a',
            source.tools.archive_tool,
        ):
            contents = path.read_bytes()
            mode = stat.S_IMODE(path.stat().st_mode)
            path.unlink()
            with (
                self.subTest(path=path),
                self.assertRaises(FileNotFoundError),
                STAGE.admit_release_payload(fixture.repository, source),
            ):
                self.fail('missing real release input admitted')
            write(path, contents, mode)

    def test_backend_probe_requires_actual_wasm_without_a_dynamic_provider(self):
        root = self.fixture.root
        write(
            root / 'bin/jai',
            b'#!/bin/sh\ntest ! -e "$JAI_LIBLLVM" || exit 3\nexit 0\n',
            0o755,
        )
        with self.assertRaisesRegex(STAGE.StageError, 'static LLVM emission'):
            STAGE._probe_static_backend(root, root)
        (root / 'probe.wasm').write_bytes(b'\0asm\x01\0\0\0')
        with self.assertRaisesRegex(STAGE.StageError, 'missing JAI_LIBLLVM warning'):
            STAGE._probe_static_backend(root, root)

    def test_release_normalizes_and_checks_public_permissions(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        home = fixture.root / 'install'
        module = Path('modules/Basic/module.jai')
        write(fixture.repository / module, mode=0o600)
        with STAGE.admit_release_payload(fixture.repository, source) as admitted:
            admitted.publish(home, fixture.provider_transport)
        self.assertEqual(stat.S_IMODE((home / module).stat().st_mode), 0o644)
        STAGE.preflight_release(home)
        for path, mode in ((module, 0o600), (Path('bin/jai'), 0o744)):
            file = home / path
            original = stat.S_IMODE(file.stat().st_mode)
            file.chmod(mode)
            with (
                self.subTest(path=path),
                self.assertRaisesRegex(STAGE.StageError, str(path)),
            ):
                STAGE.preflight_release(home)
            file.chmod(original)

    def test_release_requires_imgui_bridges_for_both_linux_targets(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        home = fixture.root / 'install'
        with STAGE.admit_release_payload(fixture.repository, source) as admitted:
            admitted.publish(home, fixture.provider_transport)
        for arch in ('x64', 'arm64'):
            bridge = f'modules/ImGui/linux-{arch}/libImGuiBridge.a'
            paths = (fixture.repository / bridge, home / bridge)
            original = paths[0].read_bytes()
            for data in (None, b'', b'!<arch>\n'):
                for path in paths:
                    if data is None:
                        path.unlink()
                    else:
                        path.write_bytes(data)
                with self.subTest(arch=arch, data=data):
                    with self.assertRaisesRegex(STAGE.StageError, 'libImGuiBridge'):
                        STAGE.preflight_release(home)
                    with (
                        self.assertRaisesRegex(STAGE.StageError, 'libImGuiBridge'),
                        STAGE.admit_release_payload(fixture.repository, source),
                    ):
                        self.fail('accepted invalid ImGui bridge')
            for path in paths:
                path.write_bytes(original)

    def test_release_preflight_checks_admitted_product(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        home = fixture.root / 'install'
        with STAGE.admit_release_payload(fixture.repository, source) as admitted:
            admitted.publish(home, fixture.provider_transport)
        STAGE.preflight_release(home)
        for directory in (home / 'lib/jai', home / STAGE.AARCH64_PREFIX):
            for archive in STAGE.HOST_ARCHIVES[1:]:
                file = directory / archive
                original = file.read_bytes()
                file.write_bytes(b'!<thin>\nmember')
                with (
                    self.subTest(path=file),
                    self.assertRaisesRegex(
                        STAGE.StageError, 'standalone runtime archive'
                    ),
                ):
                    STAGE.preflight_release(home)
                file.write_bytes(original)
        for path in (
            'bin/jai',
            'bin/lld-linux',
            'bin/llvm-ar',
            STAGE.RELEASE_LLVM_NOTICE,
            'lib/jai/licenses/crates/imbl-7.0.2.crate',
            'lib/jai/licenses/rust/compiler-builtins/LICENSE.txt',
            'lib/jai/licenses/jammy/libzstd-dev.txt',
            STAGE.BINDING_PARSER_CONFIG,
            STAGE.BINDING_PARSER_INSTALLED_LIBRARY,
            STAGE.BINDING_PARSER_INSTALLED_RESOURCES / 'include/stddef.h',
        ):
            file = home / path
            original = file.read_bytes()
            file.write_bytes(b'not admitted')
            with self.subTest(path=path), self.assertRaises(STAGE.StageError):
                STAGE.preflight_release(home)
            file.write_bytes(original)
        (home / 'modules/stb_image/notices/README.md').unlink()
        with self.assertRaisesRegex(STAGE.StageError, 'missing module notices.*README'):
            STAGE.preflight_release(home)
        write(home / 'modules/stb_image/notices/README.md')
        (home / 'modules/X11/NOTICES.txt').unlink()
        with self.assertRaisesRegex(STAGE.StageError, 'missing module notices'):
            STAGE.preflight_release(home)
        (home / STAGE.STATIC_COMPILER_RECEIPT).unlink()
        with self.assertRaisesRegex(
            STAGE.StageError, 'development archive: use stage-release'
        ):
            STAGE.preflight_release(home)

    def test_release_refuses_wrong_tool_bytes(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        source.tools.lld.write_bytes(source.tools.archive_tool.read_bytes())
        with (
            self.assertRaisesRegex(
                STAGE.StageError, 'lld-linux does not match stock LLVM'
            ),
            STAGE.admit_release_payload(fixture.repository, source),
        ):
            self.fail('release admitted the wrong executable')

    def test_admission_owns_bootstrap_lifetime_and_keeps_final_overlay_separate(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        old = write(fixture.root / 'existing/sentinel', b'prior install')
        recipe = 'modules/freetype/generate.jai'
        write(fixture.repository / recipe, b'recipe bytes')
        write(fixture.repository / 'modules/Basic/module.jai', b'official Basic')
        with (
            mock.patch.dict(
                os.environ,
                {
                    'JAI_NATIVE_PROVIDER_RECEIPTS': '/not/used',
                    'LIBCLANG_PATH': '/not/used',
                },
            ),
            STAGE.admit_release_payload(fixture.repository, source) as admitted,
        ):
            home = admitted.home
            self.assertEqual(admitted.compiler, home / 'bin/jai')
            self.assertEqual(
                admitted.compiler.read_bytes(),
                source.build.compiler.path.read_bytes(),
            )
            self.assertEqual(admitted.parser_library.read_bytes(), b'selected parser')
            self.assertEqual(
                (admitted.parser_resources / 'include/stddef.h').read_bytes(),
                b'selected header',
            )
            self.assertEqual(
                (home / 'modules/Preload/module.jai').read_bytes(),
                (fixture.repository / 'modules/Preload/module.jai').read_bytes(),
            )
            self.assertEqual((home / recipe).read_bytes(), b'recipe bytes')
            self.assertEqual(
                (home / 'modules/Basic/module.jai').read_bytes(), b'official Basic'
            )
            self.assertFalse((home / STAGE.PROVIDER_INVENTORY).exists())
            for name, tool in (
                ('lld-linux', source.tools.lld),
                ('llvm-ar', source.tools.archive_tool),
            ):
                self.assertEqual((home / 'bin' / name).read_bytes(), tool.read_bytes())
                self.assertEqual(
                    stat.S_IMODE((home / 'bin' / name).stat().st_mode), 0o755
                )
            self.assertFalse((home / 'lib/jai/lldb').exists())
            self.assertFalse((home / 'lib/jai/tools').exists())
            final = STAGE._with_providers(admitted._plan, fixture.provider_transport)
            files = {str(file.destination): file.source for file in final.files}
            self.assertEqual(
                files['lib/jai/licenses/LLD-23.1.4.txt'].read_bytes(),
                (fixture.repository / 'licenses/LLD-23.1.4.txt').read_bytes(),
            )
            self.assertEqual(files['bin/jai'], admitted.compiler)
            self.assertEqual(files[recipe].read_bytes(), b'recipe bytes')
            self.assertEqual(
                files['lib/jai/licenses/LLVM-23.1.4.txt'].read_bytes(),
                b'LLVM backend notice',
            )
            self.assertIn('lib/jai/aarch64-unknown-linux-gnu/runtime.receipt', files)
            self.assertEqual(
                files['modules/Preload/module.jai'],
                home / 'modules/Preload/module.jai',
            )
            with self.assertRaisesRegex(STAGE.StageError, 'already exists'):
                admitted.publish(old.parent, fixture.provider_transport)
            self.assertEqual(old.read_bytes(), b'prior install')
        self.assertFalse(home.exists())
        with (
            self.assertRaisesRegex(RuntimeError, 'consumer aborted'),
            STAGE.admit_release_payload(fixture.repository, source) as admitted,
        ):
            aborted = admitted.home
            raise RuntimeError('consumer aborted')
        self.assertFalse(aborted.exists())
        with STAGE.admit_release_payload(fixture.repository, source) as admitted:
            retained = admitted.preserve_backing()
            self.addCleanup(shutil.rmtree, retained)
        self.assertTrue(admitted.compiler.is_file())
        self.assertTrue(admitted.parser_library.is_file())

    def test_release_exchange_distinguishes_settled_abort_from_unknown_borrow(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        for request, retained in (
            (b'abort\n', False),
            (b'preserve\n', True),
            (b'', True),
        ):
            with (
                self.subTest(request=request),
                STAGE.admit_release_payload(fixture.repository, source) as payload,
            ):
                parent, child = socket.socketpair()
                backing = payload.home.parent
                with parent, child:
                    child.settimeout(2)
                    parent.settimeout(2)
                    parent.sendall(request)
                    parent.shutdown(socket.SHUT_WR)
                    if request:
                        STAGE._release_exchange(
                            child, payload, fixture.root / 'never', None
                        )
                    else:
                        with self.assertRaisesRegex(
                            STAGE.StageError, 'backing retained'
                        ):
                            STAGE._release_exchange(
                                child, payload, fixture.root / 'never', None
                            )
                    with parent.makefile('rb') as protocol:
                        self.assertEqual(protocol.readline(), b'ready\n')
                        self.assertEqual(
                            protocol.readline(), os.fsencode(payload.compiler) + b'\n'
                        )
                        self.assertEqual(
                            protocol.readline(),
                            os.fsencode(payload.parser_library) + b'\n',
                        )
                        self.assertEqual(
                            protocol.readline(),
                            os.fsencode(payload.parser_resources) + b'\n',
                        )
            self.assertEqual(backing.exists(), retained)
            if retained:
                shutil.rmtree(backing)
        self.assertFalse((fixture.root / 'never').exists())

    def test_release_exchange_uses_exact_provider_transport_and_existing_publisher(
        self,
    ):
        fixture = self.fixture
        home = fixture.root / 'private/home'
        payload = mock.Mock(spec=STAGE.AdmittedReleasePayload)
        payload.home = home
        payload.compiler = home / 'bin/jai'
        payload.parser_library = home / 'parser/library'
        payload.parser_resources = home / 'parser/headers'
        payload.preserve_backing.return_value = home.parent
        parent, child = socket.socketpair()
        transport = fixture.provider_transport
        destination = fixture.root / 'candidate'
        with parent, child:
            child.settimeout(2)
            parent.sendall(b'publish ' + os.fsencode(transport) + b'\n')
            STAGE._release_exchange(child, payload, destination, None)
        payload.publish.assert_called_once_with(destination, transport, None)

    def test_publication_uses_exact_admitted_tool_bytes(self):
        fixture = self.fixture
        source = self.source(link_release_shape(fixture.root / 'host'))
        original = source.tools.lld.read_bytes()
        transformed = original + b'# stripped\n'

        def transform(home, llvm_root, readelf):
            (home / 'bin/lld-linux').write_bytes(transformed)

        STAGE._strip_llvm.side_effect = transform
        with STAGE.admit_release_payload(fixture.repository, source) as admitted:
            self.assertEqual(source.tools.lld.read_bytes(), original)
            source.tools.lld.write_bytes(b'changed after admission')
            tree = fixture.root / 'final'
            archive = fixture.root / 'final.tar.xz'
            admitted.publish(tree, fixture.provider_transport, archive)
            STAGE.preflight_release(tree)
            self.assertEqual((tree / 'bin/lld-linux').read_bytes(), transformed)
            with tarfile.open(archive, 'r:xz') as reader:
                self.assertEqual(
                    reader.extractfile('final/bin/lld-linux').read(), transformed
                )


class FreshDistributionTests(unittest.TestCase):
    def setUp(self):
        self.fixture = StageFixture()
        self.addCleanup(self.fixture.close)
        self.tree = self.fixture.root / 'rjai-test-linux-x86_64'
        self.archive = self.fixture.root / 'rjai-test.tar.xz'

    def test_native_development_tree_uses_installed_tool_and_archive_names(self):
        for name in ('jai_foreign_support.lib', 'jai_i128_builtins.lib'):
            write(self.fixture.runtime_output / name, name.encode())
        for platform, compiler, linker, archiver, runtime in (
            ('win32', 'jai.exe', 'lld.exe', 'llvm-ar.exe', 'jai_runtime.lib'),
            ('darwin', 'jai', 'lld', 'llvm-ar', 'libjai_runtime.a'),
        ):
            with (
                self.subTest(platform=platform),
                mock.patch.object(STAGE.sys, 'platform', platform),
            ):
                home = self.fixture.root / f'installed 雪 {platform}'
                archive = home.with_suffix('.tar.xz')
                self.fixture.stage(home, archive=archive)
                with tarfile.open(archive) as package:
                    for name in ('gdb', 'lldb'):
                        launcher = f'bin/jai-{name}'
                        self.assertEqual(
                            (home / launcher).exists(), platform != 'win32'
                        )
                        self.assertEqual(
                            f'{home.name}/{launcher}' in package.getnames(),
                            platform != 'win32',
                        )
                        self.assertIn(
                            f'{home.name}/lib/jai/jai_{name}.py', package.getnames()
                        )
                    for tool in (compiler, linker, archiver):
                        member = package.getmember(f'{home.name}/bin/{tool}')
                        self.assertEqual(member.mode, 0o755)
                    self.assertNotIn(f'{home.name}/bin/lld-linux', package.getnames())
                    self.assertIn(f'{home.name}/lib/jai/{runtime}', package.getnames())
                self.assertEqual(
                    (home / 'bin' / compiler).read_bytes(), b'compiler image'
                )
                self.assertTrue((home / 'bin' / linker).is_file())
                self.assertTrue((home / 'bin' / archiver).is_file())
                self.assertFalse((home / 'bin/lld-linux').exists())
                self.assertTrue((home / 'lib/jai' / runtime).is_file())
                self.assertTrue((home / STAGE.PROVIDER_INVENTORY).is_file())

    @unittest.skipUnless(os.name == 'posix', 'macOS development tools')
    def test_macos_keeps_tools_beside_their_own_libraries(self):
        fixture = self.fixture
        external = fixture.root / "LLVM 雪 '$(false)'"
        probe = b'#!/bin/sh\n[ -f "$0.lib" ] || exit 3\nprintf "%s\\\\0" "$@"\n'
        fixture.lld_source = write(external / 'lld', probe, 0o755)
        fixture.archive_tool = write(external / 'llvm-ar', probe, 0o755)
        for path in (fixture.lld_source, fixture.archive_tool):
            write(path.with_suffix('.lib'))
        with mock.patch.object(STAGE.sys, 'platform', 'darwin'):
            self.fixture.stage(self.tree, archive=self.archive)
        moved = fixture.root / 'moved install'
        moved.mkdir()
        with tarfile.open(self.archive) as package:
            package.extractall(moved, filter='data')
        args = ['', '雪', "two ' words", '$(false)', '*']
        for tool in ('lld', 'llvm-ar'):
            installed = moved / self.tree.name / 'bin' / tool
            self.assertFalse(installed.is_symlink())
            result = subprocess.run(
                [installed, *args],
                env={'PATH': ''},
                capture_output=True,
                check=True,
                timeout=10,
            )
            self.assertEqual(
                result.stdout, b''.join(os.fsencode(arg) + b'\0' for arg in args)
            )
            (external / tool).rename(external / (tool + '.moved'))
            result = subprocess.run(
                [installed, *args],
                env={'PATH': str(self.tree / 'bin')},
                capture_output=True,
                check=False,
                timeout=10,
            )
            self.assertNotEqual(result.returncode, 0)

    @unittest.skipUnless(os.name == 'posix', 'Bash launchers')
    def test_debugger_launchers_resolve_installed_formatters(self):
        relative = 'crates/jai_driver/debugger'
        source = Path(__file__).resolve().parents[1] / relative
        for name in ('gdb', 'lldb'):
            for file in (f'jai-{name}', f'jai_{name}.py'):
                shutil.copy(source / file, self.fixture.repository / relative / file)
        home = self.fixture.root / '雪 "quote" \\ `1+1`\ninstall'
        self.fixture.stage(home)
        for name, args in (
            (
                'gdb',
                [
                    '-nx',
                    '-batch',
                    '-ex',
                    'python import os; print(os.fsencode(next(p.__call__.__code__.co_filename for p in gdb.pretty_printers if getattr(p, "name", None) == "jai")).hex())',
                ],
            ),
            (
                'lldb',
                [
                    '-x',
                    '-b',
                    '-o',
                    'script import os; print(os.fsencode(jai_lldb.__file__).hex())',
                ],
            ),
        ):
            with self.subTest(name=name):
                if not shutil.which(name):
                    self.skipTest(f'requires {name} with Python support')
                link = self.fixture.root / f'launch {name}'
                link.symlink_to(Path(home.name) / f'bin/jai-{name}')
                result = subprocess.run(
                    [f'./{link.name}', *args],
                    cwd=self.fixture.root,
                    capture_output=True,
                    timeout=20,
                    check=True,
                )
                script = home.resolve() / f'lib/jai/jai_{name}.py'
                self.assertIn(os.fsencode(script).hex().encode(), result.stdout)

    def test_binding_parser_payload_supplies_relative_selection_or_refuses_before_output(
        self,
    ):
        root = self.fixture.root / 'llvm'
        library = write(root / STAGE.BINDING_PARSER_LIBRARY, b'selected parser')
        header = write(
            root / STAGE.BINDING_PARSER_RESOURCES / 'include/stddef.h',
            b'builtin header',
        )
        notice = write(root / 'clang-notice', b'selected Clang notice')
        parser = STAGE.BindingParserSource(root, notice)
        config = STAGE.BINDING_PARSER_CONFIG
        write(self.fixture.repository / config, b'development selection')

        # Keep the publisher real; only substitute payload identities to avoid
        # making ordinary packaging controls download or stage a 211 MiB ELF.
        header_sha256 = hashlib.sha256(b'stddef.h\0' + STAGE.digest(header)).hexdigest()
        with mock.patch.multiple(
            STAGE,
            linux_arm64=mock.Mock(return_value=False),
            BINDING_PARSER_SHA256=STAGE.digest(library).hex(),
            BINDING_HEADERS_SHA256=header_sha256,
            BINDING_PARSER_NOTICE_SHA256=STAGE.digest(notice).hex(),
        ):
            header_contents = header.read_bytes()
            header.unlink()
            with self.assertRaisesRegex(
                STAGE.StageError, 'resource headers do not match'
            ):
                self.fixture.stage(self.tree, binding_parser=parser)
            self.assertFalse(self.tree.exists())
            write(header, header_contents)

            for missing in (library, notice):
                with self.subTest(missing=missing.name):
                    contents = missing.read_bytes()
                    missing.unlink()
                    with self.assertRaises(FileNotFoundError) as error:
                        self.fixture.stage(self.tree, binding_parser=parser)
                    self.assertEqual(Path(error.exception.filename), missing)
                    self.assertFalse(self.tree.exists())
                    write(missing, contents)

            provider_records = self.fixture.provider_records.copy()
            for reserved in (config, STAGE.BINDING_PARSER_PREFIX / 'lib/libz.so.1'):
                with self.subTest(provider_overlay=reserved):
                    self.fixture.provider_records = [
                        *provider_records,
                        (write(root / 'unrelated-provider'), str(reserved)),
                    ]
                    self.fixture.write_provider_plan()
                    with self.assertRaisesRegex(
                        STAGE.StageError, 'distribution-owned file'
                    ):
                        self.fixture.stage(self.tree, binding_parser=parser)
                    self.assertFalse(self.tree.exists())
            self.fixture.provider_records = provider_records
            self.fixture.write_provider_plan()

            self.fixture.stage(self.tree, binding_parser=parser, archive=self.archive)

        installed_library = self.tree / 'lib/jai/binding-parser/lib/libclang.so.23.1'
        installed_resource = self.tree / 'lib/jai/binding-parser/lib/clang/23'
        self.assertEqual(installed_library.read_bytes(), b'selected parser')
        self.assertEqual(
            sorted(path.name for path in installed_library.parent.iterdir()),
            ['clang', 'libclang.so.23.1'],
        )
        self.assertEqual(
            (installed_resource / 'include/stddef.h').read_bytes(), header_contents
        )
        selection = (self.tree / config).read_text(encoding='utf-8')
        self.assertIn(
            f'library = "{installed_library.relative_to(self.tree)}"', selection
        )
        self.assertIn(
            f'resources = "{installed_resource.relative_to(self.tree)}"', selection
        )
        with tarfile.open(self.archive) as archive:
            self.assertEqual(
                archive.extractfile(f'{self.tree.name}/{config}').read().decode(),
                selection,
            )
        self.assertEqual(
            (self.fixture.repository / config).read_bytes(), b'development selection'
        )

    def test_fresh_layout_generated_and_provider_overlays_and_empty_sources(self):
        header = self.fixture.provider_records[1][0]
        header.chmod(0o600)
        header.write_bytes(b'')
        header.chmod(0o400)
        self.fixture.stage(self.tree)
        STAGE.verify_tree(self.tree, self.fixture.plan())
        self.assertEqual(
            (self.tree / 'modules/Compiler/module.jai').read_bytes(),
            b'crates/jai_compiler_schema/generated/compiler_module.jai',
        )
        self.assertEqual(
            (self.tree / 'modules/stb_image/module.jai').read_bytes(),
            b'modules/stb_image/module.jai',
        )
        self.assertEqual((self.tree / 'modules/empty/empty.jai').read_bytes(), b'')
        self.assertEqual(
            (self.tree / 'modules/stb_image/include/stb_image.h').read_bytes(), b''
        )
        for name, source in (
            ('lld-linux', self.fixture.lld_source),
            ('llvm-ar', self.fixture.archive_tool),
        ):
            installed = self.tree / 'bin' / name
            self.assertEqual(installed.read_bytes(), source.read_bytes())
            self.assertEqual(stat.S_IMODE(installed.stat().st_mode), 0o755)
        debugger = self.fixture.repository / 'crates/jai_driver/debugger'
        for name, installed in (
            ('jai-gdb', 'bin/jai-gdb'),
            ('jai-lldb', 'bin/jai-lldb'),
            ('jai_gdb.py', 'lib/jai/jai_gdb.py'),
            ('jai_lldb.py', 'lib/jai/jai_lldb.py'),
        ):
            self.assertEqual(
                (self.tree / installed).read_bytes(), (debugger / name).read_bytes()
            )
        for retired in (
            'bin/lldb-dap',
            'bin/lldb-server',
            'lib/jai/lldb',
            'lib/jai/tools',
        ):
            self.assertFalse((self.tree / retired).exists())

    def test_existing_install_directory_file_and_symlink_are_untouched(self):
        self.fixture.stage(self.tree)
        expected = (self.tree / 'bin/jai').read_bytes()
        other = write(self.fixture.root / 'valuable', b'valuable data')
        link = self.fixture.root / 'link'
        link.symlink_to(self.tree, target_is_directory=True)
        empty = self.fixture.root / 'empty'
        empty.mkdir()
        for destination in (self.tree, other, link, empty):
            with (
                self.subTest(destination=destination),
                self.assertRaisesRegex(STAGE.StageError, 'already exists'),
            ):
                self.fixture.stage(destination)
        self.assertEqual((self.tree / 'bin/jai').read_bytes(), expected)
        self.assertEqual(other.read_bytes(), b'valuable data')
        self.assertTrue(link.is_symlink())
        self.assertEqual(list(empty.iterdir()), [])

    def test_existing_archive_is_untouched_and_tree_not_acquired(self):
        write(self.archive, b'valuable archive')
        with self.assertRaisesRegex(STAGE.StageError, 'already exists'):
            self.fixture.stage(self.tree, archive=self.archive)
        self.assertEqual(self.archive.read_bytes(), b'valuable archive')
        self.assertFalse(self.tree.exists())

    def test_source_symlink_components_are_rejected(self):
        modules = self.fixture.repository / 'modules'
        moved = self.fixture.repository / 'original-modules'
        modules.rename(moved)
        modules.symlink_to(moved, target_is_directory=True)
        with self.assertRaisesRegex(STAGE.StageError, 'not a regular directory'):
            self.fixture.stage(self.tree)
        self.assertFalse(self.tree.exists())

    def test_source_provider_leaf_symlinks_are_rejected(self):
        source = self.fixture.provider_records[1][0]
        replacement = write(self.fixture.root / 'original-header')
        source.unlink()
        source.symlink_to(replacement)
        with self.assertRaisesRegex(STAGE.StageError, 'not a regular file'):
            self.fixture.stage(self.tree)

    def test_empty_provider_selection_and_aarch64_runtime(self):
        self.fixture.provider_records = self.fixture.provider_records[-1:]
        self.fixture.write_provider_plan()
        target = self.fixture.root / 'aarch64'
        for name in STAGE.AARCH64_REQUIRED:
            write(target / name, name.encode())
        write(target / 'runtime.receipt', ARM_RECEIPT)
        self.fixture.stage(self.tree, target)
        self.assertFalse((self.tree / 'modules/stb_image/linux').exists())
        self.assertEqual(
            (
                self.tree / 'lib/jai/aarch64-unknown-linux-gnu/runtime.receipt'
            ).read_bytes(),
            ARM_RECEIPT,
        )

    def test_old_arm_receipt_requires_rebuild_before_staging(self):
        target = self.fixture.root / 'aarch64'
        for name in STAGE.AARCH64_REQUIRED:
            write(target / name, name.encode())
        write(
            target / 'runtime.receipt',
            ARM_RECEIPT.replace(b'runtime_source_identity=' + b'b' * 64 + b'\n', b''),
        )
        with self.assertRaisesRegex(STAGE.StageError, 'rebuild the SDK'):
            self.fixture.stage(self.tree, target)
        self.assertFalse(self.tree.exists())

    def test_aarch64_omits_only_gcc_plugin_tree(self):
        target = self.fixture.root / 'aarch64'
        for name in STAGE.AARCH64_REQUIRED:
            write(target / name, name.encode())
        write(target / 'runtime.receipt', ARM_RECEIPT)
        gcc = f'sysroot/usr/lib/gcc/{STAGE.AARCH64_TARGET}/16.2.0'
        plugin = f'{gcc}/plugin'
        header = write(target / plugin / 'include/gcc-plugin.h')
        link = target / plugin / 'link'
        link.symlink_to(header)
        with self.assertRaisesRegex(STAGE.StageError, 'not a regular file'):
            self.fixture.plan(target)
        link.unlink()
        retained = (
            f'{gcc}/libgcc.a',
            f'{gcc}/include/plugin/header.h',
            'sysroot/lib/gconv/codec.so',
        )
        for name in retained:
            write(target / name, name.encode())
        self.fixture.stage(self.tree, target, self.archive)
        self.assertTrue(header.is_file())
        installed = self.tree / STAGE.AARCH64_PREFIX
        prefix = f'{self.tree.name}/{STAGE.AARCH64_PREFIX}'
        self.assertFalse((installed / plugin).exists())
        with tarfile.open(self.archive) as reader:
            self.assertFalse(
                any(
                    (name + '/').startswith(f'{prefix}/{plugin}/')
                    for name in reader.getnames()
                )
            )
            for name in retained:
                self.assertEqual((installed / name).read_bytes(), name.encode())
                self.assertEqual(
                    reader.extractfile(f'{prefix}/{name}').read(), name.encode()
                )

    def test_incomplete_target_and_missing_provider_preserve_existing_install(self):
        old = write(self.fixture.root / 'old-install/sentinel', b'prior install')
        for source in (self.fixture.provider_records[1][0],):
            source.unlink()
        with self.assertRaises(OSError):
            self.fixture.stage(self.tree)
        self.assertEqual(old.read_bytes(), b'prior install')
        self.assertFalse(self.tree.exists())
        target = self.fixture.root / 'aarch64'
        target.mkdir()
        with self.assertRaises(OSError):
            self.fixture.plan(target)

    def test_payload_collisions_traversal_and_input_overlap(self):
        source = self.fixture.provider_records[0][0]
        original = list(self.fixture.provider_records)
        for destination in (
            '../escape',
            '/absolute',
            'bin/jai',
            'bin/lld-linux',
            'bin/llvm-ar',
            'lib/jai/jai_lldb.py',
            'modules/Preload/module.jai',
            'modules/stb_image',
        ):
            with self.subTest(destination=destination):
                self.fixture.provider_records = [*original, (source, destination)]
                self.fixture.write_provider_plan()
                with self.assertRaises(STAGE.StageError):
                    self.fixture.stage(self.tree)
                self.assertFalse(self.tree.exists())
        self.fixture.provider_records = original
        self.fixture.write_provider_plan()
        with self.assertRaisesRegex(STAGE.StageError, 'overlaps staged input'):
            self.fixture.stage(self.fixture.repository / 'modules/new-dist')
        with self.assertRaisesRegex(STAGE.StageError, 'overlaps staged input'):
            self.fixture.stage(
                self.tree, archive=self.fixture.repository / 'modules/new.tar.xz'
            )
        with self.assertRaises(STAGE.StageError):
            self.fixture.stage(self.tree, archive=self.tree / 'archive.tar.xz')

    @unittest.skipUnless(hasattr(os, 'SEEK_HOLE'), 'requires hole detection')
    def test_compressed_input_copies_in_process_from_start(self):
        source = write(self.fixture.root / 'compressed', b'compiler' * 1024)
        with source.open('rb') as stream:
            try:
                stream.seek(0, os.SEEK_HOLE)
            except OSError:
                self.skipTest('filesystem does not support hole detection')
        # Simulate transparent compression even on an uncompressed filesystem.
        metadata = mock.Mock(st_blocks=1, st_size=source.stat().st_size)
        with (
            mock.patch.object(STAGE, 'regular_source', return_value=metadata),
            mock.patch.object(STAGE.subprocess, 'run', side_effect=AssertionError),
        ):
            STAGE.copy_distribution_file(source, self.tree, 'cp')
        self.assertEqual(self.tree.read_bytes(), source.read_bytes())

    @unittest.skipUnless(shutil.which('cp'), 'requires sparse copy support')
    def test_sparse_copy_preserves_holes_and_trailing_data(self):
        source = write(self.fixture.root / 'sparse', b'start')
        with source.open('r+b') as stream:
            stream.seek(4 << 20)
            stream.write(b'end')
        if source.stat().st_blocks * 512 >= source.stat().st_size:
            self.skipTest('filesystem does not expose sparse allocation')
        STAGE.copy_distribution_file(source, self.tree, 'cp')
        self.assertEqual(STAGE.digest(self.tree), STAGE.digest(source))
        self.assertLess(self.tree.stat().st_blocks * 512, self.tree.stat().st_size)

    def test_copy_failure_and_source_runtime_provider_corruption_remove_only_created_tree(
        self,
    ):
        prior = write(self.fixture.root / 'prior/sentinel', b'prior bytes')
        with (
            mock.patch.object(
                STAGE.shutil, 'copyfileobj', side_effect=OSError('copy refused')
            ),
            self.assertRaisesRegex(OSError, 'copy refused'),
        ):
            self.fixture.stage(self.tree)
        self.assertFalse(self.tree.exists())
        real_copy = shutil.copyfileobj
        for relative in (
            'modules/Preload/module.jai',
            'modules/stb_image/linux/stb_image',
            'bin/lld-linux',
            'bin/llvm-ar',
            'lib/jai/libjai_runtime.a',
            'lib/jai/libjai_foreign_support.a',
            'lib/jai/libjai_i128_builtins.a',
        ):
            with self.subTest(relative=relative):

                def corrupt(source, output, relative=relative):
                    real_copy(source, output)
                    if Path(output.name).relative_to(self.tree).as_posix() == relative:
                        source.seek(0)
                        first = source.read(1)[0]
                        output.seek(0)
                        output.write(bytes([first ^ 1]))

                with (
                    mock.patch.object(STAGE.shutil, 'copyfileobj', corrupt),
                    self.assertRaisesRegex(
                        STAGE.StageError, 'content or mode mismatch'
                    ),
                ):
                    self.fixture.stage(self.tree)
                self.assertFalse(self.tree.exists())
        self.assertEqual(prior.read_bytes(), b'prior bytes')

    def test_restrictive_umask_and_deterministic_archive_with_epoch_and_fallback(self):
        previous = os.umask(0o077)
        self.addCleanup(os.umask, previous)
        for epoch in (None, '1700000000'):
            with self.subTest(epoch=epoch):
                environment = {} if epoch is None else {'SOURCE_DATE_EPOCH': epoch}
                with mock.patch.dict(os.environ, environment, clear=True):
                    results = []
                    for number in (1, 2):
                        parent = self.fixture.root / f'epoch-{epoch}-{number}'
                        parent.mkdir()
                        tree, archive = (
                            parent / self.tree.name,
                            parent / 'output.tar.xz',
                        )
                        self.fixture.stage(tree, archive=archive)
                        results.append(archive.read_bytes())
                        STAGE.verify_archive(archive, tree.name, self.fixture.plan())
                        extracted = parent / 'extracted'
                        extracted.mkdir()
                        with tarfile.open(archive) as reader:
                            self.assertEqual(
                                {entry.mtime for entry in reader}, {int(epoch or 0)}
                            )
                        # Independent system tar validates actual consumer extraction.
                        self.assertIsNotNone(
                            TAR, 'independent archive validation requires tar'
                        )
                        self.assertIsNotNone(XZ, 'tar extraction requires xz')
                        subprocess.run(
                            [TAR, '-xJpf', str(archive), '-C', str(extracted)],
                            check=True,
                            timeout=30,
                            env={'PATH': str(Path(XZ).parent)},
                        )
                        STAGE.verify_tree(extracted / tree.name, self.fixture.plan())
                        self.assertEqual(stat.S_IMODE(tree.stat().st_mode), 0o755)
                    self.assertEqual(results[0], results[1])

    def test_partial_archive_failure_removes_both_created_outputs(self):
        with (
            mock.patch.object(
                STAGE.tarfile.TarFile, 'addfile', side_effect=OSError('archive refused')
            ),
            self.assertRaisesRegex(OSError, 'archive refused'),
        ):
            self.fixture.stage(self.tree, archive=self.archive)
        self.assertFalse(self.tree.exists())
        self.assertFalse(self.archive.exists())

    def test_archive_validation_failure_removes_created_outputs(self):
        real_addfile = tarfile.TarFile.addfile

        def wrong_mode(archive, member, fileobj=None):
            if member.name == f'{self.tree.name}/bin/jai':
                member.mode = 0o600
            real_addfile(archive, member, fileobj)

        with (
            mock.patch.object(tarfile.TarFile, 'addfile', wrong_mode),
            self.assertRaisesRegex(STAGE.StageError, 'invalid archive file'),
        ):
            self.fixture.stage(self.tree, archive=self.archive)
        self.assertFalse(self.tree.exists())
        self.assertFalse(self.archive.exists())

    def test_empty_required_module_is_not_an_ordinary_empty_source(self):
        write(self.fixture.repository / 'modules/Preload/module.jai', b'')
        with self.assertRaisesRegex(
            STAGE.StageError, 'empty required distribution input'
        ):
            self.fixture.stage(self.tree)
        self.assertFalse(self.tree.exists())

    def test_archive_duplicate_extra_link_mode_and_content_rejected(self):
        self.fixture.stage(self.tree, archive=self.archive)
        original = self.archive.read_bytes()
        for kind in ('duplicate', 'extra', 'link', 'mode', 'content'):
            with self.subTest(kind=kind):
                output = io.BytesIO()
                with (
                    tarfile.open(fileobj=io.BytesIO(original), mode='r:xz') as source,
                    tarfile.open(fileobj=output, mode='w:xz') as target,
                ):
                    for entry in source:
                        data = (
                            source.extractfile(entry).read() if entry.isfile() else None
                        )
                        if entry.name == f'{self.tree.name}/bin/jai':
                            if kind == 'link':
                                entry.type, entry.linkname, entry.size = (
                                    tarfile.SYMTYPE,
                                    '/unowned',
                                    0,
                                )
                                data = None
                            elif kind == 'mode':
                                entry.mode = 0o600
                            elif kind == 'content':
                                data = b'x' * len(data)
                            target.addfile(
                                entry, io.BytesIO(data) if data is not None else None
                            )
                            if kind == 'duplicate':
                                target.addfile(entry, io.BytesIO(data))
                            continue
                        target.addfile(
                            entry, io.BytesIO(data) if data is not None else None
                        )
                    if kind == 'extra':
                        entry = tarfile.TarInfo(f'{self.tree.name}/unexpected')
                        target.addfile(entry, io.BytesIO())
                self.archive.write_bytes(output.getvalue())
                with self.assertRaises(STAGE.StageError):
                    STAGE.verify_archive(
                        self.archive, self.tree.name, self.fixture.plan()
                    )

    def test_cleanup_failure_keeps_primary_cause_and_names_retained_output(self):
        real_remove = shutil.rmtree
        with (
            mock.patch.object(
                STAGE.shutil, 'copyfileobj', side_effect=OSError('primary copy failure')
            ),
            mock.patch.object(
                STAGE.shutil, 'rmtree', side_effect=OSError('cleanup refusal')
            ),
            self.assertRaisesRegex(
                STAGE.StageError, 'primary copy failure; cannot remove created output'
            ) as error,
        ):
            self.fixture.stage(self.tree)
        self.assertIn(str(self.tree), str(error.exception))
        real_remove(self.tree)

    def test_invalid_epoch_refused_before_output_acquisition(self):
        for value in ('-1', '4294967296', 'not-a-number'):
            with (
                self.subTest(value=value),
                mock.patch.dict(os.environ, {'SOURCE_DATE_EPOCH': value}),
                self.assertRaises(
                    ValueError if value == 'not-a-number' else STAGE.StageError
                ),
            ):
                self.fixture.stage(self.tree, archive=self.archive)
            self.assertFalse(self.tree.exists())

    def test_shell_help_and_invalid_archive_option(self):
        script = Path(__file__).with_name('stage-dist.sh')
        help_result = subprocess.run(
            [str(script), '--help'],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(help_result.returncode, 0)
        self.assertIn('[--archive <fresh.tar.xz>]', help_result.stdout)
        self.assertEqual(help_result.stderr, '')
        refusal = subprocess.run(
            [str(script), str(self.tree), '--archive'],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(refusal.returncode, 2)
        self.assertEqual(refusal.stdout, '')
        self.assertIn('--archive requires', refusal.stderr)
        self.assertFalse(self.tree.exists())

    def test_python_entry_forwards_archive_and_keeps_stdout_empty(self):
        arguments = [
            self.tree,
            self.fixture.repository,
            self.fixture.compiler,
            self.fixture.lld_source,
            self.fixture.runtime_archive,
            self.fixture.runtime_output,
            self.fixture.provider_transport,
            '',
            self.archive,
        ]
        environment = {'PATH': '', 'JAI_LLVM_AR': str(self.fixture.archive_tool)}
        result = subprocess.run(
            [
                sys.executable,
                '-IB',
                str(Path(__file__).with_name('stage_dist.py')),
                *map(str, arguments),
            ],
            env=environment,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, '')
        STAGE.verify_archive(self.archive, self.tree.name, self.fixture.plan())

    def test_archive_probe_accepts_native_archive_formats(self):
        for archive_format in ('gnu', 'darwin', 'coff'):
            with self.subTest(archive_format=archive_format):
                tool = archive_wrapper(self.fixture.archive_tool, archive_format)
                with mock.patch.dict(os.environ, {'JAI_LLVM_AR': str(tool)}):
                    self.assertEqual(STAGE.resolve_archive_source(), tool)

    def test_archive_probe_rejects_success_without_member(self):
        tool = write(
            self.fixture.archive_tool,
            b'#!/bin/sh\nif [ "$1" = rcsD ]; then printf \'!<arch>\\n\' > "$2"; fi\n',
            0o755,
        )
        with (
            mock.patch.dict(os.environ, {'JAI_LLVM_AR': str(tool)}),
            self.assertRaises(STAGE.StageError),
        ):
            STAGE.resolve_archive_source()

    def test_archive_tool_selection_rejects_broken_override(self):
        with (
            mock.patch.dict(
                os.environ,
                {
                    'PATH': str(self.fixture.archive_tool.parent),
                    'JAI_LLVM_AR': 'missing',
                },
                clear=True,
            ),
            self.assertRaisesRegex(STAGE.StageError, 'no fallback'),
        ):
            STAGE.resolve_archive_source()
        with mock.patch.dict(
            os.environ, {'JAI_LLVM_AR': str(self.fixture.archive_tool)}, clear=True
        ):
            self.assertEqual(STAGE.resolve_archive_source(), self.fixture.archive_tool)

    def test_relative_symlink_tool_overrides_resolve_from_caller_directory(self):
        links = self.fixture.root / 'links'
        links.mkdir()
        (links / 'selected-lld').symlink_to(self.fixture.lld_source)
        (links / 'selected-ar').symlink_to(self.fixture.archive_tool)
        environment = os.environ.copy()
        environment.update(
            JAI_LLD='links/selected-lld', JAI_LLVM_AR='links/selected-ar'
        )
        result = subprocess.run(
            [
                sys.executable,
                '-c',
                'import sys; sys.path.insert(0, sys.argv[1]); import stage_dist as s; print(s.resolve_lld_source()); print(s.resolve_archive_source())',
                str(Path(__file__).resolve().parent),
            ],
            cwd=self.fixture.root,
            env=environment,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            result.stdout.splitlines(),
            [str(self.fixture.lld_source), str(self.fixture.archive_tool)],
        )

    def test_macos_fallback_must_honor_flavor(self):
        with (
            mock.patch.object(sys, 'platform', 'darwin'),
            mock.patch.dict(
                os.environ, {'PATH': str(self.fixture.lld_source.parent)}, clear=True
            ),
        ):
            self.assertEqual(
                STAGE.resolve_lld_source(), self.fixture.lld_source.resolve()
            )
            write(self.fixture.lld_source, b'#!/bin/sh\nexit 0\n', 0o755)
            with self.assertRaisesRegex(STAGE.StageError, 'invalid flavor'):
                STAGE.resolve_lld_source()

    def test_lld_selection_and_flavor_failure(self):
        with mock.patch.dict(
            os.environ, {'PATH': str(self.fixture.lld_source.parent)}, clear=True
        ):
            self.assertEqual(STAGE.resolve_lld_source(), self.fixture.lld_source)
        with (
            mock.patch.dict(
                os.environ,
                {'PATH': str(self.fixture.root), 'JAI_LLD': 'missing'},
                clear=True,
            ),
            self.assertRaisesRegex(STAGE.StageError, 'does not fall back'),
        ):
            STAGE.resolve_lld_source()
        write(
            self.fixture.lld_source,
            b'#!/bin/sh\n[ "$2" = "Gnu" ] && exit 0\nexit 41\n',
            0o755,
        )
        with (
            mock.patch.dict(
                os.environ, {'JAI_LLD': str(self.fixture.lld_source)}, clear=True
            ),
            self.assertRaisesRegex(STAGE.StageError, '-flavor link --version.*41'),
        ):
            STAGE.resolve_lld_source()


if __name__ == '__main__':
    unittest.main(verbosity=2)
