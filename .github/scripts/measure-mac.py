"""One cold native build, sampling only compiler resource use and VM counters."""

import ctypes
import hashlib
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import time
import zipfile
from pathlib import Path


def arch(pid):
    # Darwin PROC_PIDARCHINFO: two 32-bit fields, cputype and cpusubtype.
    info = (ctypes.c_int * 2)()
    if proc_info(pid, 19, 0, info, 8) != 8:
        return '?'
    return {0x0100000C: 'arm64', 0x01000007: 'x86_64'}.get(info[0], str(info[0]))


def output(*args):
    return subprocess.run(
        args, check=False, capture_output=True, text=True, timeout=15
    ).stdout.strip()


def observe(root, start):
    table = {}
    for line in output(
        'ps', '-ax', '-o', 'pid=,ppid=,rss=,%cpu=,time=,comm='
    ).splitlines():
        parts = line.split(None, 5)
        if len(parts) == 6 and all(value.isdecimal() for value in parts[:3]):
            pid, parent, rss, cpu, used, name = parts
            table[int(pid)] = (int(parent), Path(name).name, int(rss), cpu, used)
    family = {root}
    while True:
        more = {pid for pid, row in table.items() if row[0] in family} - family
        if not more:
            break
        family.update(more)
    current = []
    for pid in sorted(family & table.keys()):
        parent, name, rss, cpu, used = table[pid]
        current.append((pid, name, arch(pid), rss, cpu, used))
    vm = output('vm_stat')
    counters = dict(re.findall(r'^([^:\n]+):\s+(\d+)\.', vm, re.MULTILINE))
    print(
        'sample',
        json.dumps({
            'seconds': round(time.monotonic() - start),
            'disk_mb': shutil.disk_usage('.').free // 2**20,
            'vm': counters,
            'swap': output('sysctl', '-n', 'vm.swapusage'),
            'pressure': output('sysctl', '-n', 'kern.memorystatus_vm_pressure_level'),
            'tasks': current,
        }),
    )


if __name__ == '__main__':
    proc_info = ctypes.CDLL('/usr/lib/libproc.dylib').proc_pidinfo
    proc_info.argtypes = [
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_uint64,
        ctypes.c_void_p,
        ctypes.c_int,
    ]
    print(
        'host',
        platform.machine(),
        arch(os.getpid()),
        sys.version,
        output('vm_stat').splitlines()[0],
    )
    print(
        'sample columns: elapsed seconds; task pid,name,arch,rss_KiB,cpu_percent,cpu_time'
    )
    start = time.monotonic()
    with subprocess.Popen([
        sys.executable,
        '-m',
        'cibuildwheel',
        'gometry',
        '--output-dir',
        'dist',
    ]) as build:
        while True:
            try:
                observe(build.pid, start)
            except Exception as exc:
                print('sample unavailable', type(exc).__name__)
            try:
                status = build.wait(timeout=15)
                break
            except subprocess.TimeoutExpired:
                pass
    print('build seconds', time.monotonic() - start, 'exit', status)
    reports = list(Path('target').glob('**/cargo-timing.html'))
    print('timing reports', reports)
    for report in reports:
        text = report.read_text()
        try:
            units, _ = json.JSONDecoder().raw_decode(
                text.partition('const UNIT_DATA =')[2].lstrip()
            )
            for unit in units:
                if unit['name'] in {
                    'gometry',
                    'proj-sys',
                    'gometry-spherical-sys',
                    'gometry-libtiff-sys',
                    'pyo3',
                    'numpy',
                }:
                    print('timing', json.dumps(unit))
        except (ValueError, TypeError, KeyError):
            print('Unknown timing format')
    if status:
        sys.exit(status)
    (wheel,) = Path('dist').glob('*cp315-cp315-macosx*arm64.whl')
    with zipfile.ZipFile(wheel) as z:
        (ext,) = [a for a in z.infolist() if a.filename.endswith('.so')]
        print(
            hashlib.sha256(z.read(ext)).hexdigest(),
            wheel.name,
            wheel.stat().st_size,
            ext.file_size,
            hashlib.sha256(wheel.read_bytes()).hexdigest(),
        )
    for requirement in (str(wheel.resolve()), 'gometry==2.2.2'):
        print('benchmark', requirement)
        subprocess.run(
            [
                'uv',
                'run',
                '--isolated',
                '--no-project',
                '--python',
                '3.15.1',
                '--with',
                requirement,
                '--with',
                'numpy==2.5.5',
                'python',
                '-I',
                '.github/scripts/installed-mac.py',
            ],
            check=True,
            timeout=240,
        )
