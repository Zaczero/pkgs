"""Collect fresh, counterbalanced driver comparisons or render an existing result directory."""

import argparse
import asyncio
import hashlib
import itertools
import json
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
from pathlib import Path
from zipfile import ZipFile

from workloads import CASES, DEPLOYMENTS, DRIVERS, file_sha256

WORKER = Path(__file__).with_name('workloads.py')
ORDERS = tuple(itertools.permutations(DRIVERS))


def wheel_identity(wheel, native):
    """Check installed Python and native code, and retain exact artifact identities."""
    package, _ = native.__name__.split('.', 1)
    extension = Path(native.__file__)
    root = extension.parent.parent
    digests = {}
    with ZipFile(wheel) as archive:
        for member in archive.namelist():
            if member.startswith(package + '/') and member.endswith((
                '.py',
                '.so',
                '.pyd',
            )):
                with archive.open(member) as source:
                    digest = hashlib.file_digest(source, 'sha256').hexdigest()
                    if file_sha256(root / member) != digest:
                        raise ValueError(
                            f'installed {member} differs from the selected wheel'
                        )
                    digests[member] = digest
    return {
        'filename': wheel.name,
        'sha256': file_sha256(wheel),
        'native_sha256': digests[package + '/' + extension.name],
    }


def processor():
    """Name the CPU model for the published environment line."""
    try:
        for line in Path('/proc/cpuinfo').read_text().splitlines():
            if line.startswith('model name'):
                return line.split(':', 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or platform.machine()


def cpu_list(cpus):
    """Format a CPU set as Linux cpulist ranges, such as 8-11,24-27."""
    ranges = []
    for cpu in sorted(cpus):
        if ranges and cpu == ranges[-1][1] + 1:
            ranges[-1][1] = cpu
        else:
            ranges.append([cpu, cpu])
    return ','.join(str(a) if a == b else f'{a}-{b}' for a, b in ranges)


def cpu_limits(participants):
    """Record visible cgroup v2 bandwidth caps, including shared ancestor quotas.

    Compare the quota, period and consumers, not ephemeral cgroup names. An empty
    list means no visible cap; None means the unified hierarchy was not readable.
    """
    mount = Path('/sys/fs/cgroup')
    groups = {}
    for role, pid in participants.items():
        cgroups = Path(f'/proc/{pid}/cgroup').read_text().splitlines()
        relative = next((line[3:] for line in cgroups if line.startswith('0::')), None)
        if relative is None:
            if (mount / 'cgroup.controllers').exists():
                raise ValueError(
                    f'cannot locate {role} in the unified cgroup hierarchy'
                )
            return None
        path = mount / relative.lstrip('/')
        if '..' in path.parts or not path.is_dir():
            raise ValueError(f'cannot inspect {role} CPU quota at {path}')
        while True:
            groups.setdefault(path, []).append(role)
            if path == mount:
                break
            path = path.parent
    limits = []
    for group, roles in groups.items():
        # Root and descendants without the CPU controller need not have cpu.max.
        try:
            quota, period = (group / 'cpu.max').read_text().split()
        except FileNotFoundError:
            continue
        if quota != 'max':
            limits.append((sorted(roles), int(quota), int(period)))
    return [
        {'roles': roles, 'quota_us': quota, 'period_us': period}
        for roles, quota, period in sorted(limits)
    ]


async def cpu_placement(listener_pid):
    """Observe the backend while connected: after disconnect its PID may be reused."""
    from gres import Connection, scalar

    async with Connection() as db:
        pid = await db.fetch_one('SELECT pg_backend_pid()', row=scalar(int))
        participants = {'client': 'self', 'server': pid}
        if listener_pid is not None:
            participants['proxy'] = listener_pid
        return {
            'client_cpus': cpu_list(os.sched_getaffinity(0)),
            'server_cpus': cpu_list(os.sched_getaffinity(pid)),
            'cpu_limits': cpu_limits(participants),
        }


def run_block(driver, case, processes):
    """Run one driver's workload in `processes` concurrent fresh interpreters.

    The client CPU set stays fixed regardless of the number of copies. The block
    keeps every copy's timings but omits per-process memory, which is not
    comparable across concurrent copies.
    """
    workers = [
        subprocess.Popen(
            [sys.executable, str(WORKER), driver, case], stdout=subprocess.PIPE
        )
        for _ in range(processes)
    ]
    try:
        outputs = [worker.communicate(timeout=120)[0] for worker in workers]
    finally:
        for worker in workers:
            worker.kill()
            worker.wait()
    for worker in workers:
        if worker.returncode:
            raise subprocess.CalledProcessError(worker.returncode, worker.args)
    data, *others = (json.loads(output) for output in outputs)
    if processes == 1:
        return data
    for other in others:
        if other['native_sha256'] != data['native_sha256'] or other.get(
            'gometry_sha256'
        ) != data.get('gometry_sha256'):
            raise ValueError('concurrent copies loaded different native code')
        data['elapsed_ns'] += other['elapsed_ns']
        data['client_resources'] += other['client_resources']
    for field in ('start_rss_kib', 'peak_rss_kib'):
        data.pop(field, None)
    return data


def collect(directory, cases, wheel, geometry_wheel, rounds, processes):
    if 'lookup-latency' in cases and (
        tuple(cases) != ('lookup-latency',) or processes != 1
    ):
        raise ValueError('collect lookup-latency separately with one client process')
    if directory.exists():
        raise FileExistsError(f'output directory already exists: {directory}')
    for name in ('PGHOST', 'PGPORT', 'PGDATABASE', 'PGUSER'):
        if not os.environ.get(name):
            raise ValueError(f'set {name} for the disposable benchmark database')
    if not Path(os.environ['PGHOST']).is_absolute():
        raise ValueError('PGHOST must be an absolute Unix socket directory')
    import gres._lib as native

    artifacts = {'gres': wheel_identity(wheel, native)}
    if 'geoarrow' in cases:
        if geometry_wheel is None:
            raise ValueError(
                'geoarrow requires --gometry-wheel for the shared geometry implementation'
            )
        import gometry._lib as geometry

        artifacts['gometry'] = wheel_identity(geometry_wheel, geometry)
    route = None
    proxy_pid = None
    if any(case in DEPLOYMENTS for case in cases):
        if len(cases) != 1 or processes != 1:
            raise ValueError(
                'collect each deployment independently with one application process'
            )
        import socket
        import struct

        with socket.socket(socket.AF_UNIX) as sock:
            sock.connect(
                str(Path(os.environ['PGHOST']) / ('.s.PGSQL.' + os.environ['PGPORT']))
            )
            pid = struct.unpack(
                '3i', sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
            )[0]
        # Identify the actual listening process, not the backend selected by pg_backend_pid().
        listener = Path(f'/proc/{pid}/exe').resolve(strict=True)
        wanted = 'pgbouncer' if cases[0] == 'reservation-pgbouncer' else 'postgres'
        if listener.name != wanted:
            raise ValueError(
                f'{cases[0]} requires a {wanted} socket; found {listener.name}'
            )
        route = {
            'listener': wanted,
            'native_sha256': file_sha256(listener),
            'cpus': cpu_list(os.sched_getaffinity(pid)),
        }
        if wanted == 'pgbouncer':
            proxy_pid = pid
            binary = shutil.which('pgbouncer')
            if not binary or not listener.samefile(binary):
                raise ValueError('put the measured PgBouncer binary on PATH')
            route['version'] = subprocess.check_output(
                [binary, '--version'], text=True, timeout=10
            ).splitlines()[0]
    directory.mkdir(parents=True, exist_ok=False)
    # Every round runs each driver order once, so position effects cancel within a round.
    orders = ORDERS * rounds
    manifest = {
        'cases': cases,
        'orders': orders,
        'processes': processes,
        'cpu': processor(),
        # The server shares this host through a Unix socket, so its CPU set is readable.
        **asyncio.run(cpu_placement(proxy_pid)),
        'online_cpus': cpu_list(range(os.cpu_count() or 1)),
        'source_sha256': {
            p.name: hashlib.sha256(p.read_bytes()).hexdigest()
            for p in WORKER.parent.glob('*.py')
        },
        'artifacts': artifacts,
        **({'route': route} if route else {}),
    }
    (directory / 'manifest.json').write_text(json.dumps(manifest, indent=2))
    with (directory / 'samples.jsonl').open('x') as output:
        for case in cases:
            for block, order in enumerate(orders):
                for driver in order:
                    print(
                        f'{case}: block {block + 1}/{len(orders)}, {driver}',
                        file=sys.stderr,
                        flush=True,
                    )
                    data = run_block(driver, case, processes)
                    if (
                        driver == 'gres'
                        and data['native_sha256'] != artifacts['gres']['native_sha256']
                    ):
                        raise ValueError(
                            'loaded Gres extension differs from the selected wheel'
                        )
                    if (
                        case == 'geoarrow'
                        and data['gometry_sha256']
                        != artifacts['gometry']['native_sha256']
                    ):
                        raise ValueError(
                            'loaded geometry implementation differs from the selected wheel'
                        )
                    print(
                        json.dumps(dict(block=block, **data)), file=output, flush=True
                    )


def load(directory):
    """Validate one complete collection and return its manifest, cases, memory and driver versions."""
    from benchroom.stats import median_order_interval
    from charts import Case, Contrast

    manifest = json.loads((directory / 'manifest.json').read_text())
    samples = [
        json.loads(line)
        for line in (directory / 'samples.jsonl').read_text().splitlines()
    ]
    expected = [
        (case, n, driver)
        for case in manifest['cases']
        for n, order in enumerate(manifest['orders'])
        for driver in order
    ]
    if [(s['case'], s['block'], s['driver']) for s in samples] != expected:
        raise ValueError('incomplete or reordered collection; no comparison published')
    if (
        len({
            (
                s['server'],
                s['port'],
                s['server_started'],
                s['python'],
                s['gil'],
                s['machine'],
            )
            for s in samples
        })
        != 1
    ):
        raise ValueError('server or runtime changed; keep runs separate')
    versions = {}
    cases = []
    memory = {}
    for case in manifest['cases']:
        selected = [s for s in samples if s['case'] == case]
        if len({(s['items'], s.get('postgis')) for s in selected}) != 1:
            raise ValueError(f'{case}: unmatched workload')
        times = {}
        for driver in DRIVERS:
            arm = [s for s in selected if s['driver'] == driver]
            identity = {(s['native_sha256'], s['version']) for s in arm}
            if (
                len(identity) != 1
                or versions.setdefault(driver, arm[0]['version']) != arm[0]['version']
                or (
                    driver == 'gres'
                    and arm[0]['native_sha256']
                    != manifest['artifacts']['gres']['native_sha256']
                )
            ):
                raise ValueError(f'{driver} installation changed during collection')
            times[driver] = tuple(statistics.median(s['elapsed_ns']) / 1e6 for s in arm)
        gres, *peers = DRIVERS
        contrasts = []
        for peer in peers:
            ratios = [
                theirs / ours
                for ours, theirs in zip(times[gres], times[peer], strict=True)
            ]
            interval = median_order_interval(ratios, error_probability=0.05).interval
            if interval is None:
                raise ValueError(f'{case}: too few blocks for a 95% interval')
            contrasts.append(Contrast(peer, statistics.median(ratios), interval))
        cases.append(Case(case, times, tuple(contrasts)))
        if case == 'large-fetch' and all('peak_rss_kib' in s for s in selected):
            memory = {
                driver: tuple(
                    (s['peak_rss_kib'] - s['start_rss_kib']) / 1024
                    for s in selected
                    if s['driver'] == driver
                )
                for driver in DRIVERS
            }
    return manifest, cases, memory, versions, samples


def latency_summary(directory, manifest, samples):
    """Compare process-level percentiles, retaining every individual duration for replay."""
    from charts import ReadLatency

    if manifest['cases'] != ['lookup-latency'] or manifest['processes'] != 1:
        raise ValueError(
            'latency results require the standalone single-process lookup-latency workload'
        )
    reads = samples[0]['items'] * len(samples[0]['elapsed_ns'])
    medians = {d: [] for d in DRIVERS}
    tails = {d: [] for d in DRIVERS}
    for sample in samples:
        durations = sample['read_latency_ns']
        if len(durations) != reads or any(ns <= 0 for ns in durations):
            raise ValueError('missing or invalid individual read timings')
        medians[sample['driver']].append(statistics.median(durations) / 1000)
        tails[sample['driver']].append(
            statistics.quantiles(durations, n=20, method='inclusive')[-1] / 1000
        )
    return ReadLatency(
        medians,
        tails,
        reads,
        len(manifest['orders']),
        directory,
    )


def build_provenance(receipt_path, wheel):
    """Publish only portable identifiers, never local paths or the build environment."""
    receipt = json.loads(receipt_path.read_text())
    if receipt.get('optimization') != 'pgo':
        raise ValueError('receipt does not identify a profile-use build')
    measured = (receipt.get('published') or receipt['wheel'])['sha256']
    profile = receipt['profile']['sha256']
    if (
        measured != wheel['sha256']
        or len(profile) != 64
        or any(c not in '0123456789abcdef' for c in profile)
    ):
        raise ValueError('PGO receipt does not match the measured wheel and profile')
    return {
        'optimization': 'pgo',
        'target': receipt['target'],
        'profile_sha256': profile,
        'wheel_sha256': measured,
        'native_sha256': wheel['native_sha256'],
    }


def matched_placement(manifest, other):
    """Compare client and database resources. Only the proxied route adds a listener."""

    def limits(record):
        if record.get('cpu_limits') is None:
            return None
        return sorted(
            (roles, limit['quota_us'], limit['period_us'])
            for limit in record['cpu_limits']
            if (roles := sorted(set(limit['roles']) - {'proxy'}))
        )

    return all(
        manifest.get(k) == other.get(k) for k in ('cpu', 'client_cpus', 'server_cpus')
    ) and limits(manifest) == limits(other)


def report(
    directory,
    package,
    saturated_directory,
    latency_directory,
    pgo_receipt=None,
    deployments=None,
):
    from charts import NAMES, Saturated, render

    manifest, cases, memory, versions, samples = load(directory)
    first = samples[0]
    if manifest.get('processes', 1) != 1:
        raise ValueError('the main comparison must run one process per driver')

    def companion(folder):
        other, other_cases, _, _, other_samples = load(folder)
        fields = (
            'driver',
            'version',
            'native_sha256',
            'python',
            'gil',
            'machine',
            'server',
            'port',
            'server_started',
        )

        def identities(records):
            return {tuple(s[k] for k in fields) for s in records}

        if (
            identities(other_samples) != identities(samples)
            or not matched_placement(manifest, other)
            or other['artifacts']['gres'] != manifest['artifacts']['gres']
        ):
            raise ValueError(
                'companion collection used different software, server or CPU placement'
            )
        return other, other_cases, other_samples

    latency = None
    if latency_directory is not None:
        latency_manifest, _, latency_samples = companion(latency_directory)
        latency = latency_summary(latency_directory, latency_manifest, latency_samples)
    elif manifest['cases'] == ['lookup-latency']:
        latency = latency_summary(directory, manifest, samples)
    saturated = None
    if saturated_directory is not None:
        other, saturated_cases, _ = companion(saturated_directory)
        if (
            other.get('processes', 1) < 2
            or other['cases'] != manifest['cases']
            or other['artifacts'] != manifest['artifacts']
        ):
            raise ValueError(
                'concurrent comparison needs the same workloads and artifacts with multiple processes'
            )
        saturated = Saturated(
            saturated_cases,
            other['processes'],
            other['client_cpus'],
            saturated_directory,
        )
    service = []
    deployment_server = None
    proxy_placement = ''
    if deployments:
        for folder, expected in zip(deployments, DEPLOYMENTS, strict=True):
            spec, measured, _, peer_versions, records = load(folder)
            if (
                spec['cases'] != [expected]
                or spec['processes'] != 1
                or not matched_placement(manifest, spec)
                or any(
                    records[0][k] != first[k]
                    for k in ('server', 'machine', 'python', 'gil')
                )
                or peer_versions != versions
                or {(s['driver'], s['native_sha256']) for s in records}
                != {(s['driver'], s['native_sha256']) for s in samples}
                or spec['artifacts']['gres'] != manifest['artifacts']['gres']
                or spec['source_sha256'] != manifest['source_sha256']
                or any(
                    record.get('durability') != ['on', 'on', 'on']
                    or record['items'] != 128
                    for record in records
                )
            ):
                raise ValueError(
                    'deployment runs need matched drivers, sources, CPU placement and complete durable work'
                )
            started = records[0]['server_started']
            if deployment_server is not None and started != deployment_server:
                raise ValueError(
                    'deployment endpoints must reach the same server instance'
                )
            deployment_server = started
            if expected == 'reservation-pgbouncer':
                proxy_placement = placement(spec)
            service.append((folder, measured[0]))
    if package and (
        set(manifest['cases']) != set(CASES)
        or not service
        or not memory
        or not latency
        or not saturated
        or saturated.processes != 8
    ):
        raise ValueError(
            'publishing requires the direct and PgBouncer deployments, full comparison, memory, latency and eight-process runs'
        )
    provenance = (
        build_provenance(pgo_receipt, manifest['artifacts']['gres'])
        if pgo_receipt
        else None
    )
    server = ' '.join(first['server'].split()[:2])
    # postgis_full_version() opens with POSTGIS="<version> <revision>".
    postgis = next((s['postgis'] for s in samples if s.get('postgis')), '')
    if found := re.search(r'POSTGIS="([^ "]+)', postgis):
        server += f' with PostGIS {found[1]}'
    render(
        directory,
        cases,
        memory,
        {
            'python': 'CPython ' + first['python'].split()[0],
            'machine': first['machine'],
            'cpu': manifest.get('cpu', 'unrecorded'),
            'placement': placement(manifest),
            'proxy_placement': proxy_placement,
            'server': server,
            'drivers': ', '.join(
                f'{NAMES[driver]} {version}' for driver, version in versions.items()
            ),
        },
        package,
        saturated,
        latency,
        provenance,
        service,
    )


def placement(manifest):
    """Describe effective CPU affinity and finite quotas, including unpinned runs."""
    online = manifest.get('online_cpus')
    client, server = manifest.get('client_cpus'), manifest.get('server_cpus')
    parts = []
    if online is not None and not client == server == online:
        parts.append(f'Client pinned to CPUs {client} and server to CPUs {server}.')
    route = manifest.get('route', {})
    if route.get('listener') == 'pgbouncer':
        cpus = route['cpus']
        shared = ' (shared with PostgreSQL)' if cpus == server else ''
        parts.append(f'PgBouncer runs on CPUs {cpus}{shared}.')
    parts.extend(
        f'Cgroup CPU budget ({", ".join(limit["roles"])}): '
        f'{limit["quota_us"]} µs per {limit["period_us"]} µs period.'
        for limit in manifest.get('cpu_limits') or ()
    )
    return ' '.join(parts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    run = sub.add_parser(
        'collect',
        help='Measure installed drivers on a local socket and save raw timings',
    )
    run.add_argument('directory', type=Path, help='New output directory')
    run.add_argument(
        '--wheel', type=Path, required=True, help='Installed Gres wheel to verify'
    )
    run.add_argument(
        '--gometry-wheel',
        type=Path,
        help='Installed Gometry wheel to verify for GeoArrow',
    )
    run.add_argument(
        '--rounds',
        type=int,
        default=2,
        help='Repetitions of the six driver orders per workload (default: 2, twelve blocks)',
    )
    run.add_argument(
        '--case',
        action='append',
        choices=(*CASES, *DEPLOYMENTS, 'lookup-latency'),
        help='Select workloads (default: all)',
    )
    run.add_argument(
        '--processes',
        type=int,
        default=1,
        help='Concurrent copies of each driver per block on the same client CPUs (default: 1)',
    )
    render = sub.add_parser(
        'report', help='Generate charts and Markdown tables from complete measurements'
    )
    render.add_argument('directory', type=Path)
    render.add_argument(
        '--latency',
        type=Path,
        metavar='DIRECTORY',
        help='Add individual lookup timings from a matched lookup-latency collection',
    )
    render.add_argument(
        '--saturated',
        type=Path,
        metavar='DIRECTORY',
        help='Add a comparison collected with --processes from the same software',
    )
    render.add_argument(
        '--publish',
        type=Path,
        metavar='PACKAGE',
        help='Also replace the published charts, samples and results fragment in this package directory',
    )
    render.add_argument(
        '--deployments',
        type=Path,
        nargs=2,
        metavar=('DIRECT', 'PGBOUNCER'),
        help='Include the default-pool inventory service on direct PostgreSQL and tracking PgBouncer',
    )
    render.add_argument(
        '--pgo-receipt',
        type=Path,
        help='Local profile-use .build.json or tagged release.json for the measured wheel',
    )
    args = parser.parse_args()
    try:
        if args.command == 'collect':
            collect(
                args.directory,
                tuple(dict.fromkeys(args.case or CASES)),
                args.wheel,
                args.gometry_wheel,
                args.rounds,
                args.processes,
            )
        else:
            report(
                args.directory,
                args.publish,
                args.saturated,
                args.latency,
                args.pgo_receipt,
                args.deployments,
            )
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        parser.exit(1, f'{parser.prog}: {error}\n')


if __name__ == '__main__':
    main()
