"""Train the installed Gres driver on application calls, never on a protocol mock."""

import hashlib
import json
import subprocess
import sys
from pathlib import Path

from pgo_process import known_profile_diagnostic, stage_generator, verify_runtime

from bench.pgo.database import client_env, endpoint, server

__all__ = ['known_profile_diagnostic', 'stage_generator', 'verify_runtime']
GENERATE_FLAGS = ()
ATOMIC_COUNTERS = True
BENCH = Path(__file__).resolve().parents[1]
# Percentages are a design mix of completed API calls, not elapsed-time shares.
# Bulk operations each represent a whole application call, not thousands of calls.
CASES = (
    ('lookup', '50', 512, ('fetch_described', 'execute_bound')),
    ('prepared-lookup', '16', 512, ('__pymethod__exchange__',)),
    ('pool', '33', 1024, ('fetch_described', 'reset')),
    ('repeated-insert', '0.75', 4, ('pack_group',)),
    ('row-copy', '0.15', 4, ('copy_in',)),
    ('spatial-arrow', '0.10', 4, ('stream_arrow',)),
)


def release_service(work: Path):
    return server(work / 'socket')


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def sample(case, env, log):
    command = (
        [sys.executable, str(BENCH / 'pgo/spatial.py')]
        if case == 'spatial-arrow'
        else [sys.executable, str(BENCH / 'workloads.py'), 'gres', case]
    )
    with log.open('w') as err:
        result = subprocess.run(
            command,
            env=env,
            cwd=log.parent,
            check=True,
            text=True,
            stdout=subprocess.PIPE,
            stderr=err,
            timeout=120,
        )
    return json.loads(result.stdout)


def collect(output: Path) -> Path:
    from gres import _lib

    output.mkdir(parents=True)
    image = digest(Path(_lib.__file__))
    leaves = [
        {'name': name, 'weight': weight, 'units': units, 'expected_functions': fns}
        for name, weight, units, fns in CASES
    ]
    plan = output / 'plan.json'
    plan.write_text(
        json.dumps(
            {
                'sources': {
                    str(p.relative_to(BENCH)): digest(p)
                    for p in (
                        Path(__file__),
                        BENCH / 'pgo/database.py',
                        BENCH / 'pgo/spatial.py',
                        BENCH / 'workloads.py',
                        BENCH / 'pooled.py',
                    )
                },
                'leaves': leaves,
            },
            indent=2,
        )
        + '\n'
    )
    with endpoint() as socket:
        for leaf in leaves:
            name = leaf['name']
            d = output / name
            d.mkdir()
            result = sample(
                name,
                {
                    **client_env(socket),
                    'LLVM_PROFILE_FILE': str(d / 'worker_%m_%p.profraw'),
                },
                d / 'training.log',
            )
            (d / 'result.json').write_text(json.dumps(result) + '\n')
            if name == 'spatial-arrow':
                units = result['units']
            else:
                runs = 1 + len(result['elapsed_ns'])
                units = (
                    runs
                    if name in ('repeated-insert', 'row-copy')
                    else runs * result['items']
                )
            if result['native_sha256'] != image or units != leaf['units']:
                raise RuntimeError(
                    f'{name}: wrong installed image or incomplete workload'
                )
            raw = sorted(d.glob('worker_*.profraw'))
            if not raw:
                raise RuntimeError(f'{name}: generator produced no process profile')
            leaf.update(
                image_sha256=image,
                raw_files=[{'path': str(p), 'sha256': digest(p)} for p in raw],
            )
    receipt = output / 'collection.json'
    receipt.write_text(
        json.dumps({'plan_sha256': digest(plan), 'leaves': leaves}, indent=2) + '\n'
    )
    return receipt


def test(output: Path) -> None:
    from gres import _lib

    # Held-out inputs/policies and the spatial path run inside the repaired wheel's
    # container. The ordinary distribution test job also runs the full package suite.
    image = digest(Path(_lib.__file__))
    with endpoint() as socket:
        # large-fetch reads Linux RSS through the workspace's stdlib-only procfs helper.
        # Expose just that project to the workers, not a source checkout of the driver.
        env = client_env(socket)
        env['PYTHONPATH'] = str(BENCH.parents[1] / 'benchroom')
        for case in (
            'uuid-lookup',
            'uncached-lookup',
            'large-fetch',
            'spatial-arrow',
            'repeated-insert',
            'row-copy',
        ):
            r = sample(case, env, output / f'{case}.log')
            if r['native_sha256'] != image:
                raise RuntimeError(f'{case}: tested a different native extension')
            (output / f'{case}.json').write_text(json.dumps(r) + '\n')
