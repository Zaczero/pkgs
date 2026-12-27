"""Profile admission rejects mismatched build inputs before compilation."""

import hashlib
import json
import shutil
import subprocess
import sys
from fractions import Fraction
from pathlib import Path

import pytest
from pgo import check_profile, phase_timeout_seconds, pipeline_flags
from pgo_process import collect as collect_process
from pgo_profile import integer_weights, merge
from wheels import compilation_identity

from bench.pgo.adapter import known_profile_diagnostic
from bench.pgo.build import generator_overlay

PACKAGE = Path(__file__).resolve().parents[1]
CONFIG = {'target': 'x86_64-unknown-linux-gnu'}


def test_generator_records_joined_worker_before_retirement(tmp_path, monkeypatch):
    import runpy
    from types import SimpleNamespace

    import h2corn

    package = tmp_path / 'package'
    supervisor = package / 'python/h2corn/_supervisor.py'
    supervisor.parent.mkdir(parents=True)
    shutil.copyfile(PACKAGE / 'python/h2corn/_supervisor.py', supervisor)
    helper_source = package / 'bench/pgo/worker.py'
    helper_source.parent.mkdir(parents=True)
    shutil.copyfile(PACKAGE / 'bench/pgo/worker.py', helper_source)
    original = supervisor.read_bytes()
    monkeypatch.setattr(h2corn, '__path__', [str(supervisor.parent), *h2corn.__path__])
    monkeypatch.setenv('PGO_WORKER_OUTPUT', str(tmp_path))
    monkeypatch.delitem(sys.modules, 'h2corn._pgo_collect', raising=False)
    try:
        with generator_overlay(package):
            symbols = runpy.run_path(str(supervisor), run_name='_pgo_supervisor_test')
            process = SimpleNamespace(pid=37, exitcode=None)
            process.join = lambda: setattr(process, 'exitcode', 0)
            worker = SimpleNamespace(process=process, forced_retirement_reap=False)
            receipt = tmp_path / 'exit-37.json'
            retired = []

            def retire(self, sentinel, instance, *, replacement):
                assert receipt.is_file()
                retired.append((sentinel, instance, replacement))

            supervisor_type = symbols['_Supervisor']
            monkeypatch.setattr(supervisor_type, 'retire_worker', retire)
            state = supervisor_type(
                app=None,
                config=h2corn.Config(),
                sockets=(),
                identity=None,
                prepared_config=None,
                selector=None,
                workers={9: worker},
                reload_cycle=symbols['_ReloadCycle'](target=8, replacement=9),
            )
            state.handle_worker_event(symbols['_WorkerEvent'].EXIT, 9)
            assert retired == [(9, worker, True)]
            assert json.loads(receipt.read_bytes()) == {
                'pid': 37,
                'exitcode': 0,
                'forced_retirement_reap': False,
            }
    finally:
        sys.modules.pop('h2corn._pgo_collect', None)
    assert supervisor.read_bytes() == original
    assert not (supervisor.parent / '_pgo_collect.py').exists()


@pytest.mark.parametrize(
    ('package', 'build_id', 'minutes'),
    [
        ('gometry', 'cp315-manylinux_aarch64', 120),
        ('gometry', 'cp315-manylinux_x86_64', 45),
        ('h2corn', 'cp315-manylinux_aarch64', 45),
    ],
)
def test_release_phase_budget(package, build_id, minutes):
    assert phase_timeout_seconds(package, build_id) == minutes * 60


@pytest.fixture
def profile(tmp_path, monkeypatch):
    # The interpreter already loaded ASan; child compiler tools must not preload it.
    monkeypatch.delenv('LD_PRELOAD', raising=False)
    monkeypatch.delenv('RUSTFLAGS', raising=False)
    monkeypatch.delenv('CARGO_ENCODED_RUSTFLAGS', raising=False)
    path = tmp_path / 'profile.profdata'
    path.write_bytes(b'profile admission fixture')
    manifest = {
        'sha256': hashlib.sha256(path.read_bytes()).hexdigest(),
        'compiler': subprocess.check_output(['rustc', '-vV'], text=True, timeout=15),
        'compilation': compilation_identity(PACKAGE),
        'target': CONFIG['target'],
        'rustflags': pipeline_flags(CONFIG),
        'python': sys.version,
    }
    path.with_suffix('.json').write_text(json.dumps(manifest))
    return path, manifest


@pytest.mark.parametrize(
    ('preinline', 'rustflags'),
    [
        (None, []),
        (True, []),
        (False, ['-Cllvm-args=-disable-preinline']),
    ],
)
def test_matching_profile_is_admitted(profile, preinline, rustflags):
    path, manifest = profile
    manifest['rustflags'] = rustflags
    path.with_suffix('.json').write_text(json.dumps(manifest))
    config = dict(CONFIG)
    if preinline is not None:
        config['preinline'] = preinline
    assert check_profile(path, PACKAGE, config) == manifest


@pytest.mark.parametrize(
    ('field', 'replacement', 'message'),
    [
        ('sha256', 'changed', 'digest changed'),
        ('compiler', 'different compiler', 'different Rust compiler'),
        ('compilation', {}, 'different source or dependencies'),
        ('rustflags', ['-Cllvm-args=-disable-preinline'], 'different target flags'),
        ('target', 'aarch64-unknown-linux-gnu', 'different target or Python'),
        ('python', 'different Python', 'different target or Python'),
    ],
)
def test_profile_build_mismatch_is_rejected(profile, field, replacement, message):
    path, manifest = profile
    manifest[field] = replacement
    path.with_suffix('.json').write_text(json.dumps(manifest))
    with pytest.raises(RuntimeError, match=message):
        check_profile(path, PACKAGE, CONFIG)


@pytest.mark.parametrize('name', ['RUSTFLAGS', 'CARGO_ENCODED_RUSTFLAGS'])
def test_even_empty_environment_flags_cannot_disable_pgo(profile, monkeypatch, name):
    path, _ = profile
    monkeypatch.setenv(name, '')
    with pytest.raises(RuntimeError, match='overrides the target PGO configuration'):
        check_profile(path, PACKAGE, CONFIG)


@pytest.mark.parametrize(
    ('symbol', 'discarded', 'known'),
    [
        pytest.param('15init_lib_module', 0, True, id='collection-initializer'),
        pytest.param('15init_lib_module', 1, False, id='discarded-executions'),
        pytest.param(
            'NtNtB2_15init_lib_module10ModuleExec18___pyo3_module_exec',
            0,
            True,
            id='inlined-initializer',
        ),
        pytest.param(
            'NtNtB2_15init_lib_module10ModuleExec18___pyo3_module_exec',
            1,
            False,
            id='inlined-discarded-executions',
        ),
        pytest.param('9serve_fds', 0, False, id='runtime-function'),
        pytest.param(
            '15init_lib_module10ModuleExec', 0, False, id='different-function'
        ),
    ],
)
def test_only_zero_count_collection_initializer_mismatch_is_known(
    symbol, discarded, known
):
    line = (
        'warning: _lib.2eca8a47fe7e16ac-cgu.0: '
        'function control flow change detected (hash mismatch) '
        f'_RNvCs414eAY2k0Yy_4__lib{symbol} Hash = 896858936009260866 '
        f'up to {discarded} count discarded'
    )
    assert known_profile_diagnostic(line) is known


def test_weights_normalize_by_useful_work():
    assert integer_weights([Fraction(36, 50000), Fraction(24, 40000)]) == [6, 5]


@pytest.mark.parametrize('shares', [[], [Fraction(0)], [Fraction(-1)]])
def test_nonpositive_profile_shares_are_rejected(shares):
    with pytest.raises(ValueError, match='must be positive'):
        integer_weights(shares)


@pytest.mark.parametrize('defect', ['missing', 'duplicate', 'work', 'plan-digest'])
def test_changed_collection_plan_is_rejected(tmp_path, defect):
    leaf = {
        'name': 'requests',
        'weight': '100',
        'units': 12,
        'expected_functions': ['serve'],
    }
    plan = tmp_path / 'plan.json'
    plan.write_text(json.dumps({'leaves': [leaf]}))
    collection = {
        'plan_sha256': hashlib.sha256(plan.read_bytes()).hexdigest(),
        'leaves': [dict(leaf)],
    }
    if defect == 'missing':
        collection['leaves'].clear()
    elif defect == 'duplicate':
        collection['leaves'].append(dict(leaf))
    elif defect == 'work':
        collection['leaves'][0]['units'] = 13
    else:
        collection['plan_sha256'] = 'changed'
    receipt = tmp_path / 'collection.json'
    receipt.write_text(json.dumps(collection))
    with pytest.raises(RuntimeError, match=r'plan|planned work'):
        merge(receipt, tmp_path / 'accepted', build={})
    assert not (tmp_path / 'accepted').exists()


@pytest.mark.parametrize('defect', ['image', 'units'])
def test_process_collection_rejects_wrong_worker(tmp_path, monkeypatch, defect):
    monkeypatch.delenv('LD_PRELOAD', raising=False)
    image = tmp_path / 'extension.so'
    image.write_bytes(b'extension image')
    expected_image = hashlib.sha256(image.read_bytes()).hexdigest()
    worker = tmp_path / 'worker.py'
    worker.write_text(
        'import json, os\n'
        'from pathlib import Path\n'
        "Path(os.environ['LLVM_PROFILE_FILE']).write_bytes(b'profile')\n"
        "print(json.dumps({'units': int(os.environ['UNITS']), "
        "'image_sha256': os.environ['IMAGE']}))\n"
    )
    monkeypatch.setenv('IMAGE', 'different' if defect == 'image' else expected_image)
    monkeypatch.setenv('UNITS', '2' if defect == 'units' else '1')
    output = tmp_path / 'collection'
    with pytest.raises(RuntimeError, match='wrong image or completed work'):
        collect_process(output, worker, image, units=1, functions=['entry'])
    assert not (output / 'collection.json').exists()


def test_process_collection_retains_worker_failure(tmp_path, monkeypatch):
    monkeypatch.delenv('LD_PRELOAD', raising=False)
    image = tmp_path / 'extension.so'
    image.write_bytes(b'extension image')
    worker = tmp_path / 'worker.py'
    worker.write_text(
        "import sys\nprint('training failed', file=sys.stderr)\nsys.exit(1)\n"
    )
    output = tmp_path / 'collection'
    with pytest.raises(RuntimeError, match='training process failed'):
        collect_process(output, worker, image, units=1, functions=['entry'])
    assert (output / 'workload/training.log').read_text() == 'training failed\n'
    assert not (output / 'collection.json').exists()
