import re
from unittest.mock import patch

import pyperf
import pytest

from benchroom.pyperf import load, load_with_metadata


def test_readings_remain_grouped_by_worker(tmp_path):
    benchmark = pyperf.Benchmark([
        pyperf.Run([1.0, 3.0], metadata={'name': 'encode', 'unit': 'second'}),
        pyperf.Run([6.0, 10.0], metadata={'name': 'encode', 'unit': 'second'}),
    ])
    path = tmp_path / 'results.json'
    pyperf.BenchmarkSuite([benchmark]).dump(str(path))
    (series,) = load(path, name='Encoder')
    assert series.values == (2.0, 8.0)
    assert series.name == 'Encoder'


def test_load_with_metadata_reads_once_and_omits_warmups(tmp_path):
    metadata = {'name': 'encode', 'unit': 'second', 'implementation': 'Encoder'}
    benchmark = pyperf.Benchmark([
        pyperf.Run([], warmups=[(2, 1.0)], metadata=metadata),
        pyperf.Run([1.0, 3.0], metadata=metadata),
        pyperf.Run([6.0, 10.0], metadata=metadata),
    ])
    path = tmp_path / 'results.json'
    pyperf.BenchmarkSuite([benchmark]).dump(str(path))

    with patch.object(
        pyperf.BenchmarkSuite, 'load', wraps=pyperf.BenchmarkSuite.load
    ) as read:
        common, (series,) = load_with_metadata(path)

    read.assert_called_once_with(str(path))
    assert common['implementation'] == 'Encoder'
    assert series.case == 'encode'
    assert series.name == 'Encoder'
    assert series.values == (2.0, 8.0)


def test_readings_with_a_finite_extreme_mean(tmp_path):
    benchmark = pyperf.Benchmark([
        pyperf.Run([1e308, 1e308], metadata={'name': 'encode', 'unit': 'second'}),
    ])
    path = tmp_path / 'results.json'
    pyperf.BenchmarkSuite([benchmark]).dump(str(path))

    (series,) = load(path)
    assert series.values == (1e308,)


def test_non_time_benchmark_error_names_unit_and_file(tmp_path):
    benchmark = pyperf.Benchmark([
        pyperf.Run([1.0], metadata={'name': 'encode', 'unit': 'integer'}),
    ])
    path = tmp_path / 'operations.json'
    pyperf.BenchmarkSuite([benchmark]).dump(str(path))

    message = f"benchmark unit must be 'second', got 'integer' in {path}"
    with pytest.raises(ValueError, match=re.escape(message)) as caught:
        load(path)

    assert str(caught.value) == message
