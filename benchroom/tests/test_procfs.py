import pytest

from benchroom.procfs import read_memory_kib, reset_peak_rss


def test_read_memory_fields_by_exact_name(tmp_path):
    status = tmp_path / 'status'
    status.write_text('VmHWM:\t236 kB\nVmRSS:\t123 kB\nVmSize:\t456 kB\n')
    rollup = tmp_path / 'smaps_rollup'
    rollup.write_text('Pss_Anon:\t30 kB\nPss:\t50 kB\nPss_File:\t20 kB\n')

    assert read_memory_kib(status, 'VmHWM') == 236
    assert read_memory_kib(status, 'VmRSS', require_kib_unit=True) == 123
    assert read_memory_kib(rollup, 'Pss') == 50
    assert read_memory_kib(rollup, 'VmRSS') is None


def test_unit_validation_is_opt_in(tmp_path):
    status = tmp_path / 'status'
    status.write_text('VmRSS:\t15 MB\n')

    assert read_memory_kib(status, 'VmRSS') == 15
    assert read_memory_kib(status, 'VmRSS', require_kib_unit=True) is None


def test_missing_file_and_malformed_value_remain_distinct(tmp_path):
    status = tmp_path / 'status'
    with pytest.raises(FileNotFoundError):
        read_memory_kib(status, 'VmRSS')
    status.write_text('VmRSS:\tunknown kB\n')
    with pytest.raises(ValueError, match='unknown'):
        read_memory_kib(status, 'VmRSS')


def test_peak_reset_writes_the_linux_command_and_propagates_io_errors(tmp_path):
    clear_refs = tmp_path / 'clear_refs'
    reset_peak_rss(clear_refs)
    assert clear_refs.read_bytes() == b'5\n'

    with pytest.raises(IsADirectoryError):
        reset_peak_rss(tmp_path)
