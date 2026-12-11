"""Linux procfs primitives for process memory measurements."""

from __future__ import annotations

from pathlib import Path


def read_memory_kib(
    path: Path, field: str, *, require_kib_unit: bool = False
) -> int | None:
    """Read an exact field (without its colon) from a procfs memory file.

    Return None if the field is absent. With ``require_kib_unit``, require a
    value/unit pair labeled ``kB`` (Linux's notation for KiB), treating any
    other unit as absent. I/O and malformed-value errors propagate to the caller.
    """
    prefix = f'{field}:'
    for line in path.read_text(encoding='utf-8').splitlines():
        if line.startswith(prefix):
            parts = line.split()[1:]
            if require_kib_unit:
                value, unit = parts
                if unit == 'kB':
                    return int(value)
            else:
                return int(parts[0])
    return None


def reset_peak_rss(path: Path = Path('/proc/self/clear_refs')) -> None:
    """Reset the process's VmHWM via its clear_refs file; I/O failures propagate."""
    path.write_text('5\n', encoding='ascii')
