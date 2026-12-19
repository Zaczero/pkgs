"""Find native executables for the source setup and staging scripts."""

import ntpath
import os
import shutil
import sys
from pathlib import Path


def find_executable(requested: str) -> str | None:
    if sys.platform != 'win32':
        return shutil.which(requested)

    # Do not let shutil.which add the current directory or consult PATHEXT.
    name = requested if requested.lower().endswith('.exe') else requested + '.exe'
    if ntpath.dirname(name):
        candidate = Path(name)
        return str(candidate.absolute()) if candidate.is_file() else None
    for entry in os.get_exec_path():
        if entry:
            candidate = Path(entry) / name
            if candidate.is_file():
                return str(candidate.absolute())
    return None
