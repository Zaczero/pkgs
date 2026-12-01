"""Locate optional per-user PostgreSQL files for one connection configuration."""

import os
import sys
from functools import cached_property
from pathlib import Path

if sys.platform == 'win32':
    from gres.errors import ConfigurationError

    def _roaming_appdata() -> Path | None:
        """Find the roaming profile even when the process did not inherit APPDATA."""
        if (value := os.getenv('APPDATA')) and (path := Path(value)).is_absolute():
            return path
        import ctypes
        from ctypes import wintypes

        # Discover the current roaming folder without creating it or probing it
        # on the network. The selected file's owner handles filesystem errors.
        csidl_appdata = 0x001A
        csidl_flag_dont_verify = 0x4000
        path_buffer = ctypes.create_unicode_buffer(wintypes.MAX_PATH)
        result = ctypes.windll.shell32.SHGetFolderPathW(
            None, csidl_appdata | csidl_flag_dont_verify, None, 0, path_buffer
        )
        if result == 0 and path_buffer.value:
            return Path(path_buffer.value)
        if result == 1 or result & 0xFFFFFFFF in (0x80070002, 0x80070003):
            return None  # S_FALSE, file not found, or path not found.
        raise ConfigurationError('cannot resolve the Windows roaming profile')


class ClientFiles:
    """Conventional paths, not file contents. Explicit paths need no user profile."""

    @cached_property
    def _base(self) -> Path | None:
        if sys.platform == 'win32':
            appdata = _roaming_appdata()
            return appdata / 'postgresql' if appdata is not None else None
        try:
            home = Path.home()
        except RuntimeError:  # Neither HOME nor an account directory is available.
            return None
        return home if home.is_absolute() else None

    def _path(self, name: str) -> Path | None:
        return self._base / name if self._base is not None else None

    def service(self) -> Path | None:
        return self._path('.pg_service.conf')

    def password(self) -> Path | None:
        return self._path('pgpass.conf' if sys.platform == 'win32' else '.pgpass')

    def tls(self, name: str) -> Path | None:
        return self._path(name if sys.platform == 'win32' else f'.postgresql/{name}')
