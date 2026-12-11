"""Enforce native no-GIL qualification in pytest and each xdist worker."""

import os
import sys
from collections.abc import Generator
from pathlib import Path

import pytest
from test_python import installed_package


def _gil_error() -> str | None:
    if not sys._is_gil_enabled():
        return None
    worker = os.environ.get('PYTEST_XDIST_WORKER', 'pytest')
    return f'{worker}: native free-threaded suite enabled the GIL'


def _require_disabled_gil() -> None:
    if message := _gil_error():
        raise pytest.UsageError(message)


@pytest.hookimpl(tryfirst=True)
def pytest_sessionstart() -> None:
    """Import the admitted native extension(s) inside each test process."""
    installed_package(Path.cwd(), os.environ['IMPORT_NAME'])
    if provider := os.environ.get('WHEEL_PROVIDER'):
        installed_package(Path(os.environ['GITHUB_WORKSPACE']) / provider)
    _require_disabled_gil()


@pytest.hookimpl(trylast=True)
def pytest_collection_finish() -> None:
    """Catch extension imports made by collected modules before running tests."""
    _require_disabled_gil()


@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_runtest_teardown() -> Generator[None, None, None]:
    """Report lazy extension imports as a test failure on the worker."""
    yield
    if message := _gil_error():
        pytest.fail(message)
