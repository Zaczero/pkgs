"""Read the ProperDocs YAML fields used outside the site generator."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import yaml

if TYPE_CHECKING:
    from collections.abc import Sequence


class ConfigError(ValueError):
    """The docs tooling could not use the requested configuration."""


class _ProperDocsLoader(yaml.SafeLoader):
    """Skip Material/ProperDocs Python tags without resolving or executing them."""


_ProperDocsLoader.add_multi_constructor(
    'tag:yaml.org,2002:python/',
    lambda _loader, _suffix, _node: None,
)


def read_config(path: Path) -> dict[str, object]:
    """Read a ProperDocs YAML mapping without loading plugins or Python tags."""
    try:
        config = yaml.load(
            path.read_text(encoding='utf-8'),
            Loader=_ProperDocsLoader,  # ruff: ignore[unsafe-yaml-load] — SafeLoader subclass ignores Python tags safely
        )
    except (OSError, UnicodeError, yaml.YAMLError) as error:
        raise ConfigError(f'{path}: could not read configuration: {error}') from error
    if not isinstance(config, dict):
        raise ConfigError(f'{path}: configuration must be a YAML mapping')
    return config


def read_site_url(path: Path) -> str | None:
    """Return the configured canonical base URL, or None for an unlisted site."""
    url = read_config(path).get('site_url')
    if url is None:
        return None
    if not isinstance(url, str):
        raise ConfigError(f'{path}: site_url must be a URL string')
    return url or None


def require_site_url(path: Path) -> str:
    """Return the canonical base URL for a public site; fail if it is missing."""
    url = read_site_url(path)
    if url is None:
        raise ConfigError(f'{path}: site_url is required for a public site')
    return url


def deploy_host(path: Path) -> str:
    """Return the hostname for fleet publication, not a URL path or port."""
    url = require_site_url(path)
    message = f'{path}: site_url must be an absolute HTTP(S) URL for publication'
    try:
        parsed = urlsplit(url)
    except ValueError as error:
        raise ConfigError(message) from error
    host = parsed.hostname
    if (
        parsed.scheme not in {'http', 'https'}
        or not host
        or host.startswith('-')
        or any(char.isspace() for char in url)
        or parsed.username is not None
    ):
        raise ConfigError(message)
    return host


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Resolve the docs publication host.')
    parser.add_argument('config', type=Path, help='ProperDocs configuration file')
    args = parser.parse_args(argv)
    try:
        print(deploy_host(args.config))
    except ConfigError as error:
        parser.exit(1, f'{error}\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
