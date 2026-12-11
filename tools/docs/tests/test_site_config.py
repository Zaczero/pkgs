import subprocess
import sys
from pathlib import Path

import pytest

from tools.docs.check_nav import collect_nav_errors
from tools.docs.site_config import (
    ConfigError,
    deploy_host,
    read_site_url,
    require_site_url,
)

_TOOLS = Path(__file__).resolve().parents[1]


def test_config_reader_shares_quoted_url_and_ignores_python_tags(tmp_path):
    site = tmp_path / 'site'
    site.mkdir()
    (site / 'index.html').write_text('<html><title>Test</title><p>Home</p></html>')
    (site / 'robots.txt').write_text('Content-Signal: search=yes\n')
    config = tmp_path / 'properdocs.yml'
    config.write_text(
        'site_url: "https://docs.example.org:8443/reference/"  # publication\n'
        'markup:\n'
        '  formatter: !!python/object/apply:nonexistent.formatter [x]\n'
    )

    assert read_site_url(config) == 'https://docs.example.org:8443/reference/'
    assert deploy_host(config) == 'docs.example.org'

    result = subprocess.run(
        [
            sys.executable,
            str(_TOOLS / 'check_site.py'),
            str(site),
            '--config',
            str(config),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert (
        'Sitemap: https://docs.example.org:8443/reference/sitemap.xml' in result.stderr
    )


def test_unlisted_site_is_optional_only_for_the_generic_checker(tmp_path):
    config = tmp_path / 'properdocs.yml'
    config.write_text('site_name: Test\n')

    assert read_site_url(config) is None
    with pytest.raises(ConfigError, match='site_url is required'):
        require_site_url(config)
    with pytest.raises(ConfigError, match='site_url is required'):
        deploy_host(config)


def test_publication_requires_a_url_with_a_hostname(tmp_path):
    config = tmp_path / 'properdocs.yml'
    config.write_text('site_url: /reference/\n')

    with pytest.raises(ConfigError, match=r'absolute HTTP\(S\) URL'):
        deploy_host(config)


def test_navigation_still_rejects_duplicate_and_unlisted_pages(tmp_path):
    docs = tmp_path / 'docs'
    docs.mkdir()
    (docs / 'index.md').touch()
    (docs / 'orphan.md').touch()
    config = tmp_path / 'properdocs.yml'
    config.write_text('nav:\n  - Home: index.md\n  - Again: [index.md]\n')

    assert collect_nav_errors(docs, config) == [
        "duplicate documentation pages in navigation: ['index.md']",
        "documentation pages absent from navigation: ['orphan.md']",
    ]
