"""Compile shared browser assets into the documentation site with Bun."""

from __future__ import annotations

import doctest
import html as html_lib
import json
import re
import shlex
import subprocess
import textwrap
from pathlib import Path

from bs4 import BeautifulSoup

_ROOT = Path(__file__).resolve().parents[2]
_MERMAID_PATH = 'assets/javascripts/mermaid-12.2.0.min.js'
# https://developers.cloudflare.com/workers/platform/limits/#static-assets
_MAX_STATIC_ASSET_BYTES = 25 * 1024**2
_reloading = False

_PYTHON_FENCE = re.compile(
    r'^(?P<indent>[ \t]*)(?P<fence>`{3,})python(?P<options>[^\n]*)\n'
    r'(?P<body>.*?)^(?P=indent)(?P=fence)[ \t]*(?=\n|$)',
    re.MULTILINE | re.DOTALL,
)


def on_startup(**_kwargs) -> None:
    global _reloading
    _reloading = False


def on_serve(_server, **_kwargs) -> None:
    # ProperDocs calls on_serve after the first successful build, and reuses
    # this hook module on reload. Only those later builds can skip validation.
    global _reloading
    _reloading = True


def on_page_markdown(markdown, *, page, config, **_kwargs):
    if not config.extra.get('browser_python'):
        return markdown
    first = True
    sessions: dict[str, list[str]] = {}

    def wrap(match):
        nonlocal first
        options = dict(
            option.split('=', 1)
            for option in shlex.split(match['options'])
            if '=' in option
        )
        session = options.get('session')
        body = textwrap.dedent(match['body']).strip()
        if options.get('interactive') == 'off':
            if (
                options.get('exec') == 'on'
                and options.get('html') != 'true'
                and session
                and body
            ):
                sessions.setdefault(session, []).append(body)
            return re.sub(
                r"""[ \t]+interactive=(?:"off"|'off'|off)(?=[ \t\n])""",
                '',
                match[0],
                count=1,
            )
        if options.get('exec') != 'on' or options.get('html') == 'true':
            return match[0]
        attributes = 'data-python-example'
        if not page.url and first:
            attributes += ' data-python-intro'
        if session:
            prior = sessions.setdefault(session, [])
            if prior:
                prelude = '\n\n'.join(prior).replace('\r\n', '\n')
                encoded = html_lib.escape(prelude, quote=True).replace('\n', '&#10;')
                attributes += f' data-python-prelude="{encoded}"'
            if body:
                prior.append(body)
        first = False
        indent = match['indent']
        return (
            f'{indent}<div {attributes} markdown="1">\n\n{match[0]}\n\n{indent}</div>'
        )

    return _PYTHON_FENCE.sub(wrap, markdown)


def on_page_content(html, *, config, **_kwargs):
    if not config.extra.get('browser_python') or 'language-pycon' not in html:
        return html
    soup = BeautifulSoup(html, 'html.parser')
    parser = doctest.DocTestParser()
    for block in soup.select('.language-pycon.highlight'):
        code = block.find('code')
        if code is None:
            continue
        examples = parser.get_examples(code.get_text())
        if not examples:
            continue
        wrapper = soup.new_tag('div')
        wrapper['data-python-example'] = ''
        wrapper['data-python-code'] = ''.join(
            example.source for example in examples
        ).rstrip()
        wrapper['data-python-output'] = ''.join(
            example.want for example in examples
        ).rstrip()
        block.wrap(wrapper)
    return str(soup)


def on_files(files, *, config, **_kwargs):
    if _MERMAID_PATH in config.extra_javascript:
        from mkdocs.structure.files import File

        files.append(
            File(
                path=_MERMAID_PATH,
                src_dir=str(_ROOT / 'vendor' / 'mermaid'),
                dest_dir=config.site_dir,
                use_directory_urls=config.use_directory_urls,
            )
        )
    return files


def on_post_build(config, **_kwargs):
    settings = {
        'site': str(Path(config.site_dir).resolve()),
        'siteURL': config.site_url,
        'fonts': 'assets/shared/fonts.css' in config.extra_css,
        'stylesheets': {
            path: str((Path(config.docs_dir) / path).resolve())
            for path in config.extra_css
            if (Path(config.docs_dir) / path).is_file()
        },
    }
    if not _reloading:
        subprocess.run(['bun', 'install', '--frozen-lockfile'], cwd=_ROOT, check=True)
        subprocess.run(['bun', 'run', 'typecheck'], cwd=_ROOT, check=True)
    if python := config.extra.get('browser_python'):
        wheels = []
        if command := python.get('build'):
            result = subprocess.run(
                command, cwd=_ROOT, check=True, stdout=subprocess.PIPE, text=True
            )
            wheels.extend(json.loads(result.stdout)['wheels'])
        package = Path(config.config_file_path).resolve().parent
        for pattern in python.get('wheels', []):
            matches = list(package.glob(pattern))
            if len(matches) != 1:
                raise FileNotFoundError(
                    f'Expected one browser wheel matching {package / pattern}; '
                    'build the package WebAssembly wheel before building its docs.'
                )
            wheels.append(str(matches[0].resolve()))
        settings['python'] = {
            'packages': python.get('packages', []),
            'optionalPackages': python.get('optional_packages', []),
            'importHints': python.get('import_hints', {}),
            'wheels': wheels,
        }
    subprocess.run(
        ['bun', 'run', 'docs:browser', json.dumps(settings)], cwd=_ROOT, check=True
    )
    site = Path(config.site_dir)
    for path in site.rglob('*'):
        if path.is_file() and (size := path.stat().st_size) > _MAX_STATIC_ASSET_BYTES:
            raise ValueError(
                f'{path.relative_to(site)}: {size:,} bytes exceeds the '
                'Cloudflare Workers static asset limit of 25 MiB'
            )
