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
from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import PythonLexer

_ROOT = Path(__file__).resolve().parents[2]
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


def on_post_page(output: str, *, page, config, **_kwargs) -> str:
    """Publish the complete, readable example after search and Markdown export.

    The form is also the runner's only copy of the source and expected output.
    Keep the highlighted spans directly in a pre: Material would otherwise
    mount a second set of controls on every pre > code, including results.
    """
    content = page.content
    if (
        not config.extra.get('browser_python')
        or not content
        or ('data-python-example' not in content and 'language-pycon' not in content)
    ):
        return output
    # Material inserts page.content verbatim. Keep the surrounding theme,
    # metadata and scripts out of the HTML round trip.
    before, article, after = output.partition(content)
    if not article:
        raise ValueError(f'{page.url}: cannot locate the rendered article')
    soup = BeautifulSoup(article, 'html.parser')
    parser = doctest.DocTestParser()
    lexer = PythonLexer(stripnl=False, ensurenl=False)
    formatter = HtmlFormatter(nowrap=True)
    for block in soup.select('[data-python-example], .language-pycon.highlight'):
        code = block.select_one('pre code')
        if code is None:
            raise ValueError('Missing Python example source')
        if block.has_attr('data-python-example'):
            source = code.get_text().rstrip()
            result = '\n'.join(
                p.get_text() for p in block.select('.result pre')
            ).rstrip()
        else:
            examples = parser.get_examples(code.get_text())
            if not examples:
                continue
            source = ''.join(e.source for e in examples).rstrip()
            result = ''.join(e.want for e in examples).rstrip()

        status = (
            'Runs locally in your browser.'
            if block.has_attr('data-python-intro')
            else ''
        )
        markup = highlight(source, lexer, formatter).removesuffix('\n')
        form = BeautifulSoup(
            '<form class="python-example">'
            f'<pre class="python-example-source highlight" aria-label="Python code">{markup}</pre>'
            '<div class="python-example-toolbar">'
            '<div class="python-example-controls">'
            '<button type="submit" disabled>Run</button>'
            '<button type="button" disabled>Edit</button></div>'
            f'<p role="status">{status}</p></div>'
            '<div class="python-example-results">'
            f'<pre aria-label="Python output"{"" if result else " hidden"}>'
            f'{html_lib.escape(result, quote=False)}</pre></div></form>',
            'html.parser',
        ).form
        assert form is not None
        heading = block.find_previous(['h1', 'h2', 'h3', 'h4', 'h5', 'h6'], id=True)
        if heading:
            form['aria-labelledby'] = heading['id']
        else:
            form['aria-label'] = 'Python example'
        if prelude := block.get('data-python-prelude'):
            form['data-python-prelude'] = prelude
        if not block.has_attr('data-python-example'):
            # Stripping >>> prompts must not turn a transcript into a script.
            form['data-python-console'] = ''
        block.replace_with(form)
    return before + str(soup) + after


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
