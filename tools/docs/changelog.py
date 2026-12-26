"""Build the package's release history from the same notes as GitHub releases."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from properdocs.exceptions import PluginError
from properdocs.structure.files import File

if TYPE_CHECKING:
    from properdocs.config.defaults import ProperDocsConfig
    from properdocs.structure.files import Files

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / '.github/scripts'))
try:
    from package_version import changelog_releases, map_changelog_links
finally:
    sys.path.pop(0)


def _commits(root: Path, package: str) -> dict[str, tuple[str, str]]:
    # Use the commit's date, not the date an annotated tag was (re)created.
    if not (root / '.git').exists():
        return {}
    fields = '%(refname:strip=3) %(*objectname) %(*committerdate:short) %(objectname) %(committerdate:short)'
    try:
        output = subprocess.check_output(
            ['git', 'for-each-ref', f'--format={fields}', f'refs/tags/{package}/'],
            cwd=root,
            text=True,
        )
    except (OSError, subprocess.CalledProcessError):
        return {}
    commits = {}
    for line in output.splitlines():
        version, peeled, date, obj, direct_date = line.split(' ')
        if date or direct_date:
            commits[version] = (peeled or obj, date or direct_date)
    return commits


def _page(docs: Path, name: str, repository: str) -> str:
    root = docs.parents[1]
    package = docs.parent.name
    entries = changelog_releases(root / 'CHANGELOG.md')
    commits = _commits(root, package)
    sections = [
        f'---\ndescription: Changes, fixes and upgrade instructions by {name} version.\n---\n# Changelog'
    ]
    for key, notes in entries.items():
        project, version = key.split()
        if project != package:
            continue
        sections.append(f'## {version} {{#v{version}}}')
        sha = 'main'
        if version in commits:
            sha, date = commits[version]
            meta = f'<time datetime="{date}">{date}</time> · <a href="{repository}/commit/{sha}">Commit {sha[:8]}</a>'
        elif commits:
            meta = 'Version not tagged'
        else:
            meta = ''
        if meta:
            sections.append(f'<p class="release-meta">{meta}</p>')

        def resolve(path: str, revision: str = sha) -> str:
            prefix = f'/{package}/docs/'
            if (
                path.startswith(prefix)
                and (root / path[1:].split('#', maxsplit=1)[0]).is_file()
            ):
                return '../' + path.removeprefix(prefix)
            return f'{repository}/blob/{revision}{path}'

        sections.append(map_changelog_links(notes, resolve))
    if len(sections) == 1:
        raise PluginError(f'No entries for {package} in CHANGELOG.md')
    return '\n\n'.join(sections) + '\n'


def on_files(files: Files, *, config: ProperDocsConfig) -> None:
    docs = Path(config.docs_dir).resolve()
    if not config.repo_url:
        raise PluginError("Changelog links require repo_url")
    repository = config.repo_url.partition('/tree/')[0]
    page = _page(docs, config.site_name, repository)
    files.append(File.generated(config, 'about/changelog.md', content=page))


def on_serve(server, *, config: ProperDocsConfig, **_kwargs) -> None:
    server.watch(str(Path(config.docs_dir).resolve().parents[1] / 'CHANGELOG.md'))
