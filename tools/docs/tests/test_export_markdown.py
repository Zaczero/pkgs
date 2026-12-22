import pytest
from bs4 import BeautifulSoup

from tools.docs import export_markdown
from tools.docs.markdown_links import collect_markdown_errors

SITE = 'https://docs.example/'


@pytest.mark.parametrize(
    ('url', 'expected'),
    [
        (SITE, f'{SITE}index.md'),
        (f'{SITE}guide/pools/#sizing', f'{SITE}guide/pools.md#sizing'),
        (f'{SITE}install/#uv', '#uv'),
        (f'{SITE}install/', f'{SITE}install.md'),
        (f'{SITE}assets/chart.svg', f'{SITE}assets/chart.svg'),
        ('https://gres.monicz.dev/', 'https://gres.monicz.dev/index.md'),
        (
            'https://gres.monicz.dev/guide/types/#arrays',
            'https://gres.monicz.dev/guide/types.md#arrays',
        ),
        ('https://docs.python.org/3/', 'https://docs.python.org/3/'),
    ],
)
def test_page_links_stay_in_markdown(monkeypatch, url, expected):
    monkeypatch.setattr(
        export_markdown,
        '_MARKDOWN_URLS',
        {
            SITE: f'{SITE}index.md',
            f'{SITE}install/': f'{SITE}install.md',
            f'{SITE}guide/pools/': f'{SITE}guide/pools.md',
        },
    )
    assert export_markdown._markdown_link(url, f'{SITE}install/') == expected


def _article(monkeypatch, slug, body):
    page = f'{SITE}{slug}/'
    path = f'{slug}.md'
    monkeypatch.setitem(export_markdown._MARKDOWN_URLS, page, SITE + path)
    soup = BeautifulSoup(f'<article>{body}</article>', 'html.parser')
    article = soup.article
    export_markdown._prepare_article(article, soup, slug, page)
    return export_markdown._Article(page, path, f'{slug}/index.md', slug, article)


def test_large_reference_routes_links_to_the_part_with_the_exact_html_id(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(export_markdown, '_MARKDOWN_URLS', {})
    monkeypatch.setattr(export_markdown, '_SECTIONS', {})
    api = _article(
        monkeypatch,
        'api',
        """
      <h1 id="api">API</h1><p>Introduction stays on the overview.</p>
      <div class="doc doc-object"><h2 id="pkg.A">A</h2><p>Example class.</p>
        <div class="doc-children">
          <div class="doc doc-object"><h3 id="pkg.A.first">first</h3>
            <p>First member. More detail.</p><p>"""
        + 'a' * 23_000
        + """</p>
            <p>Use <a href="#pkg.A.last">last</a> next.</p></div>
          <div class="doc doc-object"><h3 id="pkg.A.last">last</h3>
            <p>Last member. More detail.</p><p>"""
        + 'b' * 23_000
        + """</p>
            <p>Back to <a href="#api">the introduction</a>.</p></div>
        </div>
      </div>
    """,
    )
    guide = _article(
        monkeypatch,
        'guide',
        '<h1>Guide</h1><p><a href="../api/#pkg.A.last">last</a></p>',
    )
    monkeypatch.setattr(
        export_markdown, '_ARTICLES', {guide.canonical: guide, api.canonical: api}
    )
    export_markdown._write_articles(tmp_path, SITE)
    overview = (tmp_path / 'api.md').read_text()
    assert overview == (tmp_path / 'api/index.md').read_text()
    assert '# API\n\nIntroduction stays on the overview.' in overview
    assert '<a id="api"></a>' not in overview
    assert f'[last]({SITE}api/part-2.md#pkg.A.last) — Last member.' in overview
    assert 'More detail.' not in overview
    assert not list(tmp_path.glob('guide/part-*.md'))
    assert (
        f'[last]({SITE}api/part-2.md#pkg.A.last)' in (tmp_path / 'guide.md').read_text()
    )
    assert (
        f'[last]({SITE}api/part-2.md#pkg.A.last)'
        in (tmp_path / 'api/part-1.md').read_text()
    )
    last = (tmp_path / 'api/part-2.md').read_text()
    assert '<a id="pkg.A.last"></a>\n\n### last' in last
    assert f'[the introduction]({SITE}api.md#api)' in last


def test_disclosures_keep_kind_title_nested_code_and_block_boundary(monkeypatch):
    doc = _article(
        monkeypatch,
        'guide',
        """
      <div class="admonition danger"><p class="admonition-title">Dangerous setup</p>
      <p>Use careful defaults.</p>
      <details class="note"><summary>Example</summary>
      <div class="language-python"><pre><code>print("```")</code></pre></div>
      </details></div>
      <p>Ordinary prose.</p>
      <figure><figcaption>Chart caption</figcaption><svg role="img" aria-label="Two lines converge"><title>Not the caption</title></svg></figure>
    """,
    )
    text = export_markdown._DocumentationConverter(
        doc.canonical, SITE + doc.path
    ).convert_soup(doc.article)
    assert '> **Danger: Dangerous setup**' in text
    assert '> > **Note: Example**' in text
    assert '> > ````python\n> > print("```")\n> > ````' in text
    assert '\n\nOrdinary prose.' in text
    assert 'Chart caption\n\nTwo lines converge' in text
    assert 'Not the caption' not in text


def test_indivisible_section_can_exceed_the_packing_target(monkeypatch, tmp_path):
    monkeypatch.setattr(export_markdown, '_MARKDOWN_URLS', {})
    monkeypatch.setattr(export_markdown, '_SECTIONS', {})
    doc = _article(
        monkeypatch,
        'api',
        '<h1>API</h1><h2 id="single">Single section</h2><p>' + 'x' * 42_000 + '</p>',
    )
    monkeypatch.setattr(export_markdown, '_ARTICLES', {doc.canonical: doc})
    export_markdown._write_articles(tmp_path, SITE)
    assert 'x' * 42_000 in (tmp_path / 'api/part-1.md').read_text()


def test_ordinary_headings_need_no_anchor_but_numbered_duplicates_do(
    monkeypatch, tmp_path
):
    monkeypatch.setattr(export_markdown, '_MARKDOWN_URLS', {})
    monkeypatch.setattr(export_markdown, '_SECTIONS', {})
    doc = _article(
        monkeypatch,
        'guide',
        """
      <h2 id="use-a-dependency">Use a dependency</h2><p>First body.</p>
      <h2 id="use-a-dependency_1">Use a dependency</h2><p>Later body.</p>
      <p>Jump to <a href="#use-a-dependency">the first section</a> or
      <a href="#use-a-dependency_1">the later section</a>.</p>
    """,
    )
    monkeypatch.setattr(export_markdown, '_ARTICLES', {doc.canonical: doc})
    export_markdown._write_articles(tmp_path, SITE)
    text = (tmp_path / 'guide.md').read_text()
    assert '<a id="use-a-dependency"></a>' not in text
    assert '<a id="use-a-dependency_1"></a>\n\n## Use a dependency' in text
    assert '\n\n\n' not in text


def test_list_row_bookmarks_stay_inside_their_rows(monkeypatch, tmp_path):
    monkeypatch.setattr(export_markdown, '_MARKDOWN_URLS', {})
    monkeypatch.setattr(export_markdown, '_SECTIONS', {})
    doc = _article(
        monkeypatch,
        'ref',
        """
      <h2 id="client">Client</h2>
      <ul><li id="Client.get"><a href="#client">get</a></li>
      <li id="Client.post"><a href="#Client.get">post</a></li></ul>
      <ol><li id="fn:1"><p>First note.</p></li><li id="fn:2"><p>Second.</p></li></ol>
      <p>See <a href="#Client.post">post</a> and <a href="#fn:2">a note</a>.</p>
    """,
    )
    monkeypatch.setattr(export_markdown, '_ARTICLES', {doc.canonical: doc})
    export_markdown._write_articles(tmp_path, SITE)
    text = (tmp_path / 'ref.md').read_text()
    assert '- <a id="Client.get"></a>[get](#client)\n- <a id="Client.post"></a>' in text
    assert '1. <a id="fn:1"></a>' in text
    assert '2. <a id="fn:2"></a>' in text
    assert collect_markdown_errors(tmp_path, SITE) == []
    (tmp_path / 'ref.md').write_text(
        text.replace('- <a id="Client.post"></a>', '<a id="Client.post"></a>- ')
    )
    assert len(collect_markdown_errors(tmp_path, SITE)) == 1
