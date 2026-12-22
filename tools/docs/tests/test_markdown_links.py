from tools.docs.markdown_links import MARKDOWN_LIMIT, collect_markdown_errors


def test_graph_rejects_html_missing_file_and_missing_exact_section(tmp_path):
    base = 'https://docs.example/manual/'
    (tmp_path / 'guide').mkdir()
    (tmp_path / 'guide/index.html').touch()
    (tmp_path / 'ref.md').write_text('<a id="Type.member"></a>\n\n### member\n')
    (tmp_path / 'read.md').write_text("""
[HTML](guide/#sizing)
[explicit HTML](guide/index.html)
[missing file](missing.md#member)
[local section](#typo)
[`invalid member`](ref.md#other-member)
[valid member](ref.md#Type%2Emember)
[external](https://other.example/reference/)
`[not a link](inline.md)`
> ````md
> [not a link](nested.md)
> ```
> <a id="typo"></a>
> ````
""")
    assert collect_markdown_errors(tmp_path, base) == [
        'read.md: links to a missing section: #typo',
        'read.md: links to HTML: guide/#sizing',
        'read.md: links to HTML: guide/index.html',
        'read.md: links to a missing file: missing.md#member',
        'read.md: links to a missing section: ref.md#other-member',
    ]


def test_limit_is_decoded_characters(tmp_path):
    page = tmp_path / 'unicode.md'
    page.write_text('é' * MARKDOWN_LIMIT, encoding='utf-8')
    assert not collect_markdown_errors(tmp_path, 'https://docs.example/')
    page.write_text('é' * (MARKDOWN_LIMIT + 1), encoding='utf-8')
    assert collect_markdown_errors(tmp_path, 'https://docs.example/') == [
        'unicode.md: 46,001 characters exceeds 46,000'
    ]
