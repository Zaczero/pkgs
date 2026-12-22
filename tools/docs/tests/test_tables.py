from bs4 import BeautifulSoup

from tools.docs.export_markdown import _DocumentationConverter
from tools.docs.tables import on_page_content


def test_table_labels_preserve_headers_links_and_export():
    html = """<table style="border-collapse:collapse"><thead><tr><th>Key</th><th><code>Type</code> &amp; use</th></tr></thead>
<tbody><tr><th scope="row">ID</th><td><a href="#int">int</a></td></tr>
<tr><th scope="row">CRS</th><td></td></tr></tbody></table>"""
    result = on_page_content(html)
    soup = BeautifulSoup(result, 'html.parser')
    assert soup.select_one('.table-frame > table.docs-table[role=table]')
    assert len(soup.select('thead [role=columnheader][scope=col]')) == 2
    assert len(soup.select('[role=rowgroup] > [role=row]')) == 3
    assert len(soup.select('tbody th[role=rowheader]')) == 2
    assert soup.select_one('td[role=cell]')['data-label'] == 'Type & use'
    assert soup.select_one('td > a')['href'] == '#int'
    assert soup.get_text() == BeautifulSoup(html, 'html.parser').get_text()
    converter = _DocumentationConverter(
        'https://docs.example/', 'https://docs.example/index.md'
    )
    assert converter.convert(result) == converter.convert(html)
    assert on_page_content(result) == result


def test_table_budget_counts_unbroken_runs_across_inline_markup():
    def budget(value):
        html = f"""<table><thead><tr><th>Name</th><th>Type</th></tr></thead>
<tbody><tr><td>field</td><td>{value}</td></tr></tbody></table>"""
        return BeautifulSoup(on_page_content(html), 'html.parser').div['style']

    assert budget('int') == budget('short words ' * 10)
    assert budget('int') != budget('<code>list<span>[GeometryArray]</span></code>')
    assert budget('list[GeometryArray]') == budget(
        '<code>list<span>[GeometryArray]</span></code>'
    )


def test_custom_and_non_rectangular_tables_stay_native():
    html = """<table><thead><tr><th>Name</th><th>Type</th></tr></thead>
<tbody><tr><td>field</td><td>int</td></tr></tbody></table>"""
    for table in (
        f'<figure>{html}</figure>',
        html.replace('<table>', '<table class="benchmark-table">'),
        html.replace('<td>int</td>', ''),
        html.replace('<td>', '<td rowspan="2">'),
        html.replace('Type', '<a href="#types">Type</a>'),
    ):
        assert on_page_content(table) == table
