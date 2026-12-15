"""Prepare Markdown and docstring tables to reflow without a browser measurement.

The width budget is in characters, not pixels. Allow for the longest unbroken
run in each column, at least ten characters (Material's 5rem header minimum
less padding). The stylesheet owns type size, padding and actual available width.
"""

import re

from bs4 import BeautifulSoup


def on_page_content(html, **_kwargs):
    if '<table' not in html:
        return html
    soup = BeautifulSoup(html, 'html.parser')
    changed = False
    for table in soup.select('table:not([class])'):
        # Figures own their layouts. Spanning cells and complex headers lack a
        # single plain label for each value. Leave them to their own styles.
        if (
            table.find_parent(('table', 'figure'))
            or table.find('table')
            or table.tfoot
            or not table.thead
        ):
            continue
        headers = table.thead.find_all('th')
        rows = [row for body in table.find_all('tbody') for row in body.find_all('tr')]
        if (
            len(headers) < 2
            or len(table.thead.find_all('tr')) != 1
            or table.thead.find(['a', 'button', 'td'])
            or table.select_one('[colspan], [rowspan]')
            or not rows
        ):
            continue
        cells = [row.find_all(['td', 'th']) for row in rows]
        if any(len(row) != len(headers) for row in cells):
            continue

        widths = [10] * len(headers)
        for row in [headers, *cells]:
            for i, cell in enumerate(row):
                for word in re.findall(r'\S+', cell.get_text(), re.ASCII):
                    widths[i] = max(widths[i], len(word))
        frame = soup.new_tag(
            'div',
            attrs={
                'class': 'table-frame',
                'style': f'--table-chars:{sum(widths)};--table-columns:{len(headers)}',
            },
        )
        table.wrap(frame)
        changed = True
        # A class opts out of Material's runtime scroll wrappers. Explicit
        # roles preserve relationships when CSS changes the display types.
        table['class'] = 'docs-table'
        table['role'] = 'table'
        for group in table.find_all(['thead', 'tbody']):
            group['role'] = 'rowgroup'
        for row in table.find_all('tr'):
            row['role'] = 'row'
        for header, *column in zip(headers, *cells, strict=True):
            header['role'] = 'columnheader'
            header['scope'] = 'col'
            label = header.get_text().strip()
            for cell in column:
                cell['role'] = 'rowheader' if cell.name == 'th' else 'cell'
                if label and header is not headers[0]:
                    cell['data-label'] = label
    return str(soup) if changed else html
