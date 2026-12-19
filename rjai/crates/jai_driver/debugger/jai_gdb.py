"""Count-aware displays for Jai's source-facing DWARF descriptor types."""

import re

import gdb
import gdb.printing


class StringPrinter:
    def __init__(self, value):
        self.value = value

    def to_string(self):
        count = int(self.value['count'])
        if count < 0:
            return '<invalid string count>'
        try:
            limit = gdb.parameter('print characters')
        except RuntimeError:
            # Older GDB (including Ubuntu 22.04) uses one limit for both.
            limit = 'elements'
        if limit == 'elements':
            limit = gdb.parameter('print elements')
        length = min(count, limit) if limit else count
        data = (
            gdb.selected_inferior().read_memory(self.value['data'], length).tobytes()
            if length
            else b''
        )
        escaped = []
        for byte in data:
            if byte in (34, 92):
                escaped.append('\\' + chr(byte))
            elif 32 <= byte < 127:
                escaped.append(chr(byte))
            else:
                escaped.append(f'\\x{byte:02x}')
        return '"' + ''.join(escaped) + '"' + ('...' if length < count else '')


class ArrayPrinter:
    def __init__(self, value):
        self.value = value

    def to_string(self):
        summary = 'count = {}'.format(int(self.value['count']))
        if self.value.type.unqualified().strip_typedefs().name.startswith('[..] '):
            summary += ', allocated = {}'.format(int(self.value['allocated']))
        return summary

    def children(self):
        data = self.value['data']
        for index in range(max(0, int(self.value['count']))):
            yield f'[{index}]', (data + index).dereference()

    def display_hint(self):
        return 'array'


class JaiPrinters:
    name = 'jai'
    enabled = True

    def __call__(self, value):
        name = value.type.unqualified().strip_typedefs().name
        if name == 'string':
            return StringPrinter(value)
        if name and re.match(r'^\[(?:|\.\.)\] .+$', name):
            return ArrayPrinter(value)
        return None


gdb.printing.register_pretty_printer(None, JaiPrinters(), replace=True)
