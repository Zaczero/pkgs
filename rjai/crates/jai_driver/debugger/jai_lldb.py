"""Count-aware summaries and synthetic elements for Jai DWARF descriptors."""

import lldb


def string_summary(value, _internal_dict):
    value = value.GetNonSyntheticValue()
    count = value.GetChildMemberWithName('count').GetValueAsSigned()
    if count < 0:
        return '<invalid string count>'
    limit = (
        value
        .GetTarget()
        .GetDebugger()
        .GetInternalVariableValue(
            'target.max-string-summary-length',
            value.GetTarget().GetDebugger().GetInstanceName(),
        )
    )
    maximum = int(limit.GetStringAtIndex(0))
    length = min(count, maximum) if maximum else count
    error = lldb.SBError()
    address = value.GetChildMemberWithName('data').GetValueAsUnsigned()
    data = value.GetProcess().ReadMemory(address, length, error) if length else b''
    if error.Fail():
        return f'<unreadable string: {error.GetCString()}>'
    escaped = []
    for byte in data:
        if byte in (34, 92):
            escaped.append('\\' + chr(byte))
        elif 32 <= byte < 127:
            escaped.append(chr(byte))
        else:
            escaped.append(f'\\x{byte:02x}')
    return '"' + ''.join(escaped) + '"' + ('...' if length < count else '')


def array_summary(value, _internal_dict):
    value = value.GetNonSyntheticValue()
    summary = 'count = {}'.format(
        value.GetChildMemberWithName('count').GetValueAsSigned()
    )
    allocated = value.GetChildMemberWithName('allocated')
    if allocated.IsValid():
        summary += f', allocated = {allocated.GetValueAsSigned()}'
    return summary


class ArrayChildren:
    def __init__(self, value, _internal_dict):
        self.value = value.GetNonSyntheticValue()
        self.update()

    def update(self):
        self.data = self.value.GetChildMemberWithName('data')
        self.element = self.data.GetType().GetPointeeType()
        self.count = max(
            0, self.value.GetChildMemberWithName('count').GetValueAsSigned()
        )
        return False

    def num_children(self, max_count=None):
        return min(self.count, max_count) if max_count is not None else self.count

    def has_children(self):
        return self.count != 0

    def get_child_index(self, name):
        if name.startswith('[') and name.endswith(']'):
            try:
                index = int(name[1:-1])
            except ValueError:
                return -1
            return index if 0 <= index < self.count else -1
        return -1

    def get_child_at_index(self, index):
        if not 0 <= index < self.count:
            return None
        address = self.data.GetValueAsUnsigned() + index * self.element.GetByteSize()
        return self.value.CreateValueFromAddress(f'[{index}]', address, self.element)


def __lldb_init_module(debugger, _internal_dict):
    category = debugger.GetCategory('jai')
    if category.IsValid():
        debugger.DeleteCategory('jai')
    category = debugger.CreateCategory('jai')
    strings = lldb.SBTypeNameSpecifier('string', False)
    arrays = lldb.SBTypeNameSpecifier(r'^\[(\.\.)?\] .+$', True)
    category.AddTypeSummary(
        strings,
        lldb.SBTypeSummary.CreateWithFunctionName(
            __name__ + '.string_summary',
            lldb.eTypeOptionCascade | lldb.eTypeOptionHideChildren,
        ),
    )
    category.AddTypeSummary(
        arrays,
        lldb.SBTypeSummary.CreateWithFunctionName(
            __name__ + '.array_summary', lldb.eTypeOptionCascade
        ),
    )
    category.AddTypeSynthetic(
        arrays, lldb.SBTypeSynthetic.CreateWithClassName(__name__ + '.ArrayChildren')
    )
    category.SetEnabled(True)
