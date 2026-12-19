# Read the retained diagnostic at a verified breakpoint in the frozen compiler.
# The caller supplies the breakpoint, boxed-fields address and message offset
# from that executable's disassembly; Rust's layout is not a stable ABI.
python
import gdb

class DiagnosticCapture(gdb.Breakpoint):
    def __init__(self, address, fields_expression, message_offset):
        super().__init__('*' + hex(address))
        self.fields_expression = fields_expression
        self.message_offset = message_offset

    def stop(self):
        try:
            read = gdb.selected_inferior().read_memory
            fields = int(gdb.parse_and_eval(self.fields_expression))
            # This command is for little-endian 64-bit builds. The supplied
            # offset points to String's adjacent data pointer and byte length.
            string = read(fields + self.message_offset, 16)
            data = int.from_bytes(string[:8], 'little')
            length = int.from_bytes(string[8:], 'little')
            if length > 65536:
                raise ValueError(f'implausible message length {length}')
            message = bytes(read(data, length)).decode() if length else ''
        except (gdb.error, ValueError) as error:
            gdb.write(f'Cannot read retained diagnostic: {error}\n', gdb.STDERR)
            return True
        # Quote diagnostic text so multiline messages cannot mimic the trace.
        gdb.write(f'Retained diagnostic: {message!r}\n')
        gdb.write(gdb.execute('bt 3', to_string=True))
        return False

class CaptureDiagnosticCommand(gdb.Command):
    def __init__(self):
        super().__init__('capture-diagnostic', gdb.COMMAND_DATA)

    def invoke(self, argument, from_tty):
        args = gdb.string_to_argv(argument)
        if len(args) != 3:
            raise gdb.GdbError('usage: capture-diagnostic ADDRESS FIELDS_EXPRESSION MESSAGE_OFFSET')
        address, fields, offset = args
        DiagnosticCapture(int(gdb.parse_and_eval(address)), fields, int(offset, 0))

CaptureDiagnosticCommand()
end
