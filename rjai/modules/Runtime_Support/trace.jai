// Also used on the alternate signal stack. No allocation, stdio, implicit
// context, or callbacks. The walk is bounded even for damaged chains.
#scope_file;
#if OS == .LINUX || OS == .MACOS {
    // A check hook can also ship in a static archive. Resolve at final
    // link like exit(), without adding a library to the archive's inputs.
    write :: (fd: s32, bytes: *void, size: u64) -> s64 #foreign;
}

#if OS == .MACOS {
    __error :: () -> *s32 #foreign;
}

#scope_export;
jai_runtime_current_context :: () -> *#Context #no_context #foreign;

// Share one short-write loop across all the fragments of a crash report.
text :: no_inline (s: string) #no_context #no_aoc {
    #if OS == .LINUX || OS == .MACOS {
        written: s64;
        while written < s.count {
            remaining := s.count - written;
            #if OS == .MACOS {
                // Darwin limits a single write to INT_MAX bytes.
                if remaining > 0x7fff_ffff remaining = 0x7fff_ffff;
            }
            n := write(2, s.data + written, cast,no_check(u64) remaining);
            #if OS == .MACOS {
                EINTR :: 4;
                if n < 0 && __error().* == EINTR continue;
            }
            if n <= 0 return;
            written += n;
        }
    } else {
        // Windows: the hosted writer owns UTF-16 console and byte-stream I/O.
        write_string(s, true);
    }
}

number :: (n: u64, base: u64 = 10) #no_context #no_abc #no_aoc {
    buffer: [20] u8 = ---;
    cursor := buffer.count;
    while true {
        cursor -= 1;
        digits := "0123456789abcdef";
        buffer[cursor] = digits[n % base];
        n /= base;
        if !n break;
    }
    text(.{buffer.count - cursor, buffer.data + cursor});
}

// A fresh node initially inherits a line from its caller, possibly in
// another file. Only a suspended caller has a known call site of its own.
trace :: (node: *Stack_Trace_Node, file: string, line: s64) #no_context #no_aoc {
    if !node || !node.info || __runtime_support_disable_stack_trace return;
    text("stack trace:\n");
    depth: u64;
    while node && node.info && depth < 64 {
        info := node.info;
        text("  ");
        number(depth);
        text(": ");
        if !depth && !line text("in ");
        text(info.name);
        text(" (");
        if depth || !file file = info.location.fully_pathed_filename;
        text(file);
        if depth line = node.line_number;
        if line > 0 {
            text(":");
            number(cast,no_check(u64) line);
        }
        text(")");
        previous := node;
        node = node.next;
        repeated: u64;
        if depth {
            while node && node != previous && node.info == info && node.line_number == line && depth + repeated < 63 {
                previous = node;
                node = node.next;
                repeated += 1;
            }
        }
        if repeated {
            text(" [repeated ");
            number(repeated);
            text(ifx repeated == 1 then " time]" else " times]");
        }
        text("\n");
        if node == previous break;
        depth += repeated + 1;
    }
    if node text("  ... (truncated; set a breakpoint in your debugger for the full trace)\n");
}
