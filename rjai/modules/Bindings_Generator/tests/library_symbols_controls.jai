#load "../module.jai";

Symbol_Reader_Logger :: struct {
    errors: s64;
    message: [256] u8;
    message_count: s64;
}

mkdtemp :: (template: *u8) -> *u8 #foreign libc;

Reader_Allocation_Receipt :: struct {
    address: *void;
    size: s64;
    live: bool;
}

Reader_Allocator_Control :: struct {
    backing: Allocator;
    receipts: [1024] Reader_Allocation_Receipt;
    receipt_count: s64;
    attempts: s64;
    fail_at: s64;
    fail_size: s64;
    failures: s64;
    invalid_free: bool;
    watched_size: s64;
    watched_address: *void;
    watched_allocations: s64;
    watched_live: bool;
}

Elf_Fixture :: struct {
    bytes: [320] u8;
}

Elf_Header_Fixture :: struct {
    bytes: [64] u8;
}

Elf_Nobits_Fixture :: struct {
    bytes: [384] u8;
}

Archive_Fixture :: struct {
    bytes: [156] u8;
}

Archive_Short_Fixture :: struct {
    bytes: [76] u8;
}

Wide_Archive_Fixture :: struct {
    bytes: [156] u8;
}

Wide_Llvm_Archive_Fixture :: struct {
    bytes: [152] u8;
}

Archive_Extra_Name_Fixture :: struct {
    bytes: [162] u8;
}

Archive_Fake_Header_Fixture :: struct {
    bytes: [238] u8;
}

Archive_Long_Name_Fixture :: struct {
    bytes: [208] u8;
}

record_symbol_reader_log :: (message: string, data: *void, info: Log_Info) {
    if !(info.common_flags & .ERROR) return;
    logger := cast(*Symbol_Reader_Logger) data;
    logger.errors += 1;
    logger.message_count = min(message.count, logger.message.count);
    for index: 0..logger.message_count - 1 logger.message[index] = message[index];
}

retire_reader_allocation :: (control: *Reader_Allocator_Control, address: *void) {
    for * control.receipts {
        if it.live && it.address == address {
            it.live = false;
            return;
        }
    }
    control.invalid_free = true;
}

reader_controlled_allocator :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, allocator_data: *void) -> *void {
    control := cast(*Reader_Allocator_Control) allocator_data;
    if mode == .ALLOCATE || mode == .RESIZE {
        control.attempts += 1;
        fail_at_position := control.fail_at && control.attempts == control.fail_at;
        fail_matching_size := control.fail_size > 0 && size == control.fail_size;
        if !control.failures && (fail_at_position || fail_matching_size) {
            control.failures += 1;
            return null;
        }
        if control.receipt_count >= control.receipts.count {
            control.invalid_free = true;
            return null;
        }
        result := control.backing.proc(mode, size, old_size, old_memory, control.backing.data);
        if !result return null;
        if mode == .RESIZE && old_memory {
            retire_reader_allocation(control, old_memory);
            if old_memory == control.watched_address control.watched_live = false;
        }
        control.receipts[control.receipt_count] = .{result, size, true};
        control.receipt_count += 1;
        if control.watched_size > 0 && size == control.watched_size {
            control.watched_allocations += 1;
            control.watched_address = result;
            control.watched_live = true;
        }
        return result;
    }
    if mode == .FREE && old_memory {
        retire_reader_allocation(control, old_memory);
        if old_memory == control.watched_address control.watched_live = false;
    }
    return control.backing.proc(mode, size, old_size, old_memory, control.backing.data);
}

reader_allocator :: (control: *Reader_Allocator_Control) -> Allocator {
    return .{reader_controlled_allocator, control};
}

reader_live_count :: (control: *Reader_Allocator_Control) -> s64 {
    count: s64;
    for control.receipts if it.live count += 1;
    return count;
}

release_reader_allocator :: (control: *Reader_Allocator_Control) {
    for * control.receipts {
        if !it.live continue;
        control.backing.proc(.FREE, 0, 0, it.address, control.backing.data);
        it.live = false;
    }
}

write_fixture_little_endian :: (bytes: *u8, offset: s64, value: u64, width: s64) {
    for index: 0..width - 1 bytes[offset + index] = cast(u8) ((value >> (index * 8)) & 0xFF);
}

write_fixture_big_endian :: (bytes: *u8, offset: s64, value: u64, width: s64) {
    for index: 0..width - 1 bytes[offset + index] = cast(u8) ((value >> ((width - index - 1) * 8)) & 0xFF);
}

initialize_elf_header :: (bytes: *u8, section_offset: u64, section_entry_size: u16, section_count: u16) {
    bytes[0] = 0x7F;
    bytes[1] = #char "E";
    bytes[2] = #char "L";
    bytes[3] = #char "F";
    bytes[4] = 2;
    bytes[5] = 1;
    bytes[6] = 1;
    write_fixture_little_endian(bytes, 0x10, 3, 2);
    write_fixture_little_endian(bytes, 0x12, 62, 2);
    write_fixture_little_endian(bytes, 0x14, 1, 4);
    write_fixture_little_endian(bytes, 0x28, section_offset, 8);
    write_fixture_little_endian(bytes, 0x34, 64, 2);
    write_fixture_little_endian(bytes, 0x3A, cast(u64) section_entry_size, 2);
    write_fixture_little_endian(bytes, 0x3C, cast(u64) section_count, 2);
}

make_exact_bad_elf_header :: () -> Elf_Header_Fixture {
    result: Elf_Header_Fixture;
    initialize_elf_header(*result.bytes[0], 64, 0, 1);
    return result;
}

make_elf_offset_overflow :: () -> Elf_Header_Fixture {
    result: Elf_Header_Fixture;
    initialize_elf_header(*result.bytes[0], 0xFFFF_FFFF_FFFF_FFFF, 64, 1);
    return result;
}

make_valid_elf_fixture :: () -> Elf_Fixture {
    result: Elf_Fixture;
    bytes := *result.bytes[0];
    initialize_elf_header(bytes, 64, 64, 3);

    symbol_section := 128;
    write_fixture_little_endian(bytes, symbol_section + 4, 11, 4);
    write_fixture_little_endian(bytes, symbol_section + 0x18, 256, 8);
    write_fixture_little_endian(bytes, symbol_section + 0x20, 48, 8);
    write_fixture_little_endian(bytes, symbol_section + 0x28, 2, 4);
    write_fixture_little_endian(bytes, symbol_section + 0x2C, 1, 4);
    write_fixture_little_endian(bytes, symbol_section + 0x30, 8, 8);
    write_fixture_little_endian(bytes, symbol_section + 0x38, 24, 8);

    string_section := 192;
    write_fixture_little_endian(bytes, string_section + 4, 3, 4);
    write_fixture_little_endian(bytes, string_section + 0x18, 304, 8);
    write_fixture_little_endian(bytes, string_section + 0x20, 16, 8);
    write_fixture_little_endian(bytes, string_section + 0x30, 1, 8);

    symbol := 280;
    write_fixture_little_endian(bytes, symbol, 1, 4);
    bytes[symbol + 4] = 0x12;
    write_fixture_little_endian(bytes, symbol + 6, 1, 2);
    name := "fixture_symbol";
    for index: 0..name.count - 1 bytes[305 + index] = name[index];
    bytes[319] = 0;
    return result;
}

make_elf_nobits_fixture :: () -> Elf_Nobits_Fixture {
    result: Elf_Nobits_Fixture;
    base := make_valid_elf_fixture();
    bytes := *result.bytes[0];
    for index: 0..255 bytes[index] = base.bytes[index];
    for index: 0..47 bytes[320 + index] = base.bytes[256 + index];
    for index: 0..15 bytes[368 + index] = base.bytes[304 + index];
    write_fixture_little_endian(bytes, 0x3C, 4, 2);
    write_fixture_little_endian(bytes, 128 + 0x18, 320, 8);
    write_fixture_little_endian(bytes, 192 + 0x18, 368, 8);
    write_fixture_little_endian(bytes, 256 + 4, 8, 4);
    write_fixture_little_endian(bytes, 256 + 0x18, 384, 8);
    write_fixture_little_endian(bytes, 256 + 0x20, 1024, 8);
    write_fixture_little_endian(bytes, 256 + 0x30, 1, 8);
    return result;
}

make_large_elf_fixture :: () -> [997] u8 {
    result: [997] u8;
    base := make_valid_elf_fixture();
    for index: 0..base.bytes.count - 1 result[index] = base.bytes[index];
    return result;
}

make_large_section_index_elf_fixture :: (allocator: Allocator) -> string {
    section_count := 0xFE01;
    section_table_offset: s64 = 64;
    section_table_size := section_count * 64;
    symbol_section_offset := section_table_offset + section_table_size;
    string_section_offset := symbol_section_offset + 48;
    file_size := string_section_offset + 17;

    result: string;
    result.count = file_size;
    result.data = cast(*u8) alloc(file_size, allocator);
    assert(result.data != null);
    memset(result.data, 0, file_size);
    bytes := result.data;
    initialize_elf_header(bytes, cast(u64) section_table_offset, 64, cast(u16) section_count);

    symbol_header := section_table_offset + 64;
    write_fixture_little_endian(bytes, symbol_header + 4, ELF_SHT_DYNSYM, 4);
    write_fixture_little_endian(bytes, symbol_header + 0x18, cast(u64) symbol_section_offset, 8);
    write_fixture_little_endian(bytes, symbol_header + 0x20, 48, 8);
    write_fixture_little_endian(bytes, symbol_header + 0x28, 2, 4);
    write_fixture_little_endian(bytes, symbol_header + 0x30, 8, 8);
    write_fixture_little_endian(bytes, symbol_header + 0x38, 24, 8);

    string_header := section_table_offset + 128;
    write_fixture_little_endian(bytes, string_header + 4, ELF_SHT_STRTAB, 4);
    write_fixture_little_endian(bytes, string_header + 0x18, cast(u64) string_section_offset, 8);
    write_fixture_little_endian(bytes, string_header + 0x20, 16, 8);

    ordinary_section_header := section_table_offset + 0xFE00 * 64;
    write_fixture_little_endian(bytes, ordinary_section_header + 4, 1, 4);
    write_fixture_little_endian(bytes, ordinary_section_header + 0x18, cast(u64) (file_size - 1), 8);
    write_fixture_little_endian(bytes, ordinary_section_header + 0x20, 1, 8);

    symbol := symbol_section_offset + 24;
    write_fixture_little_endian(bytes, symbol, 1, 4);
    bytes[symbol + 4] = 0x12;
    write_fixture_little_endian(bytes, symbol + 6, 0xFE00, 2);
    name := "fixture_symbol";
    for index: 0..name.count - 1 bytes[string_section_offset + 1 + index] = name[index];
    return result;
}

initialize_archive_header :: (bytes: *u8, offset: s64, name: string, size: string) {
    for index: 0..59 bytes[offset + index] = #char " ";
    for index: 0..name.count - 1 bytes[offset + index] = name[index];
    for index: 0..size.count - 1 bytes[offset + 48 + index] = size[index];
    bytes[offset + 58] = 0x60;
    bytes[offset + 59] = 0x0A;
}

make_valid_archive_fixture :: () -> Archive_Fixture {
    result: Archive_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/", "24");
    write_fixture_big_endian(bytes, 68, 1, 4);
    write_fixture_big_endian(bytes, 72, 92, 4);
    name := "archive_symbol";
    for index: 0..name.count - 1 bytes[76 + index] = name[index];
    bytes[90] = 0;
    bytes[91] = 0;
    initialize_archive_header(bytes, 92, "member.o/", "3");
    bytes[152] = 1;
    bytes[153] = 2;
    bytes[154] = 3;
    bytes[155] = 0x0A;
    return result;
}

make_wide_archive_fixture :: (name: string) -> Wide_Archive_Fixture {
    result: Wide_Archive_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/SYM64/", "24");
    write_fixture_big_endian(bytes, 68, 1, 8);
    write_fixture_big_endian(bytes, 76, 92, 8);
    for index: 0..name.count - 1 bytes[84 + index] = name[index];
    bytes[84 + name.count] = 0;
    initialize_archive_header(bytes, 92, "member.o/", "3");
    bytes[152] = 1;
    bytes[153] = 2;
    bytes[154] = 3;
    bytes[155] = 0x0A;
    return result;
}

make_wide_llvm_archive_fixture :: (name: string) -> Wide_Llvm_Archive_Fixture {
    result: Wide_Llvm_Archive_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/SYM64/", "20");
    write_fixture_big_endian(bytes, 68, 1, 8);
    write_fixture_big_endian(bytes, 76, 88, 8);
    for index: 0..name.count - 1 bytes[84 + index] = name[index];
    bytes[84 + name.count] = 0;
    bytes[87] = 0;
    initialize_archive_header(bytes, 88, "member.o/", "3");
    bytes[148] = 1;
    bytes[149] = 2;
    bytes[150] = 3;
    bytes[151] = 0x0A;
    return result;
}

make_archive_partial_then_unterminated_name :: () -> Archive_Fixture {
    result: Archive_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/", "24");
    write_fixture_big_endian(bytes, 68, 2, 4);
    write_fixture_big_endian(bytes, 72, 92, 4);
    write_fixture_big_endian(bytes, 76, 92, 4);
    first_name := "first";
    for index: 0..first_name.count - 1 bytes[80 + index] = first_name[index];
    bytes[85] = 0;
    second_name := "broken";
    for index: 0..second_name.count - 1 bytes[86 + index] = second_name[index];
    initialize_archive_header(bytes, 92, "member.o/", "3");
    bytes[152] = 1;
    bytes[153] = 2;
    bytes[154] = 3;
    bytes[155] = 0x0A;
    return result;
}

make_archive_extra_counted_name :: () -> Archive_Extra_Name_Fixture {
    result: Archive_Extra_Name_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/", "30");
    write_fixture_big_endian(bytes, 68, 1, 4);
    write_fixture_big_endian(bytes, 72, 98, 4);
    first_name := "archive_symbol";
    for index: 0..first_name.count - 1 bytes[76 + index] = first_name[index];
    bytes[90] = 0;
    second_name := "extra";
    for index: 0..second_name.count - 1 bytes[91 + index] = second_name[index];
    bytes[96] = 0;
    bytes[97] = 0;
    initialize_archive_header(bytes, 98, "member.o/", "3");
    bytes[158] = 1;
    bytes[159] = 2;
    bytes[160] = 3;
    bytes[161] = 0x0A;
    return result;
}

make_archive_fake_header_target :: () -> Archive_Fake_Header_Fixture {
    result: Archive_Fake_Header_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/", "14");
    write_fixture_big_endian(bytes, 68, 1, 4);
    write_fixture_big_endian(bytes, 72, 160, 4);
    fake_name := "fake";
    for index: 0..fake_name.count - 1 bytes[76 + index] = fake_name[index];
    bytes[80] = 0;
    bytes[81] = 0;
    initialize_archive_header(bytes, 82, "member.o/", "96");
    initialize_archive_header(bytes, 160, "decoy.o/", "0");
    return result;
}

make_archive_long_name_target :: () -> Archive_Long_Name_Fixture {
    result: Archive_Long_Name_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/", "10");
    write_fixture_big_endian(bytes, 68, 1, 4);
    write_fixture_big_endian(bytes, 72, 78, 4);
    bytes[76] = #char "s";
    bytes[77] = 0;
    initialize_archive_header(bytes, 78, "//", "10");
    long_name := "longname/\n";
    for index: 0..long_name.count - 1 bytes[138 + index] = long_name[index];
    initialize_archive_header(bytes, 148, "member.o/", "0");
    return result;
}

make_short_archive_offset_array :: () -> Archive_Short_Fixture {
    result: Archive_Short_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/", "8");
    write_fixture_big_endian(bytes, 68, 2, 4);
    write_fixture_big_endian(bytes, 72, 92, 4);
    return result;
}

make_archive_count_overflow :: () -> Archive_Short_Fixture {
    result: Archive_Short_Fixture;
    bytes := *result.bytes[0];
    bytes[0] = #char "!";
    bytes[1] = #char "<";
    bytes[2] = #char "a";
    bytes[3] = #char "r";
    bytes[4] = #char "c";
    bytes[5] = #char "h";
    bytes[6] = #char ">";
    bytes[7] = 0x0A;
    initialize_archive_header(bytes, 8, "/SYM64/", "8");
    write_fixture_big_endian(bytes, 68, 0x2000_0000_0000_0000, 8);
    return result;
}

release_symbol_reader_fixture :: (operation: *Generator_State, generator: *Generator) {
    release_generation_operation(operation);
    for * generator.libraries {
        free(it.identifier.data, operation.allocator);
        free(it.path.data, operation.allocator);
    }
    array_free(generator.libraries);
}

initialize_symbol_reader_operation :: (operation: *Generator_State, generator: *Generator) {
    operation.generator = generator;
    operation.allocator = context.allocator;
    operation.owned_strings.allocator = operation.allocator;
    operation.library_symbols.allocator = operation.allocator;
}

exercise_symbol_file :: (contents: string, expected_symbol: string, expected_static: bool, expected_error: string, expect_error: bool) {
    template := "/tmp/jai-library-symbols-XXXXXX";
    path_storage: [64] u8;
    for index: 0..template.count - 1 path_storage[index] = template[index];
    path_storage[template.count] = 0;
    descriptor := mkstemp(*path_storage[0]);
    assert(descriptor >= 0, "could not create the symbol-reader fixture file");
    defer unlink(*path_storage[0]);
    assert(close(descriptor) == 0);

    path: string;
    path.data = *path_storage[0];
    path.count = template.count;
    assert(write_entire_file(path, contents.data, contents.count), "could not write the symbol-reader fixture");

    generator: Generator;
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = context.allocator;
    operation.owned_strings.allocator = operation.allocator;
    operation.library_symbols.allocator = operation.allocator;
    logger: Symbol_Reader_Logger;
    library: Library;
    library.filename = path;
    push_context context {
        context.logger = record_symbol_reader_log;
        context.logger_data = *logger;
        add_library(*operation, *library, .[], false);
    }

    message := string.{data = *logger.message[0], count = logger.message_count};
    if expect_error {
        assert(!operation.success && logger.errors == 1);
        assert(contains(message, path), "malformed-library diagnostic omitted the requested filename");
        assert(contains(message, expected_error), "malformed-library diagnostic omitted its reason");
        assert(generator.libraries.count == 0, "malformed library was published");
        assert(operation.library_symbols.count == 0, "partial library symbol map was published");
    } else {
        assert(
            operation.success && logger.errors == 0,
            "unexpected library reader diagnostic for symbol '%': %",
            expected_symbol,
            message,
        );
        assert(generator.libraries.count == 1 && operation.library_symbols.count == 1);
        assert(generator.libraries[0].is_static == expected_static);
        if expected_symbol {
            assert(generator.libraries[0].path == path);
            assert(map_contains(*operation.library_symbols[0], expected_symbol));
        } else {
            assert(!generator.libraries[0].path);
            assert(operation.library_symbols[0].count == 0);
        }
    }
    release_symbol_reader_fixture(*operation, *generator);
}

test_parsed_map_allocation_failures_release_the_file_buffer :: () {
    template := "/tmp/jai-symbol-map-fault-XXXXXX";
    path_storage: [64] u8;
    for index: 0..template.count - 1 path_storage[index] = template[index];
    path_storage[template.count] = 0;
    descriptor := mkstemp(*path_storage[0]);
    assert(descriptor >= 0, "could not create the allocator-fault fixture file");
    defer unlink(*path_storage[0]);
    assert(close(descriptor) == 0);

    path: string;
    path.data = *path_storage[0];
    path.count = template.count;
    large_elf := make_large_elf_fixture();
    assert(write_entire_file(path, *large_elf[0], large_elf.count), "could not write the allocator-fault ELF fixture");

    map_capacity, map_capacity_valid := capacity_for_growth(
        0,
        size_of(string),
        size_of(*void),
        size_of(bool),
    );
    assert(map_capacity_valid);
    fail_sizes: [4] s64;
    fail_sizes[0] = large_elf.count;
    fail_sizes[1] = map_capacity * size_of(string);
    fail_sizes[2] = map_capacity * size_of(*void);
    fail_sizes[3] = map_capacity * size_of(bool);
    for failure_index: 0..fail_sizes.count - 1 {
        control: Reader_Allocator_Control;
        control.backing = context.allocator;
        control.fail_size = fail_sizes[failure_index];
        control.watched_size = large_elf.count;
        owner := reader_allocator(*control);
        generator: Generator;
        generator.libraries.allocator = owner;
        operation: Generator_State;
        operation.generator = *generator;
        operation.allocator = owner;
        operation.owned_strings.allocator = owner;
        operation.library_symbols.allocator = owner;
        logger: Symbol_Reader_Logger;
        library: Library;
        library.filename = path;
        // Keep generated identifier custody out of this map-allocation fault path.
        library.identifier = "fixture";
        push_context context {
            context.logger = record_symbol_reader_log;
            context.logger_data = *logger;
            add_library(*operation, *library, .[], false);
        }
        message := string.{data = *logger.message[0], count = logger.message_count};
        assert(!operation.success && control.failures == 1 && logger.errors == 1);
        assert(generator.libraries.count == 0 && operation.library_symbols.count == 0);
        if failure_index == 0 {
            assert(contains(message, "could not allocate the library file buffer"));
            assert(control.watched_allocations == 0 && !control.watched_live);
        } else {
            assert(
                contains(message, "could not store an ELF symbol"),
                "failure index % did not reach the symbol map allocation: %",
                failure_index,
                message,
            );
            assert(control.watched_allocations == 1 && !control.watched_live);
        }
        release_symbol_reader_fixture(*operation, *generator);
        leaked_before_cleanup := reader_live_count(*control);
        release_reader_allocator(*control);
        assert(!control.invalid_free && leaked_before_cleanup == 0);
    }
}

test_populated_library_pair_growth_is_failure_atomic :: () {
    control: Reader_Allocator_Control;
    control.backing = context.allocator;
    owner := reader_allocator(*control);
    generator: Generator;
    generator.libraries.allocator = owner;
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = context.allocator;
    operation.owned_strings.allocator = operation.allocator;
    operation.library_symbols.allocator = owner;
    logger: Symbol_Reader_Logger;
    defer {
        release_symbol_reader_fixture(*operation, *generator);
        leaked_before_cleanup := reader_live_count(*control);
        release_reader_allocator(*control);
        assert(!control.invalid_free && leaked_before_cleanup == 0);
    }

    for index: 0..63 {
        library: Library;
        library.filename = "missing-paired-growth";
        push_context context {
            context.logger = record_symbol_reader_log;
            context.logger_data = *logger;
            add_library(*operation, *library, .[], false);
        }
        assert(operation.success && logger.errors == 0);
        assert(generator.libraries.count == index + 1);
        assert(operation.library_symbols.count == index + 1);
    }
    assert(generator.libraries.allocated == 64 && operation.library_symbols.allocated == 64);
    assert(control.attempts == 2 && reader_live_count(*control) == 2);
    old_libraries := generator.libraries;
    old_symbols := operation.library_symbols;
    control.fail_at = control.attempts + 2;

    library: Library;
    library.filename = "missing-paired-growth-65";
    push_context context {
        context.logger = record_symbol_reader_log;
        context.logger_data = *logger;
        add_library(*operation, *library, .[], false);
    }
    message := string.{data = *logger.message[0], count = logger.message_count};
    assert(!operation.success && control.failures == 1 && logger.errors == 1);
    assert(contains(message, "could not reserve library symbol storage"));
    assert(generator.libraries.data == old_libraries.data && generator.libraries.count == 64 && generator.libraries.allocated == 64);
    assert(generator.libraries.allocator.proc == old_libraries.allocator.proc && generator.libraries.allocator.data == old_libraries.allocator.data);
    assert(generator.libraries[63].identifier == "missing_paired_growth");
    assert(operation.library_symbols.data == old_symbols.data && operation.library_symbols.count == 64 && operation.library_symbols.allocated == 64);
    assert(operation.library_symbols.allocator.proc == old_symbols.allocator.proc && operation.library_symbols.allocator.data == old_symbols.allocator.data);
    assert(control.attempts == 4 && reader_live_count(*control) == 2);
}

test_selected_elf_library_keeps_its_dynamic_classification :: () {
    template := "/tmp/jai-library-search-XXXXXX";
    root_storage: [64] u8;
    for index: 0..template.count - 1 root_storage[index] = template[index];
    root_storage[template.count] = 0;
    root: string;
    root.data = mkdtemp(*root_storage[0]);
    assert(root.data != null, "could not create the library search fixture directory");
    root.count = template.count;
    defer delete_directory(root);

    first_directory := tprint("%/first", root);
    second_directory := tprint("%/second", root);
    archive_path := tprint("%/libselected.a", first_directory);
    shared_path := tprint("%/libselected.so", second_directory);

    generator: Generator;
    operation: Generator_State;
    operation.generator = *generator;
    operation.allocator = context.allocator;
    operation.owned_strings.allocator = operation.allocator;
    operation.library_symbols.allocator = operation.allocator;
    archive_c := operation_c_string(*operation, archive_path);
    shared_c := operation_c_string(*operation, shared_path);
    defer {
        if archive_c unlink(archive_c);
        if shared_c unlink(shared_c);
        delete_directory(second_directory);
        delete_directory(first_directory);
        release_symbol_reader_fixture(*operation, *generator);
    }
    assert(archive_c && shared_c);
    assert(make_directory_if_it_does_not_exist(first_directory));
    assert(make_directory_if_it_does_not_exist(second_directory));
    assert(write_entire_file(archive_path, "!<arch>\n"), "could not write the unindexed archive candidate");
    elf := make_valid_elf_fixture();
    assert(write_entire_file(shared_path, *elf.bytes[0], elf.bytes.count), "could not write the selected ELF candidate");

    logger: Symbol_Reader_Logger;
    library: Library;
    library.filename = "libselected";
    search_paths := string.[first_directory, second_directory];
    push_context context {
        context.logger = record_symbol_reader_log;
        context.logger_data = *logger;
        add_library(*operation, *library, search_paths, false);
    }
    assert(operation.success && logger.errors == 0);
    assert(generator.libraries.count == 1 && operation.library_symbols.count == 1);
    assert(generator.libraries[0].path == shared_path);
    assert(!generator.libraries[0].is_static);
    assert(map_contains(*operation.library_symbols[0], "fixture_symbol"));
    assert(library_declaration_path(generator.libraries[0]) == tprint("%/libselected", second_directory));

    // Unlike a project search, -lselected cannot name the second directory
    // after finding an empty archive in the first. Don't borrow its symbols.
    library.filename = "selected";
    add_library(*operation, *library, search_paths, true);
    assert(operation.success && generator.libraries.count == 2);
    assert(generator.libraries[1].path == archive_path && generator.libraries[1].is_static);
    assert(operation.library_symbols[1].count == 0 && operation.library_symbols[1].exports_known);
    assert(library_declaration_path(generator.libraries[1]) == "selected");

    // A script can export names absent from the archive next to it. Its
    // exports are unknown, not empty. Keep the first directory for the
    // generated declaration and preserve symbols not claimed elsewhere.
    script_path := tprint("%/libselected.so", first_directory);
    script_c := operation_c_string(*operation, script_path);
    assert(script_c != null);
    defer unlink(script_c);
    archive := make_valid_archive_fixture();
    assert(write_entire_file(archive_path, *archive.bytes[0], archive.bytes.count));
    assert(write_entire_file(script_path, "INPUT ( other.so )\n"));
    library.filename = "libselected";
    add_library(*operation, *library, search_paths, false);
    assert(operation.success && generator.libraries.count == 3);
    assert(generator.libraries[2].path == script_path && !generator.libraries[2].is_static);
    assert(library_declaration_path(generator.libraries[2]) == tprint("%/libselected", first_directory));
    assert(operation.library_symbols[2].count == 0 && !operation.library_symbols[2].exports_known);
    decl: Declaration;
    decl.kind = .DECLARATION;
    decl.foreign_name = "declared_by_script";
    resolve_declaration(*operation, *decl);
    assert(decl.library_index == 2 && !(decl.decl_flags & .OMIT_FROM_OUTPUT));
    decl.foreign_name = "fixture_symbol";
    resolve_declaration(*operation, *decl);
    assert(decl.library_index == 0);
}

test_library_inspection_statuses :: () {
    generator_unsupported: Generator;
    operation_unsupported: Generator_State;
    initialize_symbol_reader_operation(*operation_unsupported, *generator_unsupported);
    unsupported_symbols: Name_Map;
    unsupported_symbols.allocator = operation_unsupported.allocator;
    assert(inspect_library_symbols(*operation_unsupported, "not an object file", *unsupported_symbols, "unknown") == .UNSUPPORTED);
    assert(operation_unsupported.success);
    dispose_name_map(*unsupported_symbols);
    release_symbol_reader_fixture(*operation_unsupported, *generator_unsupported);

    generator_unsupported_elf: Generator;
    operation_unsupported_elf: Generator_State;
    initialize_symbol_reader_operation(*operation_unsupported_elf, *generator_unsupported_elf);
    unsupported_elf_symbols: Name_Map;
    unsupported_elf_symbols.allocator = operation_unsupported_elf.allocator;
    unsupported_elf_logger: Symbol_Reader_Logger;
    unsupported_elf := make_exact_bad_elf_header();
    unsupported_elf.bytes[4] = 1;
    unsupported_elf_status: Library_Inspection_Status;
    push_context context {
        context.logger = record_symbol_reader_log;
        context.logger_data = *unsupported_elf_logger;
        unsupported_elf_status = inspect_library_symbols(
            *operation_unsupported_elf,
            string.{data = *unsupported_elf.bytes[0], count = unsupported_elf.bytes.count},
            *unsupported_elf_symbols,
            "unsupported-elf-class",
        );
    }
    assert(unsupported_elf_status == .UNSUPPORTED && !operation_unsupported_elf.success);
    dispose_name_map(*unsupported_elf_symbols);
    release_symbol_reader_fixture(*operation_unsupported_elf, *generator_unsupported_elf);

    generator_empty: Generator;
    operation_empty: Generator_State;
    initialize_symbol_reader_operation(*operation_empty, *generator_empty);
    empty_symbols: Name_Map;
    empty_symbols.allocator = operation_empty.allocator;
    no_symbols := make_valid_elf_fixture();
    write_fixture_little_endian(*no_symbols.bytes[0], 128 + 4, 1, 4);
    status := inspect_library_symbols(
        *operation_empty,
        string.{data = *no_symbols.bytes[0], count = no_symbols.bytes.count},
        *empty_symbols,
        "valid-without-symbol-table",
    );
    assert(status == .NO_SYMBOL_TABLE && operation_empty.success && empty_symbols.count == 0);
    dispose_name_map(*empty_symbols);
    release_symbol_reader_fixture(*operation_empty, *generator_empty);

    generator_found: Generator;
    operation_found: Generator_State;
    initialize_symbol_reader_operation(*operation_found, *generator_found);
    found_symbols: Name_Map;
    found_symbols.allocator = operation_found.allocator;
    found := make_valid_elf_fixture();
    status = inspect_library_symbols(
        *operation_found,
        string.{data = *found.bytes[0], count = found.bytes.count},
        *found_symbols,
        "valid-with-symbol",
    );
    assert(status == .SYMBOLS_FOUND && operation_found.success);
    assert(map_contains(*found_symbols, "fixture_symbol"));
    dispose_name_map(*found_symbols);
    release_symbol_reader_fixture(*operation_found, *generator_found);

    generator_archive: Generator;
    operation_archive: Generator_State;
    initialize_symbol_reader_operation(*operation_archive, *generator_archive);
    archive_symbols: Name_Map;
    archive_symbols.allocator = operation_archive.allocator;
    archive := make_valid_archive_fixture();
    archive_status := inspect_library_symbols(
        *operation_archive,
        string.{data = *archive.bytes[0], count = archive.bytes.count},
        *archive_symbols,
        "valid-archive",
    );
    assert(archive_status == .SYMBOLS_FOUND && operation_archive.success);
    assert(map_contains(*archive_symbols, "archive_symbol"));
    dispose_name_map(*archive_symbols);
    release_symbol_reader_fixture(*operation_archive, *generator_archive);

    generator_archive_empty: Generator;
    operation_archive_empty: Generator_State;
    initialize_symbol_reader_operation(*operation_archive_empty, *generator_archive_empty);
    archive_empty_symbols: Name_Map;
    archive_empty_symbols.allocator = operation_archive_empty.allocator;
    archive_without_index: string = "!<arch>\n";
    archive_empty_status := inspect_library_symbols(
        *operation_archive_empty,
        archive_without_index,
        *archive_empty_symbols,
        "valid-archive-without-index",
    );
    assert(archive_empty_status == .VALID_NO_SYMBOLS && operation_archive_empty.success);
    // The same header followed by an object but no symbol index is not
    // proof that the object exports nothing.
    member := make_valid_archive_fixture();
    initialize_archive_header(*member.bytes[0], 8, "member.o/", "4");
    static_input := false;
    status = inspect_library_symbols(
        *operation_archive_empty,
        string.{data = *member.bytes[0], count = 72},
        *archive_empty_symbols,
        "unindexed-archive", *static_input,
    );
    assert(status == .NO_SYMBOL_TABLE && static_input && operation_archive_empty.success);
    dispose_name_map(*archive_empty_symbols);
    release_symbol_reader_fixture(*operation_archive_empty, *generator_archive_empty);

    generator_bad: Generator;
    operation_bad: Generator_State;
    initialize_symbol_reader_operation(*operation_bad, *generator_bad);
    malformed_symbols: Name_Map;
    malformed_symbols.allocator = operation_bad.allocator;
    logger: Symbol_Reader_Logger;
    malformed := make_exact_bad_elf_header();
    malformed_status: Library_Inspection_Status;
    push_context context {
        context.logger = record_symbol_reader_log;
        context.logger_data = *logger;
        malformed_status = inspect_library_symbols(
            *operation_bad,
            string.{data = *malformed.bytes[0], count = malformed.bytes.count},
            *malformed_symbols,
            "malformed",
        );
    }
    assert(malformed_status == .MALFORMED && !operation_bad.success && logger.errors == 1);
    dispose_name_map(*malformed_symbols);
    release_symbol_reader_fixture(*operation_bad, *generator_bad);

    template := "/tmp/jai-library-io-XXXXXX";
    path_storage: [64] u8;
    for index: 0..template.count - 1 path_storage[index] = template[index];
    path_storage[template.count] = 0;
    descriptor := mkstemp(*path_storage[0]);
    assert(descriptor >= 0);
    assert(close(descriptor) == 0);
    assert(unlink(*path_storage[0]) == 0);
    missing_path: string;
    missing_path.data = *path_storage[0];
    missing_path.count = template.count;

    generator_io: Generator;
    operation_io: Generator_State;
    initialize_symbol_reader_operation(*operation_io, *generator_io);
    io_symbols: Name_Map;
    io_symbols.allocator = operation_io.allocator;
    io_status, is_static := inspect_library_file(*operation_io, missing_path, *io_symbols);
    assert(io_status == .IO_FAILURE && operation_io.success && !is_static);
    dispose_name_map(*io_symbols);
    release_symbol_reader_fixture(*operation_io, *generator_io);
}

test_elf_section_index_classification :: () {
    ordinary_allocator := context.allocator;
    ordinary := make_large_section_index_elf_fixture(ordinary_allocator);
    defer free(ordinary.data, ordinary_allocator);

    generator_ordinary: Generator;
    operation_ordinary: Generator_State;
    initialize_symbol_reader_operation(*operation_ordinary, *generator_ordinary);
    ordinary_symbols: Name_Map;
    ordinary_symbols.allocator = operation_ordinary.allocator;
    status := read_elf_symbols(*operation_ordinary, ordinary, *ordinary_symbols, "section-0xfe00");
    assert(status == .SYMBOLS_FOUND && operation_ordinary.success);
    assert(map_contains(*ordinary_symbols, "fixture_symbol"));
    dispose_name_map(*ordinary_symbols);
    release_symbol_reader_fixture(*operation_ordinary, *generator_ordinary);

    reserved := make_valid_elf_fixture();
    generator_reserved: Generator;
    operation_reserved: Generator_State;
    initialize_symbol_reader_operation(*operation_reserved, *generator_reserved);
    reserved_symbols: Name_Map;
    reserved_symbols.allocator = operation_reserved.allocator;
    for section_index: 0xFF20..0xFF3F {
        write_fixture_little_endian(*reserved.bytes[0], 280 + 6, cast(u64) section_index, 2);
        status = read_elf_symbols(
            *operation_reserved,
            string.{data = *reserved.bytes[0], count = reserved.bytes.count},
            *reserved_symbols,
            "OS-reserved-section-index",
        );
        assert(status == .VALID_NO_SYMBOLS && operation_reserved.success);
        assert(!map_contains(*reserved_symbols, "fixture_symbol"));
    }
    dispose_name_map(*reserved_symbols);
    release_symbol_reader_fixture(*operation_reserved, *generator_reserved);
}

test_explicit_library_requests_keep_the_selected_artifact :: () {
    template := "/tmp/jai-library-identity-XXXXXX";
    root_storage: [64] u8;
    for index: 0..template.count - 1 root_storage[index] = template[index];
    root_storage[template.count] = 0;
    root: string;
    root.data = mkdtemp(*root_storage[0]);
    assert(root.data != null, "could not create the library identity fixture directory");
    root.count = template.count;
    defer delete_directory(root);

    archive_path := tprint("%/libidentity.a", root);
    dso_path := tprint("%/libidentity.so.7", root);
    generator: Generator;
    operation: Generator_State;
    initialize_symbol_reader_operation(*operation, *generator);
    archive_c := operation_c_string(*operation, archive_path);
    dso_c := operation_c_string(*operation, dso_path);
    defer {
        if archive_c unlink(archive_c);
        if dso_c unlink(dso_c);
        release_symbol_reader_fixture(*operation, *generator);
    }
    assert(archive_c && dso_c);

    archive := make_valid_archive_fixture();
    dso := make_valid_elf_fixture();
    assert(write_entire_file(archive_path, *archive.bytes[0], archive.bytes.count));
    assert(write_entire_file(dso_path, *dso.bytes[0], dso.bytes.count));

    logger: Symbol_Reader_Logger;
    archive_request: Library;
    archive_request.filename = "libidentity.a";
    search_paths := string.[root];
    push_context context {
        context.logger = record_symbol_reader_log;
        context.logger_data = *logger;
        add_library(*operation, *archive_request, search_paths, false);
    }
    assert(operation.success && logger.errors == 0);
    assert(generator.libraries.count == 1 && operation.library_symbols.count == 1);
    assert(generator.libraries[0].identifier == "libidentity");
    assert(generator.libraries[0].filename == "libidentity.a");
    assert(generator.libraries[0].path == archive_path && generator.libraries[0].is_static);
    assert(map_contains(*operation.library_symbols[0], "archive_symbol"));
    assert(!map_contains(*operation.library_symbols[0], "fixture_symbol"));
    assert(library_declaration_path(generator.libraries[0]) == archive_path);

    system_request: Library;
    system_request.filename = "libidentity.so.7";
    push_context context {
        context.logger = record_symbol_reader_log;
        context.logger_data = *logger;
        add_library(*operation, *system_request, search_paths, true);
    }
    assert(operation.success && logger.errors == 0);
    assert(generator.libraries.count == 2 && operation.library_symbols.count == 2);
    assert(generator.libraries[1].filename == "libidentity.so.7");
    assert(generator.libraries[1].path == dso_path && !generator.libraries[1].is_static);
    assert(map_contains(*operation.library_symbols[1], "fixture_symbol"));
    assert(!map_contains(*operation.library_symbols[1], "archive_symbol"));
    assert(library_declaration_path(generator.libraries[1]) == "libidentity.so.7");

    anchored_request: Library;
    anchored_request.filename = archive_path;
    push_context context {
        context.logger = record_symbol_reader_log;
        context.logger_data = *logger;
        add_library(*operation, *anchored_request, .[], false);
    }
    assert(operation.success && logger.errors == 0);
    assert(generator.libraries.count == 3 && operation.library_symbols.count == 3);
    assert(generator.libraries[2].filename == archive_path);
    assert(generator.libraries[2].path == archive_path && generator.libraries[2].is_static);
    assert(library_declaration_path(generator.libraries[2]) == archive_path);
}

test_library_symbol_readers :: () {
    elf := make_valid_elf_fixture();
    exercise_symbol_file(string.{data = *elf.bytes[0], count = elf.bytes.count}, "fixture_symbol", false, "", false);

    archive := make_valid_archive_fixture();
    exercise_symbol_file(string.{data = *archive.bytes[0], count = archive.bytes.count}, "archive_symbol", true, "", false);

    bad_header := make_exact_bad_elf_header();
    exercise_symbol_file(string.{data = *bad_header.bytes[0], count = bad_header.bytes.count}, "", false, "section entry size is smaller than 64 bytes", true);
    exercise_symbol_file(string.{data = *elf.bytes[0], count = 64}, "", false, "section table lies outside the file", true);

    overflowing_offset := make_elf_offset_overflow();
    exercise_symbol_file(string.{data = *overflowing_offset.bytes[0], count = overflowing_offset.bytes.count}, "", false, "section-table offset is not representable", true);

    bad_class := make_exact_bad_elf_header();
    bad_class.bytes[4] = 1;
    exercise_symbol_file(string.{data = *bad_class.bytes[0], count = bad_class.bytes.count}, "", false, "unsupported ELF class", true);

    bad_endian := make_exact_bad_elf_header();
    bad_endian.bytes[5] = 2;
    exercise_symbol_file(string.{data = *bad_endian.bytes[0], count = bad_endian.bytes.count}, "", false, "unsupported ELF byte order", true);

    extended := make_exact_bad_elf_header();
    write_fixture_little_endian(*extended.bytes[0], 0x3A, 64, 2);
    write_fixture_little_endian(*extended.bytes[0], 0x3C, 0, 2);
    exercise_symbol_file(string.{data = *extended.bytes[0], count = extended.bytes.count}, "", false, "extended section numbering is unsupported", true);

    missing_elf_nul := make_valid_elf_fixture();
    missing_elf_nul.bytes[319] = #char "x";
    exercise_symbol_file(string.{data = *missing_elf_nul.bytes[0], count = missing_elf_nul.bytes.count}, "", false, "ELF symbol name is not NUL-terminated", true);

    absolute_symbol := make_valid_elf_fixture();
    write_fixture_little_endian(*absolute_symbol.bytes[0], 280 + 6, 0xFFF1, 2);
    exercise_symbol_file(string.{data = *absolute_symbol.bytes[0], count = absolute_symbol.bytes.count}, "fixture_symbol", false, "", false);

    test_elf_section_index_classification();

    common_symbol := make_valid_elf_fixture();
    write_fixture_little_endian(*common_symbol.bytes[0], 0x10, 1, 2);
    write_fixture_little_endian(*common_symbol.bytes[0], 0x12, 62, 2);
    write_fixture_little_endian(*common_symbol.bytes[0], 128 + 4, 2, 4);
    write_fixture_little_endian(*common_symbol.bytes[0], 128 + 0x2C, 1, 4);
    common_symbol.bytes[280 + 4] = 0x11;
    write_fixture_little_endian(*common_symbol.bytes[0], 280 + 6, 0xFFF2, 2);
    write_fixture_little_endian(*common_symbol.bytes[0], 280 + 8, 4, 8);
    write_fixture_little_endian(*common_symbol.bytes[0], 280 + 16, 4, 8);
    exercise_symbol_file(string.{data = *common_symbol.bytes[0], count = common_symbol.bytes.count}, "fixture_symbol", false, "", false);

    extended_symbol_index := make_valid_elf_fixture();
    write_fixture_little_endian(*extended_symbol_index.bytes[0], 280 + 6, 0xFFFF, 2);
    exercise_symbol_file(string.{data = *extended_symbol_index.bytes[0], count = extended_symbol_index.bytes.count}, "", false, "extended ELF symbol section indexes are unsupported", true);

    nonintegral_symbol := make_valid_elf_fixture();
    write_fixture_little_endian(*nonintegral_symbol.bytes[0], 128 + 0x20, 49, 8);
    exercise_symbol_file(string.{data = *nonintegral_symbol.bytes[0], count = nonintegral_symbol.bytes.count}, "", false, "not an integral number of entries", true);

    one_past_symbol_section := make_valid_elf_fixture();
    write_fixture_little_endian(*one_past_symbol_section.bytes[0], 280 + 6, 3, 2);
    exercise_symbol_file(string.{data = *one_past_symbol_section.bytes[0], count = one_past_symbol_section.bytes.count}, "", false, "ordinary ELF symbol section index is outside the section table", true);

    bad_link := make_valid_elf_fixture();
    write_fixture_little_endian(*bad_link.bytes[0], 128 + 0x28, 3, 4);
    exercise_symbol_file(string.{data = *bad_link.bytes[0], count = bad_link.bytes.count}, "", false, "invalid string-table link", true);

    small_symbol_entry := make_valid_elf_fixture();
    write_fixture_little_endian(*small_symbol_entry.bytes[0], 128 + 0x38, 16, 8);
    exercise_symbol_file(string.{data = *small_symbol_entry.bytes[0], count = small_symbol_entry.bytes.count}, "", false, "symbol entry size is smaller than 24 bytes", true);

    nobits := make_elf_nobits_fixture();
    exercise_symbol_file(string.{data = *nobits.bytes[0], count = nobits.bytes.count}, "fixture_symbol", false, "", false);

    ignored_large_fields := make_elf_nobits_fixture();
    write_fixture_little_endian(*ignored_large_fields.bytes[0], 192 + 0x38, 0xFFFF_FFFF_FFFF_FFFF, 8);
    write_fixture_little_endian(*ignored_large_fields.bytes[0], 256 + 0x18, 0xFFFF_FFFF_FFFF_FFFF, 8);
    write_fixture_little_endian(*ignored_large_fields.bytes[0], 256 + 0x20, 0xFFFF_FFFF_FFFF_FFFF, 8);
    write_fixture_little_endian(*ignored_large_fields.bytes[0], 256 + 0x38, 0xFFFF_FFFF_FFFF_FFFF, 8);
    exercise_symbol_file(string.{data = *ignored_large_fields.bytes[0], count = ignored_large_fields.bytes.count}, "fixture_symbol", false, "", false);

    short_archive := make_short_archive_offset_array();
    exercise_symbol_file(string.{data = *short_archive.bytes[0], count = short_archive.bytes.count}, "", false, "offset array is truncated", true);

    count_overflow := make_archive_count_overflow();
    exercise_symbol_file(string.{data = *count_overflow.bytes[0], count = count_overflow.bytes.count}, "", false, "offset array overflows", true);

    wide_foo := make_wide_archive_fixture("foo");
    exercise_symbol_file(string.{data = *wide_foo.bytes[0], count = wide_foo.bytes.count}, "foo", true, "", false);

    wide_odd_name := make_wide_archive_fixture("a");
    exercise_symbol_file(string.{data = *wide_odd_name.bytes[0], count = wide_odd_name.bytes.count}, "a", true, "", false);

    wide_llvm := make_wide_llvm_archive_fixture("fo");
    exercise_symbol_file(string.{data = *wide_llvm.bytes[0], count = wide_llvm.bytes.count}, "fo", true, "", false);

    negative_size := make_valid_archive_fixture();
    for index: 0..9 negative_size.bytes[56 + index] = #char " ";
    negative_size.bytes[56] = #char "-";
    negative_size.bytes[57] = #char "1";
    exercise_symbol_file(string.{data = *negative_size.bytes[0], count = negative_size.bytes.count}, "", false, "not a nonnegative decimal", true);

    missing_archive_nul := make_valid_archive_fixture();
    missing_archive_nul.bytes[90] = #char "x";
    missing_archive_nul.bytes[91] = #char "y";
    exercise_symbol_file(string.{data = *missing_archive_nul.bytes[0], count = missing_archive_nul.bytes.count}, "", false, "name is not NUL-terminated", true);

    partial_archive := make_archive_partial_then_unterminated_name();
    exercise_symbol_file(string.{data = *partial_archive.bytes[0], count = partial_archive.bytes.count}, "", false, "name is not NUL-terminated", true);

    newline_padded_archive := make_valid_archive_fixture();
    newline_padded_archive.bytes[91] = 0x0A;
    exercise_symbol_file(string.{data = *newline_padded_archive.bytes[0], count = newline_padded_archive.bytes.count}, "archive_symbol", true, "", false);

    truncated_archive := make_valid_archive_fixture();
    exercise_symbol_file(string.{data = *truncated_archive.bytes[0], count = 91}, "", false, "archive member body is truncated", true);

    missing_archive_index_padding := make_valid_archive_fixture();
    missing_archive_index_padding.bytes[57] = #char "3";
    missing_archive_index_padding.bytes[91] = 0x0A;
    exercise_symbol_file(string.{data = *missing_archive_index_padding.bytes[0], count = missing_archive_index_padding.bytes.count}, "", false, "symbol index alignment padding is truncated", true);

    extra_archive_name := make_archive_extra_counted_name();
    exercise_symbol_file(string.{data = *extra_archive_name.bytes[0], count = extra_archive_name.bytes.count}, "", false, "bytes after its counted names", true);

    fake_member_header := make_archive_fake_header_target();
    exercise_symbol_file(string.{data = *fake_member_header.bytes[0], count = fake_member_header.bytes.count}, "", false, "does not name a framed archive member", true);

    long_name_table_target := make_archive_long_name_target();
    exercise_symbol_file(string.{data = *long_name_table_target.bytes[0], count = long_name_table_target.bytes.count}, "", false, "points to archive metadata", true);

    bad_archive_trailer := make_valid_archive_fixture();
    bad_archive_trailer.bytes[66] = #char "!";
    exercise_symbol_file(string.{data = *bad_archive_trailer.bytes[0], count = bad_archive_trailer.bytes.count}, "", false, "invalid trailer", true);

    unknown := "not an object file";
    exercise_symbol_file(unknown, "", false, "", false);

    test_parsed_map_allocation_failures_release_the_file_buffer();
    test_populated_library_pair_growth_is_failure_atomic();
    test_selected_elf_library_keeps_its_dynamic_classification();
    test_library_inspection_statuses();
    test_explicit_library_requests_keep_the_selected_artifact();
}

main :: () {
    test_library_symbol_readers();
    print("library symbol reader controls passed\n");
}
