#scope_module;

#import "Basic";
#import "File";
#import "POSIX";
#load "../output_file.jai";

Output_Allocation_Receipt :: struct {
    address: *void;
    live: bool;
}

Output_Fault_Heap :: struct {
    fail_at: s64;
    backing: Allocator;
    switch_context_on_allocation: bool;
    next_context_allocator: Allocator;
    receipts: [1024] Output_Allocation_Receipt;
    receipt_count: s64;
    attempts: s64;
    failures: s64;
    watch_path_c: *u8;
    // Observes acquisition during the allocator callout; the defer ordering is
    // established by the private owner's source, not by this flag.
    resource_visible_during_free: bool;
    wrong_free: bool;
    receipt_overflow: bool;
}

output_fault_allocator :: (
    mode: Allocator_Mode,
    size: s64,
    old_size: s64,
    old_memory: *void,
    allocator_data: *void,
) -> *void {
    heap := cast(*Output_Fault_Heap) allocator_data;
    if mode == .ALLOCATE || mode == .RESIZE {
        heap.attempts += 1;
        if heap.fail_at && heap.attempts == heap.fail_at {
            heap.failures += 1;
            return null;
        }
        if heap.switch_context_on_allocation {
            heap.switch_context_on_allocation = false;
            context.allocator = heap.next_context_allocator;
        }
        result := heap.backing.proc(mode, size, old_size, old_memory, heap.backing.data);
        if !result return null;
        if mode == .RESIZE && old_memory retire_output_receipt(heap, old_memory);
        if heap.receipt_count >= heap.receipts.count {
            heap.receipt_overflow = true;
            return result;
        }
        heap.receipts[heap.receipt_count] = .{address = result, live = true};
        heap.receipt_count += 1;
        return result;
    }
    if mode == .FREE && old_memory {
        watched_info: stat_t;
        if heap.watch_path_c && lstat(heap.watch_path_c, *watched_info) == 0 {
            heap.resource_visible_during_free = true;
        }
        retire_output_receipt(heap, old_memory);
    }
    return heap.backing.proc(mode, size, old_size, old_memory, heap.backing.data);
}

retire_output_receipt :: (heap: *Output_Fault_Heap, address: *void) {
    for *heap.receipts {
        if it.live && it.address == address {
            it.live = false;
            return;
        }
    }
    heap.wrong_free = true;
}

output_heap_live_count :: (heap: *Output_Fault_Heap) -> s64 {
    live: s64;
    for heap.receipts if it.live live += 1;
    return live;
}

run_output_allocation_fault :: (
    builder: *String_Builder,
    path: string,
    fail_at: s64,
) -> completed: bool, attempts: s64, failures: s64, clean: bool, resource_visible: bool {
    completed: bool;
    attempts, failures: s64;
    clean, resource_visible: bool;
    heap: Output_Fault_Heap;
    heap.backing = context.allocator;
    if !heap.backing.proc heap.backing = context.default_allocator;
    heap.fail_at = fail_at;
    watch_path := output_attempt_path(0);
    if !watch_path.data return false, 0, 0, false, false;
    defer Basic.free(watch_path.data);
    watch_path_c := to_c_string(watch_path);
    if !watch_path_c return false, 0, 0, false, false;
    defer Basic.free(watch_path_c);
    heap.watch_path_c = watch_path_c;

    fault_context := context;
    fault_context.allocator = .{proc = output_fault_allocator, data = *heap};
    push_context fault_context {
        completed = write_generated_output(path, builder) == .PUBLISHED;
    }
    attempts = heap.attempts;
    failures = heap.failures;
    clean = !heap.wrong_free && !heap.receipt_overflow && output_heap_live_count(*heap) == 0;
    resource_visible = heap.resource_visible_during_free;
    return completed, attempts, failures, clean, resource_visible;
}

// The first allocator callback changes Context; temporary-name storage must
// remain owned by the allocator captured when publication began.
test_temporary_name_uses_the_captured_allocator :: (builder: *String_Builder) {
    heap_a: Output_Fault_Heap;
    heap_a.backing = context.default_allocator;
    if !heap_a.backing.proc heap_a.backing = context.allocator;

    heap_b: Output_Fault_Heap;
    heap_b.backing = heap_a.backing;
    owner_b := Allocator.{output_fault_allocator, *heap_b};
    heap_a.next_context_allocator = owner_b;
    heap_a.switch_context_on_allocation = true;
    owner_a := Allocator.{output_fault_allocator, *heap_a};

    fault_context := context;
    fault_context.allocator = owner_a;
    published: bool;
    push_context fault_context {
        published = write_generated_output("allocator-owner.jai", builder) == .PUBLISHED;
    }

    assert(published);
    assert(!heap_a.switch_context_on_allocation, "allocator A did not change the ambient Context allocator");
    assert(heap_a.receipt_count > 0);
    assert(heap_b.receipt_count == 0, "temporary-name bytes were allocated through ambient allocator B");
    assert(!heap_a.wrong_free && !heap_b.wrong_free, "temporary-name storage crossed allocator ownership");
    assert(output_heap_live_count(*heap_a) == 0 && output_heap_live_count(*heap_b) == 0);
}

expect_failed_output :: (builder: *String_Builder, path: string) {
    base := get_base_buffer(builder);
    base_count := base.count;
    base_next := base.next;
    current := builder.current_buffer;
    if write_generated_output(path, builder) != .NOT_PUBLISHED exit(20);
    if !builder.initialized || builder.failed || builder.current_buffer != current exit(21);
    if base.count != base_count || base.next != base_next exit(22);
}

expect_successful_output :: (builder: *String_Builder, path: string) {
    base := get_base_buffer(builder);
    base_count := base.count;
    base_next := base.next;
    current := builder.current_buffer;
    if write_generated_output(path, builder) != .PUBLISHED exit(23);
    if !builder.initialized || builder.failed || builder.current_buffer != current exit(24);
    if base.count != base_count || base.next != base_next exit(25);
}

expect_uncertain_output :: (builder: *String_Builder, path: string) {
    if write_generated_output(path, builder) != .OUTCOME_UNCERTAIN exit(26);
}

output_pattern_byte :: (index: s64) -> u8 {
    return cast(u8) ((index * 37 + (index / 4096) * 71) % 256);
}

append_output_pattern :: (builder: *String_Builder) {
    for index: 0..8191 append(builder, output_pattern_byte(index));
}

output_attempt_path :: (attempt: u64) -> string {
    return sprint(
        ".jai-bindings-%-%.tmp",
        formatInt(getpid(), base = 10, minimum_digits = 1, digits_per_comma = 0, comma_string = "", padding = #char "0"),
        formatInt(attempt, base = 10, minimum_digits = 1, digits_per_comma = 0, comma_string = "", padding = #char "0"),
    );
}

link_text_matches :: (path: string, expected: string) -> bool {
    c_path := to_c_string(path);
    if !c_path return false;
    defer Basic.free(c_path);
    buffer: [PATH_MAX + 1] u8;
    count := readlink(c_path, buffer.data, PATH_MAX);
    if count < 0 || count == PATH_MAX || count != expected.count return false;
    for index: 0..count-1 if buffer[index] != expected[index] return false;
    return true;
}

run_alias_failure :: () {
    destination := output_attempt_path(0);
    defer Basic.free(destination.data);
    orphan := output_attempt_path(1);
    defer Basic.free(orphan.data);
    if destination == orphan exit(60);
    destination_c := to_c_string(destination);
    if !destination_c exit(81);
    defer Basic.free(destination_c);
    link_c := to_c_string("alias-dangling-link.jai");
    if !link_c exit(82);
    defer Basic.free(link_c);
    if symlink(destination_c, link_c) != 0 exit(83);

    builder: String_Builder;
    append_output_pattern(*builder);
    if write_generated_output("alias-dangling-link.jai", *builder) != .NOT_PUBLISHED exit(61);
    if File.file_exists(destination) exit(62);
    if File.file_exists("alias-dangling-link.jai") exit(84);
    if !link_text_matches("alias-dangling-link.jai", destination) exit(85);
    if !File.file_exists(orphan) exit(63);

    contents, read_ok := File.read_entire_file(orphan);
    if !read_ok exit(64);
    defer Basic.free(contents.data);
    if !contents.count || contents.count >= 8192 exit(65);
    for index: 0..contents.count-1 if contents[index] != output_pattern_byte(index) exit(66);

    print("%\n%\n", destination, orphan);
    free_buffers(*builder);
}

run_alias_success :: () {
    destination := output_attempt_path(0);
    defer Basic.free(destination.data);
    sibling := output_attempt_path(1);
    defer Basic.free(sibling.data);
    destination_c := to_c_string(destination);
    if !destination_c exit(86);
    defer Basic.free(destination_c);
    link_c := to_c_string("alias-dangling-link.jai");
    if !link_c exit(87);
    defer Basic.free(link_c);
    if symlink(destination_c, link_c) != 0 exit(88);

    builder: String_Builder;
    append_output_pattern(*builder);
    if write_generated_output("alias-dangling-link.jai", *builder) != .PUBLISHED exit(67);
    if !File.file_exists(destination) || File.file_exists(sibling) exit(68);
    if !File.file_exists("alias-dangling-link.jai") exit(89);
    if !link_text_matches("alias-dangling-link.jai", destination) exit(90);

    contents, read_ok := File.read_entire_file(destination);
    if !read_ok exit(69);
    defer Basic.free(contents.data);
    if contents.count != 8192 exit(70);
    for index: 0..contents.count-1 if contents[index] != output_pattern_byte(index) exit(71);

    print("%\n%\n", destination, sibling);
    free_buffers(*builder);
}

run_dangling_failure :: () {
    builder: String_Builder;
    append_output_pattern(*builder);
    if write_generated_output("dangling-link.jai", *builder) != .OUTCOME_UNCERTAIN exit(72);
    if File.file_exists("dangling-target.jai") exit(73);
    free_buffers(*builder);
}

run_dangling_success :: () {
    builder: String_Builder;
    append_output_pattern(*builder);
    if write_generated_output("dangling-link.jai", *builder) != .PUBLISHED exit(74);
    contents, read_ok := File.read_entire_file("dangling-target.jai");
    if !read_ok exit(75);
    defer Basic.free(contents.data);
    if contents.count != 8192 exit(76);
    for index: 0..contents.count-1 if contents[index] != output_pattern_byte(index) exit(77);
    free_buffers(*builder);
}

check_grouped_temporary_directories :: (grouped_candidate: string) -> bool {
    directory_builder: String_Builder;
    directory_builder.allocator = context.allocator;
    part_start: s64;
    found_separator := false;
    for i: 0..grouped_candidate.count-1 {
        if grouped_candidate[i] == #char "/" {
            part: string;
            part.data = grouped_candidate.data + part_start;
            part.count = i - part_start;
            append(*directory_builder, part);
            directory := builder_to_string(*directory_builder, do_reset = false);
            if !directory.data || !File.make_directory_if_it_does_not_exist(directory) {
                Basic.free(directory.data);
                free_buffers(*directory_builder);
                return false;
            }
            Basic.free(directory.data);
            append(*directory_builder, "/");
            part_start = i + 1;
            found_separator = true;
        }
    }
    free_buffers(*directory_builder);
    return found_separator;
}

check_hostile_print_style :: () {
    grouped_candidate := sprint(
        ".jai-bindings-%-%.tmp",
        formatInt(getpid(), base = 10, minimum_digits = 6, digits_per_comma = 1, comma_string = "/", padding = #char "0"),
        formatInt(0, base = 10, minimum_digits = 6, digits_per_comma = 1, comma_string = "/", padding = #char "0"),
    );
    if !grouped_candidate.count || !check_grouped_temporary_directories(grouped_candidate) exit(78);
    defer Basic.free(grouped_candidate.data);

    caller_style := context.print_style.default_format_int;
    styled_context := context;
    styled_context.print_style.default_format_int.digits_per_comma = 1;
    styled_context.print_style.default_format_int.comma_string = "/";
    styled_context.print_style.default_format_int.minimum_digits = 6;
    published := false;
    selected_style_unchanged := false;
    builder: String_Builder;
    append_output_pattern(*builder);
    push_context styled_context {
        published = write_generated_output("fault-print-style.jai", *builder) == .PUBLISHED;
        style_after := context.print_style.default_format_int;
        selected_style_unchanged =
            style_after.base == styled_context.print_style.default_format_int.base
            && style_after.minimum_digits == styled_context.print_style.default_format_int.minimum_digits
            && style_after.padding == styled_context.print_style.default_format_int.padding
            && style_after.digits_per_comma == styled_context.print_style.default_format_int.digits_per_comma
            && style_after.comma_string == styled_context.print_style.default_format_int.comma_string;
    }
    if !published || !selected_style_unchanged exit(79);
    current_style := context.print_style.default_format_int;
    if current_style.base != caller_style.base
        || current_style.minimum_digits != caller_style.minimum_digits
        || current_style.padding != caller_style.padding
        || current_style.digits_per_comma != caller_style.digits_per_comma
        || current_style.comma_string != caller_style.comma_string {
        exit(80);
    }
    free_buffers(*builder);
}

EMBEDDED_NUL_PATH_BYTES :: [3] u8.[#char "x", 0, #char "y"];

#scope_export;

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    if args.count == 2 {
        if args[1] == "--alias-failure" {
            run_alias_failure();
            return;
        }
        if args[1] == "--alias-success" {
            run_alias_success();
            return;
        }
        if args[1] == "--dangling-failure" {
            run_dangling_failure();
            return;
        }
        if args[1] == "--dangling-success" {
            run_dangling_success();
            return;
        }
        if args[1] == "--dangling-allocations" {
            if !check_dangling_allocation_failures() exit(43);
            return;
        }
        if args[1] == "--print-style" {
            check_hostile_print_style();
            return;
        }
        exit(44);
    }
    if args.count != 1 exit(45);

    cold_builder: String_Builder;
    if write_generated_output("empty-output.jai", *cold_builder) != .PUBLISHED exit(1);
    if cold_builder.initialized || cold_builder.failed exit(2);

    inline_builder: String_Builder;
    append(*inline_builder, "inline");
    expect_successful_output(*inline_builder, "inline-output.jai");
    free_buffers(*inline_builder);

    failed_builder: String_Builder;
    append(*failed_builder, "builder failure");
    failed_builder.failed = true;
    if write_generated_output("failed-builder.jai", *failed_builder) != .NOT_PUBLISHED exit(3);
    free_buffers(*failed_builder);

    multi_buffer_builder: String_Builder;
    append_output_pattern(*multi_buffer_builder);
    if !multi_buffer_builder.initialized || multi_buffer_builder.failed exit(4);
    test_temporary_name_uses_the_captured_allocator(*multi_buffer_builder);
    builder_snapshot := builder_to_string(*multi_buffer_builder, do_reset = false);
    defer Basic.free(builder_snapshot.data);
    if builder_snapshot.count != 8192 exit(5);
    for byte, index: builder_snapshot if byte != output_pattern_byte(index) exit(6);

    expect_failed_output(*multi_buffer_builder, "fault-write-error.jai");
    expect_failed_output(*multi_buffer_builder, "fault-write-zero.jai");
    expect_failed_output(*multi_buffer_builder, "fault-fchmod.jai");
    expect_failed_output(*multi_buffer_builder, "fault-close.jai");
    expect_failed_output(*multi_buffer_builder, "fault-open-temp.jai");
    expect_failed_output(*multi_buffer_builder, "fault-open-destination.jai");
    expect_failed_output(*multi_buffer_builder, "unlink-failure/fault-write-unlink.jai");

    expect_successful_output(*multi_buffer_builder, "fault-write-eintr.jai");
    expect_successful_output(*multi_buffer_builder, "fault-none.jai");
    expect_successful_output(*multi_buffer_builder, "fault-new.jai");
    check_exclusive_sibling_collision(*multi_buffer_builder);
    expect_successful_output(*multi_buffer_builder, "fault-special-mode.jai");
    expect_successful_output(*multi_buffer_builder, "fault-hardlink.jai");
    expect_successful_output(*multi_buffer_builder, "fault-absolute-link.jai");
    expect_successful_output(*multi_buffer_builder, "fault-chain-a.jai");
    expect_successful_output(*multi_buffer_builder, "alias-dir/intermediate-output.jai");

    expect_failed_output(*multi_buffer_builder, "");
    expect_failed_output(*multi_buffer_builder, "missing-parent/output.jai");
    expect_failed_output(*multi_buffer_builder, "directory-output.jai");
    expect_failed_output(*multi_buffer_builder, "fault-loop-a.jai");
    embedded_nul_path: string;
    embedded_nul_path.data = EMBEDDED_NUL_PATH_BYTES.data;
    embedded_nul_path.count = EMBEDDED_NUL_PATH_BYTES.count;
    expect_failed_output(*multi_buffer_builder, embedded_nul_path);

    if !check_path_allocation_failures(*multi_buffer_builder) exit(41);
    builder_after := builder_to_string(*multi_buffer_builder, do_reset = false);
    defer Basic.free(builder_after.data);
    if builder_after != builder_snapshot exit(42);

    expect_uncertain_output(*multi_buffer_builder, "fault-rename-committed.jai");
    expect_uncertain_output(*multi_buffer_builder, "fault-rename.jai");

    free_buffers(*multi_buffer_builder);
}

check_exclusive_sibling_collision :: (builder: *String_Builder) {
    collision_path := output_attempt_path(0);
    if !collision_path.count || !collision_path.data exit(30);
    defer Basic.free(collision_path.data);
    collision_c := to_c_string(collision_path);
    if !collision_c exit(31);
    defer Basic.free(collision_c);

    fd := open(collision_c, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0o600);
    if fd < 0 exit(32);
    sentinel := "collision sentinel";
    if !write_all_to_descriptor(fd, sentinel.data, sentinel.count) exit(33);
    if close(fd) != 0 exit(34);

    expect_successful_output(builder, "fault-collision.jai");

    contents, read_ok := File.read_entire_file(collision_path);
    if !read_ok exit(35);
    defer Basic.free(contents.data);
    if contents != "collision sentinel" exit(36);
    if unlink(collision_c) != 0 exit(37);
}

check_path_allocation_failures :: (builder: *String_Builder) -> bool {
    allocation_path :: "fault-allocation.jai";
    for fail_at: 1..128 {
        if !File.write_entire_file(allocation_path, "kept-before-allocation-failure\n") return false;
        completed, attempts, failures, clean, resource_visible :=
            run_output_allocation_fault(builder, allocation_path, fail_at);
        if !clean return false;
        if completed {
            return failures == 0 && attempts < fail_at && resource_visible;
        }
        if failures != 1 || attempts != fail_at || resource_visible return false;

        preserved, read_ok := File.read_entire_file(allocation_path);
        if !read_ok return false;
        defer Basic.free(preserved.data);
        if preserved != "kept-before-allocation-failure\n" return false;
    }
    return false;
}

check_dangling_allocation_failures :: () -> bool {
    builder: String_Builder;
    append_output_pattern(*builder);
    for fail_at: 1..128 {
        if File.file_exists("allocation-target.jai") return false;
        completed, attempts, failures, clean, resource_visible := run_output_allocation_fault(
            *builder,
            "allocation-link.jai",
            fail_at,
        );
        if !clean
            || !link_text_matches("allocation-link.jai", "allocation-middle.jai")
            || !link_text_matches("allocation-middle.jai", "allocation-target.jai") {
            return false;
        }
        if completed {
            free_buffers(*builder);
            return failures == 0
                && attempts < fail_at
                && resource_visible
                && File.file_exists("allocation-target.jai");
        }
        if failures != 1
            || attempts != fail_at
            || resource_visible
            || File.file_exists("allocation-target.jai") {
            return false;
        }
    }
    free_buffers(*builder);
    return false;
}
