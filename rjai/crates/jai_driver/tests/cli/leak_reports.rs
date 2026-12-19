//! Developer-facing leak diagnostics through Basic's public reporting API.

use std::fs;

use jai_test_support::TestRoot;

use super::{assert_success, jai, run_jai};

#[test]
fn visualizer_options_require_boolean_values_even_without_tracking() {
    let root = TestRoot::new("visualizer-parameters");
    for enabled in [false, true] {
        fs::write(
            root.join("main.jai"),
            format!(
                r#"#import "Basic"()(MEMORY_DEBUGGER = {enabled}, VISUALIZE_MEMORY_DEBUGGER = 77);
main :: () {{ memory_visualizer_per_frame_update(); }}"#
            ),
        )
        .unwrap();
        let output = jai(&root, &["check", "main.jai"]);
        let err = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{err}");
        assert!(
            err.contains("VISUALIZE_MEMORY_DEBUGGER expects true or false"),
            "{err}"
        );
    }
}

#[test]
fn inline_allocations_use_the_callers_file_and_line_in_both_stages() {
    let root = TestRoot::new("inline-leak-sites");
    fs::write(
        root.join("helpers.jai"),
        r#"#import "Basic";
reserve :: (size: int) -> *void #expand { return alloc(size); }
with_default :: (p: *void = alloc(37)) -> *void { return p; }
"#,
    )
    .unwrap();
    fs::write(
        root.join("main.jai"),
        r#"#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
#import,file "helpers.jai";
exercise :: () {
    a := reserve(11);
    b := reserve(23);
    c := with_default();
    d := with_default();
    for
        Series.{1} {
        left := alloc(47);
        right := alloc(51);
        report_memory_leaks();
        free(left); free(right);
    }
    free(a); free(b); free(c); free(d);
}
Series :: struct { last: int; }
for_expansion :: (s: *Series, body: Code, flags: For_Flags, loc := #caller_location) #expand {
    print("loop at %\n", loc.line_number);
    for packet: 1..s.last {
        `it := packet;
        #insert body;
    }
}
#run exercise();
main :: () { exercise(); }
"#,
    )
    .unwrap();
    let out = jai(&root, &["run", "main.jai", "-quiet"]);
    assert_success(&out);
    let text = String::from_utf8_lossy(&out.stdout);
    let reports: Vec<_> = text.split("loop at 8\n").skip(1).collect();
    assert_eq!(reports.len(), 2, "{text}");
    for report in reports {
        for (number, bytes) in [(4, 11), (5, 23), (6, 37), (7, 37), (10, 47), (11, 51)] {
            let site = format!("main.jai:{number}");
            let heading = format!("{bytes} bytes in 1 allocation ");
            assert!(
                report
                    .split("----- ")
                    .any(|group| group.starts_with(&heading)
                        && group
                            .lines()
                            .any(|line| line.starts_with("exercise ") && line.ends_with(&site))),
                "missing {site}: {report}"
            );
        }
    }
}

#[test]
fn grouped_sites_keep_their_own_counts_and_filtered_frames_after_free() {
    let output = run_jai(
        r#"#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
load :: (size: s64) -> *void { return alloc(size); }
small :: () -> *void { return load(23); }
large :: () -> *void { return load(71); }
main :: () {
    pair: [2]*void;
    for i: 0..1 pair[i] = small();
    single := large();
    groups: [1]Procedure_To_Elide;
    leaves: [1]Procedure_To_Elide;
    roots: [1]Procedure_To_Elide;
    groups[0].procedure_name = "load";
    leaves[0].procedure_name = "alloc";
    roots[0].procedure_name = "main";
    options: Leak_Report_Options;
    options.group_by_these_calls = groups;
    options.known_allocation_leaves = leaves;
    options.roots_to_skip = roots;
    snapshot := make_leak_report(options);
    for pair free(it);
    free(single);
    log_leak_report(snapshot, options);
    deinit(*snapshot);
}
"#,
        "leak-sites",
    );
    assert_success(&output);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(output.stderr.is_empty());
    assert!(
        stdout.contains("----- 117 bytes in 3 allocations -----"),
        "{stdout}"
    );
    assert!(
        stdout.contains("Grouped 2 allocation traces by \"load\""),
        "{stdout}"
    );
    assert!(
        stdout.contains("Total: 117 bytes in 3 allocations."),
        "{stdout}"
    );
    // Member order depends on tracker traversal; attribution must not.
    let sites: Vec<_> = stdout.split("  Site: ").skip(1).collect();
    assert_eq!(sites.len(), 2, "{stdout}");
    for (counts, caller) in [
        ("46 bytes in 2 allocations.", "small"),
        ("71 bytes in 1 allocation.", "large"),
    ] {
        let site = sites
            .iter()
            .find(|site| site.starts_with(counts))
            .unwrap_or_else(|| panic!("{stdout}"));
        let frames: Vec<_> = site
            .lines()
            .skip(1)
            .take_while(|line| !line.is_empty())
            .map(|line| line.split_once("  ").unwrap().0)
            .collect();
        assert_eq!(frames, ["load", caller], "{stdout}");
    }
}

#[test]
fn resize_hooks_stay_pending_through_one_capability_query() {
    let output = run_jai(
        r#"#import "Basic"()(MEMORY_DEBUGGER = true);
slot: [2]u64;
queries: s64;
saw_complete: bool;
mock :: (mode: Allocator_Mode, size: s64, old_size: s64, old: *void, data: *void) -> *void {
    if mode == .CAPS {
        queries += 1;
        r := make_leak_report();
        if r.is_complete saw_complete = true;
        deinit(*r);
        return cast(*void) Allocator_Caps.FREE;
    }
    if (mode == .ALLOCATE || mode == .RESIZE) && size > 0 && size <= 16 return slot.data;
    return null;
}
settled :: (bytes: s64) -> bool {
    if queries != 1 || saw_complete return false;
    queries = 0;
    r := make_leak_report();
    defer deinit(*r);
    if !r.is_complete return false;
    if !bytes return r.sorted_summaries.count == 0;
    if r.sorted_summaries.count != 1 return false;
    s := r.sorted_summaries[0];
    return s.count == 1 && s.bytes == bytes && s.allocator_proc == mock
        && s.allocations_since_last_visualizer_update == 0;
}
main :: () -> s32 {
    a := Allocator.{proc = mock};
    p := a.proc(.ALLOCATE, 8, 0, null, null);
    Memory_Debugger.check_alloc(a, p, 8);
    if !settled(8) return 1;
    // Raw resize already happened. CAPS must not report a complete 8-byte snapshot.
    q := a.proc(.RESIZE, 16, 8, p, null);
    Memory_Debugger.check_realloc(a, p, 8, q, 16);
    if !settled(16) return 2;
    failed := a.proc(.RESIZE, 32, 16, q, null);
    Memory_Debugger.check_realloc(a, q, 16, failed, 32);
    if !settled(16) return 3;
    released := a.proc(.RESIZE, 0, 16, q, null);
    Memory_Debugger.check_realloc(a, q, 16, released, 0);
    if !settled(0) return 4;
    // A first allocation via either path needs no second query to record it.
    direct := a.proc(.RESIZE, 8, 0, null, null);
    Memory_Debugger.check_realloc(a, null, 0, direct, 8);
    if !settled(8) return 5;
    Memory_Debugger.check_free(a, direct);
    a.proc(.FREE, 0, 8, direct, null);
    if !settled(0) return 6;
    wrapped := realloc(null, 8, 0, a);
    if !settled(8) return 7;
    free(wrapped, a);
    return ifx settled(0) then 0 else 8;
}
"#,
        "resize-caps",
    );
    assert_success(&output);
    assert!(output.stderr.is_empty());
}

#[test]
fn reporting_needs_no_temporary_storage_and_marks_incomplete_totals_on_stdout() {
    let output = run_jai(
        r#"#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
attempts: s64;
deny :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    attempts += 1;
    return null;
}
main :: () -> s32 {
    p := alloc(37);
    scratch: Temporary_Storage_Paged_Alloc;
    c := context;
    c.temporary_storage = cast(*Temporary_Storage) *scratch;
    push_context c {
        scratch.overflow_allocator.proc = deny;
        denied := context;
        denied.allocator.proc = deny;
        push_context denied { report_memory_leaks(); }
        scratch.overflow_allocator = .{};
        report_memory_leaks();
        free(p);
        report_memory_leaks();
        reset_temporary_storage();
    }
    incomplete: Leak_Report;
    incomplete.is_complete = false;
    log_leak_report(incomplete);
    return ifx attempts == 0 then 0 else 1;
}
"#,
        "leak-denied",
    );
    assert_success(&output);
    let stdout = String::from_utf8(output.stdout).unwrap();
    let totals: Vec<_> = stdout
        .lines()
        .filter(|line| line.starts_with("Total:"))
        .collect();
    assert_eq!(
        totals,
        [
            "Total: 37 bytes in 1 allocation.",
            "Total: 37 bytes in 1 allocation.",
            "Total: 0 bytes in 0 allocations.",
        ],
        "{stdout}"
    );
    assert!(
        stdout.contains("Partial total (incomplete report): 0 bytes"),
        "{stdout}"
    );
    assert!(
        stdout.contains("Marked as non-leaks (partial):"),
        "{stdout}"
    );
    assert!(String::from_utf8_lossy(&output.stderr).contains("Memory report is incomplete"));
}

#[test]
fn long_frames_reach_both_default_and_context_loggers_without_truncation() {
    let output = run_jai(
        r#"#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
section: Log_Section;
errors, received: s64;
observe :: (message: string, data: *void, info: Log_Info) {
    assert(data == *errors && info.source_identifier == 47 && info.location.line_number > 0);
    if message == "ordinary 17\n" {
        assert(info.common_flags == .WARNING && info.user_flags == 9 && info.section == *section);
    } else {
        assert(info.user_flags == 0 && info.section == null);
        if info.common_flags == .ERROR errors += 1;
        else assert(info.common_flags == .NONE);
    }
    received += message.count;
    write_string(message);
}
main :: () -> s32 {
    path: [5000]u8;
    for i: 0..path.count-1 path[i] = #char "x";
    proc: Stack_Trace_Procedure_Info;
    proc.name = "load";
    proc.location.fully_pathed_filename = .{path.count, path.data};
    nodes: [1]Stack_Trace_Node;
    nodes[0].info = *proc;
    nodes[0].line_number = 42;
    trace: Packed_Stack_Trace;
    trace.nodes = nodes;
    site: Leak_Summary;
    site.alloc_site_trace = *trace;
    log_summary_trace(*site, .{});
    c := context;
    c.logger = observe;
    c.logger_data = *errors;
    c.log_source_identifier = 47;
    push_context c {
        log("ordinary %\n", 17, flags = .WARNING, user_flags = 9, section = *section);
        log_summary_trace(*site, .{});
        assert(received >= path.count);
        incomplete: Leak_Report;
        incomplete.is_complete = false;
        log_leak_report(incomplete);
    }
    return ifx errors == 1 then 0 else 1;
}
"#,
        "leak-hooks",
    );
    assert_success(&output);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(output.stderr.is_empty());
    let frame = format!("load  {}:42\n", "x".repeat(5000));
    assert!(
        stdout.starts_with(&format!("{frame}ordinary 17\n{frame}")),
        "{stdout}"
    );
    assert!(stdout.contains("Memory report is incomplete"), "{stdout}");
}

#[test]
fn nested_allocation_owners_survive_failed_resizes() {
    let root = TestRoot::new("nested-allocation");
    fs::write(
        root.join("app.jai"),
        include_str!("../fixtures/nested_allocation.jai"),
    )
    .unwrap();
    assert_success(&jai(&root, &["run", "app.jai"]));
    assert_success(&jai(&root, &["run", "app.jai", "-release"]));
}

#[test]
fn nested_failed_resizes_keep_room_for_all_prior_records() {
    assert_success(&run_jai(
        r#"
#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
Wide :: struct { byte: u8 #align 64; }
items: [10]*void;
extra: [5]*void;
depth: int;
nested :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    if mode == .RESIZE {
        depth += 1;
        defer depth -= 1;
        if depth < 5 return realloc(items[depth], size, old_size, .{nested, null});
        for * extra it.* = alloc(8);
        return null;
    }
    return context.allocator.proc(mode, size, old_size, memory, context.allocator.data);
}
main :: () -> s32 {
    // Fill the initial tracker to its rebuild threshold: two keys for
    // Wide, ten for ordinary allocations. Five pending resizes leave only
    // seven visible keys while five independent allocations are inserted.
    wide := New(Wide);
    if !wide return 1;
    owner := Allocator.{nested, null};
    for * items {
        it.* = alloc(8, owner);
        if !it.* return 2;
    }
    if realloc(items[0], 16, 8, owner) return 3;
    for extra if !it return 4;
    this_allocation_is_not_a_leak(wide);
    report := make_leak_report();
    defer deinit(*report);
    if !report.is_complete return 5;
    if report.marked_as_non_leak_allocations != 1 return 6;
    count: int;
    for report.sorted_summaries count += it.count;
    if count != items.count + extra.count return 7;
    for extra free(it);
    for items free(it, owner);
    free(wide);
    return 0;
}
"#,
        "restore-priors",
    ));
}

#[test]
fn borrowed_free_must_be_observed_before_discarding_the_prior() {
    assert_success(&run_jai(
        r#"
#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false, REPLACEMENT_INTERFACE = Hooks);
Hooks :: struct {
    check_alloc :: (a: Allocator, p: *void, size: s64) { _check_alloc(a, p, size); }
    check_free :: (a: Allocator, p: *void) {
        if forwarding && admit_inner _check_free(a, p);
    }
    check_realloc :: (a: Allocator, old: *void, before: s64, p: *void, size: s64) {}
    check_create_heap :: (a: Allocator) {}
    check_destroy_heap :: (a: Allocator) {}
}
forwarding, admit_inner: bool;
forward :: (mode: Allocator_Mode, size: s64, old_size: s64, memory: *void, data: *void) -> *void {
    if mode == .FREE && !forwarding {
        forwarding = true;
        defer forwarding = false;
        free(memory, .{forward, null});
        return null;
    }
    return context.allocator.proc(mode, size, old_size, memory, context.allocator.data);
}
main :: () -> s32 {
    owner := Allocator.{forward, null};
    // A replacement may admit the inner free instead of the outer one.
    // Missing both notifications must not yield a complete-looking report.
    for i: 0..1 {
        admit_inner = i == 0;
        p := alloc(8, owner);
        if !p return 1;
        before := make_leak_report();
        defer deinit(*before);
        if !before.is_complete || before.sorted_summaries.count != 1 return 2;
        free(p, owner);
        after := make_leak_report();
        defer deinit(*after);
        if after.is_complete != admit_inner return 3;
        if after.sorted_summaries.count != 0 return 4;
    }
    return 0;
}
"#,
        "borrowed-free",
    ));
}

#[test]
fn leak_exemptions_follow_over_aligned_array_moves() {
    let output = run_jai(
        r#"
#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
Wide :: struct { byte: u8 #align 64; }
clean :: (capacity: int) -> bool {
    report := make_leak_report();
    defer deinit(*report);
    if !report.is_complete || report.sorted_summaries.count != 0 return false;
    if !capacity return !report.marked_as_non_leak_allocations && !report.marked_as_non_leak_bytes;
    extent := capacity * size_of(Wide) + align_of(Wide) - 1 + size_of(*void);
    return report.marked_as_non_leak_allocations == 1 && report.marked_as_non_leak_bytes == extent;
}
probe :: () -> s32 {
    a := NewArray(2, Wide);
    this_allocation_is_not_a_leak(a.data);
    if !clean(2) return 1;
    array_resize(*a, 3);
    if !clean(3) return 2;
    array_resize(*a, 1);
    if !clean(1) return 3;
    array_resize(*a, 0);
    if !clean(0) return 4;
    dynamic: [..]Wide;
    array_reserve(*dynamic, 2);
    array_reserve(*dynamic, 4);
    unmarked := make_leak_report();
    defer deinit(*unmarked);
    if !unmarked.is_complete || unmarked.marked_as_non_leak_allocations != 0
        || unmarked.sorted_summaries.count != 1 return 5;
    this_allocation_is_not_a_leak(cast(*void) dynamic.data);
    array_reserve(*dynamic, 9);
    if !clean(9) return 6;
    array_free(dynamic);
    if !clean(0) return 7;
    return 0;
}
main :: () -> s32 { return probe(); }
#assert #run probe() == 0;
"#,
        "leak-exemption-moves",
    );
    assert_success(&output);
}

#[test]
fn leak_exemptions_match_exact_typed_payloads_even_after_pointer_erasure() {
    let output = run_jai(
        r#"
#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
Wide :: struct { byte: u8 #align 64; }
check :: (marked: int, leaked: int) -> bool {
    report := make_leak_report();
    defer deinit(*report);
    count: int;
    for report.sorted_summaries count += it.count;
    return report.is_complete && report.marked_as_non_leak_allocations == marked && count == leaked;
}
main :: () -> s32 {
    p := New(Wide);
    a := NewArray(3, Wide);
    ordinary := New(int);
    raw := alloc(32);
    view, base := NewArray(2, int, alignment = 64);
    if !p || !a.data || !ordinary || !raw || !base return 1;
    this_allocation_is_not_a_leak(null);
    this_allocation_is_not_a_leak(a.data + 1);
    this_allocation_is_not_a_leak(cast(*u8) raw + 8);
    if cast(*void) view.data != base this_allocation_is_not_a_leak(view.data);
    if !check(0, 5) return 2;
    this_allocation_is_not_a_leak(ordinary);
    this_allocation_is_not_a_leak(raw);
    this_allocation_is_not_a_leak(base);
    if !check(3, 2) return 3;
    // Keep both aligned payloads live while the tracker grows.
    others: [32]*Wide;
    for * others it.* = New(Wide);
    this_allocation_is_not_a_leak(p);
    erased: *void = a.data;
    this_allocation_is_not_a_leak(erased);
    if !check(5, others.count) return 4;
    for others this_allocation_is_not_a_leak(it);
    if !check(5 + others.count, 0) return 5;
    for others free(it);
    free(p);
    array_free(a);
    free(ordinary);
    free(raw);
    free(base);
    if !check(0, 0) return 6;
    return 0;
}
"#,
        "leak-exemption-payloads",
    );
    assert_success(&output);
}

#[test]
fn direct_memory_debugger_free_preserves_complete_reports() {
    let root = TestRoot::new("direct-debugger-free");
    let body = r#"
report_matches :: (bytes: s64) -> bool {
    r := make_leak_report();
    defer deinit(*r);
    if !r.is_complete return false;
    if bytes == 0 return r.sorted_summaries.count == 0;
    if r.sorted_summaries.count != 1 return false;
    s := r.sorted_summaries[0];
    return s.count == 1 && s.bytes == bytes;
}
main :: () -> s32 {
    // Use the raw allocator so Basic doesn't also notify the debugger.
    a := context.allocator;
    for size: 16..17 {
        p := a.proc(.ALLOCATE, size, 0, null, a.data);
        if p == null return 1;
        defer a.proc(.FREE, 0, size, p, a.data);
        Memory_Debugger.check_alloc(a, p, size);
        if !report_matches(size) return 2;
        Memory_Debugger.check_free(a, p);
        if !report_matches(0) return 3;
    }
    return 0;
}
"#;
    for visualize in [false, true] {
        let source = format!(
            r#"#import "Basic"()(MEMORY_DEBUGGER=true,VISUALIZE_MEMORY_DEBUGGER={visualize});{body}"#
        );
        fs::write(root.join("app.jai"), source).unwrap();
        assert_success(&jai(&root, &["run", "app.jai"]));
    }
}
#[test]
fn leak_deltas_join_all_allocator_sites_before_grouping() {
    assert_success(&run_jai(
        r#"
#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = true);

forward :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, data: *void) -> *void {
    return default_allocator_proc(mode, size, old_size, old_memory, null);
}
tracked :: (size: s64, owner: Allocator) -> *void { return alloc(size, owner); }

main :: () -> s32 {
    owners: [2]Allocator;
    owners[0] = context.allocator;
    owners[1].proc = forward;
    items: [4]*void;
    // Two allocator identities, one trace. All four acquisitions count toward
    // its delta, but only the middle two are live, non-exempt allocations.
    for i: 0..3 {
        items[i] = tracked(4 + 2*i, owners[i%2]);
        if !items[i] return 1;
    }
    free(items[0], owners[0]);
    this_allocation_is_not_a_leak(items[3]);
    defer free(items[1], owners[1]);
    defer free(items[2], owners[0]);
    defer free(items[3], owners[1]);
    other := tracked(3, owners[0]);
    defer free(other);
    removed := alloc(20);
    free(removed);

    direct := make_leak_report();
    defer deinit(*direct);
    if !direct.is_complete || direct.sorted_summaries.count != 2 return 2;
    if direct.marked_as_non_leak_allocations != 1 || direct.marked_as_non_leak_bytes != 10 return 3;
    mixed := direct.sorted_summaries[0];
    if mixed.bytes != 14 || mixed.count != 2 || mixed.allocator_proc != null return 4;
    if mixed.allocations_since_last_visualizer_update != 4
        || mixed.bytes_allocated_since_last_visualizer_update != 28 return 5;

    selectors: [1]Procedure_To_Elide;
    selectors[0].procedure_name = "tracked";
    grouped := make_leak_report(.{group_by_these_calls = selectors});
    defer deinit(*grouped);
    if !grouped.is_complete || grouped.sorted_summaries.count != 1 return 6;
    group := grouped.sorted_summaries[0];
    if !group.group_info || group.group_info.sub_summaries.count != 2 return 7;
    if group.child_count != 3 || group.child_bytes != 17 return 8;
    if group.allocations_since_last_visualizer_update != 5
        || group.bytes_allocated_since_last_visualizer_update != 31 return 9;
    return 0;
}
"#,
        "leak-delta-sites",
    ));
}
#[test]
fn leak_deltas_distinguish_missing_and_captured_empty_traces() {
    let root = TestRoot::new("leak-delta-empty");
    fs::write(
        root.join("app.jai"),
        r#"
#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = true);
P :: #import "Pool";
main :: () -> s32 {
    // Direct pool backing has no entry trace. With stack traces disabled,
    // ordinary alloc still captures a trace with zero frames and the FNV seed.
    pool: P.Pool;
    if !P.get(*pool, 8) return 1;
    defer P.release(*pool);
    p := alloc(19);
    if !p return 2;
    defer free(p);
    r := make_leak_report();
    defer deinit(*r);
    if !r.is_complete || r.sorted_summaries.count != 2 return 3;
    backing := r.sorted_summaries[0].alloc_site_trace;
    captured := r.sorted_summaries[1].alloc_site_trace;
    if backing.nodes.count != 0 || backing.hash != 0 return 4;
    if captured.nodes.count != 0 || captured.hash != 0xcbf29ce484222325 return 5;
    for row: r.sorted_summaries {
        if row.count != 1 || row.allocations_since_last_visualizer_update != 1
            || row.bytes_allocated_since_last_visualizer_update != row.bytes return 6;
    }
    return 0;
}
"#,
    )
    .unwrap();
    assert_success(&jai(&root, &["run", "app.jai", "-release"]));
}
#[test]
fn leak_report_owns_its_snapshot_at_compile_time_and_runtime() {
    let output = run_jai(
        r#"
#import "Basic"()(MEMORY_DEBUGGER = true, VISUALIZE_MEMORY_DEBUGGER = false);
probe :: () -> s32 {
    p := alloc(37);
    if !p return 1;
    live := make_leak_report();
    defer deinit(*live);
    if !live.is_complete || live.sorted_summaries.count != 1 return 2;

    free(p);
    empty := make_leak_report();
    if !empty.is_complete || empty.sorted_summaries.count != 0 || empty.marked_as_non_leak_allocations != 0 return 3;
    deinit(*empty);

    summary := live.sorted_summaries[0];
    if summary.count != 1 || summary.bytes != 37 return 4;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        "basic-leak-snapshot",
    );
    assert_success(&output);
}

#[test]
fn tracker_respects_unobserved_memory_shortened_views_and_bulk_lifetimes() {
    for (source, label) in [
        (
            include_str!("../fixtures/tracker_ownership.jai"),
            "tracker-ownership",
        ),
        (
            include_str!("../fixtures/tracker_reuse.jai"),
            "tracker-reuse",
        ),
        (
            include_str!("../fixtures/tracker_backing.jai"),
            "tracker-backing",
        ),
    ] {
        let output = run_jai(source, label);
        assert_success(&output);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains("runtime warning:"), "{label}: {stderr}");
    }
}

#[test]
fn tracker_reports_live_mismatches_before_dispatching_the_selected_callback() {
    let output = run_jai(
        include_str!("../fixtures/tracker_mismatch.jai"),
        "tracker-mismatch",
    );
    assert_success(&output);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let mut remaining: &str = &stderr;
    for (operation, detail, callback) in [
        (
            "realloc",
            "old_size 9 exceeds tracked size 8",
            "resize callback",
        ),
        ("realloc", "allocator.proc mismatch", "resize callback"),
        ("free", "allocator.data mismatch", "free callback"),
    ] {
        let (before, after) = remaining
            .split_once(callback)
            .unwrap_or_else(|| panic!("{stderr}"));
        let (request, allocation) = before
            .split_once("originally allocated at:")
            .unwrap_or_else(|| panic!("{stderr}"));
        assert!(
            request.contains(&format!("runtime warning: {operation}"))
                && request.contains(detail)
                && request.contains("main.jai:"),
            "{stderr}"
        );
        assert!(
            allocation.contains("make_block") && allocation.contains("main.jai:"),
            "{stderr}"
        );
        remaining = after;
    }
    assert_eq!(stderr.matches("runtime warning:").count(), 3, "{stderr}");
    assert_eq!(
        stderr.matches("use the original allocator").count(),
        2,
        "{stderr}"
    );
    assert!(stderr.contains("old allocation size in bytes"), "{stderr}");
}

#[test]
fn memory_debugger_rejects_proven_invalid_frees_at_the_call_site() {
    for (body, reason) in [
        (
            r"owner := create_heap();
               p := alloc(32, owner);
               free(p, owner);
               free(p, owner);",
            "possible double free",
        ),
        ("p := cast(*u8) alloc(32); free(p + 1);", "16-byte aligned"),
    ] {
        let output = run_jai(
            &format!(
                r#"#import "Basic"()(MEMORY_DEBUGGER = true);
release_block :: () {{ {body} }}
main :: () {{ release_block(); }}"#
            ),
            "invalid-free",
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("runtime error: invalid free"), "{stderr}");
        assert!(stderr.contains(reason), "{stderr}");
        assert!(
            stderr.contains("release_block (") && stderr.contains("main.jai:"),
            "{stderr}"
        );
    }
}

#[test]
fn quarantine_preserves_the_pointer_and_reports_both_lifetime_sites() {
    for (body, reason) in [
        ("free(p);", "double free of"),
        ("realloc(p, 64, 32);", "realloc of freed memory"),
        ("p[23] = 8;", "write to freed memory"),
        (
            "p[23] = 8; Finish :: #type (status: s32) #c_call; finish: Finish = exit; finish(0);",
            "write to freed memory",
        ),
        (
            r#"p[23] = 8; for 1..4096 free(alloc(32)); #if OS == .WINDOWS { exit(42); } else { P :: #import "POSIX"; P._exit(42); }"#,
            "write to freed memory",
        ),
    ] {
        let output = run_jai(
            &format!(
                r#"#import "Basic"()(MEMORY_DEBUGGER = true);
reserve :: () -> *u8 {{ return xx alloc(32); }}
discard :: (p: *u8) {{ free(p); }}
main :: () {{
    p := reserve();
    discard(p);
    assert(p[0] == 0xdd && p[31] == 0xdd);
    {body}
}}"#
            ),
            "quarantine",
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(
            stderr.contains(&format!("runtime error: {reason}")),
            "{stderr}"
        );
        let (freed, allocated) = stderr.split_once("originally allocated at:").unwrap();
        assert!(allocated.contains("reserve (") && allocated.contains("main.jai:2)"));
        let (attempt, first) = freed.split_once("first freed at:").unwrap();
        assert!(first.contains("discard (") && first.contains("main.jai:3)"));
        if reason == "write to freed memory" {
            assert!(attempt.contains("offset +23"));
        } else {
            assert!(attempt.contains("main.jai:8)"));
        }
    }
}

#[test]
fn quarantine_preserves_the_typed_free_back_pointer() {
    for second in ["free(p);", "free(cast(*void) p);", "realloc(p, 128, 64);"] {
        let output = run_jai(
            &format!(
                r#"#import "Basic"()(MEMORY_DEBUGGER = true);
Item :: struct {{ byte: u8 #align 64; }}
main :: () {{
    p := New(Item);
    free(p);
    assert(p.byte == 0xdd);
    {second}
}}"#
            ),
            "quarantine-aligned",
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        let reason = if second.starts_with("free") {
            "double free of"
        } else {
            "realloc of freed memory"
        };
        assert!(
            stderr.contains(&format!("runtime error: {reason}")),
            "{stderr}"
        );
        assert!(stderr.contains("main.jai:5)"), "{stderr}");
    }
}

#[test]
fn quarantine_preserves_a_nonzero_exit_status() {
    let output = run_jai(
        r#"#import "Basic"()(MEMORY_DEBUGGER = true);
main :: () {
    p := cast(*u8) alloc(32);
    free(p);
    p[23] = 8;
    exit(42);
}"#,
        "quarantine-exit",
    );
    assert_eq!(output.status.code(), Some(42), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
}

#[test]
fn quarantine_preserves_main_and_foreign_failure_status() {
    for finish in ["return 42;", "foreign_exit(42); return 0;"] {
        let output = run_jai(
            &format!(
                r#"#import "Basic"()(MEMORY_DEBUGGER = true);
C :: #system_library "libc";
foreign_exit :: (status: s32) #foreign C "exit";
main :: () -> s32 {{
    p := cast(*u8) alloc(32);
    free(p);
    p[23] = 8;
    {finish}
}}"#
            ),
            "quarantine-failure",
        );
        assert_eq!(output.status.code(), Some(42), "{output:?}");
        assert!(output.stderr.is_empty(), "{output:?}");
    }
}
