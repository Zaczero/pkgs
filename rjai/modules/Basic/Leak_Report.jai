// The report API is available even when no allocation tracking is requested.
#scope_export;

// Procedure names match exactly;
// module_name is a substring of the source path, with empty matching any path.
Procedure_To_Elide :: struct {
    procedure_name: string;
    module_name: string;
}

Leak_Report_Options :: struct {
    known_allocation_leaves: [] Procedure_To_Elide;
    roots_to_skip: [] Procedure_To_Elide;
    group_by_these_calls: [] Procedure_To_Elide;
}

Leak_Report :: struct {
    marked_as_non_leak_allocations: s64;
    marked_as_non_leak_bytes: s64;
    sorted_summaries: [] *Leak_Summary;
    // false means tracking or report data is missing or inconsistent.
    is_complete: bool = true;

    #scope_file;
    storage: *void;
}

Leak_Summary :: struct {
    count: s64;
    bytes: s64;
    allocations_since_last_visualizer_update: s64;
    bytes_allocated_since_last_visualizer_update: s64;
    alloc_site_trace: *Packed_Stack_Trace;
    allocator_proc: Allocator_Proc;
    group_info: *Group_Info;
    // Children are disjoint summaries explicitly selected for a
    // group, not duplicate counts for caller frames or pointer reachability.
    child_count: s64;
    child_bytes: s64;
}

Packed_Stack_Trace :: struct {
    hash: u64;
    nodes: [] Stack_Trace_Node;
}

Group_Info :: struct {
    procedure: Procedure_To_Elide;
    sub_summaries: [] *Leak_Summary;
    root_nodes_in_common: s64;
    leaf_nodes_in_common: s64;
}

#if MEMORY_DEBUGGER {
    #load "Memory_Debugger.jai";

    #scope_module;

    // Tracker and report storage bypass Basic.alloc, so observing the debugger
    // cannot recursively allocate another tracked record.
    metadata_allocate :: (size: s64) -> *void #no_context {
        if size <= 0 return null;
        return jai_runtime_default_allocator_proc(.ALLOCATE, size, 0, null, null);
    }

    metadata_release :: (memory: *void, size: s64) #no_context {
        if memory == null return;
        jai_runtime_default_allocator_proc(.FREE, 0, size, memory, null);
    }

    #scope_file;

    Report_Block :: struct {
        next: *Report_Block;
        allocation: *void;
        allocation_size: s64;
    }

    #scope_module;

    report_allocate :: (report: *Leak_Report, size: s64, alignment: s64) -> *void #no_aoc {
        if report == null || size <= 0 || alignment <= 0 return null;
        if (alignment & (alignment - 1)) != 0 return null;
        header_size := size_of(Report_Block);
        padding := alignment - 1;
        if header_size > S64_MAX - padding
            || header_size + padding > S64_MAX - size
        {
            report.is_complete = false;
            return null;
        }
        allocation_size := header_size + padding + size;
        allocation := cast(*u8) metadata_allocate(allocation_size);
        if allocation == null {
            report.is_complete = false;
            return null;
        }
        block := cast(*Report_Block) allocation;
        block.next = cast(*Report_Block) report.storage;
        block.allocation = allocation;
        block.allocation_size = allocation_size;
        report.storage = block;

        first_byte := allocation + header_size;
        address := cast(u64) first_byte;
        remainder := address % cast(u64) alignment;
        if remainder != 0 first_byte += alignment - cast(s64) remainder;
        return cast(*void) first_byte;
    }

    #scope_export;

    deinit :: (report: *Leak_Report) {
        if report == null return;
        block := cast(*Report_Block) report.storage;
        report.* = .{};
        while block != null {
            next := block.next;
            allocation := block.allocation;
            size := block.allocation_size;
            metadata_release(allocation, size);
            block = next;
        }
    }
} else {
    #scope_export;

    make_leak_report :: (options: Leak_Report_Options = .{}) -> Leak_Report {
        return .{};
    }

    log_leak_report :: (report: Leak_Report, options: Leak_Report_Options = .{}) {}

    report_memory_leaks :: (options: Leak_Report_Options = .{}) {}

    deinit :: (report: *Leak_Report) {
        if report != null report.* = .{};
    }

    memory_visualizer_per_frame_update :: () #no_debug {}
}
