#scope_export;

#import "Basic";

// The payload ends at a guard page after rounding up to 16-byte alignment.
// Accesses inside the final 0..15 bytes of padding do not fault.
get_unmapping_allocator :: () -> Allocator {
    return .{unmapping_allocator_proc, null};
}

// Lifecycle notifications need no state; each allocation owns its
// mapping. RESIZE preserves the old block on failure and releases it on success.
unmapping_allocator_proc :: (mode: Allocator_Mode, size: s64, old_size: s64, old_memory: *void, allocator_data: *void) -> *void {
    if mode == {
        case .ALLOCATE;
            return allocate_new_memory(size);
        case .RESIZE;
            if size <= 0 {
                release_memory(old_memory);
                return null;
            }
            result := allocate_new_memory(size);
            if result == null return null;
            if old_memory != null {
                header := cast(*Mapping_Header) (cast(*u8) old_memory - size_of(Mapping_Header));
                memcpy(result, old_memory, min(size, header.size));
                release_memory(old_memory);
            }
            return result;
        case .FREE;
            release_memory(old_memory);
        case .CAPS;
            return cast(*void) cast(u64) (Allocator_Caps.FREE | .MULTIPLE_THREADS | .HINT_I_AM_A_GENERAL_HEAP_ALLOCATOR);
    }
    return null;
}

#scope_file;
VM :: #import,file "../Flat_Pool/virtual_memory.jai";

// Keep the mapping base and length immediately before the payload: Basic.free
// supplies no size, and the leading slack varies with the request.
Mapping_Header :: struct {
    mapping: *void;
    extent: u64;
    size: s64;
}

allocate_new_memory :: (size: s64) -> *void {
    if size <= 0 return null;
    page := VM.page_size();
    if page <= 0 || size > S64_MAX - 15 - size_of(Mapping_Header) - 2 * page return null;
    padded := (size + 15) & ~15;
    writable := (padded + size_of(Mapping_Header) + page - 1) & ~(page - 1);
    extent := cast(u64) (writable + page);
    mapping := VM.reserve_guarded(extent, cast(u64)writable);
    if !mapping return null;
    guard := cast(*u8) mapping + writable;
    payload := guard - padded;
    header := cast(*Mapping_Header) (payload - size_of(Mapping_Header));
    header.* = .{mapping, extent, size};
    return payload;
}

release_memory :: (memory: *void) {
    if memory == null return;
    header := cast(*Mapping_Header) (cast(*u8) memory - size_of(Mapping_Header));
    VM.release(header.mapping, header.extent);
}
