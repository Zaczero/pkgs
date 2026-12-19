// Temporary storage, its allocator and marks. Preload owns the stock page
// layout; a replacement runtime can supply its own page or an opaque buffer.
#scope_file;
paged_storage :: Temporary_Storage_Layout.view;

POISON_TEMP :: TEMP_ALLOCATOR_POISON_FREED_MEMORY || TEMP_ALLOCATOR_OVERWRITE_MEMORY;
Page_Header :: struct {
    page: Overflow_Page;
    #if POISON_TEMP {
        // Bound poisoning to discarded bytes, excluding live prefixes and
        // unused capacity even after rewinding across several pages.
        previous_used: s64;
        _alignment: s64;
    }
}

// Foreign calls may expose the payload to C. Keep the VM's procedure
// values in an independent allocation, never in the exposed buffer.
Compile_Time_Page :: struct {
    header: Page_Header;
    payload: *u8;
}

#scope_export;
Temporary_Storage_Paged_Alloc :: Temporary_Storage_Layout.View;
// Normal native pages are a public header followed immediately by payload.
// Only that mode supports linking manually allocated pages. In poison modes
// and at compile time use temporary_storage_overflow for every page: the
// allocator owns extra state that is not part of the public record.
Overflow_Page :: Temporary_Storage_Paged_Alloc.Overflow_Page;

// A mark retains the selected page and its bump offset.
Temporary_Storage_State :: struct {
    top_overflow_page: *Overflow_Page;
    current_page_bytes_occupied: s64;
    total_bytes_occupied: s64;
}

get_temporary_storage_mark_for :: (record: *Temporary_Storage) -> Temporary_Storage_State #no_context {
    result: Temporary_Storage_State;
    storage := paged_storage(record);
    // A null storage mark is empty and does not install storage.
    if storage == null return result;
    result.top_overflow_page = storage.overflow_pages;
    result.current_page_bytes_occupied = storage.current_page_bytes_occupied;
    result.total_bytes_occupied = storage.total_bytes_occupied;
    return result;
}

get_temporary_storage_mark :: () -> Temporary_Storage_State {
    return get_temporary_storage_mark_for(context.temporary_storage);
}

set_temporary_storage_mark_for :: (
    record: *Temporary_Storage,
    mark: Temporary_Storage_State,
    loc := #caller_location,
) {
    // Discarded pages are released by their recorded allocators in the
    // restoring caller's Context; this does not impersonate an old owner.
    storage := paged_storage(record);
    // Restoring a mark with no installed storage is a no-op.
    if storage == null return;
    page := storage.overflow_pages;
    while page != null && page != mark.top_overflow_page page = page.next;
    capacity := ifx page then page.size else ifx storage.overflow_pages then storage.original_size else storage.size;
    if page != mark.top_overflow_page || mark.current_page_bytes_occupied < 0
        || capacity < 0 || mark.current_page_bytes_occupied > capacity
        || mark.total_bytes_occupied < mark.current_page_bytes_occupied
        || mark.total_bytes_occupied > storage.total_bytes_occupied
    {
        __storage_failure("", "Temporary storage mark does not belong to the current storage.");
    }
    rewind_temporary_pages(storage, mark.top_overflow_page, mark.current_page_bytes_occupied);
    storage.total_bytes_occupied = mark.total_bytes_occupied;
    storage.last_set_mark_location = loc;
}

set_temporary_storage_mark :: (mark: Temporary_Storage_State, loc := #caller_location) {
    set_temporary_storage_mark_for(context.temporary_storage, mark, loc);
}

// Everything allocated from temporary storage in the rest of this scope is
// released when it ends.
auto_release_temp :: () #expand {
    mark := get_temporary_storage_mark();
    `defer set_temporary_storage_mark(mark);
}

reset_temporary_storage :: () {
    storage := paged_storage(context.temporary_storage);
    // Resetting null storage is a no-op; the peak is reset per epoch.
    if storage == null return;
    rewind_temporary_pages(storage, null, 0);
    storage.total_bytes_occupied = 0;
    storage.high_water_mark = 0;
} @ResetTemporaryStorage

// Release all overflow and, only for a lazily created arena, the record itself.
// A caller-supplied record and its base allocation remain caller-owned.
// For manual setup, never point the base into the record itself, even at
// zero capacity: that address is reserved for identifying lazy records.
deinit_temporary_storage :: () {
    record := paged_storage(context.temporary_storage);
    if record == null return;
    reset_temporary_storage();
    context.temporary_storage = null;
    if record.size == 0 && record.data == cast(*u8) *record.original_data {
        free(record, context.default_allocator);
    }
}

// The debugger asks for CAPS before treating temporary allocations as
// individual live objects; FREE on this allocator does not release a slot.
temporary_allocator_proc :: (
    mode: Allocator_Mode,
    size: s64,
    old_size: s64,
    old_memory: *void,
    allocator_data: *void,
) -> *void {
    if mode == .FREE || mode == .STARTUP || mode == .SHUTDOWN return null;
    if mode == .CAPS {
        return cast(*void) (Allocator_Caps.HINT_I_AM_A_FAST_BUMP_ALLOCATOR |
            .HINT_I_AM_PER_FRAME_TEMPORARY_STORAGE);
    }
    RESIZE_ROUNDING_MASK :: 15;
    if mode == .RESIZE && old_memory != null && old_size >= 0
        && old_size <= S64_MAX - RESIZE_ROUNDING_MASK
    {
        rounded_old_size := (old_size + RESIZE_ROUNDING_MASK) & ~RESIZE_ROUNDING_MASK;
        if size <= rounded_old_size return old_memory;
    }
    if mode == .ALLOCATE return temporary_allocate(size);
    if mode == .RESIZE {
        if old_memory != null
            && (old_size < 0 || old_size > S64_MAX - RESIZE_ROUNDING_MASK)
        {
            return null;
        }
        result := temporary_allocate(size);
        if result != null && old_memory != null && old_size > 0 memcpy(result, old_memory, old_size);
        return result;
    }
    return null;
}

temp :: Allocator.{temporary_allocator_proc, null};
__temporary_allocator :: temp;
temporary_allocator :: temp;

talloc :: (size: s64) -> *void {
    return alloc(size, temp);
} @TemporaryStorage

temporary_storage :: () -> *Temporary_Storage {
    if context.temporary_storage return context.temporary_storage;
    // Install a private record lazily; the fixed default avoids recursing through `temp`.
    storage := cast(*Temporary_Storage) alloc(
        size_of(Temporary_Storage),
        context.default_allocator,
    );
    if storage == null return null;
    empty: Temporary_Storage;
    storage.* = empty;
    // A lazy record has no base allocation. Its zero-capacity base points
    // inside itself, so a shallow copy is never mistaken for the owner.
    storage.data = cast(*u8) *paged_storage(storage).original_data;
    storage.size = 0;
    context.temporary_storage = storage;
    #if MEMORY_DEBUGGER {
        #if REPLACEMENT_INTERFACE == Memory_Debugger_Interface {
            this_allocation_is_not_a_leak(storage);
        }
    }
    return storage;
}

temporary_allocate :: (size: s64) -> *void {
    if size <= 0 || size > S64_MAX - 15 return null;
    storage_base := temporary_storage();
    if storage_base == null return null;
    storage := paged_storage(storage_base);
    if storage.size < 0 || storage.current_page_bytes_occupied < 0
        || storage.current_page_bytes_occupied > storage.size
        || storage.total_bytes_occupied < storage.current_page_bytes_occupied
        || storage.total_bytes_occupied < 0
    {
        return null;
    }

    rounded := (size + 15) & ~15;
    cursor := storage.data + storage.current_page_bytes_occupied;
    padding := cast(s64)((16 - (cast(u64)cursor & 15)) & 15);
    available := storage.size - storage.current_page_bytes_occupied;
    if storage.data == null || padding > available || rounded > available-padding {
        if storage.total_bytes_occupied > S64_MAX - rounded return null;
        if !temporary_storage_overflow(storage, rounded) return null;
        padding = 0;
    } else if storage.total_bytes_occupied > S64_MAX-rounded-padding return null;
    result := storage.data + storage.current_page_bytes_occupied + padding;
    storage.total_bytes_occupied += rounded + padding;
    storage.current_page_bytes_occupied += rounded + padding;
    #if TEMP_ALLOCATOR_OVERWRITE_MEMORY {
        memset(result, TEMPORARY_NEW_STAMP, rounded);
    }
    if storage.total_bytes_occupied > storage.high_water_mark {
        storage.high_water_mark = storage.total_bytes_occupied;
    }
    return result;
}

// Moves `storage` to a new overflow page with room for `size` bytes; false
// when no page can be had, which leaves `storage` as it was.
temporary_storage_overflow :: (
    storage: *Temporary_Storage_Paged_Alloc,
    size: s64,
) -> bool {
    header :: size_of(Page_Header);
    #assert header % 16 == 0;
    original_size := ifx storage.overflow_pages then storage.original_size else storage.size;
    if original_size < 0 return false;
    if size <= 0 return false;
    payload := original_size - header;
    if payload < 16384 payload = 16384;
    if payload < size payload = size;
    if payload > S64_MAX - header - 7 return false;
    bytes := (payload + header + 7) & ~7;
    owner: Allocator = ifx storage.overflow_allocator.proc
        then storage.overflow_allocator
        else context.default_allocator;
    raw_header: *Page_Header;
    if #compile_time {
        data := cast(*u8) alloc(bytes - header, owner);
        if data == null return false;
        split := cast(*Compile_Time_Page) default_allocator_proc(
            .ALLOCATE, size_of(Compile_Time_Page), 0, null, null);
        if split == null {
            free(data, owner);
            return false;
        }
        split.payload = data;
        raw_header = *split.header;
    } else {
        raw_header = cast(*Page_Header) alloc(bytes, owner);
        if raw_header == null return false;
    }
    if storage.overflow_pages == null {
        storage.original_data = storage.data;
        storage.original_size = storage.size;
    }
    #if POISON_TEMP raw_header.previous_used = storage.current_page_bytes_occupied;
    page := *raw_header.page;
    page.next = storage.overflow_pages;
    page.allocator = owner;
    page.size = payload;
    storage.overflow_pages = page;
    storage.data = page_payload(page);
    storage.size = payload;
    storage.current_page_bytes_occupied = 0;
    return true;
}

#scope_file;

page_payload :: inline (page: *Overflow_Page) -> *u8 {
    if #compile_time return (cast(*Compile_Time_Page) page).payload;
    return cast(*u8) page + size_of(Page_Header);
}

rewind_temporary_pages :: (storage: *Temporary_Storage_Paged_Alloc, stop: *Overflow_Page, offset: s64) {
    had_pages := storage.overflow_pages != null;
    used := storage.current_page_bytes_occupied;
    while storage.overflow_pages != stop {
        page := storage.overflow_pages;
        storage.overflow_pages = page.next;
        #if POISON_TEMP {
            poison_temporary_range(page_payload(page), 0, used);
            used = (cast(*Page_Header) page).previous_used;
        }
        if #compile_time {
            free(page_payload(page), page.allocator);
            default_allocator_proc(.FREE, 0, size_of(Compile_Time_Page), page, null);
        } else {
            free(page, page.allocator);
        }
    }
    if stop {
        storage.data = page_payload(stop);
        storage.size = stop.size;
    } else if had_pages {
        storage.data = storage.original_data;
        storage.size = storage.original_size;
    }
    #if POISON_TEMP {
        if used > offset poison_temporary_range(storage.data, offset, used - offset);
    }
    storage.current_page_bytes_occupied = offset;
}

// Fill bytes; they are intentionally distinct from the allocation
// lifecycle and are written only to temporary payload.
TEMPORARY_FREED_STAMP :: 0xdd;
TEMPORARY_NEW_STAMP :: 0xcd;

poison_temporary_range :: (data: *u8, begin: s64, count: s64) #no_aoc {
    if data == null || begin < 0 || count <= 0 return;
    memset(data + begin, TEMPORARY_FREED_STAMP, count);
}
