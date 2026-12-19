#scope_module;

// A widget hash is a bit pattern, not a positive number. Preserve every
// bit when deriving the signed identifiers of its child controls.
child_widget_identifier :: (hash: u64, offset: s64) -> s64 #no_aoc {
    return cast,no_check(s64) hash + offset;
}

Widget_State_Key :: struct {
    hash: u64;
    window: Window_Type;
    widget_type: Type;
}

Widget_State_Allocation :: struct {
    state: *void;
    widget: *Active_Widget;
    allocator: Allocator;
    release: (state: *void, allocator: Allocator);
    last_seen_frame: u64;
}

Widget_State_Table :: Hash_Table.Table(Widget_State_Key, Widget_State_Allocation, widget_state_key_hash, widget_state_key_equal);
widget_state_table: Widget_State_Table;
widget_state_keys: [..] Widget_State_Key;
widget_state_table_ready := false;

widget_state_key_hash :: (key: Widget_State_Key) -> u32 {
    return Hash.get_hash(key.window, Hash.get_hash(key.hash));
}

widget_state_key_equal :: (left: Widget_State_Key, right: Widget_State_Key) -> bool {
    return left.hash == right.hash && left.window == right.window &&
        left.widget_type == right.widget_type;
}

release_widget_state :: (memory: *void, allocator: Allocator) {
    free(memory, allocator);
}

release_text_input_state :: (memory: *void, allocator: Allocator) {
    state := cast(*Text_Input_State) memory;
    release_text_input_storage(state, allocator);
    free(memory, allocator);
}

release_number_input_state :: (memory: *void, allocator: Allocator) {
    state := cast(*Number_Input_State) memory;
    active_widget_remove(*state.text_input_state.widget);
    release_text_input_storage(*state.text_input_state, allocator);
    free(memory, allocator);
}

release_dropdown_state :: (memory: *void, allocator: Allocator) {
    state := cast(*Dropdown_Runtime_State) memory;
    free(state.choice_storage.data, allocator);
    free(state.choice_scratch.data, allocator);
    free(memory, allocator);
}

release_color_picker_state :: (memory: *void, allocator: Allocator) {
    state := cast(*Color_Picker_State) memory;
    array_free(state.stashed_colors);
    free(memory, allocator);
}

release_color_animation_state :: (memory: *void, allocator: Allocator) {
    state := cast(*Color_Animation_Editor_State) memory;
    release_color_animation_editor_owner(state);
    array_free(state.color_samples);
    array_free(state.color_keyframes);
    free(memory, allocator);
}

ensure_widget_state_table :: () {
    if widget_state_table_ready return;

    // Widget pointers survive caller temporary-storage resets.
    widget_state_table.allocator = context.default_allocator;
    Hash_Table.init(*widget_state_table);
    widget_state_keys.allocator = widget_state_table.allocator;
    widget_state_table_ready = true;
}

#scope_export;

KNUTH_GOLDEN_RATIO_64 :: 11400714819323198485;

get_hash :: (loc: Source_Code_Location, identifier: s64) -> u64 #no_aoc {
    hash := Hash.get_hash(loc.fully_pathed_filename);
    hash = Hash.get_hash(loc.line_number, hash);
    hash = Hash.get_hash(loc.character_number, hash);
    high := cast(u64) hash;
    low := cast(u64) Hash.get_hash(identifier, hash);
    return (high << 32) | low;
}

// A stable mixing function combines independent caller identifiers.
combine_hashes :: (a: u64, b: u64) -> u64 #no_aoc {
    return a ^ (b + KNUTH_GOLDEN_RATIO_64 + (a << 6) + (a >> 2));
}

find_or_create_state :: ($T: Type, hash: u64, start_using := true) -> (*T, created: bool) {
    ensure_widget_state_table();
    key := Widget_State_Key.{hash = hash, window = current_window, widget_type = T};
    found, existing := Hash_Table.table_find(*widget_state_table, key);
    if found {
        existing.last_seen_frame = current_getrect_frame;
        Hash_Table.table_set(*widget_state_table, key, existing);
        state := cast(*T) existing.state;
        state.widget.last_getrect_frame = current_getrect_frame;
        if start_using start_using_state(*state.widget);
        return state, false;
    }

    state := New(T, allocator = widget_state_table.allocator);
    if state == null return null, true;

    state.widget.widget_type = T;
    state.widget.window = current_window;
    state.widget.last_getrect_frame = current_getrect_frame;
    state.widget.last_update_time = current_time;
    state.widget.cosmetic_dt = current_dt;

    release_proc := release_widget_state;
    #if T == Text_Input_State {
        release_proc = release_text_input_state;
    } else #if T == Number_Input_State {
        release_proc = release_number_input_state;
    } else #if T == Dropdown_Runtime_State {
        release_proc = release_dropdown_state;
    } else #if T == Color_Picker_State {
        release_proc = release_color_picker_state;
    } else #if T == Color_Animation_Editor_State {
        release_proc = release_color_animation_state;
    }

    allocation := Widget_State_Allocation.{
        state = cast(*void) state,
        widget = *state.widget,
        allocator = widget_state_table.allocator,
        release = release_proc,
        last_seen_frame = current_getrect_frame,
    };
    Hash_Table.table_add(*widget_state_table, key, allocation);
    array_add(*widget_state_keys, key);
    if start_using start_using_state(*state.widget);
    return state, true;
}

#scope_module;

dispatch_widget_events :: (events: [] Event, window: Window_Type) {
    for widget_state_keys {
        if it.window != window continue;
        found, allocation := Hash_Table.table_find(
            *widget_state_table,
            it,
        );
        if !found || allocation.widget == null continue;
        widget := allocation.widget;
        was_active := active_widget_contains(widget);
        if !was_active && widget.check_for_activation_proc {
            for events {
                if widget.check_for_activation_proc(widget, it) break;
            }
        }
        if (was_active || active_widget_contains(widget)) &&
           widget.serial_events_proc && events.count {
            start_using_state(widget);
            defer stop_using_state(widget);
            widget.serial_events_proc(widget, events);
        }
    }
}

retire_old_widget_states :: () {
    ensure_widget_state_table();
    index: s64 = 0;
    while index < widget_state_keys.count {
        key := widget_state_keys[index];
        found, allocation := Hash_Table.table_find(*widget_state_table, key);
        if !found {
            remove_widget_state_key(index);
            continue;
        }

        stale := current_getrect_frame > allocation.last_seen_frame &&
            current_getrect_frame - allocation.last_seen_frame > 1;
        if allocation.widget.window != current_window || !stale ||
           allocation.widget.is_on_state_stack {
            index += 1;
            continue;
        }

        active_widget_remove(allocation.widget);
        remove_widget_occlusions(allocation.widget);
        removed, retired := Hash_Table.table_remove(*widget_state_table, key);
        if removed {
            retired.release(retired.state, retired.allocator);
        }
        remove_widget_state_key(index);
    }
}

remove_widget_state_key :: (index: s64) {
    for move_index: index..widget_state_keys.count - 2 {
        widget_state_keys[move_index] = widget_state_keys[move_index + 1];
    }
    widget_state_keys.count -= 1;
}
