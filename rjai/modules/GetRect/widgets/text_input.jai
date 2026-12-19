Clipboard :: #import "Clipboard";

#scope_export;

my_draw_text :: (
    font: *Font,
    x: s64,
    y: s64,
    text: string,
    color: Vector4,
    effects: Font_Effects = 0
) {
    if !font return;
    draw_procs.prepare_text(font, text, effects);
    draw_procs.draw_prepared_text(font, x, y, color, effects);
}

#scope_module;

Text_Input_Owner :: struct {
    allocator: Allocator;
    text: string;
    inert_text: string;
    saved_text: string;
    pre_modification_text: string;
    matches: [..] string;
    theme: Text_Input_Theme;
}

Text_Input_Owner_Table :: Hash_Table.Table(
    *Text_Input_State,
    *Text_Input_Owner,
    text_input_owner_hash,
    text_input_owner_equal,
);

text_input_owners: Text_Input_Owner_Table;
text_input_owners_ready := false;

text_input_owner_hash :: (state: *Text_Input_State) -> u32 {
    return Hash.get_hash(cast(u64) state);
}

text_input_owner_equal :: (left: *Text_Input_State, right: *Text_Input_State) -> bool {
    return left == right;
}

ensure_text_input_owners :: () {
    if text_input_owners_ready return;
    text_input_owners.allocator = context.default_allocator;
    Hash_Table.init(*text_input_owners);
    text_input_owners_ready = true;
}

text_input_owner :: (state: *Text_Input_State, create := true) -> *Text_Input_Owner {
    ensure_text_input_owners();
    found, owner := Hash_Table.table_find(*text_input_owners, state);
    if found return owner;
    if !create return null;

    owner = New(Text_Input_Owner, allocator = widget_state_table.allocator);
    if !owner return null;
    owner.allocator = widget_state_table.allocator;
    owner.matches.allocator = owner.allocator;
    Hash_Table.table_add(*text_input_owners, state, owner);
    state.command_history.allocator = owner.allocator;
    state.buffered_events.allocator = owner.allocator;
    return owner;
}

set_owned_string :: (owner: *Text_Input_Owner, field: *string, value: string) -> bool {
    if !owner || !field return false;
    replacement := copy_string(value, owner.allocator);
    if value.count && !replacement.data return false;
    if field.*.data free(field.*, owner.allocator);
    field.* = replacement;
    return true;
}

clear_owned_matches :: (owner: *Text_Input_Owner) {
    if !owner return;
    for owner.matches free(it, owner.allocator);
    array_reset_keeping_memory(*owner.matches);
}

release_text_input_storage :: (state: *Text_Input_State, allocator: Allocator) {
    if !state return;
    ensure_text_input_owners();
    found, owner := Hash_Table.table_remove(*text_input_owners, state);
    if found {
        if owner.text.data free(owner.text, owner.allocator);
        if owner.inert_text.data free(owner.inert_text, owner.allocator);
        if owner.saved_text.data free(owner.saved_text, owner.allocator);
        if owner.pre_modification_text.data free(owner.pre_modification_text, owner.allocator);
        clear_owned_matches(owner);
        array_free(owner.matches);
        free(owner, allocator);
    }
    for state.command_history free(it, allocator);
    array_free(state.command_history);
    for event: state.buffered_events {
        for event.files free(it, allocator);
        array_free(event.files);
    }
    array_free(state.buffered_events);
}

text_view :: (source: string, start: s64, count: s64) -> string #no_aoc {
    result: string;
    if start < 0 || count <= 0 || start >= source.count return result;
    result.data = source.data + start;
    result.count = min(count, source.count - start);
    return result;
}

replace_text_parts :: (
    state: *Text_Input_State,
    before: string,
    inserted: string,
    after: string,
    next_cursor: s64
) -> bool {
    owner := text_input_owner(state);
    if !owner return false;
    if before.count > S64_MAX - inserted.count ||
       before.count + inserted.count > S64_MAX - after.count {
        return false;
    }
    count := before.count + inserted.count + after.count;
    replacement: string;
    if count > 0 {
        replacement.data = cast(*u8) alloc(count, owner.allocator);
        if !replacement.data return false;
        replacement.count = count;
        if before.count memcpy(replacement.data, before.data, before.count);
        if inserted.count memcpy(replacement.data + before.count, inserted.data, inserted.count);
        if after.count {
            memcpy(
                replacement.data + before.count + inserted.count,
                after.data,
                after.count,
            );
        }
    }

    if owner.text.data free(owner.text, owner.allocator);
    owner.text = replacement;
    state.text = replacement;
    state.insert_point = max(0, min(next_cursor, replacement.count));
    state.selection = .{};
    return true;
}

text_byte_is_space :: (byte: u8) -> bool #no_aoc {
    return byte == 9 || byte == 10 || byte == 13 || byte == 32;
}

move_selection_anchor :: (state: *Text_Input_State, old_point: int, new_point: int, select: bool) {
    if !select {
        state.selection.active = false;
        return;
    }
    if !state.selection.active {
        state.selection.start_line = 0;
        state.selection.start_character = old_point;
        state.selection.active = true;
    }
    state.selection.end_line = 0;
    state.selection.end_character = new_point;
}

move_cursor_to :: (state: *Text_Input_State, point: int, select: bool) {
    if !state return;
    old := state.insert_point;
    state.insert_point = max(0, min(point, state.text.count));
    move_selection_anchor(state, old, state.insert_point, select);
}

utf32_to_string :: (codepoint: u32) -> string {
    result: string;
    if codepoint == 0 return result;
    if codepoint < 0x80 {
        result.data = cast(*u8) alloc(1);
        if !result.data return "";
        result.count = 1;
        result[0] = cast(u8) codepoint;
    } else if codepoint < 0x800 {
        result.data = cast(*u8) alloc(2);
        if !result.data return "";
        result.count = 2;
        result[0] = cast(u8) (0xc0 | (codepoint >> 6));
        result[1] = cast(u8) (0x80 | (codepoint & 0x3f));
    } else if codepoint < 0x10000 && (codepoint < 0xd800 || codepoint > 0xdfff) {
        result.data = cast(*u8) alloc(3);
        if !result.data return "";
        result.count = 3;
        result[0] = cast(u8) (0xe0 | (codepoint >> 12));
        result[1] = cast(u8) (0x80 | ((codepoint >> 6) & 0x3f));
        result[2] = cast(u8) (0x80 | (codepoint & 0x3f));
    } else if codepoint <= 0x10ffff && (codepoint < 0xd800 || codepoint > 0xdfff) {
        result.data = cast(*u8) alloc(4);
        if !result.data return "";
        result.count = 4;
        result[0] = cast(u8) (0xf0 | (codepoint >> 18));
        result[1] = cast(u8) (0x80 | ((codepoint >> 12) & 0x3f));
        result[2] = cast(u8) (0x80 | ((codepoint >> 6) & 0x3f));
        result[3] = cast(u8) (0x80 | (codepoint & 0x3f));
    } else {
        return utf32_to_string(0xfffd);
    }
    return result;
}

insert_point_at_pixel :: (font: *Font, text: string, text_x: float, cursor_x: float, effect: Font_Effects) -> int {
    target := cursor_x - text_x;
    previous_width: float = 0;
    index: s64 = 0;
    while index < text.count {
        next := seek_right_one_utf8_character(text, index);
        width := cast(float) draw_procs.prepare_text(font, text_view(text, index, next - index), effect);
        if target < previous_width + width * .5 {
            draw_procs.prepare_text(font, text, effect);
            return cast(int) index;
        }
        previous_width += width;
        index = next;
    }
    draw_procs.prepare_text(font, text, effect);
    return text.count;
}

text_input_draw :: (r: Rect, state: *Text_Input_State, theme: *Text_Input_Theme) {
    draw_text_input_background(r, theme, state, state.active);
    if !theme.font return;
    push_scissor(r);
    defer pop_scissor();

    text_width := cast(float) draw_procs.prepare_text(theme.font, state.text, theme.effects);
    x, y := text_origin(*theme.button_theme.label_theme, theme.font, r, text_width);
    if state.active && state.selection.active {
        selection_start, selection_end := get_selection_indices(state);
        if selection_end > selection_start {
            x0, x1 := get_selection_endpoints(
                theme.font,
                state.text,
                theme.effects,
                x,
                selection_start,
                selection_end,
            );
            lo, hi := get_y_range(theme.font, y);
            selection_rect := Rect.{min(x0,x1), lo, abs(x1-x0), hi-lo};
            draw_procs.set_shader_for_color(true);
            draw_rect(selection_rect, theme.selection_color);
        }
    }

    draw_procs.prepare_text(theme.font, state.text, theme.effects);
    text_color := ifx state.active then theme.text_color_pressed else theme.text_color;
    draw_procs.draw_prepared_text(
        theme.font,
        cast(s64) floor(x + .5),
        cast(s64) floor(y + .5),
        text_color,
        theme.effects,
    );

    if state.active && !state.selection.active {
        x0, _ := get_selection_endpoints(
            theme.font,
            state.text,
            theme.effects,
            x,
            state.insert_point,
            state.insert_point,
        );
        draw_procs.prepare_text(theme.font, state.text, theme.effects);
        cursor_width := max(1.0, em(theme.cursor_width_inside_text, theme.font));
        lo, hi := get_y_range(theme.font, y);
        cursor_rect := Rect.{x0, lo, cursor_width, hi-lo};
        draw_rect(cursor_rect, theme.cursor_color);
    }
}

set_current_text :: (state: *Text_Input_State, value: string) {
    owner := text_input_owner(state);
    if !owner return;
    if set_owned_string(owner, *owner.text, value) state.text = owner.text;
}

draw_rect :: (r: Rect, color: Vector4) {
    if r.w <= 0 || r.h <= 0 return;
    p0, p1, p2, p3 := get_quad(r);
    ui_quad(p0, p1, p2, p3, color);
}

text_input_initialize_state :: (state: *Text_Input_State, owner: *Text_Input_Owner) {
    state.widget.widget_type = Text_Input_State;
    state.widget.deactivate_proc = text_input_deactivate;
    state.widget.serial_events_proc = text_input_serial_events;
    state.widget.check_for_activation_proc = text_input_check_for_activation;
    state.selection = .{};
    state.insert_point = 0;
    set_owned_string(owner, *owner.text, "");
    set_owned_string(owner, *owner.inert_text, "");
    set_owned_string(owner, *owner.saved_text, "");
    set_owned_string(owner, *owner.pre_modification_text, "");
    state.text = owner.text;
    state.last_inert_text = owner.inert_text;
    state.last_saved_input = owner.saved_text;
    state.pre_modification_text = owner.pre_modification_text;
}

text_input_with_state :: (
    r: Rect,
    inert_text: string,
    theme: *Text_Input_Theme,
    state: *Text_Input_State,
    input_action: Text_Input_Action,
    auto_complete: Auto_Complete
) -> (result_action: Text_Result_Action, new_string: string) {
    // Embedded editors are not touched by find_or_create_state, but the
    // active-widget sweep still needs to know they were drawn this frame.
    state.widget.last_getrect_frame = current_getrect_frame;
    start_using_state(*state.widget);
    defer stop_using_state(*state.widget);
    owner := text_input_owner(state);
    if !owner return 0, "";
    owner.theme = theme.*;
    state.rect = r;
    state.auto_complete = auto_complete;

    if state.last_inert_text != inert_text {
        set_owned_string(owner, *owner.inert_text, inert_text);
        state.last_inert_text = owner.inert_text;
        if !state.active set_current_text(state, inert_text);
    }

    if input_action & .ACTIVATE activate(state);
    if input_action & .DEACTIVATE text_input_deactivate(*state.widget);
    if state.disabled text_input_deactivate(*state.widget);

    status := get_status_flags(r, *state.widget);
    if status & .PRESSED {
        activate(state);
        if theme.font {
            x, _ := text_origin(*theme.button_theme.label_theme, theme.font, r, 0);
            point := get_insert_point_for_cursor(
                state,
                theme.font,
                state.text,
                x,
                cast(int) mouse_x,
                theme.effects,
            );
            state.last_click_time = state.current_click_time;
            state.current_click_time = current_time;
            update_multiclick_selection(state, point);
            state.click_position = .{mouse_x_float, mouse_y_float};
            state.cursor_tracking_mouse = state.selection.active &&
                state.selection.start_character == state.selection.end_character;
        }
    }
    if state.active && state.cursor_tracking_mouse && button_has(mouse_button_left_state, .DOWN) && theme.font {
        x, _ := text_origin(*theme.button_theme.label_theme, theme.font, r, 0);
        state.insert_point = get_insert_point_for_cursor(
            state,
            theme.font,
            state.text,
            x,
            cast(int) mouse_x,
            theme.effects,
        );
        update_selection_after_cursor_movement(state);
    }
    if state.cursor_tracking_mouse && button_has(mouse_button_left_state, .END) {
        state.cursor_tracking_mouse = false;
    }

    text_input_draw(r, state, theme);
    result_action := state.pending_result_actions;
    new_string := state.text;
    state.pending_result_actions = 0;
    return result_action, new_string;
}

select_text_input_state :: (
    r: Rect,
    inert_text: string,
    theme: *Text_Input_Theme,
    state: *Text_Input_State,
    input_action: Text_Input_Action,
    auto_complete: Auto_Complete
) -> (Text_Result_Action, string, *Text_Input_State) {
    result_action, new_string := text_input_with_state(
        r,
        inert_text,
        theme,
        state,
        input_action,
        auto_complete,
    );
    return result_action, new_string, state;
}

#scope_export;

text_input :: (
    _r: Rect,
    inert_text: string,
    theme: *Text_Input_Theme,
    identifier: s64 = 0,
    loc := #caller_location,
    input_action: Text_Input_Action = 0,
    auto_complete: Auto_Complete = .{}
) -> (result_action: Text_Result_Action, new_string: string, state: *Text_Input_State) {
    if !theme return 0, inert_text, null;
    state, created := find_or_create_state(Text_Input_State, get_hash(loc, identifier));
    assert(state != null, "could not allocate text-input state.");
    defer stop_using_state(*state.widget);
    owner := text_input_owner(state);
    assert(owner != null, "could not allocate text-input ownership state.");
    if created text_input_initialize_state(state, owner);
    return select_text_input_state(_r, inert_text, theme, state, input_action, auto_complete);
}

update_multiclick_selection :: (using state: *Text_Input_State, point: int) {
    if !state return;
    owner := text_input_owner(state);
    if !owner return;
    time_gap := state.current_click_time - state.last_click_time;
    distance := abs(mouse_x_float - state.click_position.x) /
        max(1.0, cast(float) owner.theme.font.character_height);
    if owner.theme.multiclick_delay_max >= 0 &&
       state.num_consecutive_clicks > 0 &&
       time_gap <= owner.theme.multiclick_delay_max &&
       distance <= owner.theme.distance_to_break_multiclick {
        state.num_consecutive_clicks += 1;
    } else {
        state.num_consecutive_clicks = 1;
    }

    if state.num_consecutive_clicks == 2 {
        state.selection = .{
            start_line = 0,
            start_character = seek_left_one_word(text, point),
            end_line = 0,
            end_character = seek_right_one_word(text, point),
            active = true,
        };
        state.insert_point = state.selection.end_character;
    } else if state.num_consecutive_clicks >= 3 {
        select_all(state);
        state.num_consecutive_clicks = 3;
    } else {
        state.insert_point = point;
        start_selecting(state);
    }
}

text_input_serial_events :: (widget: *Active_Widget, events: [] Event) {
    state := cast(*Text_Input_State) widget;
    if !state.active return;
    start_using_state(widget);
    defer stop_using_state(widget);
    for events handle_event(state, it);
}

handle_event :: (state: *Text_Input_State, event: Event) {
    if !state || state.disabled return;
    if event.type == .TEXT_INPUT && event.utf32 != 0 {
        encoded := utf32_to_string(event.utf32);
        defer free(encoded);
        if insert_text(state, encoded) state.pending_result_actions |= .TEXT_MODIFIED;
        update_auto_complete(state);
        return;
    }
    if event.type != .KEYBOARD || !event.key_pressed return;

    shift := event.modifier_flags.shift_pressed;
    control := event.modifier_flags.ctrl_pressed || event.modifier_flags.cmd_meta_pressed;
    if control {
        key := event.utf32;
        if key == #char "c" || key == #char "C" {
            copy_selection_to_clipboard(state);
            return;
        }
        if key == #char "x" || key == #char "X" {
            copy_selection_to_clipboard(state, cut = true);
            return;
        }
        if key == #char "v" || key == #char "V" {
            insert_clipboard_at_cursor(state);
            return;
        }
        if key == #char "a" || key == #char "A" {
            select_all(state);
            return;
        }
    }

    if event.key_code == {
    case .BACKSPACE;
        if backspace_from_cursor(state) state.pending_result_actions |= .TEXT_MODIFIED;
    case .DELETE;
        if delete_from_cursor(state) state.pending_result_actions |= .TEXT_MODIFIED;
    case .ARROW_LEFT; move_cursor_left(state, shift);
    case .ARROW_RIGHT; move_cursor_right(state, shift);
    case .HOME; move_cursor_to_beginning(state, shift);
    case .END; move_cursor_to_end(state, shift);
    case .ENTER; press_enter(state, shift);
    case .TAB; press_tab(state, shift);
    case .ESCAPE; press_escape(state);
    }
}

text_input_check_for_activation :: (widget: *Active_Widget, event: Event) -> bool {
    if !widget || event.type != .KEYBOARD || !event.key_pressed ||
       event.key_code != .MOUSE_BUTTON_LEFT {
        return false;
    }
    state := cast(*Text_Input_State) widget;
    if state.disabled || !is_inside(mouse_x_float, mouse_y_float, state.rect) return false;
    activate(state);
    return true;
}

activate :: (using state: *Text_Input_State) {
    if !state || disabled return;
    owner := text_input_owner(state);
    set_owned_string(owner, *owner.pre_modification_text, text);
    state.pre_modification_text = owner.pre_modification_text;
    active = true;
    selection = .{};
    active_widget_add(*widget, true);
}

start_selecting :: (using state: *Text_Input_State) {
    if !state return;
    selection = .{
        start_line = 0,
        start_character = insert_point,
        end_line = 0,
        end_character = insert_point,
        active = true,
    };
}

get_result :: (using state: *Text_Input_State) -> string {
    if !state return "";
    return text;
}

reset :: (using state: *Text_Input_State) {
    if !state return;
    set_text(state, "");
    selection = .{};
    command_history_index = command_history.count;
    pending_result_actions = 0;
    reset_auto_complete(state);
}

get_selection_indices :: (using state: *Text_Input_State) -> (start: int, end: int) {
    if !state || !selection.active return 0, 0;
    start := max(0, min(min(selection.start_character, selection.end_character), text.count));
    end := max(start, min(max(selection.start_character, selection.end_character), text.count));
    return start, end;
}

get_selection :: (using state: *Text_Input_State) -> string {
    if !state return "";
    start, end := get_selection_indices(state);
    return text_view(text, start, end - start);
}

#scope_module;

replace_selection_internal :: (state: *Text_Input_State, replacement: string) -> bool {
    if !state return false;
    start, end := get_selection_indices(state);
    before := text_view(state.text, 0, start);
    after := text_view(state.text, end, state.text.count - end);
    return replace_text_parts(state, before, replacement, after, start + replacement.count);
}

#scope_export;

nonempty :: (selection: Selection) -> bool {
    return selection.active && selection.start_character != selection.end_character;
}

sanitize :: (s: string) -> string {
    // Valid UTF-8 is preserved byte-for-byte; invalid sequences are
    // replaced one byte at a time so the cursor can still advance.
    builder: String_Builder;
    defer free_buffers(*builder);
    index: s64 = 0;
    while index < s.count {
        sequence_length := utf8_sequence_length(s, index);
        if sequence_length > 0 {
            append(*builder, text_view(s, index, sequence_length));
            index += sequence_length;
        } else {
            append(*builder, cast(u8) 0xef);
            append(*builder, cast(u8) 0xbf);
            append(*builder, cast(u8) 0xbd);
            index += 1;
        }
    }
    return builder_to_string(*builder);
}

seek_left_one_utf8_character :: (s: string, _point: int) -> int {
    point := max(0, min(_point, s.count));
    if point == 0 return 0;
    point -= 1;
    while point > 0 && (s[point] & 0xc0) == 0x80 point -= 1;
    return point;
}

#scope_module;

seek_right_one_utf8_character :: (value: string, point: int) -> int {
    point = max(0, min(point, value.count));
    if point >= value.count return value.count;
    point += 1;
    while point < value.count && (value[point] & 0xc0) == 0x80 point += 1;
    return point;
}

#scope_export;

seek_left_one_word :: (s: string, point: int) -> int {
    point = max(0, min(point, s.count));
    while point > 0 && text_byte_is_space(s[point - 1]) point -= 1;
    while point > 0 && !text_byte_is_space(s[point - 1]) {
        point = seek_left_one_utf8_character(s, point);
    }
    return point;
}

seek_right_one_word :: (s: string, point: int) -> int {
    point = max(0, min(point, s.count));
    while point < s.count && !text_byte_is_space(s[point]) {
        point = seek_right_one_utf8_character(s, point);
    }
    while point < s.count && text_byte_is_space(s[point]) point += 1;
    return point;
}

#scope_module;

utf8_sequence_length :: (value: string, index: s64) -> s64 {
    first := value[index];
    if first < 0x80 return 1;
    length := ifx first >= 0xc2 && first <= 0xdf then 2
        else ifx first >= 0xe0 && first <= 0xef then 3
        else ifx first >= 0xf0 && first <= 0xf4 then 4
        else 0;
    if length == 0 || index + length > value.count return 0;
    for offset: 1..length - 1 {
        if (value[index + offset] & 0xc0) != 0x80 return 0;
    }
    if length == 3 {
        second := value[index + 1];
        if first == 0xe0 && second < 0xa0 return 0;
        if first == 0xed && second >= 0xa0 return 0;
    }
    if length == 4 {
        second := value[index + 1];
        if first == 0xf0 && second < 0x90 return 0;
        if first == 0xf4 && second >= 0x90 return 0;
    }
    return length;
}

#scope_export;

break_into_lines :: (s: string, between_lines_string := "") -> [] string {
    lines: [..] string;
    lines.allocator = temporary_allocator;
    start: s64 = 0;
    index: s64 = 0;
    // Treat between_lines_string as a prefix for every line after
    // the first; callers can add indentation without changing the split text.
    while index < s.count {
        if s[index] == #char "\n" {
            end := index;
            if end > start && s[end - 1] == #char "\r" end -= 1;
            line := text_view(s, start, end - start);
            append_line := lines.count > 0 && between_lines_string.count > 0;
            if append_line {
                builder: String_Builder;
                defer free_buffers(*builder);
                append(*builder, between_lines_string);
                append(*builder, line);
                array_add(*lines, builder_to_string(*builder));
            } else array_add(*lines, line);
            start = index + 1;
        }
        index += 1;
    }
    line := text_view(s, start, s.count - start);
    if lines.count > 0 && between_lines_string.count {
        builder: String_Builder;
        defer free_buffers(*builder);
        append(*builder, between_lines_string);
        append(*builder, line);
        array_add(*lines, builder_to_string(*builder));
    } else array_add(*lines, line);
    return lines;
}

reset_auto_complete :: (using state: *Text_Input_State) {
    if !state return;
    owner := text_input_owner(state);
    if owner clear_owned_matches(owner);
    match_array = .{};
    match_length = 0;
    match_selection = -1;
    longest_match = -1;
    completion_change_time = current_time;
}

update_auto_complete :: (using state: *Text_Input_State) {
    if !state return;
    owner := text_input_owner(state);
    if !owner return;
    clear_owned_matches(owner);
    match_array = .{};
    match_length = 0;
    match_selection = -1;
    longest_match = -1;
    if !auto_complete.proc return;

    results, common_prefix_length := auto_complete.proc(text, auto_complete.data);
    for results {
        copied := copy_string(it, owner.allocator);
        if it.count && !copied.data {
            clear_owned_matches(owner);
            return;
        }
        array_add(*owner.matches, copied);
    }
    match_array = owner.matches;
    match_length = match_array.count;
    longest_match = max(0, min(common_prefix_length, text.count));
    completion_change_time = current_time;
}

advance_auto_complete :: (using state: *Text_Input_State, reverse: bool) {
    if !state || match_length == 0 return;
    if reverse {
        if match_selection <= 0 {
            match_selection = match_length - 1;
        } else {
            match_selection -= 1;
        }
    } else {
        match_selection = (match_selection + 1) % match_length;
    }
    completion_change_time = current_time;
}

accept_auto_complete :: (using state: *Text_Input_State) -> bool {
    if !state return false;
    if match_selection >= 0 && match_selection < match_array.count {
        selected := match_array[match_selection];
        set_text(state, selected);
        reset_auto_complete(state);
        return true;
    }

    if match_array.count && longest_match > text.count {
        prefix := text_view(match_array[0], 0, longest_match);
        set_text(state, prefix);
        reset_auto_complete(state);
        return true;
    }
    return false;
}

set_last_inert_text :: (state: *Text_Input_State, text: string) {
    if !state return;
    owner := text_input_owner(state);
    if !owner return;
    if set_owned_string(owner, *owner.inert_text, text) {
        state.last_inert_text = owner.inert_text;
    }
}

refresh_input_from_history :: (using state: *Text_Input_State) {
    if !state || command_history.count == 0 return;
    command_history_index = max(0, min(command_history_index, command_history.count - 1));
    set_text(state, command_history[command_history_index]);
}

replace_selection :: (state: *Text_Input_State, s: string) {
    replace_selection_internal(state, s);
}

deselect :: (using selection: *Selection) {
    if !selection return;
    selection.active = false;
}

selection_was_modified :: (using selection: *Selection) {
    if !selection return;
    selection.active = false;
}

clamp_insert_point :: (state: *Text_Input_State) {
    if !state return;
    state.insert_point = max(0, min(state.insert_point, state.text.count));
}

#scope_module;

replace_selection_and_report :: (state: *Text_Input_State, text: string) -> bool {
    changed := replace_selection_internal(state, text);
    if changed state.pending_result_actions |= .TEXT_MODIFIED;
    return changed;
}

#scope_export;

set_text :: (state: *Text_Input_State, s: string, replace_pre_modification_text := true) {
    if !state return;
    owner := text_input_owner(state);
    if !owner return;
    if !set_owned_string(owner, *owner.text, s) return;
    state.text = owner.text;
    state.insert_point = state.text.count;
    state.selection = .{};
    if replace_pre_modification_text {
        if set_owned_string(owner, *owner.pre_modification_text, s) {
            state.pre_modification_text = owner.pre_modification_text;
        }
    }
}

clear_text :: (using state: *Text_Input_State) {
    if !state return;
    set_text(state, "");
    selection = .{};
}

set_input :: (using state: *Text_Input_State, _s: string) {
    if !state return;
    set_text(state, _s);
    pending_result_actions |= .TEXT_MODIFIED;
}

append_text :: (using state: *Text_Input_State, s: string) {
    if !state return;
    insert_point = text.count;
    selection = .{};
    insert_text(state, s);
}

insert_text :: (using state: *Text_Input_State, s: string) -> bool {
    if !state || s.count == 0 return false;
    if selection.active && nonempty(selection) {
        return replace_selection_and_report(state, s);
    }
    clamp_insert_point(state);
    before := text_view(text, 0, insert_point);
    after := text_view(text, insert_point, text.count - insert_point);
    changed := replace_text_parts(state, before, s, after, insert_point + s.count);
    if changed pending_result_actions |= .TEXT_MODIFIED;
    return changed;
}

select_all :: (using state: *Text_Input_State) {
    if !state return;
    selection = .{
        start_line = 0,
        start_character = 0,
        end_line = 0,
        end_character = text.count,
        active = true,
    };
    insert_point = text.count;
}

copy_selection_to_clipboard :: (using state: *Text_Input_State, cut := false) {
    if !state return;
    selection_text := get_selection(state);
    if !selection_text return;
    Clipboard.os_clipboard_set_text(selection_text);
    if cut replace_selection_and_report(state, "");
}

insert_clipboard_at_cursor :: (using state: *Text_Input_State) {
    if !state return;
    clipboard_text := Clipboard.os_clipboard_get_text();
    defer free(clipboard_text);
    if insert_text(state, clipboard_text) pending_result_actions |= .TEXT_MODIFIED;
}

move_cursor_left :: (using state: *Text_Input_State, want_selection := false) {
    if !state return;
    old := insert_point;
    if !want_selection && selection.active && nonempty(selection) {
        insert_point = min(selection.start_character, selection.end_character);
        deselect(*selection);
    } else {
        insert_point = seek_left_one_utf8_character(text, insert_point);
        move_selection_anchor(state, old, insert_point, want_selection);
    }
}

move_cursor_right :: (state: *Text_Input_State, want_selection := false) {
    if !state return;
    old := state.insert_point;
    state.insert_point = seek_right_one_utf8_character(state.text, state.insert_point);
    move_selection_anchor(state, old, state.insert_point, want_selection);
}

move_cursor_left_by_word :: (using state: *Text_Input_State, want_selection := false) {
    if !state return;
    old := insert_point;
    insert_point = seek_left_one_word(text, insert_point);
    move_selection_anchor(state, old, insert_point, want_selection);
}

move_cursor_right_by_word :: (using state: *Text_Input_State, want_selection := false) {
    if !state return;
    old := insert_point;
    insert_point = seek_right_one_word(text, insert_point);
    move_selection_anchor(state, old, insert_point, want_selection);
}

move_cursor_to_beginning :: (state: *Text_Input_State, want_selection := false) {
    move_cursor_to(state, 0, want_selection);
}

move_cursor_to_end :: (state: *Text_Input_State, want_selection := false) {
    if !state return;
    move_cursor_to(state, state.text.count, want_selection);
}

navigate_history_backward :: (using state: *Text_Input_State) {
    if !state || command_history.count == 0 return;
    if command_history_index > 0 command_history_index -= 1;
    refresh_input_from_history(state);
}

navigate_history_forward :: (using state: *Text_Input_State) {
    if !state || command_history.count == 0 return;
    if command_history_index + 1 < command_history.count command_history_index += 1;
    refresh_input_from_history(state);
}

backspace_from_cursor :: (using state: *Text_Input_State) -> bool {
    if !state return false;
    if selection.active && nonempty(selection) return replace_selection_and_report(state, "");
    if insert_point <= 0 return false;
    old := insert_point;
    insert_point = seek_left_one_utf8_character(text, insert_point);
    selection = .{
        start_line = 0,
        start_character = insert_point,
        end_line = 0,
        end_character = old,
        active = true,
    };
    return replace_selection_and_report(state, "");
}

delete_from_cursor :: (using state: *Text_Input_State) -> bool {
    if !state return false;
    if selection.active && nonempty(selection) return replace_selection_and_report(state, "");
    if insert_point >= text.count return false;
    old := insert_point;
    next := seek_right_one_utf8_character(text, old);
    selection = .{
        start_line = 0,
        start_character = old,
        end_line = 0,
        end_character = next,
        active = true,
    };
    return replace_selection_and_report(state, "");
}

press_enter :: (using state: *Text_Input_State, shift_pressed := false) {
    if !state return;
    if shift_pressed {
        insert_text(state, "\n");
        return;
    }

    if text.count {
        owner := text_input_owner(state);
        array_add(*command_history, copy_string(text, owner.allocator));
        command_history_index = command_history.count;
        set_owned_string(owner, *owner.saved_text, text);
        last_saved_input = owner.saved_text;
    }
    pending_result_actions |= .ENTERED;
    owner := text_input_owner(state);
    if owner.theme.deactivate_on_enter text_input_deactivate(*widget);
}

press_tab :: (using state: *Text_Input_State, shift_pressed := false) {
    if !state return;
    if !auto_complete.proc return;
    advance_auto_complete(state, shift_pressed);
    accept_auto_complete(state);
}

press_escape :: (using state: *Text_Input_State) {
    if !state return;
    owner := text_input_owner(state);
    if !owner.theme.maintain_text_after_escape set_text(state, pre_modification_text);
    pending_result_actions |= .ESCAPED;
    text_input_deactivate(*widget);
}

text_input_deactivate :: (widget: *Active_Widget) {
    if !widget return;
    state := cast(*Text_Input_State) widget;
    state.active = false;
    deselect(*state.selection);
    active_widget_remove(widget);
    stop_using_state(widget);
}

reset_or_begin_selection :: (using state: *Text_Input_State, do_begin: bool) {
    if !state return;
    if do_begin {
        start_selecting(state);
    } else {
        deselect(*selection);
    }
}

update_selection_after_cursor_movement :: (using state: *Text_Input_State) {
    if !state || !state.selection.active return;
    state.selection.end_character = state.insert_point;
    state.selection.end_line = 0;
}

get_selection_endpoints :: (
    font: *Font,
    text: string,
    effect: Font_Effects,
    text_x: float,
    start_character: int,
    end_character: int
) -> (x0: float, x1: float) {
    start := max(0, min(start_character, text.count));
    end := max(start, min(end_character, text.count));
    x0 := text_x + cast(float) draw_procs.prepare_text(font, text_view(text, 0, start), effect);
    x1 := text_x + cast(float) draw_procs.prepare_text(font, text_view(text, 0, end), effect);
    return x0, x1;
}

get_cursor_color :: (state: *Text_Input_State, theme: *Text_Input_Theme, non_white: Vector4) -> Vector4 {
    if state && state.active return theme.cursor_color;
    return non_white;
}

get_y_range :: (font: *Font, text_y: float) -> (y0: float, y1: float) {
    y0, y1: float;
    height: float = 0;
    if font height = cast(float) font.character_height;
    if GETRECT_LEFT_HANDED {
        y0 = text_y - height * .8;
        y1 = text_y + height * .2;
    } else {
        y0 = text_y - height * .2;
        y1 = text_y + height * .8;
    }
    return y0, y1;
}

get_insert_point_for_cursor :: (
    state: *Text_Input_State,
    font: *Font,
    text: string,
    current_frame_text_x: float,
    cursor_x: int,
    effect: Font_Effects,
    glyphs_prepped := false
) -> int {
    _ := glyphs_prepped;
    if !state || !font return 0;
    return insert_point_at_pixel(font, text, current_frame_text_x, cast(float) cursor_x, effect);
}

draw_text_input_background :: (r: Rect, theme: *Text_Input_Theme, state: *Text_Input_State, active := false, changed := false) {
    _ := changed;
    status := get_status_flags(r, *state.widget);
    surface := ifx active then theme.button_theme.surface_color_down else theme.button_theme.surface_color;
    frame := ifx active then theme.button_theme.frame_color_down else theme.button_theme.frame_color;
    if !active && status & .OVER {
        surface = theme.button_theme.surface_color_over;
        frame = theme.button_theme.frame_color_over;
    }
    rounded_rectangle(r, theme.button_theme.rectangle_shape, surface, frame);
}

draw :: (using state: *Text_Input_State, r: Rect, theme: *Text_Input_Theme = null, identifier: s64 = 0, loc := #caller_location) {
    if !state return;
    if !theme theme = *text_input_owner(state).theme;
    text_input_with_state(r, state.text, theme, state, 0, state.auto_complete);
}
