#import "Basic";
#import "Input";

#scope_file;
S :: #import "String";
#if OS != .WASM { F :: #import "File"; }

#scope_export;

// Registered actions are context-bearing, zero-argument procedures.
Keymap_Proc_Info :: struct {
    name: string;
    proc: () -> ();
}

// Bindings distinguish press/release, modifiers and repeat events.
Single_Key_Mapping :: struct {
    key_code: Key_Code;
    modifier_flags: Event.Modifier_Flags;
    proc_info_index: int;
    key_pressed := true;
    repeat := false;
}

// A map owns copied action names and its procedure/binding arrays;
// its mode name is borrowed from the caller.
Keymap :: struct {
    name: string;
    procs: [..] Keymap_Proc_Info;
    mappings: [..] Single_Key_Mapping;
}

// A set borrows stable maps; active_keymap selects a mode, or null
// searches maps in registration order and stops at the first matching binding.
Keymap_Set :: struct {
    keymaps: [..] *Keymap;
    active_keymap: *Keymap;
}

// Re-registering a name replaces its callback without moving bindings.
add_proc :: (keymap: *Keymap, name: string, proc: () -> ()) {
    for *keymap.procs {
        if S.equal(it.name, name) {
            it.proc = proc;
            return;
        }
    }
    entry: Keymap_Proc_Info;
    entry.proc = proc;
    array_add(*keymap.procs, entry);
    last := keymap.procs.count - 1;
    keymap.procs[last].name = copy_string(name, keymap.procs.allocator);
}

// The value Event form follows Input.events_this_frame's iterator.
handle_event :: (keymap: *Keymap, event: Event) -> bool {
    if event.type != .KEYBOARD return false;
    for keymap.mappings {
        if it.key_code != event.key_code continue;
        if it.key_pressed != (event.key_pressed != 0) continue;
        if event.repeat && !it.repeat continue;
        a := it.modifier_flags;
        b := event.modifier_flags;
        if a.shift_pressed != b.shift_pressed || a.ctrl_pressed != b.ctrl_pressed ||
           a.alt_pressed != b.alt_pressed || a.cmd_meta_pressed != b.cmd_meta_pressed continue;
        index := it.proc_info_index;
        if index < 0 || index >= keymap.procs.count continue;
        proc := keymap.procs[index].proc;
        if !proc continue;
        proc();
        return true;
    }
    return false;
}

handle_event :: (keymaps: *Keymap_Set, event: Event) -> bool {
    if keymaps.active_keymap return handle_event(keymaps.active_keymap, event);
    for keymaps.keymaps {
        if it && handle_event(it, event) return true;
    }
    return false;
}

// Files contain "<keyword> <mode>" headers and "<chord> <action>"
// lines. Chords use enum key names, one ASCII byte, or a decimal key code,
// with SHIFT/CTRL/ALT/CMD modifiers joined by '+'. A leading '-' binds release.
// '#' starts a comment. A failed reload preserves every previous binding.
#if OS != .WASM {
load_from_file :: (keymaps: *Keymap_Set, keyword: string, filename: string, log_errors := true) -> bool {
    contents, success := F.read_entire_file(filename, log_errors);
    if !success return false;
    defer free(contents);
    return keymap_parse_file(keymaps, keyword, filename, contents, log_errors);
}
}

// Parse borrowed UTF-8 bytes transactionally, including on filesystem-free targets.
load_from_text :: (keymaps: *Keymap_Set, keyword: string, contents: string, log_errors := true) -> bool {
    return keymap_parse_file(keymaps, keyword, "<memory>", contents, log_errors);
}

// Release map-owned storage, leaving caller-owned mode names intact.
deinit :: (keymap: *Keymap) {
    for keymap.procs free(it.name, keymap.procs.allocator);
    array_free(keymap.procs);
    array_free(keymap.mappings);
    keymap.procs = .{};
    keymap.mappings = .{};
}

// Sets own only their pointer array, never the maps it references.
deinit :: (keymaps: *Keymap_Set) {
    array_free(keymaps.keymaps);
    keymaps.keymaps = .{};
    keymaps.active_keymap = null;
}

#scope_file;

Parsed_Keymap :: struct {
    keymap: *Keymap;
    mappings: [..] Single_Key_Mapping;
}

keymap_view :: (text: string, start: int, count: int) -> string {
    return .{count = count, data = text.data + start};
}

keymap_take_word :: (text: *string) -> string {
    text.* = S.trim_left(text.*);
    count := 0;
    while count < text.count && text.data[count] != 32 && text.data[count] != 9 count += 1;
    word := keymap_view(text.*, 0, count);
    text.* = keymap_view(text.*, count, text.count - count);
    return word;
}

keymap_name_equal :: (a: string, b: string) -> bool {
    if a.count != b.count return false;
    for 0..a.count-1 {
        ac := a[it];
        bc := b[it];
        if ac >= 97 && ac <= 122 ac -= 32;
        if bc >= 97 && bc <= 122 bc -= 32;
        if ac != bc return false;
    }
    return true;
}

keymap_parse_chord :: (chord: string) -> Single_Key_Mapping, bool {
    result: Single_Key_Mapping;
    if chord.count == 0 return result, false;
    if chord[0] == 45 {
        result.key_pressed = false;
        chord = keymap_view(chord, 1, chord.count - 1);
    }
    start := 0;
    while start < chord.count {
        end := start;
        while end < chord.count && chord[end] != 43 end += 1;
        token := keymap_view(chord, start, end - start);
        if token.count == 0 return result, false;
        if end < chord.count {
            if keymap_name_equal(token, "SHIFT") result.modifier_flags.shift_pressed = true;
            else if keymap_name_equal(token, "CTRL") result.modifier_flags.ctrl_pressed = true;
            else if keymap_name_equal(token, "ALT") result.modifier_flags.alt_pressed = true;
            else if keymap_name_equal(token, "CMD") result.modifier_flags.cmd_meta_pressed = true;
            else return result, false;
            start = end + 1;
            continue;
        }
        if token.count == 1 {
            key := token[0];
            if key >= 97 && key <= 122 key -= 32;
            result.key_code = cast(Key_Code) cast(u32) key;
            return result, true;
        }
        info := cast(*Type_Info_Enum) type_info(Key_Code);
        for name, index: info.names {
            if keymap_name_equal(token, name) {
                result.key_code = cast(Key_Code) cast(u32) info.values[index];
                return result, true;
            }
        }
        key, success, rest := S.string_to_int(token, T = u32);
        if !success || rest.count return result, false;
        result.key_code = cast(Key_Code) key;
        return result, true;
    }
    return result, false;
}

keymap_parse_file :: (keymaps: *Keymap_Set, keyword: string, filename: string, contents: string, log_errors: bool) -> bool {
    staged: [..] Parsed_Keymap;
    defer {
        for staged array_free(it.mappings);
        array_free(staged);
    }
    for keymaps.keymaps {
        if !it continue;
        entry: Parsed_Keymap;
        entry.keymap = it;
        array_add(*staged, entry);
    }
    active := -1;
    line_number := 0;
    position := 0;
    while position < contents.count {
        start := position;
        while position < contents.count && contents[position] != 10 position += 1;
        line := keymap_view(contents, start, position - start);
        position += 1;
        line_number += 1;
        end := 0;
        while end < line.count && line[end] != 35 end += 1;
        line = S.trim(keymap_view(line, 0, end));
        if line.count == 0 continue;
        first := keymap_take_word(*line);
        second := keymap_take_word(*line);
        if S.trim(line).count != 0 {
            return keymap_parse_error(filename, line_number, "expected two words", log_errors);
        }
        if S.equal(first, keyword) {
            active = -1;
            for staged {
                if S.equal(it.keymap.name, second) {
                    active = it_index;
                    break;
                }
            }
            if active < 0 return keymap_parse_error(filename, line_number, "unknown keymap mode", log_errors);
            continue;
        }
        if active < 0 return keymap_parse_error(filename, line_number, "binding precedes keymap header", log_errors);
        mapping, valid := keymap_parse_chord(first);
        if !valid return keymap_parse_error(filename, line_number, "invalid key chord", log_errors);
        mapping.proc_info_index = -1;
        for staged[active].keymap.procs {
            if S.equal(it.name, second) {
                mapping.proc_info_index = it_index;
                break;
            }
        }
        if mapping.proc_info_index < 0 return keymap_parse_error(filename, line_number, "unknown keymap action", log_errors);
        array_add(*staged[active].mappings, mapping);
    }
    for *staged {
        array_free(it.keymap.mappings);
        it.keymap.mappings = it.mappings;
        it.mappings = .{};
    }
    return true;
}

keymap_parse_error :: (filename: string, line: int, reason: string, log_errors: bool) -> bool {
    if log_errors log_error("Keymap %:%: %", filename, line, reason);
    return false;
}
