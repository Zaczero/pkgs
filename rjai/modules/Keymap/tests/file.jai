// Run in a fresh writable directory.
#import "Basic";
F :: #import "File";
I :: #import "Input";
K :: #import "Keymap";

calls: int;
select_item :: () { calls += 1; }

main :: () -> s32 {
    map: K.Keymap;
    map.name = "editor";
    K.add_proc(*map, "select", select_item);
    defer K.deinit(*map);
    maps: K.Keymap_Set;
    array_add(*maps.keymaps, *map);
    defer K.deinit(*maps);

    path := "editor 鍵.txt";
    if F.file_exists(path) return 1;
    if !F.write_entire_file(path, "mode editor\r\nCTRL+ENTER select\r\n") return 2;
    defer F.file_delete(path);
    if !K.load_from_file(*maps, "mode", path) return 3;
    if !F.write_entire_file(path, "mode editor\nF1 unknown\n") return 4;
    if K.load_from_file(*maps, "mode", path, false) return 5;
    event: I.Event;
    event.type = .KEYBOARD;
    event.key_code = .ENTER;
    event.key_pressed = 1;
    if K.handle_event(*maps, event) return 6;
    event.modifier_flags.ctrl_pressed = true;
    if !K.handle_event(*maps, event) || calls != 1 return 7;
    return 0;
}
