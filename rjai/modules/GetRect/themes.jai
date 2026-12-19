#scope_export;

Size_Computation :: enum u8 {
    RELATIVE_TO_HEIGHT :: 0;
    RELATIVE_TO_WIDTH :: 1;
    ABSOLUTE_FROM_THEME_FIELD :: 2;
    ABSOLUTE_FROM_GLOBAL :: 3;
}

Rectangle_Shape :: struct {
    roundedness_type: Size_Computation = .RELATIVE_TO_HEIGHT;
    roundedness := 0.18;
    pixels_per_edge_segment := 10.0;
    frame_thickness_type: Size_Computation = .RELATIVE_TO_HEIGHT;
    frame_thickness := 0.02;

    Rounding_Flags :: enum_flags u32 {
        NORTHEAST :: 0x1;
        NORTHWEST :: 0x2;
        SOUTHWEST :: 0x4;
        SOUTHEAST :: 0x8;
        EAST :: NORTHEAST | SOUTHEAST;
        WEST :: NORTHWEST | SOUTHWEST;
        SOUTH :: SOUTHEAST | SOUTHWEST;
        NORTH :: NORTHEAST | NORTHWEST;
        ALL :: EAST | WEST;
    }

    rounding_flags := Rounding_Flags.ALL;
}

Text_Alignment :: enum u8 {
    Left :: 0;
    Center :: 1;
    Right :: 2;
}

Margin :: enum_flags {
    Horizontal :: 0x1;
    Vertical :: 0x2;
}

Label_Theme :: struct {
    font: *Font;
    effects: Font_Effects;
    text_color := Vector4.{1, 1, 1, 1};
    alignment := Text_Alignment.Center;
    alignment_pad_ems := 1.0;
    text_baseline_vertical_position := FLOAT32_INFINITY;
}

Background_Theme :: struct {
    shape: Rectangle_Shape;
    color := Vector4.{.08, .08, .08, 1.0};
    frame_color := Vector4.{.25, .25, .22, 1.0};
}

global_rounding_radius_in_pixels := 9.0;
global_rounding_radius_in_pixels_is_set := false;
global_frame_thickness_in_pixels := 4.0;
global_frame_thickness_in_pixels_is_set := false;
global_divider_thickness_in_pixels := 4.0;
global_divider_thickness_in_pixels_is_set := false;
global_initial_divider_position_in_pixels := 32.0;
global_initial_divider_position_in_pixels_is_set := false;
global_slider_nub_thickness_in_pixels := 32.0;
global_slider_nub_thickness_in_pixels_is_set := false;

set_global_rounding_radius_in_pixels :: (value: float) {
    global_rounding_radius_in_pixels = value;
    global_rounding_radius_in_pixels_is_set = true;
}

set_global_frame_thickness_in_pixels :: (value: float) {
    global_frame_thickness_in_pixels = value;
    global_frame_thickness_in_pixels_is_set = true;
}

set_global_divider_thickness_in_pixels :: (value: float) {
    global_divider_thickness_in_pixels = value;
    global_divider_thickness_in_pixels_is_set = true;
}

set_global_initial_divider_position_in_pixels :: (value: float) {
    global_initial_divider_position_in_pixels = value;
    global_initial_divider_position_in_pixels_is_set = true;
}

set_global_slider_nub_thickness_in_pixels :: (value: float) {
    global_slider_nub_thickness_in_pixels = value;
    global_slider_nub_thickness_in_pixels_is_set = true;
}

Text_Input_Action :: enum_flags u8 {
    ACTIVATE :: 0x1;
    DEACTIVATE :: 0x2;
}

Text_Result_Action :: enum_flags u32 {
    ENTERED :: 0x1;
    ESCAPED :: 0x2;
    TEXT_MODIFIED :: 0x4;
}

Slider_Format_Text_Mode :: enum u8 {
    DISPLAY :: 0;
    EDITING :: 1;
}

Default_Themes :: enum {
    Default;
    Grayscale;
    Bentonite;
    Nimbus;
    Blood_Vampire;
    Freddie_Freeloader;
    HIGH_CONTRAST;
}

THEME_COUNT :: #run enum_highest_value(Default_Themes) + 1;

// The publisher-carried declaration bundle establishes the theme
// names and table, but not the current palette values.
set_theme_from_base_colors :: (
    theme: *Overall_Theme,
    main_surface_color: Vector4,
    border_color: Vector4,
    interact_color: Vector4,
    atop_surface_text: Vector4,
    atop_border_text: Vector4
) {
    // Base colors form one coherent palette across every widget family.
    theme.background_color = main_surface_color;
    theme.background_color_bright = lerp(main_surface_color, interact_color, .2);
    theme.text_color = atop_surface_text;
    theme.title_bar_color = border_color;
    theme.title_bar_color_hilit = interact_color;
    set_button_palette(*theme.button_theme, main_surface_color, border_color, interact_color, atop_surface_text);
    set_button_palette(*theme.checkbox_theme.button_theme, main_surface_color, border_color, interact_color, atop_surface_text);
    theme.checkbox_theme.surface_color = main_surface_color;
    theme.checkbox_theme.surface_color_over = interact_color;
    theme.checkbox_theme.surface_color_down = lerp(main_surface_color, interact_color, .65);
    theme.checkbox_theme.surface_color_flash = lerp(main_surface_color, interact_color, .35);
    theme.checkbox_theme.text_color = atop_surface_text;
    theme.checkbox_theme.text_color_over = atop_border_text;
    theme.checkbox_theme.text_color_pressed = atop_border_text;
    theme.checkbox_theme.button_color_selected = interact_color;
    theme.checkbox_theme.text_color_selected = atop_border_text;
    set_button_palette(*theme.dropdown_theme.theme_for_current_value, main_surface_color, border_color, interact_color, atop_surface_text);
    set_button_palette(*theme.dropdown_theme.theme_for_each_choice, main_surface_color, border_color, interact_color, atop_surface_text);
    set_button_palette(*theme.dropdown_theme.theme_for_current_choice, interact_color, border_color, interact_color, atop_border_text);
    theme.label_theme.text_color = atop_surface_text;
    theme.scrollable_region_theme.region_background.color = main_surface_color;
    theme.scrollable_region_theme.region_background.frame_color = border_color;
    theme.scrollable_region_theme.scrollbar_background.color = main_surface_color;
    theme.scrollable_region_theme.scrollbar_background.frame_color = border_color;
    set_button_palette(*theme.scrollable_region_theme.scrollbar_nib_theme, interact_color, border_color, interact_color, atop_border_text);
    set_button_palette(*theme.slidable_region_theme.divider_theme, border_color, border_color, interact_color, atop_border_text);
    theme.slidable_region_theme.first_background.color = main_surface_color;
    theme.slidable_region_theme.first_background.frame_color = border_color;
    theme.slidable_region_theme.second_background.color = main_surface_color;
    theme.slidable_region_theme.second_background.frame_color = border_color;
    set_button_palette(*theme.slider_theme.foreground, interact_color, border_color, interact_color, atop_border_text);
    set_button_palette(*theme.slider_theme.background, main_surface_color, border_color, interact_color, atop_surface_text);
    set_button_palette(*theme.slider_theme.spinbox_theme, main_surface_color, border_color, interact_color, atop_surface_text);
    set_button_palette(*theme.subwindow_theme.title_bar, border_color, border_color, interact_color, atop_border_text);
    set_button_palette(*theme.subwindow_theme.close_button, border_color, border_color, interact_color, atop_border_text);
    theme.subwindow_theme.region_background.color = main_surface_color;
    theme.subwindow_theme.region_background.frame_color = border_color;
    set_button_palette(*theme.text_input_theme.button_theme, main_surface_color, border_color, interact_color, atop_border_text);
    theme.text_input_theme.surface_color = main_surface_color;
    theme.text_input_theme.frame_color = border_color;
    theme.text_input_theme.text_color = atop_border_text;
    theme.text_input_theme.text_color_over = atop_surface_text;
    theme.text_input_theme.text_color_pressed = atop_border_text;
    theme.text_input_theme.selection_color = interact_color;
    theme.text_input_theme.cursor_color = atop_border_text;
    theme.slider_theme.text_input_theme = theme.text_input_theme;

    theme.color_picker_theme.background.color = main_surface_color;
    theme.color_picker_theme.background.frame_color = border_color;
    set_button_palette(*theme.color_picker_theme.apply_and_revert_button_theme, main_surface_color, border_color, interact_color, atop_surface_text);
    set_button_palette(*theme.color_picker_theme.stash_button_theme, main_surface_color, border_color, interact_color, atop_surface_text);
    set_button_palette(*theme.color_picker_theme.mode_switch_button_theme, main_surface_color, border_color, interact_color, atop_surface_text);
    theme.color_picker_theme.type_ins_label_theme.text_color = atop_surface_text;
    theme.color_picker_theme.type_ins_input_theme.text_color = atop_border_text;

    theme.color_animation_editor_theme.background.color = main_surface_color;
    theme.color_animation_editor_theme.background.frame_color = border_color;
    set_button_palette(*theme.color_animation_editor_theme.button_theme, main_surface_color, border_color, interact_color, atop_surface_text);
    theme.color_animation_editor_theme.label_theme.text_color = atop_surface_text;
    theme.color_animation_editor_theme.number_input_theme.text_color = atop_border_text;
    theme.color_animation_editor_theme.dropdown_theme = theme.dropdown_theme;
    theme.color_animation_editor_theme.checkbox_theme = theme.checkbox_theme;
    theme.color_animation_editor_theme.color_picker_theme = theme.color_picker_theme;
    theme.color_animation_editor_theme.color_picker_subwindow_theme = theme.subwindow_theme;
    theme.color_animation_editor_theme.time_view_subwindow_theme = theme.subwindow_theme;
}

Overall_Theme :: struct {
    button_theme: Button_Theme;
    checkbox_theme: Checkbox_Theme;
    color_picker_theme: Color_Picker_Theme;
    dropdown_theme: Dropdown_Theme;
    label_theme: Label_Theme;
    scrollable_region_theme: Scrollable_Region_Theme;
    slidable_region_theme: Slidable_Region_Theme;
    slider_theme: Slider_Theme;
    subwindow_theme: Subwindow_Theme;
    text_input_theme: Text_Input_Theme;
    color_animation_editor_theme: Color_Animation_Editor_Theme;

    font: *Font;
    background_color := Vector4.{.10, .10, .10, 1.0};
    background_color_bright := Vector4.{.15, .15, .15, 1.0};
    text_color := Vector4.{.80, .80, .80, 1.0};
    title_bar_color := Vector4.{.80, .30, .30, 1.0};
    title_bar_color_hilit := Vector4.{.95, .50, .50, 1.0};
    border_width := .004;
    outer_margin_size := .007;
    outer_margin_flags := Margin.Horizontal | .Vertical;
    scrollable_section_margin_width := .007;
    scrollable_section_margin_flags := Margin.Horizontal | .Vertical;
    alpha_scale := 1.0;
}

Theme_Proc :: #type () -> Overall_Theme;

#scope_module;

default_theme_initialized := false;

set_button_palette :: (
    button: *Button_Theme,
    surface: Vector4,
    border: Vector4,
    interact: Vector4,
    text: Vector4
) {
    if !button return;
    button.surface_color = surface;
    button.surface_color_over = interact;
    button.surface_color_down = lerp(surface, interact, .65);
    button.surface_color_flash = lerp(surface, interact, .35);
    button.frame_color = border;
    button.frame_color_over = interact;
    button.frame_color_down = lerp(border, interact, .65);
    button.frame_color_flash = lerp(border, interact, .35);
    button.text_color = text;
    button.text_color_over = text;
    button.text_color_pressed = text;
    button.label_theme.text_color = text;
}

theme_from_palette :: (background: Vector4, surface: Vector4, accent: Vector4, text: Vector4) -> Overall_Theme {
    theme: Overall_Theme;
    set_theme_from_base_colors(*theme, surface, accent, accent, text, text);
    theme.background_color = background;
    theme.background_color_bright = surface;
    return theme;
}

#scope_export;

theme_proc_default :: () -> Overall_Theme {
    return theme_from_palette(.{.10, .10, .10, 1}, .{.18, .18, .18, 1}, .{.35, .55, .75, 1}, .{.9, .9, .9, 1});
}

theme_proc_grayscale :: () -> Overall_Theme {
    return theme_from_palette(.{.08, .08, .08, 1}, .{.20, .20, .20, 1}, .{.55, .55, .55, 1}, .{.95, .95, .95, 1});
}

theme_proc_bentonite :: () -> Overall_Theme {
    return theme_from_palette(.{.11, .09, .08, 1}, .{.22, .15, .12, 1}, .{.70, .36, .18, 1}, .{.93, .85, .75, 1});
}

theme_proc_nimbus :: () -> Overall_Theme {
    return theme_from_palette(.{.12, .14, .18, 1}, .{.20, .24, .31, 1}, .{.36, .62, .82, 1}, .{.9, .94, 1, 1});
}

theme_proc_blood_vampire :: () -> Overall_Theme {
    return theme_from_palette(.{.10, .02, .03, 1}, .{.23, .04, .06, 1}, .{.80, .08, .12, 1}, .{1, .87, .86, 1});
}

theme_proc_freddie_freeloader :: () -> Overall_Theme {
    return theme_from_palette(.{.10, .08, .04, 1}, .{.22, .17, .07, 1}, .{.84, .62, .15, 1}, .{1, .94, .72, 1});
}

theme_proc_high_contrast :: () -> Overall_Theme {
    return theme_from_palette(.{0, 0, 0, 1}, .{.15, .15, .15, 1}, .{1, .85, 0, 1}, .{1, 1, 1, 1});
}

default_theme_procs: [THEME_COUNT] Theme_Proc = .[
    theme_proc_default,
    theme_proc_grayscale,
    theme_proc_bentonite,
    theme_proc_nimbus,
    theme_proc_blood_vampire,
    theme_proc_freddie_freeloader,
    theme_proc_high_contrast,
];

getrect_theme: Overall_Theme;
default_overall_theme: Overall_Theme;

set_default_theme :: (theme: Overall_Theme) {
    if theme.font set_overall_theme_font(*theme, theme.font);
    default_overall_theme = theme;
    getrect_theme = theme;
    default_theme_initialized = true;
}

#scope_module;

invert_color :: (color: Vector4) -> Vector4 {
    return .{1 - color.x, 1 - color.y, 1 - color.z, color.w};
}

#scope_export;

invert_button_theme :: (button_theme: *Button_Theme) {
    if !button_theme return;
    // Inversion applies consistently to every button state color.
    button_theme.surface_color = invert_color(button_theme.surface_color);
    button_theme.surface_color_over = invert_color(button_theme.surface_color_over);
    button_theme.surface_color_flash = invert_color(button_theme.surface_color_flash);
    button_theme.surface_color_down = invert_color(button_theme.surface_color_down);
    button_theme.text_color = invert_color(button_theme.text_color);
    button_theme.text_color_over = invert_color(button_theme.text_color_over);
    button_theme.text_color_pressed = invert_color(button_theme.text_color_pressed);
    button_theme.frame_color = invert_color(button_theme.frame_color);
    button_theme.frame_color_over = invert_color(button_theme.frame_color_over);
    button_theme.frame_color_flash = invert_color(button_theme.frame_color_flash);
    button_theme.frame_color_down = invert_color(button_theme.frame_color_down);
}

invert_scrollbar :: (using scrollable_region_theme: *Scrollable_Region_Theme) {
    if !scrollable_region_theme return;
    invert_button_theme(*scrollbar_nib_theme);
    scrollbar_background.color = invert_color(scrollbar_background.color);
    scrollbar_background.frame_color = invert_color(scrollbar_background.frame_color);
}

desaturate :: (c: Vector4, amount := 1.0) -> Vector4 {
    amount = max(0.0, min(1.0, amount));
    gray := .2126 * c.x + .7152 * c.y + .0722 * c.z;
    return .{
        c.x + (gray - c.x) * amount,
        c.y + (gray - c.y) * amount,
        c.z + (gray - c.z) * amount,
        c.w,
    };
}

copy_text_input_colors :: (src: Text_Input_Theme, dest: *Text_Input_Theme) {
    if !dest return;
    dest.button_theme.surface_color = src.button_theme.surface_color;
    dest.button_theme.surface_color_over = src.button_theme.surface_color_over;
    dest.button_theme.surface_color_flash = src.button_theme.surface_color_flash;
    dest.button_theme.surface_color_down = src.button_theme.surface_color_down;
    dest.button_theme.text_color = src.button_theme.text_color;
    dest.button_theme.text_color_over = src.button_theme.text_color_over;
    dest.button_theme.text_color_pressed = src.button_theme.text_color_pressed;
    dest.button_theme.frame_color = src.button_theme.frame_color;
    dest.button_theme.frame_color_over = src.button_theme.frame_color_over;
    dest.button_theme.frame_color_flash = src.button_theme.frame_color_flash;
    dest.button_theme.frame_color_down = src.button_theme.frame_color_down;
    dest.text_color_autocomplete = src.text_color_autocomplete;
    dest.text_color_autocomplete_failed = src.text_color_autocomplete_failed;
    dest.selection_color = src.selection_color;
    dest.cursor_color = src.cursor_color;
}
