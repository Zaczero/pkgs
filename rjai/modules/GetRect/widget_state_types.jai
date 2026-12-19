#scope_export;

Status_Flags :: enum_flags u32 {
    OVER :: 0x01;
    FOCUS :: 0x02;
    DOWN :: 0x04;
    PRESSED :: 0x08;
}

Status_Flags_Ignore :: enum_flags u8 {
    NOTHING;
    LEFT_CLICK;
    TOOLTIP;
    SCISSOR;
}

Active_Widget :: struct {
    widget_type: Type;
    deactivate_proc: (w: *Active_Widget);
    serial_events_proc: (w: *Active_Widget, events: [] Event);
    check_for_activation_proc: (w: *Active_Widget, event: Event) -> bool;
    last_getrect_frame: u64;
    is_on_state_stack := false;
    last_update_time: float64;
    cosmetic_dt: float32;
    window: Window_Type;
    exists_on_occluder: *Active_Widget;
}

Button_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    hash: u64;
    status: Status_Flags;
    rect: Rect;
    frame_pixels: float;
    over_duration := 0.0;
    over_effect_t := 0.0;
    down_duration := 0.0;
    down_effect_t := 0.0;
    action_duration := -1.0;
    action_duration_2 := -1.0;
    over_factor := 0.0;
    pressed_factor := 0.0;
    pressed := false;
    user_data_float: float;
    user_data_s64: s64;
}

Checkbox_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    base: Button_State;
    selected_t := 0.0;
}

Dropdown_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    open := false;
    open_t := 0.0;
    status: Status_Flags;
    hash: u64;
    base_rect: Rect;
    choices: [] string;
    theme: Dropdown_Theme = ---;
    loc: Source_Code_Location;
    z: s32;
    current_value_pointer: *s32;
    current_value_state: *Button_State;
    // Each slab owns a descriptor array followed by its label bytes. Keeping
    // the previous slab as scratch lets inputs alias the current choices.
    choice_storage, choice_scratch: []u8;
}

#scope_module;

Dropdown_Runtime_State :: struct #type_info_none {
    using #as value: Dropdown_State;
    previous_value: s32;
}

#scope_export;

Slider_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    background: Button_State;
    foreground: Button_State;
    union {
        initial_value_float32: float32;
        initial_value_float64: float64;
        initial_value_int: int;
    }
    sliding_t: float;
    slowing_t: float;
    accumulated_delta_for_int_slider := 0.0;
    sliding := false;
    sliding_is_relative := false;
    inputting_text := false;
    value_type: *Type_Info;
    current_slide_setting: float;
    surface_margin_this_frame_in_pixels: float;
    changed_this_frame: bool;
}

Number_Input_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    text_input_state: Text_Input_State;
    inputting_text := false;
}

Selection :: struct {
    start_line := -1;
    start_character: int;
    end_line := -1;
    end_character: int;
    active := false;
}

Auto_Complete :: struct {
    proc: (str: string, data: *void) -> (results: [] string, longest_match_length: int);
    data: *void;
}

Text_Input_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    base: Button_State;
    rect: Rect;
    camera_initted := false;
    camera_x := 0.0;
    active_t := 0.0;
    active := false;
    disabled := false;
    shrunken_deadzone_margin := -1.0;
    last_displayed_text_x := FLOAT32_INFINITY;
    last_keypress_time: float64;
    last_inert_text := "";
    last_click_time: float64;
    current_click_time: float64 = -1;
    num_consecutive_clicks: s32;
    last_click_position: Vector2;
    click_position: Vector2;
    insert_point := 0;
    cursor_tracking_mouse := false;
    did_initial_mouse_click_so_check_for_deadzone_change := false;
    pending_result_actions: Text_Result_Action;
    last_saved_input: string;
    pre_modification_text: string;
    command_history: [..] string;
    command_history_index := 0;
    selection: Selection;
    buffered_events: [..] Event;
    text: string;
    MAX_BUFFER_SIZE :: 8000;
    input_buffer: [MAX_BUFFER_SIZE] u8;
    auto_complete: Auto_Complete;
    tab_pressed := false;
    completion_change_time: float64;
    match_array: [] string;
    match_length: int;
    match_selection: int;
    longest_match: int = -1;
    do_active_widget_deactivate_all := false;
}

Scrollable_Region_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    nib_state: Button_State;
    outer_rect: Rect;
    inner_rect: Rect;
    bar_rect: Rect;
    dragging := false;
    teleporting := false;
    theme: Scrollable_Region_Theme;
}

Slidable_Region_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    divider_state: Button_State;
    left_or_top_rect: Rect;
    right_or_bottom_rect: Rect;
    divider_rect: Rect;
    theme: *Slidable_Region_Theme;
    divider_t: float;
    divider_over_factor: float;
    divider_pressed_factor: float;
    dragging := false;
}

Subwindow_Info :: struct {
    rect: Rect;
    title_text: string;
    fixed_aspect_ratio := -1.0;
    snap_to_size: Vector2;
    user_data: *void;
    draw: (state: *Subwindow_State, content_rect: Rect, user_data: *void);
    open := true;
    wants_a_raise := false;
}

Subwindow_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    base: Button_State;
    title_bar_rect: Rect;
    content_rect: Rect;
    info: *Subwindow_Info;
    wants_draw := false;
    wants_a_raise := false;
    hash: u64;
    render_target_width: s32;
    render_target_height: s32;
    dragging: enum u8 {
        TITLE :: 0x1;
        RESIZE :: 0x2;
    }
    dragging_start: Vector2;
    dragging_last: Vector2;
    dragging_offset: Vector2;
    dragging_resize_control: Resize_Controls;
    resizing_aspect: float;
    theme: Subwindow_Theme;
    draw_proc_adjusted_y := false;
    draw_proc_new_y1 := 0.0;
}

Color_Picker_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    ring_point := Vector2.{1, 0};
    disc_point := Vector2.{1, 0};
    dragging_in_ring: bool;
    dragging_in_disc: bool;
    dragging_in_h: bool;
    dragging_in_h_zoom: bool;
    dragging_in_s: bool;
    dragging_in_l: bool;
    dragging_in_r: bool;
    dragging_in_g: bool;
    dragging_in_b: bool;
    dragging_in_hsv_rectangle: bool;
    dragging_in_ring_t: float;
    dragging_in_disc_t: float;
    dragging_in_h_t: float;
    dragging_in_h_zoom_t: float;
    dragging_in_s_t: float;
    dragging_in_l_t: float;
    dragging_in_r_t: float;
    dragging_in_g_t: float;
    dragging_in_b_t: float;
    dragging_in_hsv_rectangle_t: float;
    toggled_s: bool;
    toggled_v: bool;
    toggled_s_t: float;
    toggled_v_t: float;
    hsv_picker_in_rectangle_mode := true;
    circle_picker_in_warped_mode := false;
    zoom_hue_center := 0.0;
    color_pick_mode := Color_Pick_Mode.HSV_CIRCLE;
    current_hsv_color: Vector3;
    current_rgb_color: Vector3;
    original_rgb_color: Vector3;
    stashed_colors: [..] Vector3;
}

#scope_module;

Augmented_Keyframe :: struct {
    using base: Color_Keyframe;
    active: bool;
    active_t: float;
    dragging_t: float;
    color_picking_t: float;
    pos_x: float;
}

#scope_export;

Color_Animation_Editor_State :: struct #type_info_none {
    using #as widget: Active_Widget;
    ring_point := Vector2.{1, 0};
    disc_point := Vector2.{1, 0};
    dragging_in_strip: bool;
    dragging_keyframe_index: int;
    color_picker_keyframe_index: int;
    color_picker_subwindow_info: Subwindow_Info = .{open = false};
    time_view_subwindow_info: Subwindow_Info = .{open = false};
    color_picker_editing_color_applied: Vector3;
    color_picker_subwindow_rect_initialized := false;
    // Preserve the time-view subwindow's user-adjusted rectangle too.
    time_view_subwindow_rect_initialized := false;
    theme: *Color_Animation_Editor_Theme;
    last_color_picker_state: *Color_Picker_State;
    color_samples: [..] Vector4;
    num_clipboard_samples: s32;
    interpolation_color_space_s32: s32;
    interpolation_geometry_s32: s32;
    interpolation_wrapping := false;
    output_type_s32: s32 = xx Output_Type.RESAMPLED_ARRAY;
    time_view_period: float;
    time_view_playing := true;
    time_view_current_time: float64;
    color_keyframes: [..] Augmented_Keyframe;
}

Tooltip :: struct {
    text: string;
    pointer_data: *void;
    int_data: s64;
}
