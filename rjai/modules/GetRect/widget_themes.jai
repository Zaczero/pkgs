#scope_export;

Scrollable_Region_Flags :: enum_flags u8 {
    VERTICAL :: 1;
    HORIZONTAL :: 2;
}

Button_Theme :: struct {
    using label_theme: Label_Theme = .{
        text_color = Vector4.{.82, .82, .82, 1.0},
    };
    rectangle_shape: Rectangle_Shape;

    surface_color := Vector4.{.08, .08, .08, 1.0};
    surface_color_over := Vector4.{.15, .15, .20, 1.0};
    surface_color_flash := Vector4.{.60, .77, .62, 1.0};
    surface_color_down := Vector4.{.28, .28, .38, 1.0};
    text_color_over := Vector4.{.95, .95, .95, 1.0};
    text_color_pressed := Vector4.{.99, .99, .99, 1.0};
    text_offset_down := Vector2.{.12, -.12};
    frame_thickness_over := .04;
    frame_thickness_down := .05;
    frame_thickness_flash := .07;
    enable_variable_frame_thickness := false;
    frame_color := Vector4.{.40, .40, .50, 1.0};
    frame_color_over := Vector4.{.55, .55, .45, 1.0};
    frame_color_flash := Vector4.{.99, .99, .65, 1.0};
    frame_color_down := Vector4.{.75, .75, .55, 1.0};
    press_duration := .7;
    over_fade_in_speed := 10.0;
    over_fade_out_speed := 4.0;
    down_fade_in_speed := 12.0;
    down_fade_out_speed := 4.0;
    highlight_lighten_parameter := .15;
    highlight_darken_parameter := .6;
    alpha_scale := 1.0;
    texture_scale := 1.0;
    draw_callback: (r: Rect, text: string, theme: *Button_Theme, texture: *Texture, state: *Button_State);

    properties: enum_flags u64 {
        TOGGLE :: 0x1;
        TEXTURE_LEFT_HANDED :: 0x2;
        DO_NOT_DRAW :: 0x4;
    } = .TEXTURE_LEFT_HANDED;
}

Checkbox_Theme :: struct {
    using button_theme: Button_Theme = .{
        surface_color = Vector4.{.55, .55, .55, 1.0},
        surface_color_over = Vector4.{.80, .80, .80, 1.0},
        surface_color_flash = Vector4.{.90, .70, .90, 1.0},
        surface_color_down = Vector4.{.90, .70, .90, 1.0},
        label_theme = .{
            text_color = Vector4.{.55, .55, .55, 1.0},
            alignment = .Left,
            alignment_pad_ems = .2,
        },
        text_color_over = Vector4.{.80, .80, .80, 1.0},
        text_color_pressed = Vector4.{.90, .70, .90, 1.0},
    };
    button_color_selected := Vector4.{.90, .90, .90, 1.0};
    text_color_selected := Vector4.{.90, .60, .90, 1.0};
    is_radio_button := false;
}

Dropdown_Theme :: struct {
    theme_for_current_value: Button_Theme = .{
        surface_color = .{.3, .07, .05, 1},
        surface_color_over = .{.4, .1, .15, 1},
        surface_color_flash = .{.75, .75, .55, 1},
        surface_color_down = .{.4, .4, .25, 1},
        frame_color = .{.6, .37, .35, 1},
        frame_color_over = .{.7, .4, .45, 1},
        frame_color_flash = .{.95, .95, .85, 1},
        frame_color_down = .{.7, .7, .55, 1},
    };
    theme_for_each_choice: Button_Theme = .{
        surface_color = .{.15, .05, .05, 1},
        surface_color_over = .{.25, .12, .12, 1},
        surface_color_flash = .{.65, .55, .35, 1},
        surface_color_down = .{.40, .20, .10, 1},
        frame_color = .{.35, .20, .20, 1},
        frame_color_over = .{.45, .25, .25, 1},
        frame_color_flash = .{.95, .85, .85, 1},
        frame_color_down = .{.70, .50, .35, 1},
    };
    theme_for_current_choice: Button_Theme = .{
        surface_color = .{.8, .2, .05, 1},
        surface_color_over = .{.9, .3, .15, 1},
        surface_color_flash = .{.95, .75, .55, 1},
        surface_color_down = .{.99, .4, .25, 1},
        frame_color = .{.9, .5, .35, 1},
        frame_color_over = .{.95, .6, .45, 1},
        frame_color_flash = .{.99, .95, .85, 1},
        frame_color_down = .{.99, .7, .55, 1},
    };


    dropdown_indicator_aspect_ratio := 1.0;
    arrow_flip_up_rate := 2.5;
    arrow_flip_down_rate := 3.9;
}

Text_Input_Theme :: struct {
    using button_theme: Button_Theme = .{
        label_theme = .{
            alignment = Text_Alignment.Left,
            text_color = Vector4.{.30, .65, .65, 1.0},
        },
        surface_color = Vector4.{.07, .07, .20, 1.0},
        surface_color_over = Vector4.{.12, .12, .99, 1.0},
        surface_color_down = Vector4.{.66, .10, .40, 1.0},
        surface_color_flash = Vector4.{.60, .77, .62, 1.0},
        frame_color = Vector4.{.10, .25, .40, 1.0},
        frame_color_over = Vector4.{.15, .45, .75, 1.0},
        frame_color_down = Vector4.{.45, .75, .95, 1.0},
        frame_color_flash = Vector4.{.85, .85, .99, 1.0},
        text_color_over = Vector4.{.99, .70, .70, 1.0},
        text_color_pressed = Vector4.{.55, .99, .99, 1.0},
    };

    text_color_autocomplete := Vector4.{.30, .99, .30, .9};
    text_color_autocomplete_failed := Vector4.{.99, .55, .55, .9};
    selection_color := Vector4.{.15, .69, .85, 1.0};
    cursor_color := Vector4.{1.0, 1.0, 1.0, 1.0};
    text_insert_margin := 4.7;
    cursor_width_inside_text := .11;
    cursor_width_outside_text := .55;
    maintain_text_after_escape := false;
    deactivate_on_enter := true;
    multiclick_delay_max := .5;
    distance_to_break_multiclick := .8;
}

Number_Input_Theme :: struct {
    using text_input_theme: Text_Input_Theme = .{
        cursor_width_outside_text = .11,
        button_theme = .{
            label_theme = .{
                alignment_pad_ems = .2,
            },
            surface_color = Vector4.{.08 * .7, .208 * .7, .236 * .7, 1.0},
        },
    };
    clamp_low := true;
    clamp_high := true;
}

Scrollable_Region_Theme :: struct {
    direction := Scrollable_Region_Flags.VERTICAL;
    horizontal_margin_size := .005;
    vertical_margin_size := .005;
    margin_flags := Margin.Horizontal | .Vertical;
    scrollbar_size := .03;
    minimum_nib_size := 1.0;
    nib_margin := .10;
    scrollbar_nib_theme: Button_Theme = .{
        surface_color = Vector4.{.55, .05, .55, 1},
        surface_color_over = Vector4.{.70, .05, .70, 1},
        surface_color_flash = Vector4.{.90, .50, .90, 1},
        surface_color_down = Vector4.{.85, .15, .15, 1},
        rectangle_shape = .{
            frame_thickness_type = .RELATIVE_TO_WIDTH,
            roundedness_type = .RELATIVE_TO_WIDTH,
            roundedness = .24,
        },
        enable_variable_frame_thickness = true,
        frame_thickness_over = .1,
        frame_thickness_down = .12,
        frame_thickness_flash = .15,
        frame_color = Vector4.{.65, .25, .65, 1},
        frame_color_over = Vector4.{.72, .45, .72, 1},
        frame_color_flash = Vector4.{.99, .90, .99, 1},
        frame_color_down = Vector4.{.88, .60, .60, 1},
    };
    region_background: Background_Theme = .{
        shape = .{
            rounding_flags = Rectangle_Shape.Rounding_Flags.NORTHWEST | .SOUTHWEST,
            frame_thickness_type = .ABSOLUTE_FROM_GLOBAL,
            roundedness_type = .RELATIVE_TO_WIDTH,
            roundedness = .06,
        },
        frame_color = Vector4.{.35, .28, .40, 1.0},
        color = Vector4.{.08, .013, .10, 1.0},
    };
    scrollbar_background: Background_Theme = .{
        shape = .{
            rounding_flags = Rectangle_Shape.Rounding_Flags.NORTHEAST | .SOUTHEAST,
            frame_thickness_type = .ABSOLUTE_FROM_GLOBAL,
            roundedness_type = .RELATIVE_TO_WIDTH,
        },
        frame_color = Vector4.{.30, .22, .34, 1.0},
        color = Vector4.{.17, .015, .20, 1.0},
    };
    mouse_wheel_increment := .0004;
}

Slidable_Region_Theme :: struct {
    orientation: enum u8 {
        HORIZONTAL :: 0;
        VERTICAL :: 1;
    }
    divider_theme: Button_Theme = .{
        surface_color = .{.4, .6, .7, 1},
        surface_color_over = .{.7, .8, .9, 1},
        surface_color_down = .{.8, .9, .95, 1},
        surface_color_flash = .{.9, .87, .99, 1},
    };
    divider_thickness_type := Size_Computation.ABSOLUTE_FROM_GLOBAL;
    divider_thickness := .02;
    initial_divider_position_type := Size_Computation.RELATIVE_TO_HEIGHT;
    initial_divider_position := .5;
    first_background: Background_Theme = .{
        shape = .{
            frame_thickness_type = .ABSOLUTE_FROM_GLOBAL,
            rounding_flags = Rectangle_Shape.Rounding_Flags.NORTHWEST | .SOUTHWEST,
        },
    };
    second_background: Background_Theme = .{
        shape = .{
            frame_thickness_type = .ABSOLUTE_FROM_GLOBAL,
            rounding_flags = Rectangle_Shape.Rounding_Flags.NORTHEAST | .SOUTHEAST,
        },
    };
}

Subwindow_Flags :: enum_flags u16 {
    TITLE_BAR :: 0x1;
    CLOSE_BUTTON :: 0x2;
    FRINGE :: 0x4;
    VISIBLE_RESIZE_CORNER :: 0x8;
}

Resize_Controls :: enum_flags u16 {
    EAST :: 0x1;
    NORTH :: 0x2;
    WEST :: 0x4;
    SOUTH :: 0x8;
    CORNER_SE :: 0x10;
    PROPORTIONAL :: 0x20;
    SNAP_EW :: 0x40;
    SNAP_NS :: 0x80;
    NS :: NORTH | SOUTH;
    EW :: EAST | WEST;
    NE :: NORTH | EAST;
    NW :: NORTH | WEST;
    SE :: SOUTH | EAST;
    SW :: SOUTH | WEST;
    ENWS :: NS | EW;
    SNAP :: SNAP_EW | SNAP_NS;
}

Subwindow_Theme :: struct {
    title_bar_size := .03;
    title_bar: Button_Theme = .{
        surface_color = .{.165, .233, .379, 1},
        surface_color_over = .{.183, .311, .484, 1},
        surface_color_flash = .{.413, .695, .840, 1},
        surface_color_down = .{.317, .538, .650, 1},
        rectangle_shape = .{
            rounding_flags = .NORTH,
            frame_thickness_type = .ABSOLUTE_FROM_GLOBAL,
            roundedness_type = .RELATIVE_TO_WIDTH,
            roundedness = .24,
        },
        enable_variable_frame_thickness = true,
        frame_thickness_over = .1,
        frame_thickness_down = .12,
        frame_thickness_flash = .15,
        frame_color = .{.321, .374, .500, 1},
        frame_color_over = .{.437, .491, .618, 1},
        frame_color_flash = .{.734, .772, .861, 1},
        frame_color_down = .{.537, .584, .695, 1},
    };
    close_button: Button_Theme = .{
        surface_color = .{.70, .25, .08, 1},
        surface_color_over = .{.99, .15, .08, 1},
        surface_color_flash = .{.90, .90, .90, 1},
        surface_color_down = .{.95, .65, .05, 1},
        label_theme = .{
            text_color = .{.07, .07, .07, 1},
        },
        text_color_over = .{.90, .90, .40, 1},
        text_color_pressed = .{.99, .99, .99, 1},
    };
    close_button_width := 1.2;
    close_button_height := .8;
    close_button_right_margin := .4;
    close_button_x_height := .7;
    region_background: Background_Theme = .{
        shape = .{
            rounding_flags = Rectangle_Shape.Rounding_Flags.SOUTHEAST | .SOUTHWEST,
            frame_thickness_type = .ABSOLUTE_FROM_GLOBAL,
            roundedness_type = .RELATIVE_TO_WIDTH,
            roundedness = .06,
        },
        frame_color = .{.35, .28, .40, 1.0},
        color = .{.08, .013, .10, 1.0},
    };
    horizontal_margin_size := .005;
    vertical_margin_size := .005;
    subwindow_flags := Subwindow_Flags.TITLE_BAR | .FRINGE | .CLOSE_BUTTON | .VISIBLE_RESIZE_CORNER;
    fringe_color := Vector4.{0, 0, 0, .2};
    fringe_thickness := .004;
    resize_corner_line_thickness := .025;
    resize_corner_color := Vector4.{.4, .4, .4, 1};
    drag_intrusion_east := .006;
    drag_extrusion_east := .008;
    drag_intrusion_west := .006;
    drag_extrusion_west := .008;
    drag_intrusion_north := .002;
    drag_extrusion_north := .011;
    drag_intrusion_south := .006;
    drag_extrusion_south := .008;
    drag_corner_margin := .05;
    resize_controls := Resize_Controls.CORNER_SE | .EAST | .NORTH | .WEST | .SOUTH;
    resize_rect_size := .05;
    resize_minimum_size := Vector2.{.08, .08};
    resize_snap_margin := .02;
}

Slider_Theme :: struct {
    foreground: Button_Theme = .{
        surface_color = .{0.0, .50, .35, 1.0},
        surface_color_over = .{0.0, .60, .40, 1.0},
        surface_color_flash = .{.03, .80, .30, 1.0},
        surface_color_down = .{.30, .60, .40, 1.0},
        frame_color = .{.2, .70, .55, 1.0},
        frame_color_over = .{.2, .80, .60, 1.0},
        frame_color_flash = .{.23, .95, .50, 1.0},
        frame_color_down = .{.50, .80, .60, 1.0},
        label_theme = .{
            alignment = .Center,
            alignment_pad_ems = .5,
        },
    };
    decimals: s32 = 2;
    background: Button_Theme = .{
        surface_color = .{0.0, 0.1, 0.00, 1.0},
        surface_color_over = .{0.0, 0.2, 0.00, 1.0},
        surface_color_flash = .{0.0, 0.2, 0.10, 1.0},
        surface_color_down = .{0.0, 0.2, 0.15, 1.0},
        frame_color = .{0.2, 0.3, 0.20, 1.0},
        frame_color_over = .{0.2, 0.4, 0.20, 1.0},
        frame_color_flash = .{0.2, 0.4, 0.30, 1.0},
        frame_color_down = .{0.2, 0.4, 0.35, 1.0},
    };
    surface_margin := .15;
    text_editable := true;
    clamp_text_input_low := true;
    clamp_text_input_high := true;
    sliding_is_relative := false;
    sliding_becomes_relative_by_pressing_shift := true;
    relative_slide_factor := .7;
    relative_slide_factor_modified := .2;
    do_clamp_if_we_are_relative_dragging_but_started_outside_the_clamp_range := false;
    text_input_theme: Text_Input_Theme;
    use_spinboxes := true;
    spinbox_button_width := 1.0;
    surface_style: enum u8 {
        EXTEND_FROM_LEFT :: 0;
        NUB :: 1;
    }
    nub_thickness_type := Size_Computation.RELATIVE_TO_HEIGHT;
    nub_thickness := 1.2;
    spinbox_theme: Button_Theme = .{
        label_theme = .{
            text_color = .{.1, .42, .42, 1},
        },
        text_color_over = .{.4, .70, .70, 1},
        text_color_pressed = .{.5, .99, .99, 1},
        frame_color = .{.2, .25, .40, 1},
        frame_color_over = .{.2, .30, .50, 1},
        frame_color_flash = .{.2, .35, .60, 1},
        frame_color_down = .{.2, .55, .5, 1},
    };
    draw_background := slider_draw_background_default;
    draw_foreground := slider_draw_foreground_default;
    format_text_float := slider_format_text_float_default;
    format_text_int := slider_format_text_int_default;
    parse_text_float := slider_parse_text_float_default;
    parse_text_int := slider_parse_text_int_default;
}

Color_Pick_Mode :: enum {
    HSV_CIRCLE :: 0;
    HSV_SLIDERS :: 1;
    RGB_SLIDERS :: 2;
    TYPE_INS :: 3;
}

Slider_Index :: enum s32 {
    HUE :: 0;
    HUE_ZOOMED :: 1;
    SATURATION :: 2;
    LIGHTNESS :: 3;
    RED :: 4;
    GREEN :: 5;
    BLUE :: 6;
}

MAX_STASHED_COLORS :: 10;

Output_Type :: enum {
    RESAMPLED_ARRAY :: 0;
    SOURCE_KEYFRAMES :: 1;
}

Color_Picker_Theme :: struct {
    horizontal_padding := .06;
    vertical_padding := .06;
    stashed_color_width := .10;
    margin_between_color_input_and_stashed_colors := .04;
    background: Background_Theme = .{
        shape = .{
            roundedness_type = .ABSOLUTE_FROM_GLOBAL,
            frame_thickness_type = .ABSOLUTE_FROM_GLOBAL,
            rounding_flags = .SOUTH,
        },
        color = Vector4.{.00, .10, .10, 1},
    };
    outer_circle_diameter := .99;
    inner_circle_diameter := .73;
    inner_disc_radius := .95;
    initial_stashed_colors: [] Vector3 = Vector3.[
        .{1, 1, 1}, .{.1, .1, .1},
        .{.529, .248, .214}, .{.744, .601, .199},
        .{.788, .555, .456}, .{.469, .805, .230},
        .{.184, .744, .286}, .{.184, .654, .744},
        .{.405, .360, .782}, .{.778, .456, .722}
    ];
    apply_and_revert_button_theme: Button_Theme;
    apply_string := "Apply";
    revert_string := "Revert";
    slider_hue_min := -50.0;
    slider_hue_max := 345.0;
    hue_range_in_zoomed_slider := 60.0;
    stash_button_theme: Button_Theme;
    mode_switch_button_theme: Button_Theme = .{
        label_theme = .{
            text_color = Vector4.{.82, .82, .82, .45},
        },
        texture_scale = .7,
    };
    type_ins_label_theme: Label_Theme = .{
        text_color = Vector4.{.30, .65, .65, 1.0},
        alignment_pad_ems = .3,
    };
    type_ins_input_theme: Number_Input_Theme;
    stashed_colors_shape: Rectangle_Shape = .{
        frame_thickness = .06,
    };
    starting_color_pick_mode := Color_Pick_Mode.HSV_CIRCLE;
}

Interpolation :: struct {
    color_space: enum u8 {
        RGB :: 0;
        HSV :: 1;
        OKLAB :: 2;
    }
    geometry: enum u8 {
        LINEAR :: 0;
        QUADRIC :: 1;
        HERMITE :: 2;
    }
    wrapping := false;
}

Color_Keyframe :: struct {
    color_rgb: Vector4;
    t: float;
}

Color_Animation_Editor_Theme :: struct {
    horizontal_padding := .015;
    vertical_padding := .015;
    keyframe_color_inactive := Vector4.{.35, .35, .35, 1};
    keyframe_color_active := Vector4.{.94, .94, .94, 1};
    keyframe_color_picking := Vector4.{.87, .87, .87, 1};
    keyframe_color_backing := Vector4.{.05, .05, .05, 1};
    keyframe_width_relative_to_bar_height_nondragging := .10;
    keyframe_scale_when_dragging := 1.5;
    keyframe_scale_when_color_picking := 1.3;
    keyframe_selection_size_relative_to_visual_size := 1.4;
    keyframe_inset_ratio := .8;
    keyframe_backing_ratio := .24;
    background: Background_Theme = .{
        shape = .{
            roundedness_type = .ABSOLUTE_FROM_GLOBAL,
            frame_thickness_type = .ABSOLUTE_FROM_GLOBAL,
            rounding_flags = .SOUTH,
        },
        color = Vector4.{.00, .10, .10, 1},
    };
    color_picker_theme: Color_Picker_Theme;
    color_picker_subwindow_theme: Subwindow_Theme;
    time_view_subwindow_theme: Subwindow_Theme = .{
        region_background = .{
            frame_color = .{.28, .28, .28, 1.0},
            color = .{.05, .05, .05, 1.0},
        },
    };
    button_theme: Button_Theme;
    label_theme: Label_Theme = .{
        alignment = .Right,
    };
    number_input_theme: Number_Input_Theme;
    dropdown_theme: Dropdown_Theme;
    checkbox_theme: Checkbox_Theme;
    default_interpolation := Interpolation.{.OKLAB, .HERMITE, false};
    default_num_clipboard_samples: s32 = 16;
    default_keyframes: [] Color_Keyframe = Color_Keyframe.[
        .{color_rgb = .{.926563, .832695, .841836, 1}, t = .505263},
        .{color_rgb = .{.828598, .029386, .579748, 1}, t = .997368},
        .{color_rgb = .{1, .33835, 0, 1}, t = .003289}
    ];
    default_time_view_period := 3.0;
    Draw_Subwidgets_Flags :: enum_flags u8 {
        INTERPOLATION_CONTROLS :: 0x01;
        TIME_VIEW :: 0x02;
        SAMPLING_CONTROLS :: 0x04;
        COPY_TO_CLIPBOARD :: 0x08;
    }
    DRAW_ALL_SUBWIDGETS :: Draw_Subwidgets_Flags.INTERPOLATION_CONTROLS |
        .TIME_VIEW | .SAMPLING_CONTROLS | .COPY_TO_CLIPBOARD;
    draw_subwidgets_flags: Draw_Subwidgets_Flags = DRAW_ALL_SUBWIDGETS;
}
