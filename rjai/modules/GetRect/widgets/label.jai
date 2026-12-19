#scope_export;

default_text_baseline :: (font: *Font, height: float) -> float {
    if !font return 0;
    #if Type_Indicator == void {
        return (height - cast(float)(font.ascent + font.descent)) * .5 + cast(float)font.descent;
    }
    // Custom backends need only expose character_height.
    return (height - font.character_height) * .5 + cast(float) font.character_height * .2;
}

text_origin :: (theme: *Label_Theme, font: *Font, r: Rect, text_width: float) -> (x: float, y: float) {
    x, y: float;
    if !font return r.x, r.y;

    padding := theme.alignment_pad_ems * cast(float) font.character_height;
    if theme.alignment == .Left {
        x = r.x + padding;
    } else if theme.alignment == .Right {
        x = r.x + r.w - text_width - padding;
    } else {
        x = r.x + (r.w - text_width) * .5;
    }

    if theme.text_baseline_vertical_position == FLOAT32_INFINITY {
        y = r.y + default_text_baseline(font, r.h);
        #if GETRECT_LEFT_HANDED {
            y = r.y + r.h - default_text_baseline(font, r.h);
        }
    } else {
        #if GETRECT_LEFT_HANDED {
            y = r.y + r.h * (1.0 - theme.text_baseline_vertical_position);
        } else {
            y = r.y + r.h * theme.text_baseline_vertical_position;
        }
    }
    return x, y;
}

label_from_prepared_text :: (r: Rect, font: *Font, theme: *Label_Theme, do_scissor := true) {
    if !font return;
    if do_scissor push_scissor(r);
    defer {
        if do_scissor pop_scissor();
    }

    x, y := text_origin(theme, font, r, r.w);
    draw_procs.draw_prepared_text(
        font,
        cast(s64) floor(x + .5),
        cast(s64) floor(y + .5),
        theme.text_color,
        theme.effects,
    );
}

label :: (r: Rect, text: string, theme: *Label_Theme, do_scissor := true) -> desired_width: float {
    if !theme.font return 0;
    desired_width := cast(float) draw_procs.prepare_text(theme.font, text, theme.effects);
    if do_scissor push_scissor(r);
    defer {
        if do_scissor pop_scissor();
    }

    x, y := text_origin(theme, theme.font, r, desired_width);
    draw_procs.draw_prepared_text(
        theme.font,
        cast(s64) floor(x + .5),
        cast(s64) floor(y + .5),
        theme.text_color,
        theme.effects,
    );
    return desired_width;
}

em :: (x: float, font: *Font) -> float {
    if !font return 0;
    return x * cast(float) font.character_height;
}
