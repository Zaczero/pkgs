#scope_export;

pointer_image_was_set_this_frame := false;
already_reset_pointer_image := false;

#scope_module;

NUM_POINTERS :: #run enum_highest_value(Pointer_Image) + 1;
initted_pointers := false;

set_pointer_image :: (image: Pointer_Image, widget: *Active_Widget) {
    if draw_procs.set_pointer_image {
        draw_procs.set_pointer_image(image, widget);
        pointer_image_was_set_this_frame = true;
        already_reset_pointer_image = image == .NORMAL;
    }
}

pointer_end_frame :: () {
    if !pointer_image_was_set_this_frame && !already_reset_pointer_image {
        set_pointer_image(.NORMAL, null);
        already_reset_pointer_image = true;
    }
    pointer_image_was_set_this_frame = false;
}
