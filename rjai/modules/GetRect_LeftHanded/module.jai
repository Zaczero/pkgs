#module_parameters ()(Type_Indicator: Type = void);

#import "Basic";
#import "Math";
Input :: #import "Input";
Hash :: #import "Hash";
Hash_Table :: #import "Hash_Table";
String :: #import "String";

#scope_module;

Event :: Input.Event;
Key_Code :: Input.Key_Code;
Key_Current_State :: Input.Key_Current_State;

#if Type_Indicator == void {
    #scope_module;
    Window_Type_Module :: #import "Window_Type";
    GetRect_File :: #import "File";
    Simp :: #import "Simp";
    Hosted_Window :: #import "Window_Creation";
    #if OS == .LINUX {
        Hosted_X11 :: #import "X11";
    } else {
        Hosted_Native :: #import "Window_Creation/Native";
    }

    Window_Type :: Window_Type_Module.Window_Type;
    Font :: Simp.Dynamic_Font;
    Font_Effects :: Simp.Font_Effects;
    Texture :: Simp.Texture;
} else {
    #scope_module;
    Window_Type :: Type_Indicator.Window_Type;
    Font :: Type_Indicator.Font;
    Font_Effects :: Type_Indicator.Font_Effects;
    Texture :: Type_Indicator.Texture;
}

GETRECT_LEFT_HANDED :: true;

#scope_export;
#load "../GetRect/geometry.jai";
#load "../GetRect/color_conversion.jai";
#load "../GetRect/themes.jai";
#load "../GetRect/widget_themes.jai";
#load "../GetRect/widget_state_types.jai";
#load "../GetRect/backend.jai";
#load "../GetRect/system/state.jai";
#load "../GetRect/system/active_widgets.jai";
#load "../GetRect/system/occlusion.jai";
#load "../GetRect/system/pointer_image.jai";
#load "../GetRect/system/popups.jai";
#load "../GetRect/system/tooltips.jai";
#load "../GetRect/system/frame.jai";
#load "../GetRect/widgets/label.jai";
#load "../GetRect/widgets/button.jai";
#load "../GetRect/widgets/checkbox.jai";
#load "../GetRect/widgets/text_input.jai";
#load "../GetRect/widgets/dropdown.jai";
#load "../GetRect/widgets/scrollable_region.jai";
#load "../GetRect/widgets/slidable_region.jai";
#load "../GetRect/widgets/subwindow.jai";
#load "../GetRect/widgets/number_input.jai";
#load "../GetRect/widgets/slider.jai";
#load "../GetRect/widgets/color_picker.jai";
#load "../GetRect/widgets/color_animation_editor.jai";
#load "../GetRect/utilities.jai";
