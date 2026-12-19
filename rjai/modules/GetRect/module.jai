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

GETRECT_LEFT_HANDED :: false;

#scope_export;
#load "geometry.jai";
#load "color_conversion.jai";
#load "themes.jai";
#load "widget_themes.jai";
#load "widget_state_types.jai";
#load "backend.jai";
#load "system/state.jai";
#load "system/active_widgets.jai";
#load "system/occlusion.jai";
#load "system/pointer_image.jai";
#load "system/popups.jai";
#load "system/tooltips.jai";
#load "system/frame.jai";
#load "widgets/label.jai";
#load "widgets/button.jai";
#load "widgets/checkbox.jai";
#load "widgets/text_input.jai";
#load "widgets/dropdown.jai";
#load "widgets/scrollable_region.jai";
#load "widgets/slidable_region.jai";
#load "widgets/subwindow.jai";
#load "widgets/number_input.jai";
#load "widgets/slider.jai";
#load "widgets/color_picker.jai";
#load "widgets/color_animation_editor.jai";
#load "utilities.jai";
