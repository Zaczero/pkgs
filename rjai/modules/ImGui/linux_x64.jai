#assert OS == .LINUX && CPU == .X64, "ImGui bindings were generated for Linux x86-64.";

DEAR_BINDINGS_VERSION :: "0.29";

DEAR_BINDINGS_VERSION_NUMBER :: cast(s32) 29;

IMGUI_VERSION :: "1.91.9b";

IMGUI_VERSION_NUM :: cast(s32) 19191;

IMGUI_PAYLOAD_TYPE_COLOR_3F :: "_COL3F";
IMGUI_PAYLOAD_TYPE_COLOR_4F :: "_COL4F";

IM_UNICODE_CODEPOINT_INVALID :: cast(s32) 65533;

IM_UNICODE_CODEPOINT_MAX :: cast(s32) 65535;

IM_COL32_R_SHIFT :: cast(s32) 0;
IM_COL32_G_SHIFT :: cast(s32) 8;
IM_COL32_B_SHIFT :: cast(s32) 16;
IM_COL32_A_SHIFT :: cast(s32) 24;
IM_COL32_A_MASK :: cast(u32) 0xff000000;

IM_COL32_WHITE :: cast(u32) 0xffffffff;
IM_COL32_BLACK :: cast(u32) 0xff000000;
IM_COL32_BLACK_TRANS :: cast(u32) 0x0;

IM_DRAWLIST_TEX_LINES_WIDTH_MAX :: cast(s32) 32;

C_Va_List_Cursor :: struct {
    gp_offset:         u32;
    fp_offset:         u32;
    overflow_arg_area: *void;
    reg_save_area:     *void;
}

C_Va_List_Arg :: *C_Va_List_Cursor;

ImVec2 :: ImVec2_t;
ImVec4 :: ImVec4_t;
ImVector_ImGuiTextRange :: ImVector_ImGuiTextRange_t;
ImVector_char :: ImVector_char_t;
ImVector_ImGuiStoragePair :: ImVector_ImGuiStoragePair_t;
ImVector_ImGuiSelectionRequest :: ImVector_ImGuiSelectionRequest_t;
ImVector_ImDrawChannel :: ImVector_ImDrawChannel_t;
ImVector_ImDrawCmd :: ImVector_ImDrawCmd_t;
ImVector_ImDrawIdx :: ImVector_ImDrawIdx_t;
ImVector_ImDrawVert :: ImVector_ImDrawVert_t;
ImVector_ImVec2 :: ImVector_ImVec2_t;
ImVector_ImVec4 :: ImVector_ImVec4_t;
ImVector_ImTextureID :: ImVector_ImTextureID_t;
ImVector_ImU8 :: ImVector_ImU8_t;
ImVector_ImDrawListPtr :: ImVector_ImDrawListPtr_t;
ImVector_ImU32 :: ImVector_ImU32_t;
ImVector_ImWchar :: ImVector_ImWchar_t;
ImVector_ImFontPtr :: ImVector_ImFontPtr_t;
ImVector_ImFontAtlasCustomRect :: ImVector_ImFontAtlasCustomRect_t;
ImVector_ImFontConfig :: ImVector_ImFontConfig_t;
ImVector_float :: ImVector_float_t;
ImVector_ImU16 :: ImVector_ImU16_t;
ImVector_ImFontGlyph :: ImVector_ImFontGlyph_t;
ImGuiTextFilter_ImGuiTextRange :: ImGuiTextFilter_ImGuiTextRange_t;
ImDrawCmdHeader :: ImDrawCmdHeader_t;
ImFontAtlasCustomRect :: ImFontAtlasCustomRect_t;

ImDrawIdx :: u16;

ImGuiID :: u32;
ImS8 :: s8;
ImU8 :: u8;
ImS16 :: s16;
ImU16 :: u16;
ImS32 :: s32;
ImU32 :: u32;
ImS64 :: s64;
ImU64 :: u64;

ImDrawChannel :: ImDrawChannel_t;
ImDrawCmd :: ImDrawCmd_t;
ImDrawData :: ImDrawData_t;
ImDrawList :: ImDrawList_t;
ImDrawListSharedData_t :: struct {}
ImDrawListSharedData :: ImDrawListSharedData_t;
ImDrawListSplitter :: ImDrawListSplitter_t;
ImDrawVert :: ImDrawVert_t;
ImFont :: ImFont_t;
ImFontAtlas :: ImFontAtlas_t;
ImFontBuilderIO_t :: struct {}
ImFontBuilderIO :: ImFontBuilderIO_t;
ImFontConfig :: ImFontConfig_t;
ImFontGlyph :: ImFontGlyph_t;
ImFontGlyphRangesBuilder :: ImFontGlyphRangesBuilder_t;
ImColor :: ImColor_t;

ImGuiContext_t :: struct {}
ImGuiContext :: ImGuiContext_t;
ImGuiIO :: ImGuiIO_t;
ImGuiInputTextCallbackData :: ImGuiInputTextCallbackData_t;
ImGuiKeyData :: ImGuiKeyData_t;
ImGuiListClipper :: ImGuiListClipper_t;
ImGuiMultiSelectIO :: ImGuiMultiSelectIO_t;
ImGuiPayload :: ImGuiPayload_t;
ImGuiPlatformIO :: ImGuiPlatformIO_t;
ImGuiPlatformImeData :: ImGuiPlatformImeData_t;
ImGuiSelectionBasicStorage :: ImGuiSelectionBasicStorage_t;
ImGuiSelectionExternalStorage :: ImGuiSelectionExternalStorage_t;
ImGuiSelectionRequest :: ImGuiSelectionRequest_t;
ImGuiSizeCallbackData :: ImGuiSizeCallbackData_t;
ImGuiStorage :: ImGuiStorage_t;
ImGuiStoragePair :: ImGuiStoragePair_t;
ImGuiStyle :: ImGuiStyle_t;
ImGuiTableSortSpecs :: ImGuiTableSortSpecs_t;
ImGuiTableColumnSortSpecs :: ImGuiTableColumnSortSpecs_t;
ImGuiTextBuffer :: ImGuiTextBuffer_t;
ImGuiTextFilter :: ImGuiTextFilter_t;
ImGuiViewport :: ImGuiViewport_t;

ImGuiDir :: s32;
ImGuiKey :: s32;
ImGuiMouseSource :: s32;
ImGuiSortDirection :: ImU8;
ImGuiCol :: s32;
ImGuiCond :: s32;
ImGuiDataType :: s32;
ImGuiMouseButton :: s32;
ImGuiMouseCursor :: s32;
ImGuiStyleVar :: s32;
ImGuiTableBgTarget :: s32;

ImDrawFlags :: s32;
ImDrawListFlags :: s32;
ImFontAtlasFlags :: s32;
ImGuiBackendFlags :: s32;
ImGuiButtonFlags :: s32;
ImGuiChildFlags :: s32;
ImGuiColorEditFlags :: s32;
ImGuiConfigFlags :: s32;
ImGuiComboFlags :: s32;
ImGuiDragDropFlags :: s32;
ImGuiFocusedFlags :: s32;
ImGuiHoveredFlags :: s32;
ImGuiInputFlags :: s32;
ImGuiInputTextFlags :: s32;
ImGuiItemFlags :: s32;
ImGuiKeyChord :: s32;
ImGuiPopupFlags :: s32;
ImGuiMultiSelectFlags :: s32;
ImGuiSelectableFlags :: s32;
ImGuiSliderFlags :: s32;
ImGuiTabBarFlags :: s32;
ImGuiTabItemFlags :: s32;
ImGuiTableFlags :: s32;
ImGuiTableColumnFlags :: s32;
ImGuiTableRowFlags :: s32;
ImGuiTreeNodeFlags :: s32;
ImGuiViewportFlags :: s32;
ImGuiWindowFlags :: s32;

ImWchar32 :: u32;
ImWchar16 :: u16;

ImWchar :: ImWchar16;

ImGuiSelectionUserData :: ImS64;

ImGuiInputTextCallback :: #type (data: *ImGuiInputTextCallbackData) -> s32 #c_call;
ImGuiSizeCallback :: #type (data: *ImGuiSizeCallbackData) -> void #c_call;
ImGuiMemAllocFunc :: #type (sz: u64, user_data: *void) -> *void #c_call;
ImGuiMemFreeFunc :: #type (ptr: *void, user_data: *void) -> void #c_call;

ImVec2_t :: struct {
    x: float32;
    y: float32;
}

ImVec4_t :: struct {
    x: float32;
    y: float32;
    z: float32;
    w: float32;
}

ImTextureID :: ImU64;

CreateContext :: (shared_font_atlas: *ImFontAtlas) -> *ImGuiContext #foreign libImGui "ImGui_CreateContext";
DestroyContext :: (ctx: *ImGuiContext) #foreign libImGui "ImGui_DestroyContext";
GetCurrentContext :: () -> *ImGuiContext #foreign libImGui "ImGui_GetCurrentContext";
SetCurrentContext :: (ctx: *ImGuiContext) #foreign libImGui "ImGui_SetCurrentContext";

GetIO :: () -> *ImGuiIO #foreign libImGui "ImGui_GetIO";
GetPlatformIO :: () -> *ImGuiPlatformIO #foreign libImGui "ImGui_GetPlatformIO";
GetStyle :: () -> *ImGuiStyle #foreign libImGui "ImGui_GetStyle";
NewFrame :: () #foreign libImGui "ImGui_NewFrame";
EndFrame :: () #foreign libImGui "ImGui_EndFrame";
Render :: () #foreign libImGui "ImGui_Render";
GetDrawData :: () -> *ImDrawData #foreign libImGui "ImGui_GetDrawData";

ShowDemoWindow :: (p_open: *bool) #foreign libImGui "ImGui_ShowDemoWindow";
ShowMetricsWindow :: (p_open: *bool) #foreign libImGui "ImGui_ShowMetricsWindow";
ShowDebugLogWindow :: (p_open: *bool) #foreign libImGui "ImGui_ShowDebugLogWindow";
ShowIDStackToolWindow :: () #foreign libImGui "ImGui_ShowIDStackToolWindow";
ShowIDStackToolWindowEx :: (p_open: *bool) #foreign libImGui "ImGui_ShowIDStackToolWindowEx";
ShowAboutWindow :: (p_open: *bool) #foreign libImGui "ImGui_ShowAboutWindow";
ShowStyleEditor :: (ref: *ImGuiStyle) #foreign libImGui "ImGui_ShowStyleEditor";
ShowStyleSelector :: (label: *s8) -> bool #foreign libImGui "ImGui_ShowStyleSelector";
ShowFontSelector :: (label: *s8) #foreign libImGui "ImGui_ShowFontSelector";
ShowUserGuide :: () #foreign libImGui "ImGui_ShowUserGuide";
GetVersion :: () -> *s8 #foreign libImGui "ImGui_GetVersion";

StyleColorsDark :: (dst: *ImGuiStyle) #foreign libImGui "ImGui_StyleColorsDark";
StyleColorsLight :: (dst: *ImGuiStyle) #foreign libImGui "ImGui_StyleColorsLight";
StyleColorsClassic :: (dst: *ImGuiStyle) #foreign libImGui "ImGui_StyleColorsClassic";

Begin :: (name: *s8, p_open: *bool, flags: ImGuiWindowFlags) -> bool #foreign libImGui "ImGui_Begin";
End :: () #foreign libImGui "ImGui_End";

BeginChild :: (str_id: *s8, size: ImVec2, child_flags: ImGuiChildFlags, window_flags: ImGuiWindowFlags) -> bool #foreign libImGui "ImGui_BeginChild";
BeginChildID :: (id: ImGuiID, size: ImVec2, child_flags: ImGuiChildFlags, window_flags: ImGuiWindowFlags) -> bool #foreign libImGui "ImGui_BeginChildID";
EndChild :: () #foreign libImGui "ImGui_EndChild";

IsWindowAppearing :: () -> bool #foreign libImGui "ImGui_IsWindowAppearing";
IsWindowCollapsed :: () -> bool #foreign libImGui "ImGui_IsWindowCollapsed";
IsWindowFocused :: (flags: ImGuiFocusedFlags) -> bool #foreign libImGui "ImGui_IsWindowFocused";
IsWindowHovered :: (flags: ImGuiHoveredFlags) -> bool #foreign libImGui "ImGui_IsWindowHovered";
GetWindowDrawList :: () -> *ImDrawList #foreign libImGui "ImGui_GetWindowDrawList";
GetWindowPos :: () -> ImVec2 #foreign libImGui "ImGui_GetWindowPos";
GetWindowSize :: () -> ImVec2 #foreign libImGui "ImGui_GetWindowSize";
GetWindowWidth :: () -> float32 #foreign libImGui "ImGui_GetWindowWidth";
GetWindowHeight :: () -> float32 #foreign libImGui "ImGui_GetWindowHeight";

SetNextWindowPos :: (pos: ImVec2, cond: ImGuiCond) #foreign libImGui "ImGui_SetNextWindowPos";
SetNextWindowPosEx :: (pos: ImVec2, cond: ImGuiCond, pivot: ImVec2) #foreign libImGui "ImGui_SetNextWindowPosEx";
SetNextWindowSize :: (size: ImVec2, cond: ImGuiCond) #foreign libImGui "ImGui_SetNextWindowSize";
SetNextWindowSizeConstraints :: (size_min: ImVec2, size_max: ImVec2, custom_callback: ImGuiSizeCallback, custom_callback_data: *void) #foreign libImGui "ImGui_SetNextWindowSizeConstraints";
SetNextWindowContentSize :: (size: ImVec2) #foreign libImGui "ImGui_SetNextWindowContentSize";
SetNextWindowCollapsed :: (collapsed: bool, cond: ImGuiCond) #foreign libImGui "ImGui_SetNextWindowCollapsed";
SetNextWindowFocus :: () #foreign libImGui "ImGui_SetNextWindowFocus";
SetNextWindowScroll :: (scroll: ImVec2) #foreign libImGui "ImGui_SetNextWindowScroll";
SetNextWindowBgAlpha :: (alpha: float32) #foreign libImGui "ImGui_SetNextWindowBgAlpha";
SetWindowPos :: (pos: ImVec2, cond: ImGuiCond) #foreign libImGui "ImGui_SetWindowPos";
SetWindowSize :: (size: ImVec2, cond: ImGuiCond) #foreign libImGui "ImGui_SetWindowSize";
SetWindowCollapsed :: (collapsed: bool, cond: ImGuiCond) #foreign libImGui "ImGui_SetWindowCollapsed";
SetWindowFocus :: () #foreign libImGui "ImGui_SetWindowFocus";
SetWindowFontScale :: (scale: float32) #foreign libImGui "ImGui_SetWindowFontScale";
SetWindowPosStr :: (name: *s8, pos: ImVec2, cond: ImGuiCond) #foreign libImGui "ImGui_SetWindowPosStr";
SetWindowSizeStr :: (name: *s8, size: ImVec2, cond: ImGuiCond) #foreign libImGui "ImGui_SetWindowSizeStr";
SetWindowCollapsedStr :: (name: *s8, collapsed: bool, cond: ImGuiCond) #foreign libImGui "ImGui_SetWindowCollapsedStr";
SetWindowFocusStr :: (name: *s8) #foreign libImGui "ImGui_SetWindowFocusStr";

GetScrollX :: () -> float32 #foreign libImGui "ImGui_GetScrollX";
GetScrollY :: () -> float32 #foreign libImGui "ImGui_GetScrollY";
SetScrollX :: (scroll_x: float32) #foreign libImGui "ImGui_SetScrollX";
SetScrollY :: (scroll_y: float32) #foreign libImGui "ImGui_SetScrollY";
GetScrollMaxX :: () -> float32 #foreign libImGui "ImGui_GetScrollMaxX";
GetScrollMaxY :: () -> float32 #foreign libImGui "ImGui_GetScrollMaxY";
SetScrollHereX :: (center_x_ratio: float32) #foreign libImGui "ImGui_SetScrollHereX";
SetScrollHereY :: (center_y_ratio: float32) #foreign libImGui "ImGui_SetScrollHereY";
SetScrollFromPosX :: (local_x: float32, center_x_ratio: float32) #foreign libImGui "ImGui_SetScrollFromPosX";
SetScrollFromPosY :: (local_y: float32, center_y_ratio: float32) #foreign libImGui "ImGui_SetScrollFromPosY";

PushFont :: (font: *ImFont) #foreign libImGui "ImGui_PushFont";
PopFont :: () #foreign libImGui "ImGui_PopFont";
PushStyleColor :: (idx: ImGuiCol, col: ImU32) #foreign libImGui "ImGui_PushStyleColor";
PushStyleColorImVec4 :: (idx: ImGuiCol, col: ImVec4) #foreign libImGui "ImGui_PushStyleColorImVec4";
PopStyleColor :: () #foreign libImGui "ImGui_PopStyleColor";
PopStyleColorEx :: (count: s32) #foreign libImGui "ImGui_PopStyleColorEx";
PushStyleVar :: (idx: ImGuiStyleVar, val: float32) #foreign libImGui "ImGui_PushStyleVar";
PushStyleVarImVec2 :: (idx: ImGuiStyleVar, val: ImVec2) #foreign libImGui "ImGui_PushStyleVarImVec2";
PushStyleVarX :: (idx: ImGuiStyleVar, val_x: float32) #foreign libImGui "ImGui_PushStyleVarX";
PushStyleVarY :: (idx: ImGuiStyleVar, val_y: float32) #foreign libImGui "ImGui_PushStyleVarY";
PopStyleVar :: () #foreign libImGui "ImGui_PopStyleVar";
PopStyleVarEx :: (count: s32) #foreign libImGui "ImGui_PopStyleVarEx";
PushItemFlag :: (option: ImGuiItemFlags, enabled: bool) #foreign libImGui "ImGui_PushItemFlag";
PopItemFlag :: () #foreign libImGui "ImGui_PopItemFlag";

PushItemWidth :: (item_width: float32) #foreign libImGui "ImGui_PushItemWidth";
PopItemWidth :: () #foreign libImGui "ImGui_PopItemWidth";
SetNextItemWidth :: (item_width: float32) #foreign libImGui "ImGui_SetNextItemWidth";
CalcItemWidth :: () -> float32 #foreign libImGui "ImGui_CalcItemWidth";
PushTextWrapPos :: (wrap_local_pos_x: float32) #foreign libImGui "ImGui_PushTextWrapPos";
PopTextWrapPos :: () #foreign libImGui "ImGui_PopTextWrapPos";

GetFont :: () -> *ImFont #foreign libImGui "ImGui_GetFont";
GetFontSize :: () -> float32 #foreign libImGui "ImGui_GetFontSize";
GetFontTexUvWhitePixel :: () -> ImVec2 #foreign libImGui "ImGui_GetFontTexUvWhitePixel";
GetColorU32 :: (idx: ImGuiCol) -> ImU32 #foreign libImGui "ImGui_GetColorU32";
GetColorU32Ex :: (idx: ImGuiCol, alpha_mul: float32) -> ImU32 #foreign libImGui "ImGui_GetColorU32Ex";
GetColorU32ImVec4 :: (col: ImVec4) -> ImU32 #foreign libImGui "ImGui_GetColorU32ImVec4";
GetColorU32ImU32 :: (col: ImU32) -> ImU32 #foreign libImGui "ImGui_GetColorU32ImU32";
GetColorU32ImU32Ex :: (col: ImU32, alpha_mul: float32) -> ImU32 #foreign libImGui "ImGui_GetColorU32ImU32Ex";
GetStyleColorVec4 :: (idx: ImGuiCol) -> *ImVec4 #foreign libImGui "ImGui_GetStyleColorVec4";

GetCursorScreenPos :: () -> ImVec2 #foreign libImGui "ImGui_GetCursorScreenPos";
SetCursorScreenPos :: (pos: ImVec2) #foreign libImGui "ImGui_SetCursorScreenPos";
GetContentRegionAvail :: () -> ImVec2 #foreign libImGui "ImGui_GetContentRegionAvail";
GetCursorPos :: () -> ImVec2 #foreign libImGui "ImGui_GetCursorPos";
GetCursorPosX :: () -> float32 #foreign libImGui "ImGui_GetCursorPosX";
GetCursorPosY :: () -> float32 #foreign libImGui "ImGui_GetCursorPosY";
SetCursorPos :: (local_pos: ImVec2) #foreign libImGui "ImGui_SetCursorPos";
SetCursorPosX :: (local_x: float32) #foreign libImGui "ImGui_SetCursorPosX";
SetCursorPosY :: (local_y: float32) #foreign libImGui "ImGui_SetCursorPosY";
GetCursorStartPos :: () -> ImVec2 #foreign libImGui "ImGui_GetCursorStartPos";

Separator :: () #foreign libImGui "ImGui_Separator";
SameLine :: () #foreign libImGui "ImGui_SameLine";
SameLineEx :: (offset_from_start_x: float32, spacing: float32) #foreign libImGui "ImGui_SameLineEx";
NewLine :: () #foreign libImGui "ImGui_NewLine";
Spacing :: () #foreign libImGui "ImGui_Spacing";
Dummy :: (size: ImVec2) #foreign libImGui "ImGui_Dummy";
Indent :: () #foreign libImGui "ImGui_Indent";
IndentEx :: (indent_w: float32) #foreign libImGui "ImGui_IndentEx";
Unindent :: () #foreign libImGui "ImGui_Unindent";
UnindentEx :: (indent_w: float32) #foreign libImGui "ImGui_UnindentEx";
BeginGroup :: () #foreign libImGui "ImGui_BeginGroup";
EndGroup :: () #foreign libImGui "ImGui_EndGroup";
AlignTextToFramePadding :: () #foreign libImGui "ImGui_AlignTextToFramePadding";
GetTextLineHeight :: () -> float32 #foreign libImGui "ImGui_GetTextLineHeight";
GetTextLineHeightWithSpacing :: () -> float32 #foreign libImGui "ImGui_GetTextLineHeightWithSpacing";
GetFrameHeight :: () -> float32 #foreign libImGui "ImGui_GetFrameHeight";
GetFrameHeightWithSpacing :: () -> float32 #foreign libImGui "ImGui_GetFrameHeightWithSpacing";

PushID :: (str_id: *s8) #foreign libImGui "ImGui_PushID";
PushIDStr :: (str_id_begin: *s8, str_id_end: *s8) #foreign libImGui "ImGui_PushIDStr";
PushIDPtr :: (ptr_id: *void) #foreign libImGui "ImGui_PushIDPtr";
PushIDInt :: (int_id: s32) #foreign libImGui "ImGui_PushIDInt";
PopID :: () #foreign libImGui "ImGui_PopID";
GetID :: (str_id: *s8) -> ImGuiID #foreign libImGui "ImGui_GetID";
GetIDStr :: (str_id_begin: *s8, str_id_end: *s8) -> ImGuiID #foreign libImGui "ImGui_GetIDStr";
GetIDPtr :: (ptr_id: *void) -> ImGuiID #foreign libImGui "ImGui_GetIDPtr";
GetIDInt :: (int_id: s32) -> ImGuiID #foreign libImGui "ImGui_GetIDInt";

TextUnformatted :: (text: *s8) #foreign libImGui "ImGui_TextUnformatted";
TextUnformattedEx :: (text: *s8, text_end: *s8) #foreign libImGui "ImGui_TextUnformattedEx";
Text :: (fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_Text";
TextV :: (fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_TextV";
TextColored :: (col: ImVec4, fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_TextColored";
TextColoredV :: (col: ImVec4, fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_TextColoredV";
TextDisabled :: (fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_TextDisabled";
TextDisabledV :: (fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_TextDisabledV";
TextWrapped :: (fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_TextWrapped";
TextWrappedV :: (fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_TextWrappedV";
LabelText :: (label: *s8, fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_LabelText";
LabelTextV :: (label: *s8, fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_LabelTextV";
BulletText :: (fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_BulletText";
BulletTextV :: (fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_BulletTextV";
SeparatorText :: (label: *s8) #foreign libImGui "ImGui_SeparatorText";

Button :: (label: *s8) -> bool #foreign libImGui "ImGui_Button";
ButtonEx :: (label: *s8, size: ImVec2) -> bool #foreign libImGui "ImGui_ButtonEx";
SmallButton :: (label: *s8) -> bool #foreign libImGui "ImGui_SmallButton";
InvisibleButton :: (str_id: *s8, size: ImVec2, flags: ImGuiButtonFlags) -> bool #foreign libImGui "ImGui_InvisibleButton";
ArrowButton :: (str_id: *s8, dir: ImGuiDir) -> bool #foreign libImGui "ImGui_ArrowButton";
Checkbox :: (label: *s8, v: *bool) -> bool #foreign libImGui "ImGui_Checkbox";
CheckboxFlagsIntPtr :: (label: *s8, flags: *s32, flags_value: s32) -> bool #foreign libImGui "ImGui_CheckboxFlagsIntPtr";
CheckboxFlagsUintPtr :: (label: *s8, flags: *u32, flags_value: u32) -> bool #foreign libImGui "ImGui_CheckboxFlagsUintPtr";
RadioButton :: (label: *s8, active: bool) -> bool #foreign libImGui "ImGui_RadioButton";
RadioButtonIntPtr :: (label: *s8, v: *s32, v_button: s32) -> bool #foreign libImGui "ImGui_RadioButtonIntPtr";
ProgressBar :: (fraction: float32, size_arg: ImVec2, overlay: *s8) #foreign libImGui "ImGui_ProgressBar";
Bullet :: () #foreign libImGui "ImGui_Bullet";
TextLink :: (label: *s8) -> bool #foreign libImGui "ImGui_TextLink";
TextLinkOpenURL :: (label: *s8) #foreign libImGui "ImGui_TextLinkOpenURL";
TextLinkOpenURLEx :: (label: *s8, url: *s8) #foreign libImGui "ImGui_TextLinkOpenURLEx";

Image :: (user_texture_id: ImTextureID, image_size: ImVec2) #foreign libImGui "ImGui_Image";
ImageEx :: (user_texture_id: ImTextureID, image_size: ImVec2, uv0: ImVec2, uv1: ImVec2) #foreign libImGui "ImGui_ImageEx";
ImageWithBg :: (user_texture_id: ImTextureID, image_size: ImVec2) #foreign libImGui "ImGui_ImageWithBg";
ImageWithBgEx :: (user_texture_id: ImTextureID, image_size: ImVec2, uv0: ImVec2, uv1: ImVec2, bg_col: ImVec4, tint_col: ImVec4) #foreign libImGui "ImGui_ImageWithBgEx";
ImageButton :: (str_id: *s8, user_texture_id: ImTextureID, image_size: ImVec2) -> bool #foreign libImGui "ImGui_ImageButton";
ImageButtonEx :: (str_id: *s8, user_texture_id: ImTextureID, image_size: ImVec2, uv0: ImVec2, uv1: ImVec2, bg_col: ImVec4, tint_col: ImVec4) -> bool #foreign libImGui "ImGui_ImageButtonEx";

BeginCombo :: (label: *s8, preview_value: *s8, flags: ImGuiComboFlags) -> bool #foreign libImGui "ImGui_BeginCombo";
EndCombo :: () #foreign libImGui "ImGui_EndCombo";
ComboChar :: (label: *s8, current_item: *s32, items: **s8, items_count: s32) -> bool #foreign libImGui "ImGui_ComboChar";
ComboCharEx :: (label: *s8, current_item: *s32, items: **s8, items_count: s32, popup_max_height_in_items: s32) -> bool #foreign libImGui "ImGui_ComboCharEx";
Combo :: (label: *s8, current_item: *s32, items_separated_by_zeros: *s8) -> bool #foreign libImGui "ImGui_Combo";
ComboEx :: (label: *s8, current_item: *s32, items_separated_by_zeros: *s8, popup_max_height_in_items: s32) -> bool #foreign libImGui "ImGui_ComboEx";
ComboCallback :: (label: *s8, current_item: *s32, getter: #type (user_data: *void, idx: s32) -> *s8 #c_call, user_data: *void, items_count: s32) -> bool #foreign libImGui "ImGui_ComboCallback";
ComboCallbackEx :: (label: *s8, current_item: *s32, getter: #type (user_data: *void, idx: s32) -> *s8 #c_call, user_data: *void, items_count: s32, popup_max_height_in_items: s32) -> bool #foreign libImGui "ImGui_ComboCallbackEx";

DragFloat :: (label: *s8, v: *float32) -> bool #foreign libImGui "ImGui_DragFloat";
DragFloatEx :: (label: *s8, v: *float32, v_speed: float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragFloatEx";
DragFloat2 :: (label: *s8, v: *float32) -> bool #foreign libImGui "ImGui_DragFloat2";
DragFloat2Ex :: (label: *s8, v: *float32, v_speed: float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragFloat2Ex";
DragFloat3 :: (label: *s8, v: *float32) -> bool #foreign libImGui "ImGui_DragFloat3";
DragFloat3Ex :: (label: *s8, v: *float32, v_speed: float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragFloat3Ex";
DragFloat4 :: (label: *s8, v: *float32) -> bool #foreign libImGui "ImGui_DragFloat4";
DragFloat4Ex :: (label: *s8, v: *float32, v_speed: float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragFloat4Ex";
DragFloatRange2 :: (label: *s8, v_current_min: *float32, v_current_max: *float32) -> bool #foreign libImGui "ImGui_DragFloatRange2";
DragFloatRange2Ex :: (label: *s8, v_current_min: *float32, v_current_max: *float32, v_speed: float32, v_min: float32, v_max: float32, format: *s8, format_max: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragFloatRange2Ex";
DragInt :: (label: *s8, v: *s32) -> bool #foreign libImGui "ImGui_DragInt";
DragIntEx :: (label: *s8, v: *s32, v_speed: float32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragIntEx";
DragInt2 :: (label: *s8, v: *s32) -> bool #foreign libImGui "ImGui_DragInt2";
DragInt2Ex :: (label: *s8, v: *s32, v_speed: float32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragInt2Ex";
DragInt3 :: (label: *s8, v: *s32) -> bool #foreign libImGui "ImGui_DragInt3";
DragInt3Ex :: (label: *s8, v: *s32, v_speed: float32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragInt3Ex";
DragInt4 :: (label: *s8, v: *s32) -> bool #foreign libImGui "ImGui_DragInt4";
DragInt4Ex :: (label: *s8, v: *s32, v_speed: float32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragInt4Ex";
DragIntRange2 :: (label: *s8, v_current_min: *s32, v_current_max: *s32) -> bool #foreign libImGui "ImGui_DragIntRange2";
DragIntRange2Ex :: (label: *s8, v_current_min: *s32, v_current_max: *s32, v_speed: float32, v_min: s32, v_max: s32, format: *s8, format_max: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragIntRange2Ex";
DragScalar :: (label: *s8, data_type: ImGuiDataType, p_data: *void) -> bool #foreign libImGui "ImGui_DragScalar";
DragScalarEx :: (label: *s8, data_type: ImGuiDataType, p_data: *void, v_speed: float32, p_min: *void, p_max: *void, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragScalarEx";
DragScalarN :: (label: *s8, data_type: ImGuiDataType, p_data: *void, components: s32) -> bool #foreign libImGui "ImGui_DragScalarN";
DragScalarNEx :: (label: *s8, data_type: ImGuiDataType, p_data: *void, components: s32, v_speed: float32, p_min: *void, p_max: *void, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_DragScalarNEx";

SliderFloat :: (label: *s8, v: *float32, v_min: float32, v_max: float32) -> bool #foreign libImGui "ImGui_SliderFloat";
SliderFloatEx :: (label: *s8, v: *float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderFloatEx";
SliderFloat2 :: (label: *s8, v: *float32, v_min: float32, v_max: float32) -> bool #foreign libImGui "ImGui_SliderFloat2";
SliderFloat2Ex :: (label: *s8, v: *float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderFloat2Ex";
SliderFloat3 :: (label: *s8, v: *float32, v_min: float32, v_max: float32) -> bool #foreign libImGui "ImGui_SliderFloat3";
SliderFloat3Ex :: (label: *s8, v: *float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderFloat3Ex";
SliderFloat4 :: (label: *s8, v: *float32, v_min: float32, v_max: float32) -> bool #foreign libImGui "ImGui_SliderFloat4";
SliderFloat4Ex :: (label: *s8, v: *float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderFloat4Ex";
SliderAngle :: (label: *s8, v_rad: *float32) -> bool #foreign libImGui "ImGui_SliderAngle";
SliderAngleEx :: (label: *s8, v_rad: *float32, v_degrees_min: float32, v_degrees_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderAngleEx";
SliderInt :: (label: *s8, v: *s32, v_min: s32, v_max: s32) -> bool #foreign libImGui "ImGui_SliderInt";
SliderIntEx :: (label: *s8, v: *s32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderIntEx";
SliderInt2 :: (label: *s8, v: *s32, v_min: s32, v_max: s32) -> bool #foreign libImGui "ImGui_SliderInt2";
SliderInt2Ex :: (label: *s8, v: *s32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderInt2Ex";
SliderInt3 :: (label: *s8, v: *s32, v_min: s32, v_max: s32) -> bool #foreign libImGui "ImGui_SliderInt3";
SliderInt3Ex :: (label: *s8, v: *s32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderInt3Ex";
SliderInt4 :: (label: *s8, v: *s32, v_min: s32, v_max: s32) -> bool #foreign libImGui "ImGui_SliderInt4";
SliderInt4Ex :: (label: *s8, v: *s32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderInt4Ex";
SliderScalar :: (label: *s8, data_type: ImGuiDataType, p_data: *void, p_min: *void, p_max: *void) -> bool #foreign libImGui "ImGui_SliderScalar";
SliderScalarEx :: (label: *s8, data_type: ImGuiDataType, p_data: *void, p_min: *void, p_max: *void, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderScalarEx";
SliderScalarN :: (label: *s8, data_type: ImGuiDataType, p_data: *void, components: s32, p_min: *void, p_max: *void) -> bool #foreign libImGui "ImGui_SliderScalarN";
SliderScalarNEx :: (label: *s8, data_type: ImGuiDataType, p_data: *void, components: s32, p_min: *void, p_max: *void, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_SliderScalarNEx";
VSliderFloat :: (label: *s8, size: ImVec2, v: *float32, v_min: float32, v_max: float32) -> bool #foreign libImGui "ImGui_VSliderFloat";
VSliderFloatEx :: (label: *s8, size: ImVec2, v: *float32, v_min: float32, v_max: float32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_VSliderFloatEx";
VSliderInt :: (label: *s8, size: ImVec2, v: *s32, v_min: s32, v_max: s32) -> bool #foreign libImGui "ImGui_VSliderInt";
VSliderIntEx :: (label: *s8, size: ImVec2, v: *s32, v_min: s32, v_max: s32, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_VSliderIntEx";
VSliderScalar :: (label: *s8, size: ImVec2, data_type: ImGuiDataType, p_data: *void, p_min: *void, p_max: *void) -> bool #foreign libImGui "ImGui_VSliderScalar";
VSliderScalarEx :: (label: *s8, size: ImVec2, data_type: ImGuiDataType, p_data: *void, p_min: *void, p_max: *void, format: *s8, flags: ImGuiSliderFlags) -> bool #foreign libImGui "ImGui_VSliderScalarEx";

InputText :: (label: *s8, buf: *s8, buf_size: u64, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputText";
InputTextEx :: (label: *s8, buf: *s8, buf_size: u64, flags: ImGuiInputTextFlags, callback: ImGuiInputTextCallback, user_data: *void) -> bool #foreign libImGui "ImGui_InputTextEx";
InputTextMultiline :: (label: *s8, buf: *s8, buf_size: u64) -> bool #foreign libImGui "ImGui_InputTextMultiline";
InputTextMultilineEx :: (label: *s8, buf: *s8, buf_size: u64, size: ImVec2, flags: ImGuiInputTextFlags, callback: ImGuiInputTextCallback, user_data: *void) -> bool #foreign libImGui "ImGui_InputTextMultilineEx";
InputTextWithHint :: (label: *s8, hint: *s8, buf: *s8, buf_size: u64, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputTextWithHint";
InputTextWithHintEx :: (label: *s8, hint: *s8, buf: *s8, buf_size: u64, flags: ImGuiInputTextFlags, callback: ImGuiInputTextCallback, user_data: *void) -> bool #foreign libImGui "ImGui_InputTextWithHintEx";
InputFloat :: (label: *s8, v: *float32) -> bool #foreign libImGui "ImGui_InputFloat";
InputFloatEx :: (label: *s8, v: *float32, step: float32, step_fast: float32, format: *s8, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputFloatEx";
InputFloat2 :: (label: *s8, v: *float32) -> bool #foreign libImGui "ImGui_InputFloat2";
InputFloat2Ex :: (label: *s8, v: *float32, format: *s8, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputFloat2Ex";
InputFloat3 :: (label: *s8, v: *float32) -> bool #foreign libImGui "ImGui_InputFloat3";
InputFloat3Ex :: (label: *s8, v: *float32, format: *s8, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputFloat3Ex";
InputFloat4 :: (label: *s8, v: *float32) -> bool #foreign libImGui "ImGui_InputFloat4";
InputFloat4Ex :: (label: *s8, v: *float32, format: *s8, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputFloat4Ex";
InputInt :: (label: *s8, v: *s32) -> bool #foreign libImGui "ImGui_InputInt";
InputIntEx :: (label: *s8, v: *s32, step: s32, step_fast: s32, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputIntEx";
InputInt2 :: (label: *s8, v: *s32, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputInt2";
InputInt3 :: (label: *s8, v: *s32, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputInt3";
InputInt4 :: (label: *s8, v: *s32, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputInt4";
InputDouble :: (label: *s8, v: *float64) -> bool #foreign libImGui "ImGui_InputDouble";
InputDoubleEx :: (label: *s8, v: *float64, step: float64, step_fast: float64, format: *s8, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputDoubleEx";
InputScalar :: (label: *s8, data_type: ImGuiDataType, p_data: *void) -> bool #foreign libImGui "ImGui_InputScalar";
InputScalarEx :: (label: *s8, data_type: ImGuiDataType, p_data: *void, p_step: *void, p_step_fast: *void, format: *s8, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputScalarEx";
InputScalarN :: (label: *s8, data_type: ImGuiDataType, p_data: *void, components: s32) -> bool #foreign libImGui "ImGui_InputScalarN";
InputScalarNEx :: (label: *s8, data_type: ImGuiDataType, p_data: *void, components: s32, p_step: *void, p_step_fast: *void, format: *s8, flags: ImGuiInputTextFlags) -> bool #foreign libImGui "ImGui_InputScalarNEx";

ColorEdit3 :: (label: *s8, col: *float32, flags: ImGuiColorEditFlags) -> bool #foreign libImGui "ImGui_ColorEdit3";
ColorEdit4 :: (label: *s8, col: *float32, flags: ImGuiColorEditFlags) -> bool #foreign libImGui "ImGui_ColorEdit4";
ColorPicker3 :: (label: *s8, col: *float32, flags: ImGuiColorEditFlags) -> bool #foreign libImGui "ImGui_ColorPicker3";
ColorPicker4 :: (label: *s8, col: *float32, flags: ImGuiColorEditFlags, ref_col: *float32) -> bool #foreign libImGui "ImGui_ColorPicker4";
ColorButton :: (desc_id: *s8, col: ImVec4, flags: ImGuiColorEditFlags) -> bool #foreign libImGui "ImGui_ColorButton";
ColorButtonEx :: (desc_id: *s8, col: ImVec4, flags: ImGuiColorEditFlags, size: ImVec2) -> bool #foreign libImGui "ImGui_ColorButtonEx";
SetColorEditOptions :: (flags: ImGuiColorEditFlags) #foreign libImGui "ImGui_SetColorEditOptions";

TreeNode :: (label: *s8) -> bool #foreign libImGui "ImGui_TreeNode";
TreeNodeStr :: (str_id: *s8, fmt: *s8, __args: ..Any) -> bool #foreign libImGui "ImGui_TreeNodeStr";
TreeNodePtr :: (ptr_id: *void, fmt: *s8, __args: ..Any) -> bool #foreign libImGui "ImGui_TreeNodePtr";
TreeNodeV :: (str_id: *s8, fmt: *s8, args: C_Va_List_Arg) -> bool #foreign libImGui "ImGui_TreeNodeV";
TreeNodeVPtr :: (ptr_id: *void, fmt: *s8, args: C_Va_List_Arg) -> bool #foreign libImGui "ImGui_TreeNodeVPtr";
TreeNodeEx :: (label: *s8, flags: ImGuiTreeNodeFlags) -> bool #foreign libImGui "ImGui_TreeNodeEx";
TreeNodeExStr :: (str_id: *s8, flags: ImGuiTreeNodeFlags, fmt: *s8, __args: ..Any) -> bool #foreign libImGui "ImGui_TreeNodeExStr";
TreeNodeExPtr :: (ptr_id: *void, flags: ImGuiTreeNodeFlags, fmt: *s8, __args: ..Any) -> bool #foreign libImGui "ImGui_TreeNodeExPtr";
TreeNodeExV :: (str_id: *s8, flags: ImGuiTreeNodeFlags, fmt: *s8, args: C_Va_List_Arg) -> bool #foreign libImGui "ImGui_TreeNodeExV";
TreeNodeExVPtr :: (ptr_id: *void, flags: ImGuiTreeNodeFlags, fmt: *s8, args: C_Va_List_Arg) -> bool #foreign libImGui "ImGui_TreeNodeExVPtr";
TreePush :: (str_id: *s8) #foreign libImGui "ImGui_TreePush";
TreePushPtr :: (ptr_id: *void) #foreign libImGui "ImGui_TreePushPtr";
TreePop :: () #foreign libImGui "ImGui_TreePop";
GetTreeNodeToLabelSpacing :: () -> float32 #foreign libImGui "ImGui_GetTreeNodeToLabelSpacing";
CollapsingHeader :: (label: *s8, flags: ImGuiTreeNodeFlags) -> bool #foreign libImGui "ImGui_CollapsingHeader";
CollapsingHeaderBoolPtr :: (label: *s8, p_visible: *bool, flags: ImGuiTreeNodeFlags) -> bool #foreign libImGui "ImGui_CollapsingHeaderBoolPtr";
SetNextItemOpen :: (is_open: bool, cond: ImGuiCond) #foreign libImGui "ImGui_SetNextItemOpen";
SetNextItemStorageID :: (storage_id: ImGuiID) #foreign libImGui "ImGui_SetNextItemStorageID";

Selectable :: (label: *s8) -> bool #foreign libImGui "ImGui_Selectable";
SelectableEx :: (label: *s8, selected: bool, flags: ImGuiSelectableFlags, size: ImVec2) -> bool #foreign libImGui "ImGui_SelectableEx";
SelectableBoolPtr :: (label: *s8, p_selected: *bool, flags: ImGuiSelectableFlags) -> bool #foreign libImGui "ImGui_SelectableBoolPtr";
SelectableBoolPtrEx :: (label: *s8, p_selected: *bool, flags: ImGuiSelectableFlags, size: ImVec2) -> bool #foreign libImGui "ImGui_SelectableBoolPtrEx";

BeginMultiSelect :: (flags: ImGuiMultiSelectFlags) -> *ImGuiMultiSelectIO #foreign libImGui "ImGui_BeginMultiSelect";
BeginMultiSelectEx :: (flags: ImGuiMultiSelectFlags, selection_size: s32, items_count: s32) -> *ImGuiMultiSelectIO #foreign libImGui "ImGui_BeginMultiSelectEx";
EndMultiSelect :: () -> *ImGuiMultiSelectIO #foreign libImGui "ImGui_EndMultiSelect";
SetNextItemSelectionUserData :: (selection_user_data: ImGuiSelectionUserData) #foreign libImGui "ImGui_SetNextItemSelectionUserData";
IsItemToggledSelection :: () -> bool #foreign libImGui "ImGui_IsItemToggledSelection";

BeginListBox :: (label: *s8, size: ImVec2) -> bool #foreign libImGui "ImGui_BeginListBox";
EndListBox :: () #foreign libImGui "ImGui_EndListBox";
ListBox :: (label: *s8, current_item: *s32, items: **s8, items_count: s32, height_in_items: s32) -> bool #foreign libImGui "ImGui_ListBox";
ListBoxCallback :: (label: *s8, current_item: *s32, getter: #type (user_data: *void, idx: s32) -> *s8 #c_call, user_data: *void, items_count: s32) -> bool #foreign libImGui "ImGui_ListBoxCallback";
ListBoxCallbackEx :: (label: *s8, current_item: *s32, getter: #type (user_data: *void, idx: s32) -> *s8 #c_call, user_data: *void, items_count: s32, height_in_items: s32) -> bool #foreign libImGui "ImGui_ListBoxCallbackEx";

PlotLines :: (label: *s8, values: *float32, values_count: s32) #foreign libImGui "ImGui_PlotLines";
PlotLinesEx :: (label: *s8, values: *float32, values_count: s32, values_offset: s32, overlay_text: *s8, scale_min: float32, scale_max: float32, graph_size: ImVec2, stride: s32) #foreign libImGui "ImGui_PlotLinesEx";
PlotLinesCallback :: (label: *s8, values_getter: #type (data: *void, idx: s32) -> float32 #c_call, data: *void, values_count: s32) #foreign libImGui "ImGui_PlotLinesCallback";
PlotLinesCallbackEx :: (label: *s8, values_getter: #type (data: *void, idx: s32) -> float32 #c_call, data: *void, values_count: s32, values_offset: s32, overlay_text: *s8, scale_min: float32, scale_max: float32, graph_size: ImVec2) #foreign libImGui "ImGui_PlotLinesCallbackEx";
PlotHistogram :: (label: *s8, values: *float32, values_count: s32) #foreign libImGui "ImGui_PlotHistogram";
PlotHistogramEx :: (label: *s8, values: *float32, values_count: s32, values_offset: s32, overlay_text: *s8, scale_min: float32, scale_max: float32, graph_size: ImVec2, stride: s32) #foreign libImGui "ImGui_PlotHistogramEx";
PlotHistogramCallback :: (label: *s8, values_getter: #type (data: *void, idx: s32) -> float32 #c_call, data: *void, values_count: s32) #foreign libImGui "ImGui_PlotHistogramCallback";
PlotHistogramCallbackEx :: (label: *s8, values_getter: #type (data: *void, idx: s32) -> float32 #c_call, data: *void, values_count: s32, values_offset: s32, overlay_text: *s8, scale_min: float32, scale_max: float32, graph_size: ImVec2) #foreign libImGui "ImGui_PlotHistogramCallbackEx";

BeginMenuBar :: () -> bool #foreign libImGui "ImGui_BeginMenuBar";
EndMenuBar :: () #foreign libImGui "ImGui_EndMenuBar";
BeginMainMenuBar :: () -> bool #foreign libImGui "ImGui_BeginMainMenuBar";
EndMainMenuBar :: () #foreign libImGui "ImGui_EndMainMenuBar";
BeginMenu :: (label: *s8) -> bool #foreign libImGui "ImGui_BeginMenu";
BeginMenuEx :: (label: *s8, enabled: bool) -> bool #foreign libImGui "ImGui_BeginMenuEx";
EndMenu :: () #foreign libImGui "ImGui_EndMenu";
MenuItem :: (label: *s8) -> bool #foreign libImGui "ImGui_MenuItem";
MenuItemEx :: (label: *s8, shortcut: *s8, selected: bool, enabled: bool) -> bool #foreign libImGui "ImGui_MenuItemEx";
MenuItemBoolPtr :: (label: *s8, shortcut: *s8, p_selected: *bool, enabled: bool) -> bool #foreign libImGui "ImGui_MenuItemBoolPtr";

BeginTooltip :: () -> bool #foreign libImGui "ImGui_BeginTooltip";
EndTooltip :: () #foreign libImGui "ImGui_EndTooltip";
SetTooltip :: (fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_SetTooltip";
SetTooltipV :: (fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_SetTooltipV";

BeginItemTooltip :: () -> bool #foreign libImGui "ImGui_BeginItemTooltip";
SetItemTooltip :: (fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_SetItemTooltip";
SetItemTooltipV :: (fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_SetItemTooltipV";

BeginPopup :: (str_id: *s8, flags: ImGuiWindowFlags) -> bool #foreign libImGui "ImGui_BeginPopup";
BeginPopupModal :: (name: *s8, p_open: *bool, flags: ImGuiWindowFlags) -> bool #foreign libImGui "ImGui_BeginPopupModal";
EndPopup :: () #foreign libImGui "ImGui_EndPopup";

OpenPopup :: (str_id: *s8, popup_flags: ImGuiPopupFlags) #foreign libImGui "ImGui_OpenPopup";
OpenPopupID :: (id: ImGuiID, popup_flags: ImGuiPopupFlags) #foreign libImGui "ImGui_OpenPopupID";
OpenPopupOnItemClick :: (str_id: *s8, popup_flags: ImGuiPopupFlags) #foreign libImGui "ImGui_OpenPopupOnItemClick";
CloseCurrentPopup :: () #foreign libImGui "ImGui_CloseCurrentPopup";

BeginPopupContextItem :: () -> bool #foreign libImGui "ImGui_BeginPopupContextItem";
BeginPopupContextItemEx :: (str_id: *s8, popup_flags: ImGuiPopupFlags) -> bool #foreign libImGui "ImGui_BeginPopupContextItemEx";
BeginPopupContextWindow :: () -> bool #foreign libImGui "ImGui_BeginPopupContextWindow";
BeginPopupContextWindowEx :: (str_id: *s8, popup_flags: ImGuiPopupFlags) -> bool #foreign libImGui "ImGui_BeginPopupContextWindowEx";
BeginPopupContextVoid :: () -> bool #foreign libImGui "ImGui_BeginPopupContextVoid";
BeginPopupContextVoidEx :: (str_id: *s8, popup_flags: ImGuiPopupFlags) -> bool #foreign libImGui "ImGui_BeginPopupContextVoidEx";

IsPopupOpen :: (str_id: *s8, flags: ImGuiPopupFlags) -> bool #foreign libImGui "ImGui_IsPopupOpen";

BeginTable :: (str_id: *s8, columns: s32, flags: ImGuiTableFlags) -> bool #foreign libImGui "ImGui_BeginTable";
BeginTableEx :: (str_id: *s8, columns: s32, flags: ImGuiTableFlags, outer_size: ImVec2, inner_width: float32) -> bool #foreign libImGui "ImGui_BeginTableEx";
EndTable :: () #foreign libImGui "ImGui_EndTable";
TableNextRow :: () #foreign libImGui "ImGui_TableNextRow";
TableNextRowEx :: (row_flags: ImGuiTableRowFlags, min_row_height: float32) #foreign libImGui "ImGui_TableNextRowEx";
TableNextColumn :: () -> bool #foreign libImGui "ImGui_TableNextColumn";
TableSetColumnIndex :: (column_n: s32) -> bool #foreign libImGui "ImGui_TableSetColumnIndex";

TableSetupColumn :: (label: *s8, flags: ImGuiTableColumnFlags) #foreign libImGui "ImGui_TableSetupColumn";
TableSetupColumnEx :: (label: *s8, flags: ImGuiTableColumnFlags, init_width_or_weight: float32, user_id: ImGuiID) #foreign libImGui "ImGui_TableSetupColumnEx";
TableSetupScrollFreeze :: (cols: s32, rows: s32) #foreign libImGui "ImGui_TableSetupScrollFreeze";
TableHeader :: (label: *s8) #foreign libImGui "ImGui_TableHeader";
TableHeadersRow :: () #foreign libImGui "ImGui_TableHeadersRow";
TableAngledHeadersRow :: () #foreign libImGui "ImGui_TableAngledHeadersRow";

TableGetSortSpecs :: () -> *ImGuiTableSortSpecs #foreign libImGui "ImGui_TableGetSortSpecs";
TableGetColumnCount :: () -> s32 #foreign libImGui "ImGui_TableGetColumnCount";
TableGetColumnIndex :: () -> s32 #foreign libImGui "ImGui_TableGetColumnIndex";
TableGetRowIndex :: () -> s32 #foreign libImGui "ImGui_TableGetRowIndex";
TableGetColumnName :: (column_n: s32) -> *s8 #foreign libImGui "ImGui_TableGetColumnName";
TableGetColumnFlags :: (column_n: s32) -> ImGuiTableColumnFlags #foreign libImGui "ImGui_TableGetColumnFlags";
TableSetColumnEnabled :: (column_n: s32, v: bool) #foreign libImGui "ImGui_TableSetColumnEnabled";
TableGetHoveredColumn :: () -> s32 #foreign libImGui "ImGui_TableGetHoveredColumn";
TableSetBgColor :: (target: ImGuiTableBgTarget, color: ImU32, column_n: s32) #foreign libImGui "ImGui_TableSetBgColor";

Columns :: () #foreign libImGui "ImGui_Columns";
ColumnsEx :: (count: s32, id: *s8, borders: bool) #foreign libImGui "ImGui_ColumnsEx";
NextColumn :: () #foreign libImGui "ImGui_NextColumn";
GetColumnIndex :: () -> s32 #foreign libImGui "ImGui_GetColumnIndex";
GetColumnWidth :: (column_index: s32) -> float32 #foreign libImGui "ImGui_GetColumnWidth";
SetColumnWidth :: (column_index: s32, width: float32) #foreign libImGui "ImGui_SetColumnWidth";
GetColumnOffset :: (column_index: s32) -> float32 #foreign libImGui "ImGui_GetColumnOffset";
SetColumnOffset :: (column_index: s32, offset_x: float32) #foreign libImGui "ImGui_SetColumnOffset";
GetColumnsCount :: () -> s32 #foreign libImGui "ImGui_GetColumnsCount";

BeginTabBar :: (str_id: *s8, flags: ImGuiTabBarFlags) -> bool #foreign libImGui "ImGui_BeginTabBar";
EndTabBar :: () #foreign libImGui "ImGui_EndTabBar";
BeginTabItem :: (label: *s8, p_open: *bool, flags: ImGuiTabItemFlags) -> bool #foreign libImGui "ImGui_BeginTabItem";
EndTabItem :: () #foreign libImGui "ImGui_EndTabItem";
TabItemButton :: (label: *s8, flags: ImGuiTabItemFlags) -> bool #foreign libImGui "ImGui_TabItemButton";
SetTabItemClosed :: (tab_or_docked_window_label: *s8) #foreign libImGui "ImGui_SetTabItemClosed";

LogToTTY :: (auto_open_depth: s32) #foreign libImGui "ImGui_LogToTTY";
LogToFile :: (auto_open_depth: s32, filename: *s8) #foreign libImGui "ImGui_LogToFile";
LogToClipboard :: (auto_open_depth: s32) #foreign libImGui "ImGui_LogToClipboard";
LogFinish :: () #foreign libImGui "ImGui_LogFinish";
LogButtons :: () #foreign libImGui "ImGui_LogButtons";
LogText :: (fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_LogText";
LogTextV :: (fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_LogTextV";

BeginDragDropSource :: (flags: ImGuiDragDropFlags) -> bool #foreign libImGui "ImGui_BeginDragDropSource";
SetDragDropPayload :: (type: *s8, data: *void, sz: u64, cond: ImGuiCond) -> bool #foreign libImGui "ImGui_SetDragDropPayload";
EndDragDropSource :: () #foreign libImGui "ImGui_EndDragDropSource";
BeginDragDropTarget :: () -> bool #foreign libImGui "ImGui_BeginDragDropTarget";
AcceptDragDropPayload :: (type: *s8, flags: ImGuiDragDropFlags) -> *ImGuiPayload #foreign libImGui "ImGui_AcceptDragDropPayload";
EndDragDropTarget :: () #foreign libImGui "ImGui_EndDragDropTarget";
GetDragDropPayload :: () -> *ImGuiPayload #foreign libImGui "ImGui_GetDragDropPayload";

BeginDisabled :: (disabled: bool) #foreign libImGui "ImGui_BeginDisabled";
EndDisabled :: () #foreign libImGui "ImGui_EndDisabled";

PushClipRect :: (clip_rect_min: ImVec2, clip_rect_max: ImVec2, intersect_with_current_clip_rect: bool) #foreign libImGui "ImGui_PushClipRect";
PopClipRect :: () #foreign libImGui "ImGui_PopClipRect";

SetItemDefaultFocus :: () #foreign libImGui "ImGui_SetItemDefaultFocus";
SetKeyboardFocusHere :: () #foreign libImGui "ImGui_SetKeyboardFocusHere";
SetKeyboardFocusHereEx :: (offset: s32) #foreign libImGui "ImGui_SetKeyboardFocusHereEx";

SetNavCursorVisible :: (visible: bool) #foreign libImGui "ImGui_SetNavCursorVisible";

SetNextItemAllowOverlap :: () #foreign libImGui "ImGui_SetNextItemAllowOverlap";

IsItemHovered :: (flags: ImGuiHoveredFlags) -> bool #foreign libImGui "ImGui_IsItemHovered";
IsItemActive :: () -> bool #foreign libImGui "ImGui_IsItemActive";
IsItemFocused :: () -> bool #foreign libImGui "ImGui_IsItemFocused";
IsItemClicked :: () -> bool #foreign libImGui "ImGui_IsItemClicked";
IsItemClickedEx :: (mouse_button: ImGuiMouseButton) -> bool #foreign libImGui "ImGui_IsItemClickedEx";
IsItemVisible :: () -> bool #foreign libImGui "ImGui_IsItemVisible";
IsItemEdited :: () -> bool #foreign libImGui "ImGui_IsItemEdited";
IsItemActivated :: () -> bool #foreign libImGui "ImGui_IsItemActivated";
IsItemDeactivated :: () -> bool #foreign libImGui "ImGui_IsItemDeactivated";
IsItemDeactivatedAfterEdit :: () -> bool #foreign libImGui "ImGui_IsItemDeactivatedAfterEdit";
IsItemToggledOpen :: () -> bool #foreign libImGui "ImGui_IsItemToggledOpen";
IsAnyItemHovered :: () -> bool #foreign libImGui "ImGui_IsAnyItemHovered";
IsAnyItemActive :: () -> bool #foreign libImGui "ImGui_IsAnyItemActive";
IsAnyItemFocused :: () -> bool #foreign libImGui "ImGui_IsAnyItemFocused";
GetItemID :: () -> ImGuiID #foreign libImGui "ImGui_GetItemID";
GetItemRectMin :: () -> ImVec2 #foreign libImGui "ImGui_GetItemRectMin";
GetItemRectMax :: () -> ImVec2 #foreign libImGui "ImGui_GetItemRectMax";
GetItemRectSize :: () -> ImVec2 #foreign libImGui "ImGui_GetItemRectSize";

GetMainViewport :: () -> *ImGuiViewport #foreign libImGui "ImGui_GetMainViewport";

GetBackgroundDrawList :: () -> *ImDrawList #foreign libImGui "ImGui_GetBackgroundDrawList";
GetForegroundDrawList :: () -> *ImDrawList #foreign libImGui "ImGui_GetForegroundDrawList";

IsRectVisibleBySize :: (size: ImVec2) -> bool #foreign libImGui "ImGui_IsRectVisibleBySize";
IsRectVisible :: (rect_min: ImVec2, rect_max: ImVec2) -> bool #foreign libImGui "ImGui_IsRectVisible";
GetTime :: () -> float64 #foreign libImGui "ImGui_GetTime";
GetFrameCount :: () -> s32 #foreign libImGui "ImGui_GetFrameCount";
GetDrawListSharedData :: () -> *ImDrawListSharedData #foreign libImGui "ImGui_GetDrawListSharedData";
GetStyleColorName :: (idx: ImGuiCol) -> *s8 #foreign libImGui "ImGui_GetStyleColorName";
SetStateStorage :: (storage: *ImGuiStorage) #foreign libImGui "ImGui_SetStateStorage";
GetStateStorage :: () -> *ImGuiStorage #foreign libImGui "ImGui_GetStateStorage";

CalcTextSize :: (text: *s8) -> ImVec2 #foreign libImGui "ImGui_CalcTextSize";
CalcTextSizeEx :: (text: *s8, text_end: *s8, hide_text_after_double_hash: bool, wrap_width: float32) -> ImVec2 #foreign libImGui "ImGui_CalcTextSizeEx";

ColorConvertU32ToFloat4 :: (in: ImU32) -> ImVec4 #foreign libImGui "ImGui_ColorConvertU32ToFloat4";
ColorConvertFloat4ToU32 :: (in: ImVec4) -> ImU32 #foreign libImGui "ImGui_ColorConvertFloat4ToU32";
ColorConvertRGBtoHSV :: (r: float32, g: float32, b: float32, out_h: *float32, out_s: *float32, out_v: *float32) #foreign libImGui "ImGui_ColorConvertRGBtoHSV";
ColorConvertHSVtoRGB :: (h: float32, s: float32, v: float32, out_r: *float32, out_g: *float32, out_b: *float32) #foreign libImGui "ImGui_ColorConvertHSVtoRGB";

IsKeyDown :: (key: ImGuiKey) -> bool #foreign libImGui "ImGui_IsKeyDown";
IsKeyPressed :: (key: ImGuiKey) -> bool #foreign libImGui "ImGui_IsKeyPressed";
IsKeyPressedEx :: (key: ImGuiKey, repeat: bool) -> bool #foreign libImGui "ImGui_IsKeyPressedEx";
IsKeyReleased :: (key: ImGuiKey) -> bool #foreign libImGui "ImGui_IsKeyReleased";
IsKeyChordPressed :: (key_chord: ImGuiKeyChord) -> bool #foreign libImGui "ImGui_IsKeyChordPressed";
GetKeyPressedAmount :: (key: ImGuiKey, repeat_delay: float32, rate: float32) -> s32 #foreign libImGui "ImGui_GetKeyPressedAmount";
GetKeyName :: (key: ImGuiKey) -> *s8 #foreign libImGui "ImGui_GetKeyName";
SetNextFrameWantCaptureKeyboard :: (want_capture_keyboard: bool) #foreign libImGui "ImGui_SetNextFrameWantCaptureKeyboard";

Shortcut :: (key_chord: ImGuiKeyChord, flags: ImGuiInputFlags) -> bool #foreign libImGui "ImGui_Shortcut";
SetNextItemShortcut :: (key_chord: ImGuiKeyChord, flags: ImGuiInputFlags) #foreign libImGui "ImGui_SetNextItemShortcut";

SetItemKeyOwner :: (key: ImGuiKey) #foreign libImGui "ImGui_SetItemKeyOwner";

IsMouseDown :: (button: ImGuiMouseButton) -> bool #foreign libImGui "ImGui_IsMouseDown";
IsMouseClicked :: (button: ImGuiMouseButton) -> bool #foreign libImGui "ImGui_IsMouseClicked";
IsMouseClickedEx :: (button: ImGuiMouseButton, repeat: bool) -> bool #foreign libImGui "ImGui_IsMouseClickedEx";
IsMouseReleased :: (button: ImGuiMouseButton) -> bool #foreign libImGui "ImGui_IsMouseReleased";
IsMouseDoubleClicked :: (button: ImGuiMouseButton) -> bool #foreign libImGui "ImGui_IsMouseDoubleClicked";
IsMouseReleasedWithDelay :: (button: ImGuiMouseButton, delay: float32) -> bool #foreign libImGui "ImGui_IsMouseReleasedWithDelay";
GetMouseClickedCount :: (button: ImGuiMouseButton) -> s32 #foreign libImGui "ImGui_GetMouseClickedCount";
IsMouseHoveringRect :: (r_min: ImVec2, r_max: ImVec2) -> bool #foreign libImGui "ImGui_IsMouseHoveringRect";
IsMouseHoveringRectEx :: (r_min: ImVec2, r_max: ImVec2, clip: bool) -> bool #foreign libImGui "ImGui_IsMouseHoveringRectEx";
IsMousePosValid :: (mouse_pos: *ImVec2) -> bool #foreign libImGui "ImGui_IsMousePosValid";
IsAnyMouseDown :: () -> bool #foreign libImGui "ImGui_IsAnyMouseDown";
GetMousePos :: () -> ImVec2 #foreign libImGui "ImGui_GetMousePos";
GetMousePosOnOpeningCurrentPopup :: () -> ImVec2 #foreign libImGui "ImGui_GetMousePosOnOpeningCurrentPopup";
IsMouseDragging :: (button: ImGuiMouseButton, lock_threshold: float32) -> bool #foreign libImGui "ImGui_IsMouseDragging";
GetMouseDragDelta :: (button: ImGuiMouseButton, lock_threshold: float32) -> ImVec2 #foreign libImGui "ImGui_GetMouseDragDelta";
ResetMouseDragDelta :: () #foreign libImGui "ImGui_ResetMouseDragDelta";
ResetMouseDragDeltaEx :: (button: ImGuiMouseButton) #foreign libImGui "ImGui_ResetMouseDragDeltaEx";
GetMouseCursor :: () -> ImGuiMouseCursor #foreign libImGui "ImGui_GetMouseCursor";
SetMouseCursor :: (cursor_type: ImGuiMouseCursor) #foreign libImGui "ImGui_SetMouseCursor";
SetNextFrameWantCaptureMouse :: (want_capture_mouse: bool) #foreign libImGui "ImGui_SetNextFrameWantCaptureMouse";

GetClipboardText :: () -> *s8 #foreign libImGui "ImGui_GetClipboardText";
SetClipboardText :: (text: *s8) #foreign libImGui "ImGui_SetClipboardText";

LoadIniSettingsFromDisk :: (ini_filename: *s8) #foreign libImGui "ImGui_LoadIniSettingsFromDisk";
LoadIniSettingsFromMemory :: (ini_data: *s8, ini_size: u64) #foreign libImGui "ImGui_LoadIniSettingsFromMemory";
SaveIniSettingsToDisk :: (ini_filename: *s8) #foreign libImGui "ImGui_SaveIniSettingsToDisk";
SaveIniSettingsToMemory :: (out_ini_size: *u64) -> *s8 #foreign libImGui "ImGui_SaveIniSettingsToMemory";

DebugTextEncoding :: (text: *s8) #foreign libImGui "ImGui_DebugTextEncoding";
DebugFlashStyleColor :: (idx: ImGuiCol) #foreign libImGui "ImGui_DebugFlashStyleColor";
DebugStartItemPicker :: () #foreign libImGui "ImGui_DebugStartItemPicker";
DebugCheckVersionAndDataLayout :: (version_str: *s8, sz_io: u64, sz_style: u64, sz_vec2: u64, sz_vec4: u64, sz_drawvert: u64, sz_drawidx: u64) -> bool #foreign libImGui "ImGui_DebugCheckVersionAndDataLayout";

DebugLog :: (fmt: *s8, __args: ..Any) #foreign libImGui "ImGui_DebugLog";
DebugLogV :: (fmt: *s8, args: C_Va_List_Arg) #foreign libImGui "ImGui_DebugLogV";

SetAllocatorFunctions :: (alloc_func: ImGuiMemAllocFunc, free_func: ImGuiMemFreeFunc, user_data: *void) #foreign libImGui "ImGui_SetAllocatorFunctions";
GetAllocatorFunctions :: (p_alloc_func: *ImGuiMemAllocFunc, p_free_func: *ImGuiMemFreeFunc, p_user_data: **void) #foreign libImGui "ImGui_GetAllocatorFunctions";
MemAlloc :: (size: u64) -> *void #foreign libImGui "ImGui_MemAlloc";
MemFree :: (ptr: *void) #foreign libImGui "ImGui_MemFree";

ImGuiWindowFlags_ :: enum u32 {
    None                      :: 0;
    NoTitleBar                :: 1;
    NoResize                  :: 2;
    NoMove                    :: 4;
    NoScrollbar               :: 8;
    NoScrollWithMouse         :: 16;
    NoCollapse                :: 32;
    AlwaysAutoResize          :: 64;
    NoBackground              :: 128;
    NoSavedSettings           :: 256;
    NoMouseInputs             :: 512;
    MenuBar                   :: 1024;
    HorizontalScrollbar       :: 2048;
    NoFocusOnAppearing        :: 4096;
    NoBringToFrontOnFocus     :: 8192;
    AlwaysVerticalScrollbar   :: 16384;
    AlwaysHorizontalScrollbar :: 32768;
    NoNavInputs               :: 65536;
    NoNavFocus                :: 131072;
    UnsavedDocument           :: 262144;
    NoNav                     :: 196608;
    NoDecoration              :: 43;
    NoInputs                  :: 197120;

    ChildWindow               :: 16777216;
    Tooltip                   :: 33554432;
    Popup                     :: 67108864;
    Modal                     :: 134217728;
    ChildMenu                 :: 268435456;

    NavFlattened              :: 536870912;
    AlwaysUseWindowPadding    :: 1073741824;

    ImGuiWindowFlags_None                      :: None;
    ImGuiWindowFlags_NoTitleBar                :: NoTitleBar;
    ImGuiWindowFlags_NoResize                  :: NoResize;
    ImGuiWindowFlags_NoMove                    :: NoMove;
    ImGuiWindowFlags_NoScrollbar               :: NoScrollbar;
    ImGuiWindowFlags_NoScrollWithMouse         :: NoScrollWithMouse;
    ImGuiWindowFlags_NoCollapse                :: NoCollapse;
    ImGuiWindowFlags_AlwaysAutoResize          :: AlwaysAutoResize;
    ImGuiWindowFlags_NoBackground              :: NoBackground;
    ImGuiWindowFlags_NoSavedSettings           :: NoSavedSettings;
    ImGuiWindowFlags_NoMouseInputs             :: NoMouseInputs;
    ImGuiWindowFlags_MenuBar                   :: MenuBar;
    ImGuiWindowFlags_HorizontalScrollbar       :: HorizontalScrollbar;
    ImGuiWindowFlags_NoFocusOnAppearing        :: NoFocusOnAppearing;
    ImGuiWindowFlags_NoBringToFrontOnFocus     :: NoBringToFrontOnFocus;
    ImGuiWindowFlags_AlwaysVerticalScrollbar   :: AlwaysVerticalScrollbar;
    ImGuiWindowFlags_AlwaysHorizontalScrollbar :: AlwaysHorizontalScrollbar;
    ImGuiWindowFlags_NoNavInputs               :: NoNavInputs;
    ImGuiWindowFlags_NoNavFocus                :: NoNavFocus;
    ImGuiWindowFlags_UnsavedDocument           :: UnsavedDocument;
    ImGuiWindowFlags_NoNav                     :: NoNav;
    ImGuiWindowFlags_NoDecoration              :: NoDecoration;
    ImGuiWindowFlags_NoInputs                  :: NoInputs;

    ImGuiWindowFlags_ChildWindow               :: ChildWindow;
    ImGuiWindowFlags_Tooltip                   :: Tooltip;
    ImGuiWindowFlags_Popup                     :: Popup;
    ImGuiWindowFlags_Modal                     :: Modal;
    ImGuiWindowFlags_ChildMenu                 :: ChildMenu;

    ImGuiWindowFlags_NavFlattened              :: NavFlattened;
    ImGuiWindowFlags_AlwaysUseWindowPadding    :: AlwaysUseWindowPadding;
}

ImGuiChildFlags_ :: enum u32 {
    None                   :: 0;
    Borders                :: 1;
    AlwaysUseWindowPadding :: 2;
    ResizeX                :: 4;
    ResizeY                :: 8;
    AutoResizeX            :: 16;
    AutoResizeY            :: 32;
    AlwaysAutoResize       :: 64;
    FrameStyle             :: 128;
    NavFlattened           :: 256;

    Border                 :: 1;

    ImGuiChildFlags_None                   :: None;
    ImGuiChildFlags_Borders                :: Borders;
    ImGuiChildFlags_AlwaysUseWindowPadding :: AlwaysUseWindowPadding;
    ImGuiChildFlags_ResizeX                :: ResizeX;
    ImGuiChildFlags_ResizeY                :: ResizeY;
    ImGuiChildFlags_AutoResizeX            :: AutoResizeX;
    ImGuiChildFlags_AutoResizeY            :: AutoResizeY;
    ImGuiChildFlags_AlwaysAutoResize       :: AlwaysAutoResize;
    ImGuiChildFlags_FrameStyle             :: FrameStyle;
    ImGuiChildFlags_NavFlattened           :: NavFlattened;

    ImGuiChildFlags_Border                 :: Border;
}

ImGuiItemFlags_ :: enum u32 {
    None              :: 0;
    NoTabStop         :: 1;
    NoNav             :: 2;
    NoNavDefaultFocus :: 4;
    ButtonRepeat      :: 8;
    AutoClosePopups   :: 16;
    AllowDuplicateId  :: 32;

    ImGuiItemFlags_None              :: None;
    ImGuiItemFlags_NoTabStop         :: NoTabStop;
    ImGuiItemFlags_NoNav             :: NoNav;
    ImGuiItemFlags_NoNavDefaultFocus :: NoNavDefaultFocus;
    ImGuiItemFlags_ButtonRepeat      :: ButtonRepeat;
    ImGuiItemFlags_AutoClosePopups   :: AutoClosePopups;
    ImGuiItemFlags_AllowDuplicateId  :: AllowDuplicateId;
}

ImGuiInputTextFlags_ :: enum u32 {
    None                :: 0;
    CharsDecimal        :: 1;
    CharsHexadecimal    :: 2;
    CharsScientific     :: 4;
    CharsUppercase      :: 8;
    CharsNoBlank        :: 16;

    AllowTabInput       :: 32;
    EnterReturnsTrue    :: 64;
    EscapeClearsAll     :: 128;
    CtrlEnterForNewLine :: 256;

    ReadOnly            :: 512;
    Password            :: 1024;
    AlwaysOverwrite     :: 2048;
    AutoSelectAll       :: 4096;
    ParseEmptyRefVal    :: 8192;
    DisplayEmptyRefVal  :: 16384;
    NoHorizontalScroll  :: 32768;
    NoUndoRedo          :: 65536;

    ElideLeft           :: 131072;

    CallbackCompletion  :: 262144;
    CallbackHistory     :: 524288;
    CallbackAlways      :: 1048576;
    CallbackCharFilter  :: 2097152;
    CallbackResize      :: 4194304;
    CallbackEdit        :: 8388608;

    ImGuiInputTextFlags_None                :: None;
    ImGuiInputTextFlags_CharsDecimal        :: CharsDecimal;
    ImGuiInputTextFlags_CharsHexadecimal    :: CharsHexadecimal;
    ImGuiInputTextFlags_CharsScientific     :: CharsScientific;
    ImGuiInputTextFlags_CharsUppercase      :: CharsUppercase;
    ImGuiInputTextFlags_CharsNoBlank        :: CharsNoBlank;

    ImGuiInputTextFlags_AllowTabInput       :: AllowTabInput;
    ImGuiInputTextFlags_EnterReturnsTrue    :: EnterReturnsTrue;
    ImGuiInputTextFlags_EscapeClearsAll     :: EscapeClearsAll;
    ImGuiInputTextFlags_CtrlEnterForNewLine :: CtrlEnterForNewLine;

    ImGuiInputTextFlags_ReadOnly            :: ReadOnly;
    ImGuiInputTextFlags_Password            :: Password;
    ImGuiInputTextFlags_AlwaysOverwrite     :: AlwaysOverwrite;
    ImGuiInputTextFlags_AutoSelectAll       :: AutoSelectAll;
    ImGuiInputTextFlags_ParseEmptyRefVal    :: ParseEmptyRefVal;
    ImGuiInputTextFlags_DisplayEmptyRefVal  :: DisplayEmptyRefVal;
    ImGuiInputTextFlags_NoHorizontalScroll  :: NoHorizontalScroll;
    ImGuiInputTextFlags_NoUndoRedo          :: NoUndoRedo;

    ImGuiInputTextFlags_ElideLeft           :: ElideLeft;

    ImGuiInputTextFlags_CallbackCompletion  :: CallbackCompletion;
    ImGuiInputTextFlags_CallbackHistory     :: CallbackHistory;
    ImGuiInputTextFlags_CallbackAlways      :: CallbackAlways;
    ImGuiInputTextFlags_CallbackCharFilter  :: CallbackCharFilter;
    ImGuiInputTextFlags_CallbackResize      :: CallbackResize;
    ImGuiInputTextFlags_CallbackEdit        :: CallbackEdit;
}

ImGuiTreeNodeFlags_ :: enum u32 {
    None                 :: 0;
    Selected             :: 1;
    Framed               :: 2;
    AllowOverlap         :: 4;
    NoTreePushOnOpen     :: 8;
    NoAutoOpenOnLog      :: 16;
    DefaultOpen          :: 32;
    OpenOnDoubleClick    :: 64;
    OpenOnArrow          :: 128;
    Leaf                 :: 256;
    Bullet               :: 512;
    FramePadding         :: 1024;
    SpanAvailWidth       :: 2048;
    SpanFullWidth        :: 4096;
    SpanLabelWidth       :: 8192;
    SpanAllColumns       :: 16384;
    LabelSpanAllColumns  :: 32768;

    NavLeftJumpsBackHere :: 131072;
    CollapsingHeader     :: 26;

    AllowItemOverlap     :: 4;
    SpanTextWidth        :: 8192;

    ImGuiTreeNodeFlags_None                 :: None;
    ImGuiTreeNodeFlags_Selected             :: Selected;
    ImGuiTreeNodeFlags_Framed               :: Framed;
    ImGuiTreeNodeFlags_AllowOverlap         :: AllowOverlap;
    ImGuiTreeNodeFlags_NoTreePushOnOpen     :: NoTreePushOnOpen;
    ImGuiTreeNodeFlags_NoAutoOpenOnLog      :: NoAutoOpenOnLog;
    ImGuiTreeNodeFlags_DefaultOpen          :: DefaultOpen;
    ImGuiTreeNodeFlags_OpenOnDoubleClick    :: OpenOnDoubleClick;
    ImGuiTreeNodeFlags_OpenOnArrow          :: OpenOnArrow;
    ImGuiTreeNodeFlags_Leaf                 :: Leaf;
    ImGuiTreeNodeFlags_Bullet               :: Bullet;
    ImGuiTreeNodeFlags_FramePadding         :: FramePadding;
    ImGuiTreeNodeFlags_SpanAvailWidth       :: SpanAvailWidth;
    ImGuiTreeNodeFlags_SpanFullWidth        :: SpanFullWidth;
    ImGuiTreeNodeFlags_SpanLabelWidth       :: SpanLabelWidth;
    ImGuiTreeNodeFlags_SpanAllColumns       :: SpanAllColumns;
    ImGuiTreeNodeFlags_LabelSpanAllColumns  :: LabelSpanAllColumns;

    ImGuiTreeNodeFlags_NavLeftJumpsBackHere :: NavLeftJumpsBackHere;
    ImGuiTreeNodeFlags_CollapsingHeader     :: CollapsingHeader;

    ImGuiTreeNodeFlags_AllowItemOverlap     :: AllowItemOverlap;
    ImGuiTreeNodeFlags_SpanTextWidth        :: SpanTextWidth;
}

ImGuiPopupFlags_ :: enum u32 {
    None                    :: 0;
    MouseButtonLeft         :: 0;
    MouseButtonRight        :: 1;
    MouseButtonMiddle       :: 2;
    MouseButtonMask_        :: 31;
    MouseButtonDefault_     :: 1;
    NoReopen                :: 32;

    NoOpenOverExistingPopup :: 128;
    NoOpenOverItems         :: 256;
    AnyPopupId              :: 1024;
    AnyPopupLevel           :: 2048;
    AnyPopup                :: 3072;

    ImGuiPopupFlags_None                    :: None;
    ImGuiPopupFlags_MouseButtonLeft         :: MouseButtonLeft;
    ImGuiPopupFlags_MouseButtonRight        :: MouseButtonRight;
    ImGuiPopupFlags_MouseButtonMiddle       :: MouseButtonMiddle;
    ImGuiPopupFlags_MouseButtonMask_        :: MouseButtonMask_;
    ImGuiPopupFlags_MouseButtonDefault_     :: MouseButtonDefault_;
    ImGuiPopupFlags_NoReopen                :: NoReopen;

    ImGuiPopupFlags_NoOpenOverExistingPopup :: NoOpenOverExistingPopup;
    ImGuiPopupFlags_NoOpenOverItems         :: NoOpenOverItems;
    ImGuiPopupFlags_AnyPopupId              :: AnyPopupId;
    ImGuiPopupFlags_AnyPopupLevel           :: AnyPopupLevel;
    ImGuiPopupFlags_AnyPopup                :: AnyPopup;
}

ImGuiSelectableFlags_ :: enum u32 {
    None              :: 0;
    NoAutoClosePopups :: 1;
    SpanAllColumns    :: 2;
    AllowDoubleClick  :: 4;
    Disabled          :: 8;
    AllowOverlap      :: 16;
    Highlight         :: 32;

    DontClosePopups   :: 1;
    AllowItemOverlap  :: 16;

    ImGuiSelectableFlags_None              :: None;
    ImGuiSelectableFlags_NoAutoClosePopups :: NoAutoClosePopups;
    ImGuiSelectableFlags_SpanAllColumns    :: SpanAllColumns;
    ImGuiSelectableFlags_AllowDoubleClick  :: AllowDoubleClick;
    ImGuiSelectableFlags_Disabled          :: Disabled;
    ImGuiSelectableFlags_AllowOverlap      :: AllowOverlap;
    ImGuiSelectableFlags_Highlight         :: Highlight;

    ImGuiSelectableFlags_DontClosePopups   :: DontClosePopups;
    ImGuiSelectableFlags_AllowItemOverlap  :: AllowItemOverlap;
}

ImGuiComboFlags_ :: enum u32 {
    None            :: 0;
    PopupAlignLeft  :: 1;
    HeightSmall     :: 2;
    HeightRegular   :: 4;
    HeightLarge     :: 8;
    HeightLargest   :: 16;
    NoArrowButton   :: 32;
    NoPreview       :: 64;
    WidthFitPreview :: 128;
    HeightMask_     :: 30;

    ImGuiComboFlags_None            :: None;
    ImGuiComboFlags_PopupAlignLeft  :: PopupAlignLeft;
    ImGuiComboFlags_HeightSmall     :: HeightSmall;
    ImGuiComboFlags_HeightRegular   :: HeightRegular;
    ImGuiComboFlags_HeightLarge     :: HeightLarge;
    ImGuiComboFlags_HeightLargest   :: HeightLargest;
    ImGuiComboFlags_NoArrowButton   :: NoArrowButton;
    ImGuiComboFlags_NoPreview       :: NoPreview;
    ImGuiComboFlags_WidthFitPreview :: WidthFitPreview;
    ImGuiComboFlags_HeightMask_     :: HeightMask_;
}

ImGuiTabBarFlags_ :: enum u32 {
    None                         :: 0;
    Reorderable                  :: 1;
    AutoSelectNewTabs            :: 2;
    TabListPopupButton           :: 4;
    NoCloseWithMiddleMouseButton :: 8;
    NoTabListScrollingButtons    :: 16;
    NoTooltip                    :: 32;
    DrawSelectedOverline         :: 64;
    FittingPolicyResizeDown      :: 128;
    FittingPolicyScroll          :: 256;
    FittingPolicyMask_           :: 384;
    FittingPolicyDefault_        :: 128;

    ImGuiTabBarFlags_None                         :: None;
    ImGuiTabBarFlags_Reorderable                  :: Reorderable;
    ImGuiTabBarFlags_AutoSelectNewTabs            :: AutoSelectNewTabs;
    ImGuiTabBarFlags_TabListPopupButton           :: TabListPopupButton;
    ImGuiTabBarFlags_NoCloseWithMiddleMouseButton :: NoCloseWithMiddleMouseButton;
    ImGuiTabBarFlags_NoTabListScrollingButtons    :: NoTabListScrollingButtons;
    ImGuiTabBarFlags_NoTooltip                    :: NoTooltip;
    ImGuiTabBarFlags_DrawSelectedOverline         :: DrawSelectedOverline;
    ImGuiTabBarFlags_FittingPolicyResizeDown      :: FittingPolicyResizeDown;
    ImGuiTabBarFlags_FittingPolicyScroll          :: FittingPolicyScroll;
    ImGuiTabBarFlags_FittingPolicyMask_           :: FittingPolicyMask_;
    ImGuiTabBarFlags_FittingPolicyDefault_        :: FittingPolicyDefault_;
}

ImGuiTabItemFlags_ :: enum u32 {
    None                         :: 0;
    UnsavedDocument              :: 1;
    SetSelected                  :: 2;
    NoCloseWithMiddleMouseButton :: 4;
    NoPushId                     :: 8;
    NoTooltip                    :: 16;
    NoReorder                    :: 32;
    Leading                      :: 64;
    Trailing                     :: 128;
    NoAssumedClosure             :: 256;

    ImGuiTabItemFlags_None                         :: None;
    ImGuiTabItemFlags_UnsavedDocument              :: UnsavedDocument;
    ImGuiTabItemFlags_SetSelected                  :: SetSelected;
    ImGuiTabItemFlags_NoCloseWithMiddleMouseButton :: NoCloseWithMiddleMouseButton;
    ImGuiTabItemFlags_NoPushId                     :: NoPushId;
    ImGuiTabItemFlags_NoTooltip                    :: NoTooltip;
    ImGuiTabItemFlags_NoReorder                    :: NoReorder;
    ImGuiTabItemFlags_Leading                      :: Leading;
    ImGuiTabItemFlags_Trailing                     :: Trailing;
    ImGuiTabItemFlags_NoAssumedClosure             :: NoAssumedClosure;
}

ImGuiFocusedFlags_ :: enum u32 {
    None                :: 0;
    ChildWindows        :: 1;
    RootWindow          :: 2;
    AnyWindow           :: 4;
    NoPopupHierarchy    :: 8;

    RootAndChildWindows :: 3;

    ImGuiFocusedFlags_None                :: None;
    ImGuiFocusedFlags_ChildWindows        :: ChildWindows;
    ImGuiFocusedFlags_RootWindow          :: RootWindow;
    ImGuiFocusedFlags_AnyWindow           :: AnyWindow;
    ImGuiFocusedFlags_NoPopupHierarchy    :: NoPopupHierarchy;

    ImGuiFocusedFlags_RootAndChildWindows :: RootAndChildWindows;
}

ImGuiHoveredFlags_ :: enum u32 {
    None                         :: 0;
    ChildWindows                 :: 1;
    RootWindow                   :: 2;
    AnyWindow                    :: 4;
    NoPopupHierarchy             :: 8;

    AllowWhenBlockedByPopup      :: 32;

    AllowWhenBlockedByActiveItem :: 128;
    AllowWhenOverlappedByItem    :: 256;
    AllowWhenOverlappedByWindow  :: 512;
    AllowWhenDisabled            :: 1024;
    NoNavOverride                :: 2048;
    AllowWhenOverlapped          :: 768;
    RectOnly                     :: 928;
    RootAndChildWindows          :: 3;

    ForTooltip                   :: 4096;

    Stationary                   :: 8192;
    DelayNone                    :: 16384;
    DelayShort                   :: 32768;
    DelayNormal                  :: 65536;
    NoSharedDelay                :: 131072;

    ImGuiHoveredFlags_None                         :: None;
    ImGuiHoveredFlags_ChildWindows                 :: ChildWindows;
    ImGuiHoveredFlags_RootWindow                   :: RootWindow;
    ImGuiHoveredFlags_AnyWindow                    :: AnyWindow;
    ImGuiHoveredFlags_NoPopupHierarchy             :: NoPopupHierarchy;

    ImGuiHoveredFlags_AllowWhenBlockedByPopup      :: AllowWhenBlockedByPopup;

    ImGuiHoveredFlags_AllowWhenBlockedByActiveItem :: AllowWhenBlockedByActiveItem;
    ImGuiHoveredFlags_AllowWhenOverlappedByItem    :: AllowWhenOverlappedByItem;
    ImGuiHoveredFlags_AllowWhenOverlappedByWindow  :: AllowWhenOverlappedByWindow;
    ImGuiHoveredFlags_AllowWhenDisabled            :: AllowWhenDisabled;
    ImGuiHoveredFlags_NoNavOverride                :: NoNavOverride;
    ImGuiHoveredFlags_AllowWhenOverlapped          :: AllowWhenOverlapped;
    ImGuiHoveredFlags_RectOnly                     :: RectOnly;
    ImGuiHoveredFlags_RootAndChildWindows          :: RootAndChildWindows;

    ImGuiHoveredFlags_ForTooltip                   :: ForTooltip;

    ImGuiHoveredFlags_Stationary                   :: Stationary;
    ImGuiHoveredFlags_DelayNone                    :: DelayNone;
    ImGuiHoveredFlags_DelayShort                   :: DelayShort;
    ImGuiHoveredFlags_DelayNormal                  :: DelayNormal;
    ImGuiHoveredFlags_NoSharedDelay                :: NoSharedDelay;
}

ImGuiDragDropFlags_ :: enum u32 {
    None                     :: 0;

    SourceNoPreviewTooltip   :: 1;
    SourceNoDisableHover     :: 2;
    SourceNoHoldToOpenOthers :: 4;
    SourceAllowNullID        :: 8;
    SourceExtern             :: 16;
    PayloadAutoExpire        :: 32;
    PayloadNoCrossContext    :: 64;
    PayloadNoCrossProcess    :: 128;

    AcceptBeforeDelivery     :: 1024;
    AcceptNoDrawDefaultRect  :: 2048;
    AcceptNoPreviewTooltip   :: 4096;
    AcceptPeekOnly           :: 3072;

    SourceAutoExpirePayload  :: 32;

    ImGuiDragDropFlags_None                     :: None;

    ImGuiDragDropFlags_SourceNoPreviewTooltip   :: SourceNoPreviewTooltip;
    ImGuiDragDropFlags_SourceNoDisableHover     :: SourceNoDisableHover;
    ImGuiDragDropFlags_SourceNoHoldToOpenOthers :: SourceNoHoldToOpenOthers;
    ImGuiDragDropFlags_SourceAllowNullID        :: SourceAllowNullID;
    ImGuiDragDropFlags_SourceExtern             :: SourceExtern;
    ImGuiDragDropFlags_PayloadAutoExpire        :: PayloadAutoExpire;
    ImGuiDragDropFlags_PayloadNoCrossContext    :: PayloadNoCrossContext;
    ImGuiDragDropFlags_PayloadNoCrossProcess    :: PayloadNoCrossProcess;

    ImGuiDragDropFlags_AcceptBeforeDelivery     :: AcceptBeforeDelivery;
    ImGuiDragDropFlags_AcceptNoDrawDefaultRect  :: AcceptNoDrawDefaultRect;
    ImGuiDragDropFlags_AcceptNoPreviewTooltip   :: AcceptNoPreviewTooltip;
    ImGuiDragDropFlags_AcceptPeekOnly           :: AcceptPeekOnly;

    ImGuiDragDropFlags_SourceAutoExpirePayload  :: SourceAutoExpirePayload;
}

ImGuiDataType_ :: enum u32 {
    S8     :: 0;
    U8     :: 1;
    S16    :: 2;
    U16    :: 3;
    S32    :: 4;
    U32    :: 5;
    S64    :: 6;
    U64    :: 7;
    Float  :: 8;
    Double :: 9;
    Bool   :: 10;
    String :: 11;
    COUNT  :: 12;

    ImGuiDataType_S8     :: S8;
    ImGuiDataType_U8     :: U8;
    ImGuiDataType_S16    :: S16;
    ImGuiDataType_U16    :: U16;
    ImGuiDataType_S32    :: S32;
    ImGuiDataType_U32    :: U32;
    ImGuiDataType_S64    :: S64;
    ImGuiDataType_U64    :: U64;
    ImGuiDataType_Float  :: Float;
    ImGuiDataType_Double :: Double;
    ImGuiDataType_Bool   :: Bool;
    ImGuiDataType_String :: String;
    ImGuiDataType_COUNT  :: COUNT;
}

ImGuiDir_None :: -1;
ImGuiDir_Left :: 0;
ImGuiDir_Right :: 1;
ImGuiDir_Up :: 2;
ImGuiDir_Down :: 3;
ImGuiDir_COUNT :: 4;

ImGuiSortDirection_None :: 0;
ImGuiSortDirection_Ascending :: 1;
ImGuiSortDirection_Descending :: 2;

ImGuiKey_None :: 0;
ImGuiKey_NamedKey_BEGIN :: 512;

ImGuiKey_Tab :: 512;
ImGuiKey_LeftArrow :: 513;
ImGuiKey_RightArrow :: 514;
ImGuiKey_UpArrow :: 515;
ImGuiKey_DownArrow :: 516;
ImGuiKey_PageUp :: 517;
ImGuiKey_PageDown :: 518;
ImGuiKey_Home :: 519;
ImGuiKey_End :: 520;
ImGuiKey_Insert :: 521;
ImGuiKey_Delete :: 522;
ImGuiKey_Backspace :: 523;
ImGuiKey_Space :: 524;
ImGuiKey_Enter :: 525;
ImGuiKey_Escape :: 526;
ImGuiKey_LeftCtrl :: 527;
ImGuiKey_LeftShift :: 528;
ImGuiKey_LeftAlt :: 529;
ImGuiKey_LeftSuper :: 530;
ImGuiKey_RightCtrl :: 531;
ImGuiKey_RightShift :: 532;
ImGuiKey_RightAlt :: 533;
ImGuiKey_RightSuper :: 534;
ImGuiKey_Menu :: 535;
ImGuiKey_0 :: 536;
ImGuiKey_1 :: 537;
ImGuiKey_2 :: 538;
ImGuiKey_3 :: 539;
ImGuiKey_4 :: 540;
ImGuiKey_5 :: 541;
ImGuiKey_6 :: 542;
ImGuiKey_7 :: 543;
ImGuiKey_8 :: 544;
ImGuiKey_9 :: 545;
ImGuiKey_A :: 546;
ImGuiKey_B :: 547;
ImGuiKey_C :: 548;
ImGuiKey_D :: 549;
ImGuiKey_E :: 550;
ImGuiKey_F :: 551;
ImGuiKey_G :: 552;
ImGuiKey_H :: 553;
ImGuiKey_I :: 554;
ImGuiKey_J :: 555;
ImGuiKey_K :: 556;
ImGuiKey_L :: 557;
ImGuiKey_M :: 558;
ImGuiKey_N :: 559;
ImGuiKey_O :: 560;
ImGuiKey_P :: 561;
ImGuiKey_Q :: 562;
ImGuiKey_R :: 563;
ImGuiKey_S :: 564;
ImGuiKey_T :: 565;
ImGuiKey_U :: 566;
ImGuiKey_V :: 567;
ImGuiKey_W :: 568;
ImGuiKey_X :: 569;
ImGuiKey_Y :: 570;
ImGuiKey_Z :: 571;
ImGuiKey_F1 :: 572;
ImGuiKey_F2 :: 573;
ImGuiKey_F3 :: 574;
ImGuiKey_F4 :: 575;
ImGuiKey_F5 :: 576;
ImGuiKey_F6 :: 577;
ImGuiKey_F7 :: 578;
ImGuiKey_F8 :: 579;
ImGuiKey_F9 :: 580;
ImGuiKey_F10 :: 581;
ImGuiKey_F11 :: 582;
ImGuiKey_F12 :: 583;
ImGuiKey_F13 :: 584;
ImGuiKey_F14 :: 585;
ImGuiKey_F15 :: 586;
ImGuiKey_F16 :: 587;
ImGuiKey_F17 :: 588;
ImGuiKey_F18 :: 589;
ImGuiKey_F19 :: 590;
ImGuiKey_F20 :: 591;
ImGuiKey_F21 :: 592;
ImGuiKey_F22 :: 593;
ImGuiKey_F23 :: 594;
ImGuiKey_F24 :: 595;
ImGuiKey_Apostrophe :: 596;
ImGuiKey_Comma :: 597;
ImGuiKey_Minus :: 598;
ImGuiKey_Period :: 599;
ImGuiKey_Slash :: 600;
ImGuiKey_Semicolon :: 601;
ImGuiKey_Equal :: 602;
ImGuiKey_LeftBracket :: 603;
ImGuiKey_Backslash :: 604;
ImGuiKey_RightBracket :: 605;
ImGuiKey_GraveAccent :: 606;
ImGuiKey_CapsLock :: 607;
ImGuiKey_ScrollLock :: 608;
ImGuiKey_NumLock :: 609;
ImGuiKey_PrintScreen :: 610;
ImGuiKey_Pause :: 611;
ImGuiKey_Keypad0 :: 612;
ImGuiKey_Keypad1 :: 613;
ImGuiKey_Keypad2 :: 614;
ImGuiKey_Keypad3 :: 615;
ImGuiKey_Keypad4 :: 616;
ImGuiKey_Keypad5 :: 617;
ImGuiKey_Keypad6 :: 618;
ImGuiKey_Keypad7 :: 619;
ImGuiKey_Keypad8 :: 620;
ImGuiKey_Keypad9 :: 621;
ImGuiKey_KeypadDecimal :: 622;
ImGuiKey_KeypadDivide :: 623;
ImGuiKey_KeypadMultiply :: 624;
ImGuiKey_KeypadSubtract :: 625;
ImGuiKey_KeypadAdd :: 626;
ImGuiKey_KeypadEnter :: 627;
ImGuiKey_KeypadEqual :: 628;
ImGuiKey_AppBack :: 629;
ImGuiKey_AppForward :: 630;
ImGuiKey_Oem102 :: 631;

ImGuiKey_GamepadStart :: 632;
ImGuiKey_GamepadBack :: 633;
ImGuiKey_GamepadFaceLeft :: 634;
ImGuiKey_GamepadFaceRight :: 635;
ImGuiKey_GamepadFaceUp :: 636;
ImGuiKey_GamepadFaceDown :: 637;
ImGuiKey_GamepadDpadLeft :: 638;
ImGuiKey_GamepadDpadRight :: 639;
ImGuiKey_GamepadDpadUp :: 640;
ImGuiKey_GamepadDpadDown :: 641;
ImGuiKey_GamepadL1 :: 642;
ImGuiKey_GamepadR1 :: 643;
ImGuiKey_GamepadL2 :: 644;
ImGuiKey_GamepadR2 :: 645;
ImGuiKey_GamepadL3 :: 646;
ImGuiKey_GamepadR3 :: 647;
ImGuiKey_GamepadLStickLeft :: 648;
ImGuiKey_GamepadLStickRight :: 649;
ImGuiKey_GamepadLStickUp :: 650;
ImGuiKey_GamepadLStickDown :: 651;
ImGuiKey_GamepadRStickLeft :: 652;
ImGuiKey_GamepadRStickRight :: 653;
ImGuiKey_GamepadRStickUp :: 654;
ImGuiKey_GamepadRStickDown :: 655;

ImGuiKey_MouseLeft :: 656;
ImGuiKey_MouseRight :: 657;
ImGuiKey_MouseMiddle :: 658;
ImGuiKey_MouseX1 :: 659;
ImGuiKey_MouseX2 :: 660;
ImGuiKey_MouseWheelX :: 661;
ImGuiKey_MouseWheelY :: 662;

ImGuiKey_ReservedForModCtrl :: 663;
ImGuiKey_ReservedForModShift :: 664;
ImGuiKey_ReservedForModAlt :: 665;
ImGuiKey_ReservedForModSuper :: 666;
ImGuiKey_NamedKey_END :: 667;

ImGuiMod_None :: 0;
ImGuiMod_Ctrl :: 4096;
ImGuiMod_Shift :: 8192;
ImGuiMod_Alt :: 16384;
ImGuiMod_Super :: 32768;
ImGuiMod_Mask_ :: 61440;

ImGuiKey_NamedKey_COUNT :: 155;

ImGuiKey_COUNT :: 667;
ImGuiMod_Shortcut :: 4096;
ImGuiKey_ModCtrl :: 4096;
ImGuiKey_ModShift :: 8192;
ImGuiKey_ModAlt :: 16384;
ImGuiKey_ModSuper :: 32768;

ImGuiInputFlags_ :: enum u32 {
    None                 :: 0;
    Repeat               :: 1;

    RouteActive          :: 1024;
    RouteFocused         :: 2048;
    RouteGlobal          :: 4096;
    RouteAlways          :: 8192;

    RouteOverFocused     :: 16384;
    RouteOverActive      :: 32768;
    RouteUnlessBgFocused :: 65536;
    RouteFromRootWindow  :: 131072;

    Tooltip              :: 262144;

    ImGuiInputFlags_None                 :: None;
    ImGuiInputFlags_Repeat               :: Repeat;

    ImGuiInputFlags_RouteActive          :: RouteActive;
    ImGuiInputFlags_RouteFocused         :: RouteFocused;
    ImGuiInputFlags_RouteGlobal          :: RouteGlobal;
    ImGuiInputFlags_RouteAlways          :: RouteAlways;

    ImGuiInputFlags_RouteOverFocused     :: RouteOverFocused;
    ImGuiInputFlags_RouteOverActive      :: RouteOverActive;
    ImGuiInputFlags_RouteUnlessBgFocused :: RouteUnlessBgFocused;
    ImGuiInputFlags_RouteFromRootWindow  :: RouteFromRootWindow;

    ImGuiInputFlags_Tooltip              :: Tooltip;
}

ImGuiConfigFlags_ :: enum u32 {
    None                 :: 0;
    NavEnableKeyboard    :: 1;
    NavEnableGamepad     :: 2;
    NoMouse              :: 16;
    NoMouseCursorChange  :: 32;
    NoKeyboard           :: 64;

    IsSRGB               :: 1048576;
    IsTouchScreen        :: 2097152;

    NavEnableSetMousePos :: 4;
    NavNoCaptureKeyboard :: 8;

    ImGuiConfigFlags_None                 :: None;
    ImGuiConfigFlags_NavEnableKeyboard    :: NavEnableKeyboard;
    ImGuiConfigFlags_NavEnableGamepad     :: NavEnableGamepad;
    ImGuiConfigFlags_NoMouse              :: NoMouse;
    ImGuiConfigFlags_NoMouseCursorChange  :: NoMouseCursorChange;
    ImGuiConfigFlags_NoKeyboard           :: NoKeyboard;

    ImGuiConfigFlags_IsSRGB               :: IsSRGB;
    ImGuiConfigFlags_IsTouchScreen        :: IsTouchScreen;

    ImGuiConfigFlags_NavEnableSetMousePos :: NavEnableSetMousePos;
    ImGuiConfigFlags_NavNoCaptureKeyboard :: NavNoCaptureKeyboard;
}

ImGuiBackendFlags_ :: enum u32 {
    None                 :: 0;
    HasGamepad           :: 1;
    HasMouseCursors      :: 2;
    HasSetMousePos       :: 4;
    RendererHasVtxOffset :: 8;

    ImGuiBackendFlags_None                 :: None;
    ImGuiBackendFlags_HasGamepad           :: HasGamepad;
    ImGuiBackendFlags_HasMouseCursors      :: HasMouseCursors;
    ImGuiBackendFlags_HasSetMousePos       :: HasSetMousePos;
    ImGuiBackendFlags_RendererHasVtxOffset :: RendererHasVtxOffset;
}

ImGuiCol_ :: enum u32 {
    Text                      :: 0;
    TextDisabled              :: 1;
    WindowBg                  :: 2;
    ChildBg                   :: 3;
    PopupBg                   :: 4;
    Border                    :: 5;
    BorderShadow              :: 6;
    FrameBg                   :: 7;
    FrameBgHovered            :: 8;
    FrameBgActive             :: 9;
    TitleBg                   :: 10;
    TitleBgActive             :: 11;
    TitleBgCollapsed          :: 12;
    MenuBarBg                 :: 13;
    ScrollbarBg               :: 14;
    ScrollbarGrab             :: 15;
    ScrollbarGrabHovered      :: 16;
    ScrollbarGrabActive       :: 17;
    CheckMark                 :: 18;
    SliderGrab                :: 19;
    SliderGrabActive          :: 20;
    Button                    :: 21;
    ButtonHovered             :: 22;
    ButtonActive              :: 23;
    Header                    :: 24;
    HeaderHovered             :: 25;
    HeaderActive              :: 26;
    Separator                 :: 27;
    SeparatorHovered          :: 28;
    SeparatorActive           :: 29;
    ResizeGrip                :: 30;
    ResizeGripHovered         :: 31;
    ResizeGripActive          :: 32;
    TabHovered                :: 33;
    Tab                       :: 34;
    TabSelected               :: 35;
    TabSelectedOverline       :: 36;
    TabDimmed                 :: 37;
    TabDimmedSelected         :: 38;
    TabDimmedSelectedOverline :: 39;
    PlotLines                 :: 40;
    PlotLinesHovered          :: 41;
    PlotHistogram             :: 42;
    PlotHistogramHovered      :: 43;
    TableHeaderBg             :: 44;
    TableBorderStrong         :: 45;
    TableBorderLight          :: 46;
    TableRowBg                :: 47;
    TableRowBgAlt             :: 48;
    TextLink                  :: 49;
    TextSelectedBg            :: 50;
    DragDropTarget            :: 51;
    NavCursor                 :: 52;
    NavWindowingHighlight     :: 53;
    NavWindowingDimBg         :: 54;
    ModalWindowDimBg          :: 55;
    COUNT                     :: 56;

    TabActive                 :: 35;
    TabUnfocused              :: 37;
    TabUnfocusedActive        :: 38;
    NavHighlight              :: 52;

    ImGuiCol_Text                      :: Text;
    ImGuiCol_TextDisabled              :: TextDisabled;
    ImGuiCol_WindowBg                  :: WindowBg;
    ImGuiCol_ChildBg                   :: ChildBg;
    ImGuiCol_PopupBg                   :: PopupBg;
    ImGuiCol_Border                    :: Border;
    ImGuiCol_BorderShadow              :: BorderShadow;
    ImGuiCol_FrameBg                   :: FrameBg;
    ImGuiCol_FrameBgHovered            :: FrameBgHovered;
    ImGuiCol_FrameBgActive             :: FrameBgActive;
    ImGuiCol_TitleBg                   :: TitleBg;
    ImGuiCol_TitleBgActive             :: TitleBgActive;
    ImGuiCol_TitleBgCollapsed          :: TitleBgCollapsed;
    ImGuiCol_MenuBarBg                 :: MenuBarBg;
    ImGuiCol_ScrollbarBg               :: ScrollbarBg;
    ImGuiCol_ScrollbarGrab             :: ScrollbarGrab;
    ImGuiCol_ScrollbarGrabHovered      :: ScrollbarGrabHovered;
    ImGuiCol_ScrollbarGrabActive       :: ScrollbarGrabActive;
    ImGuiCol_CheckMark                 :: CheckMark;
    ImGuiCol_SliderGrab                :: SliderGrab;
    ImGuiCol_SliderGrabActive          :: SliderGrabActive;
    ImGuiCol_Button                    :: Button;
    ImGuiCol_ButtonHovered             :: ButtonHovered;
    ImGuiCol_ButtonActive              :: ButtonActive;
    ImGuiCol_Header                    :: Header;
    ImGuiCol_HeaderHovered             :: HeaderHovered;
    ImGuiCol_HeaderActive              :: HeaderActive;
    ImGuiCol_Separator                 :: Separator;
    ImGuiCol_SeparatorHovered          :: SeparatorHovered;
    ImGuiCol_SeparatorActive           :: SeparatorActive;
    ImGuiCol_ResizeGrip                :: ResizeGrip;
    ImGuiCol_ResizeGripHovered         :: ResizeGripHovered;
    ImGuiCol_ResizeGripActive          :: ResizeGripActive;
    ImGuiCol_TabHovered                :: TabHovered;
    ImGuiCol_Tab                       :: Tab;
    ImGuiCol_TabSelected               :: TabSelected;
    ImGuiCol_TabSelectedOverline       :: TabSelectedOverline;
    ImGuiCol_TabDimmed                 :: TabDimmed;
    ImGuiCol_TabDimmedSelected         :: TabDimmedSelected;
    ImGuiCol_TabDimmedSelectedOverline :: TabDimmedSelectedOverline;
    ImGuiCol_PlotLines                 :: PlotLines;
    ImGuiCol_PlotLinesHovered          :: PlotLinesHovered;
    ImGuiCol_PlotHistogram             :: PlotHistogram;
    ImGuiCol_PlotHistogramHovered      :: PlotHistogramHovered;
    ImGuiCol_TableHeaderBg             :: TableHeaderBg;
    ImGuiCol_TableBorderStrong         :: TableBorderStrong;
    ImGuiCol_TableBorderLight          :: TableBorderLight;
    ImGuiCol_TableRowBg                :: TableRowBg;
    ImGuiCol_TableRowBgAlt             :: TableRowBgAlt;
    ImGuiCol_TextLink                  :: TextLink;
    ImGuiCol_TextSelectedBg            :: TextSelectedBg;
    ImGuiCol_DragDropTarget            :: DragDropTarget;
    ImGuiCol_NavCursor                 :: NavCursor;
    ImGuiCol_NavWindowingHighlight     :: NavWindowingHighlight;
    ImGuiCol_NavWindowingDimBg         :: NavWindowingDimBg;
    ImGuiCol_ModalWindowDimBg          :: ModalWindowDimBg;
    ImGuiCol_COUNT                     :: COUNT;

    ImGuiCol_TabActive                 :: TabActive;
    ImGuiCol_TabUnfocused              :: TabUnfocused;
    ImGuiCol_TabUnfocusedActive        :: TabUnfocusedActive;
    ImGuiCol_NavHighlight              :: NavHighlight;
}

ImGuiStyleVar_ :: enum u32 {
    Alpha                       :: 0;
    DisabledAlpha               :: 1;
    WindowPadding               :: 2;
    WindowRounding              :: 3;
    WindowBorderSize            :: 4;
    WindowMinSize               :: 5;
    WindowTitleAlign            :: 6;
    ChildRounding               :: 7;
    ChildBorderSize             :: 8;
    PopupRounding               :: 9;
    PopupBorderSize             :: 10;
    FramePadding                :: 11;
    FrameRounding               :: 12;
    FrameBorderSize             :: 13;
    ItemSpacing                 :: 14;
    ItemInnerSpacing            :: 15;
    IndentSpacing               :: 16;
    CellPadding                 :: 17;
    ScrollbarSize               :: 18;
    ScrollbarRounding           :: 19;
    GrabMinSize                 :: 20;
    GrabRounding                :: 21;
    ImageBorderSize             :: 22;
    TabRounding                 :: 23;
    TabBorderSize               :: 24;
    TabBarBorderSize            :: 25;
    TabBarOverlineSize          :: 26;
    TableAngledHeadersAngle     :: 27;
    TableAngledHeadersTextAlign :: 28;
    ButtonTextAlign             :: 29;
    SelectableTextAlign         :: 30;
    SeparatorTextBorderSize     :: 31;
    SeparatorTextAlign          :: 32;
    SeparatorTextPadding        :: 33;
    COUNT                       :: 34;

    ImGuiStyleVar_Alpha                       :: Alpha;
    ImGuiStyleVar_DisabledAlpha               :: DisabledAlpha;
    ImGuiStyleVar_WindowPadding               :: WindowPadding;
    ImGuiStyleVar_WindowRounding              :: WindowRounding;
    ImGuiStyleVar_WindowBorderSize            :: WindowBorderSize;
    ImGuiStyleVar_WindowMinSize               :: WindowMinSize;
    ImGuiStyleVar_WindowTitleAlign            :: WindowTitleAlign;
    ImGuiStyleVar_ChildRounding               :: ChildRounding;
    ImGuiStyleVar_ChildBorderSize             :: ChildBorderSize;
    ImGuiStyleVar_PopupRounding               :: PopupRounding;
    ImGuiStyleVar_PopupBorderSize             :: PopupBorderSize;
    ImGuiStyleVar_FramePadding                :: FramePadding;
    ImGuiStyleVar_FrameRounding               :: FrameRounding;
    ImGuiStyleVar_FrameBorderSize             :: FrameBorderSize;
    ImGuiStyleVar_ItemSpacing                 :: ItemSpacing;
    ImGuiStyleVar_ItemInnerSpacing            :: ItemInnerSpacing;
    ImGuiStyleVar_IndentSpacing               :: IndentSpacing;
    ImGuiStyleVar_CellPadding                 :: CellPadding;
    ImGuiStyleVar_ScrollbarSize               :: ScrollbarSize;
    ImGuiStyleVar_ScrollbarRounding           :: ScrollbarRounding;
    ImGuiStyleVar_GrabMinSize                 :: GrabMinSize;
    ImGuiStyleVar_GrabRounding                :: GrabRounding;
    ImGuiStyleVar_ImageBorderSize             :: ImageBorderSize;
    ImGuiStyleVar_TabRounding                 :: TabRounding;
    ImGuiStyleVar_TabBorderSize               :: TabBorderSize;
    ImGuiStyleVar_TabBarBorderSize            :: TabBarBorderSize;
    ImGuiStyleVar_TabBarOverlineSize          :: TabBarOverlineSize;
    ImGuiStyleVar_TableAngledHeadersAngle     :: TableAngledHeadersAngle;
    ImGuiStyleVar_TableAngledHeadersTextAlign :: TableAngledHeadersTextAlign;
    ImGuiStyleVar_ButtonTextAlign             :: ButtonTextAlign;
    ImGuiStyleVar_SelectableTextAlign         :: SelectableTextAlign;
    ImGuiStyleVar_SeparatorTextBorderSize     :: SeparatorTextBorderSize;
    ImGuiStyleVar_SeparatorTextAlign          :: SeparatorTextAlign;
    ImGuiStyleVar_SeparatorTextPadding        :: SeparatorTextPadding;
    ImGuiStyleVar_COUNT                       :: COUNT;
}

ImGuiButtonFlags_ :: enum u32 {
    None              :: 0;
    MouseButtonLeft   :: 1;
    MouseButtonRight  :: 2;
    MouseButtonMiddle :: 4;
    MouseButtonMask_  :: 7;
    EnableNav         :: 8;

    ImGuiButtonFlags_None              :: None;
    ImGuiButtonFlags_MouseButtonLeft   :: MouseButtonLeft;
    ImGuiButtonFlags_MouseButtonRight  :: MouseButtonRight;
    ImGuiButtonFlags_MouseButtonMiddle :: MouseButtonMiddle;
    ImGuiButtonFlags_MouseButtonMask_  :: MouseButtonMask_;
    ImGuiButtonFlags_EnableNav         :: EnableNav;
}

ImGuiColorEditFlags_ :: enum u32 {
    None             :: 0;
    NoAlpha          :: 2;
    NoPicker         :: 4;
    NoOptions        :: 8;
    NoSmallPreview   :: 16;
    NoInputs         :: 32;
    NoTooltip        :: 64;
    NoLabel          :: 128;
    NoSidePreview    :: 256;
    NoDragDrop       :: 512;
    NoBorder         :: 1024;

    AlphaOpaque      :: 2048;
    AlphaNoBg        :: 4096;
    AlphaPreviewHalf :: 8192;

    AlphaBar         :: 65536;
    HDR              :: 524288;
    DisplayRGB       :: 1048576;
    DisplayHSV       :: 2097152;
    DisplayHex       :: 4194304;
    Uint8            :: 8388608;
    Float            :: 16777216;
    PickerHueBar     :: 33554432;
    PickerHueWheel   :: 67108864;
    InputRGB         :: 134217728;
    InputHSV         :: 268435456;

    DefaultOptions_  :: 177209344;

    AlphaMask_       :: 14338;
    DisplayMask_     :: 7340032;
    DataTypeMask_    :: 25165824;
    PickerMask_      :: 100663296;
    InputMask_       :: 402653184;

    AlphaPreview     :: 0;

    ImGuiColorEditFlags_None             :: None;
    ImGuiColorEditFlags_NoAlpha          :: NoAlpha;
    ImGuiColorEditFlags_NoPicker         :: NoPicker;
    ImGuiColorEditFlags_NoOptions        :: NoOptions;
    ImGuiColorEditFlags_NoSmallPreview   :: NoSmallPreview;
    ImGuiColorEditFlags_NoInputs         :: NoInputs;
    ImGuiColorEditFlags_NoTooltip        :: NoTooltip;
    ImGuiColorEditFlags_NoLabel          :: NoLabel;
    ImGuiColorEditFlags_NoSidePreview    :: NoSidePreview;
    ImGuiColorEditFlags_NoDragDrop       :: NoDragDrop;
    ImGuiColorEditFlags_NoBorder         :: NoBorder;

    ImGuiColorEditFlags_AlphaOpaque      :: AlphaOpaque;
    ImGuiColorEditFlags_AlphaNoBg        :: AlphaNoBg;
    ImGuiColorEditFlags_AlphaPreviewHalf :: AlphaPreviewHalf;

    ImGuiColorEditFlags_AlphaBar         :: AlphaBar;
    ImGuiColorEditFlags_HDR              :: HDR;
    ImGuiColorEditFlags_DisplayRGB       :: DisplayRGB;
    ImGuiColorEditFlags_DisplayHSV       :: DisplayHSV;
    ImGuiColorEditFlags_DisplayHex       :: DisplayHex;
    ImGuiColorEditFlags_Uint8            :: Uint8;
    ImGuiColorEditFlags_Float            :: Float;
    ImGuiColorEditFlags_PickerHueBar     :: PickerHueBar;
    ImGuiColorEditFlags_PickerHueWheel   :: PickerHueWheel;
    ImGuiColorEditFlags_InputRGB         :: InputRGB;
    ImGuiColorEditFlags_InputHSV         :: InputHSV;

    ImGuiColorEditFlags_DefaultOptions_  :: DefaultOptions_;

    ImGuiColorEditFlags_AlphaMask_       :: AlphaMask_;
    ImGuiColorEditFlags_DisplayMask_     :: DisplayMask_;
    ImGuiColorEditFlags_DataTypeMask_    :: DataTypeMask_;
    ImGuiColorEditFlags_PickerMask_      :: PickerMask_;
    ImGuiColorEditFlags_InputMask_       :: InputMask_;

    ImGuiColorEditFlags_AlphaPreview     :: AlphaPreview;
}

ImGuiSliderFlags_ :: enum u32 {
    None            :: 0;
    Logarithmic     :: 32;
    NoRoundToFormat :: 64;
    NoInput         :: 128;
    WrapAround      :: 256;
    ClampOnInput    :: 512;
    ClampZeroRange  :: 1024;
    NoSpeedTweaks   :: 2048;
    AlwaysClamp     :: 1536;
    InvalidMask_    :: 1879048207;

    ImGuiSliderFlags_None            :: None;
    ImGuiSliderFlags_Logarithmic     :: Logarithmic;
    ImGuiSliderFlags_NoRoundToFormat :: NoRoundToFormat;
    ImGuiSliderFlags_NoInput         :: NoInput;
    ImGuiSliderFlags_WrapAround      :: WrapAround;
    ImGuiSliderFlags_ClampOnInput    :: ClampOnInput;
    ImGuiSliderFlags_ClampZeroRange  :: ClampZeroRange;
    ImGuiSliderFlags_NoSpeedTweaks   :: NoSpeedTweaks;
    ImGuiSliderFlags_AlwaysClamp     :: AlwaysClamp;
    ImGuiSliderFlags_InvalidMask_    :: InvalidMask_;
}

ImGuiMouseButton_ :: enum u32 {
    Left   :: 0;
    Right  :: 1;
    Middle :: 2;
    COUNT  :: 5;

    ImGuiMouseButton_Left   :: Left;
    ImGuiMouseButton_Right  :: Right;
    ImGuiMouseButton_Middle :: Middle;
    ImGuiMouseButton_COUNT  :: COUNT;
}

ImGuiMouseCursor_ :: enum s32 {
    None       :: -1;
    Arrow      :: 0;
    TextInput  :: 1;
    ResizeAll  :: 2;
    ResizeNS   :: 3;
    ResizeEW   :: 4;
    ResizeNESW :: 5;
    ResizeNWSE :: 6;
    Hand       :: 7;
    Wait       :: 8;
    Progress   :: 9;
    NotAllowed :: 10;
    COUNT      :: 11;

    ImGuiMouseCursor_None       :: None;
    ImGuiMouseCursor_Arrow      :: Arrow;
    ImGuiMouseCursor_TextInput  :: TextInput;
    ImGuiMouseCursor_ResizeAll  :: ResizeAll;
    ImGuiMouseCursor_ResizeNS   :: ResizeNS;
    ImGuiMouseCursor_ResizeEW   :: ResizeEW;
    ImGuiMouseCursor_ResizeNESW :: ResizeNESW;
    ImGuiMouseCursor_ResizeNWSE :: ResizeNWSE;
    ImGuiMouseCursor_Hand       :: Hand;
    ImGuiMouseCursor_Wait       :: Wait;
    ImGuiMouseCursor_Progress   :: Progress;
    ImGuiMouseCursor_NotAllowed :: NotAllowed;
    ImGuiMouseCursor_COUNT      :: COUNT;
}

ImGuiMouseSource_Mouse :: 0;
ImGuiMouseSource_TouchScreen :: 1;
ImGuiMouseSource_Pen :: 2;
ImGuiMouseSource_COUNT :: 3;

ImGuiCond_ :: enum u32 {
    None         :: 0;
    Always       :: 1;
    Once         :: 2;
    FirstUseEver :: 4;
    Appearing    :: 8;

    ImGuiCond_None         :: None;
    ImGuiCond_Always       :: Always;
    ImGuiCond_Once         :: Once;
    ImGuiCond_FirstUseEver :: FirstUseEver;
    ImGuiCond_Appearing    :: Appearing;
}

ImGuiTableFlags_ :: enum u32 {
    None                       :: 0;
    Resizable                  :: 1;
    Reorderable                :: 2;
    Hideable                   :: 4;
    Sortable                   :: 8;
    NoSavedSettings            :: 16;
    ContextMenuInBody          :: 32;

    RowBg                      :: 64;
    BordersInnerH              :: 128;
    BordersOuterH              :: 256;
    BordersInnerV              :: 512;
    BordersOuterV              :: 1024;
    BordersH                   :: 384;
    BordersV                   :: 1536;
    BordersInner               :: 640;
    BordersOuter               :: 1280;
    Borders                    :: 1920;
    NoBordersInBody            :: 2048;
    NoBordersInBodyUntilResize :: 4096;

    SizingFixedFit             :: 8192;
    SizingFixedSame            :: 16384;
    SizingStretchProp          :: 24576;
    SizingStretchSame          :: 32768;

    NoHostExtendX              :: 65536;
    NoHostExtendY              :: 131072;
    NoKeepColumnsVisible       :: 262144;
    PreciseWidths              :: 524288;

    NoClip                     :: 1048576;

    PadOuterX                  :: 2097152;
    NoPadOuterX                :: 4194304;
    NoPadInnerX                :: 8388608;

    ScrollX                    :: 16777216;
    ScrollY                    :: 33554432;

    SortMulti                  :: 67108864;
    SortTristate               :: 134217728;

    HighlightHoveredColumn     :: 268435456;

    SizingMask_                :: 57344;

    ImGuiTableFlags_None                       :: None;
    ImGuiTableFlags_Resizable                  :: Resizable;
    ImGuiTableFlags_Reorderable                :: Reorderable;
    ImGuiTableFlags_Hideable                   :: Hideable;
    ImGuiTableFlags_Sortable                   :: Sortable;
    ImGuiTableFlags_NoSavedSettings            :: NoSavedSettings;
    ImGuiTableFlags_ContextMenuInBody          :: ContextMenuInBody;

    ImGuiTableFlags_RowBg                      :: RowBg;
    ImGuiTableFlags_BordersInnerH              :: BordersInnerH;
    ImGuiTableFlags_BordersOuterH              :: BordersOuterH;
    ImGuiTableFlags_BordersInnerV              :: BordersInnerV;
    ImGuiTableFlags_BordersOuterV              :: BordersOuterV;
    ImGuiTableFlags_BordersH                   :: BordersH;
    ImGuiTableFlags_BordersV                   :: BordersV;
    ImGuiTableFlags_BordersInner               :: BordersInner;
    ImGuiTableFlags_BordersOuter               :: BordersOuter;
    ImGuiTableFlags_Borders                    :: Borders;
    ImGuiTableFlags_NoBordersInBody            :: NoBordersInBody;
    ImGuiTableFlags_NoBordersInBodyUntilResize :: NoBordersInBodyUntilResize;

    ImGuiTableFlags_SizingFixedFit             :: SizingFixedFit;
    ImGuiTableFlags_SizingFixedSame            :: SizingFixedSame;
    ImGuiTableFlags_SizingStretchProp          :: SizingStretchProp;
    ImGuiTableFlags_SizingStretchSame          :: SizingStretchSame;

    ImGuiTableFlags_NoHostExtendX              :: NoHostExtendX;
    ImGuiTableFlags_NoHostExtendY              :: NoHostExtendY;
    ImGuiTableFlags_NoKeepColumnsVisible       :: NoKeepColumnsVisible;
    ImGuiTableFlags_PreciseWidths              :: PreciseWidths;

    ImGuiTableFlags_NoClip                     :: NoClip;

    ImGuiTableFlags_PadOuterX                  :: PadOuterX;
    ImGuiTableFlags_NoPadOuterX                :: NoPadOuterX;
    ImGuiTableFlags_NoPadInnerX                :: NoPadInnerX;

    ImGuiTableFlags_ScrollX                    :: ScrollX;
    ImGuiTableFlags_ScrollY                    :: ScrollY;

    ImGuiTableFlags_SortMulti                  :: SortMulti;
    ImGuiTableFlags_SortTristate               :: SortTristate;

    ImGuiTableFlags_HighlightHoveredColumn     :: HighlightHoveredColumn;

    ImGuiTableFlags_SizingMask_                :: SizingMask_;
}

ImGuiTableColumnFlags_ :: enum u32 {
    None                 :: 0;
    Disabled             :: 1;
    DefaultHide          :: 2;
    DefaultSort          :: 4;
    WidthStretch         :: 8;
    WidthFixed           :: 16;
    NoResize             :: 32;
    NoReorder            :: 64;
    NoHide               :: 128;
    NoClip               :: 256;
    NoSort               :: 512;
    NoSortAscending      :: 1024;
    NoSortDescending     :: 2048;
    NoHeaderLabel        :: 4096;
    NoHeaderWidth        :: 8192;
    PreferSortAscending  :: 16384;
    PreferSortDescending :: 32768;
    IndentEnable         :: 65536;
    IndentDisable        :: 131072;
    AngledHeader         :: 262144;

    IsEnabled            :: 16777216;
    IsVisible            :: 33554432;
    IsSorted             :: 67108864;
    IsHovered            :: 134217728;

    WidthMask_           :: 24;
    IndentMask_          :: 196608;
    StatusMask_          :: 251658240;
    NoDirectResize_      :: 1073741824;

    ImGuiTableColumnFlags_None                 :: None;
    ImGuiTableColumnFlags_Disabled             :: Disabled;
    ImGuiTableColumnFlags_DefaultHide          :: DefaultHide;
    ImGuiTableColumnFlags_DefaultSort          :: DefaultSort;
    ImGuiTableColumnFlags_WidthStretch         :: WidthStretch;
    ImGuiTableColumnFlags_WidthFixed           :: WidthFixed;
    ImGuiTableColumnFlags_NoResize             :: NoResize;
    ImGuiTableColumnFlags_NoReorder            :: NoReorder;
    ImGuiTableColumnFlags_NoHide               :: NoHide;
    ImGuiTableColumnFlags_NoClip               :: NoClip;
    ImGuiTableColumnFlags_NoSort               :: NoSort;
    ImGuiTableColumnFlags_NoSortAscending      :: NoSortAscending;
    ImGuiTableColumnFlags_NoSortDescending     :: NoSortDescending;
    ImGuiTableColumnFlags_NoHeaderLabel        :: NoHeaderLabel;
    ImGuiTableColumnFlags_NoHeaderWidth        :: NoHeaderWidth;
    ImGuiTableColumnFlags_PreferSortAscending  :: PreferSortAscending;
    ImGuiTableColumnFlags_PreferSortDescending :: PreferSortDescending;
    ImGuiTableColumnFlags_IndentEnable         :: IndentEnable;
    ImGuiTableColumnFlags_IndentDisable        :: IndentDisable;
    ImGuiTableColumnFlags_AngledHeader         :: AngledHeader;

    ImGuiTableColumnFlags_IsEnabled            :: IsEnabled;
    ImGuiTableColumnFlags_IsVisible            :: IsVisible;
    ImGuiTableColumnFlags_IsSorted             :: IsSorted;
    ImGuiTableColumnFlags_IsHovered            :: IsHovered;

    ImGuiTableColumnFlags_WidthMask_           :: WidthMask_;
    ImGuiTableColumnFlags_IndentMask_          :: IndentMask_;
    ImGuiTableColumnFlags_StatusMask_          :: StatusMask_;
    ImGuiTableColumnFlags_NoDirectResize_      :: NoDirectResize_;
}

ImGuiTableRowFlags_ :: enum u32 {
    None    :: 0;
    Headers :: 1;

    ImGuiTableRowFlags_None    :: None;
    ImGuiTableRowFlags_Headers :: Headers;
}

ImGuiTableBgTarget_ :: enum u32 {
    None   :: 0;
    RowBg0 :: 1;
    RowBg1 :: 2;
    CellBg :: 3;

    ImGuiTableBgTarget_None   :: None;
    ImGuiTableBgTarget_RowBg0 :: RowBg0;
    ImGuiTableBgTarget_RowBg1 :: RowBg1;
    ImGuiTableBgTarget_CellBg :: CellBg;
}

ImGuiTableSortSpecs_t :: struct {
    Specs:      *ImGuiTableColumnSortSpecs;
    SpecsCount: s32;
    SpecsDirty: bool;

    #scope_module
    _:          [0] u8 #align 8; // Force ImGuiTableSortSpecs_t alignment to match the C/C++ equivalent
    #scope_export
}

ImGuiTableColumnSortSpecs_t :: struct {
    ColumnUserID:  ImGuiID;
    ColumnIndex:   ImS16;
    SortOrder:     ImS16;
    SortDirection: ImGuiSortDirection;

    #scope_module
    _:             [0] u8 #align 4; // Force ImGuiTableColumnSortSpecs_t alignment to match the C/C++ equivalent
    #scope_export
}

ImVector_Construct :: (vector: *void) #foreign libImGui;
ImVector_Destruct :: (vector: *void) #foreign libImGui;

DearBindings_GetVersion :: () -> *s8 #foreign libImGui;
DearBindings_GetVersionNumber :: () -> s32 #foreign libImGui;

ImVector_ImGuiTextRange_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImGuiTextFilter_ImGuiTextRange;
}

ImVector_char_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *s8;
}

ImVector_ImGuiStoragePair_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImGuiStoragePair;
}

ImVector_ImGuiSelectionRequest_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImGuiSelectionRequest;
}

ImVector_ImDrawChannel_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImDrawChannel;
}

ImVector_ImDrawCmd_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImDrawCmd;
}

ImVector_ImDrawIdx_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImDrawIdx;
}

ImVector_ImDrawVert_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImDrawVert;
}

ImVector_ImVec2_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImVec2;
}

ImVector_ImVec4_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImVec4;
}

ImVector_ImTextureID_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImTextureID;
}

ImVector_ImU8_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImU8;
}

ImVector_ImDrawListPtr_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     **ImDrawList;
}

ImVector_ImU32_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImU32;
}

ImVector_ImWchar_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImWchar;
}

ImVector_ImFontPtr_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     **ImFont;
}

ImVector_ImFontAtlasCustomRect_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImFontAtlasCustomRect;
}

ImVector_ImFontConfig_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImFontConfig;
}

ImVector_float_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *float32;
}

ImVector_ImU16_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImU16;
}

ImVector_ImFontGlyph_t :: struct {
    Size:     s32;
    Capacity: s32;
    Data:     *ImFontGlyph;
}

ImGuiStyle_t :: struct {
    Alpha:                            float32;
    DisabledAlpha:                    float32;
    WindowPadding:                    ImVec2;
    WindowRounding:                   float32;
    WindowBorderSize:                 float32;
    WindowBorderHoverPadding:         float32;
    WindowMinSize:                    ImVec2;
    WindowTitleAlign:                 ImVec2;
    WindowMenuButtonPosition:         ImGuiDir;
    ChildRounding:                    float32;
    ChildBorderSize:                  float32;
    PopupRounding:                    float32;
    PopupBorderSize:                  float32;
    FramePadding:                     ImVec2;
    FrameRounding:                    float32;
    FrameBorderSize:                  float32;
    ItemSpacing:                      ImVec2;
    ItemInnerSpacing:                 ImVec2;
    CellPadding:                      ImVec2;
    TouchExtraPadding:                ImVec2;
    IndentSpacing:                    float32;
    ColumnsMinSpacing:                float32;
    ScrollbarSize:                    float32;
    ScrollbarRounding:                float32;
    GrabMinSize:                      float32;
    GrabRounding:                     float32;
    LogSliderDeadzone:                float32;
    ImageBorderSize:                  float32;
    TabRounding:                      float32;
    TabBorderSize:                    float32;
    TabCloseButtonMinWidthSelected:   float32;
    TabCloseButtonMinWidthUnselected: float32;
    TabBarBorderSize:                 float32;
    TabBarOverlineSize:               float32;
    TableAngledHeadersAngle:          float32;
    TableAngledHeadersTextAlign:      ImVec2;
    ColorButtonPosition:              ImGuiDir;
    ButtonTextAlign:                  ImVec2;
    SelectableTextAlign:              ImVec2;
    SeparatorTextBorderSize:          float32;
    SeparatorTextAlign:               ImVec2;
    SeparatorTextPadding:             ImVec2;
    DisplayWindowPadding:             ImVec2;
    DisplaySafeAreaPadding:           ImVec2;
    MouseCursorScale:                 float32;
    AntiAliasedLines:                 bool;
    AntiAliasedLinesUseTex:           bool;
    AntiAliasedFill:                  bool;
    CurveTessellationTol:             float32;
    CircleTessellationMaxError:       float32;

    Colors:                           [56] ImVec4;

    HoverStationaryDelay:             float32;
    HoverDelayShort:                  float32;
    HoverDelayNormal:                 float32;
    HoverFlagsForTooltipMouse:        ImGuiHoveredFlags;
    HoverFlagsForTooltipNav:          ImGuiHoveredFlags;
}

ImGuiStyle_ScaleAllSizes :: (self: *ImGuiStyle, scale_factor: float32) #foreign libImGui;

ImGuiKeyData_t :: struct {
    Down:             bool;
    DownDuration:     float32;
    DownDurationPrev: float32;
    AnalogValue:      float32;
}

ImGuiIO_t :: struct {
    ConfigFlags:                                   ImGuiConfigFlags;
    BackendFlags:                                  ImGuiBackendFlags;
    DisplaySize:                                   ImVec2;
    DeltaTime:                                     float32;
    IniSavingRate:                                 float32;
    IniFilename:                                   *s8;
    LogFilename:                                   *s8;
    UserData:                                      *void;

    Fonts:                                         *ImFontAtlas;
    FontGlobalScale:                               float32;
    FontAllowUserScaling:                          bool;
    FontDefault:                                   *ImFont;
    DisplayFramebufferScale:                       ImVec2;

    ConfigNavSwapGamepadButtons:                   bool;
    ConfigNavMoveSetMousePos:                      bool;
    ConfigNavCaptureKeyboard:                      bool;
    ConfigNavEscapeClearFocusItem:                 bool;
    ConfigNavEscapeClearFocusWindow:               bool;
    ConfigNavCursorVisibleAuto:                    bool;
    ConfigNavCursorVisibleAlways:                  bool;

    MouseDrawCursor:                               bool;
    ConfigMacOSXBehaviors:                         bool;
    ConfigInputTrickleEventQueue:                  bool;
    ConfigInputTextCursorBlink:                    bool;
    ConfigInputTextEnterKeepActive:                bool;
    ConfigDragClickToInputText:                    bool;
    ConfigWindowsResizeFromEdges:                  bool;
    ConfigWindowsMoveFromTitleBarOnly:             bool;
    ConfigWindowsCopyContentsWithCtrlC:            bool;
    ConfigScrollbarScrollByPage:                   bool;
    ConfigMemoryCompactTimer:                      float32;

    MouseDoubleClickTime:                          float32;
    MouseDoubleClickMaxDist:                       float32;
    MouseDragThreshold:                            float32;
    KeyRepeatDelay:                                float32;
    KeyRepeatRate:                                 float32;

    ConfigErrorRecovery:                           bool;
    ConfigErrorRecoveryEnableAssert:               bool;
    ConfigErrorRecoveryEnableDebugLog:             bool;
    ConfigErrorRecoveryEnableTooltip:              bool;

    ConfigDebugIsDebuggerPresent:                  bool;

    ConfigDebugHighlightIdConflicts:               bool;
    ConfigDebugHighlightIdConflictsShowItemPicker: bool;

    ConfigDebugBeginReturnValueOnce:               bool;
    ConfigDebugBeginReturnValueLoop:               bool;

    ConfigDebugIgnoreFocusLoss:                    bool;

    ConfigDebugIniSettings:                        bool;

    BackendPlatformName:                           *s8;
    BackendRendererName:                           *s8;
    BackendPlatformUserData:                       *void;
    BackendRendererUserData:                       *void;
    BackendLanguageUserData:                       *void;

    WantCaptureMouse:                              bool;
    WantCaptureKeyboard:                           bool;
    WantTextInput:                                 bool;
    WantSetMousePos:                               bool;
    WantSaveIniSettings:                           bool;
    NavActive:                                     bool;
    NavVisible:                                    bool;
    Framerate:                                     float32;
    MetricsRenderVertices:                         s32;
    MetricsRenderIndices:                          s32;
    MetricsRenderWindows:                          s32;
    MetricsActiveWindows:                          s32;
    MouseDelta:                                    ImVec2;

    Ctx:                                           *ImGuiContext;

    MousePos:                                      ImVec2;
    MouseDown:                                     [5] bool;
    MouseWheel:                                    float32;
    MouseWheelH:                                   float32;
    MouseSource:                                   ImGuiMouseSource;
    KeyCtrl:                                       bool;
    KeyShift:                                      bool;
    KeyAlt:                                        bool;
    KeySuper:                                      bool;

    KeyMods:                                       ImGuiKeyChord;
    KeysData:                                      [155] ImGuiKeyData;
    WantCaptureMouseUnlessPopupClose:              bool;
    MousePosPrev:                                  ImVec2;
    MouseClickedPos:                               [5] ImVec2;
    MouseClickedTime:                              [5] float64;
    MouseClicked:                                  [5] bool;
    MouseDoubleClicked:                            [5] bool;
    MouseClickedCount:                             [5] ImU16;
    MouseClickedLastCount:                         [5] ImU16;
    MouseReleased:                                 [5] bool;
    MouseReleasedTime:                             [5] float64;
    MouseDownOwned:                                [5] bool;
    MouseDownOwnedUnlessPopupClose:                [5] bool;
    MouseWheelRequestAxisSwap:                     bool;
    MouseCtrlLeftAsRightClick:                     bool;
    MouseDownDuration:                             [5] float32;
    MouseDownDurationPrev:                         [5] float32;
    MouseDragMaxDistanceSqr:                       [5] float32;
    PenPressure:                                   float32;
    AppFocusLost:                                  bool;
    AppAcceptingEvents:                            bool;
    InputQueueSurrogate:                           ImWchar16;
    InputQueueCharacters:                          ImVector_ImWchar;

    GetClipboardTextFn:                            #type (user_data: *void) -> *s8 #c_call;
    SetClipboardTextFn:                            #type (user_data: *void, text: *s8) -> void #c_call;
    ClipboardUserData:                             *void;
}

ImGuiIO_AddKeyEvent :: (self: *ImGuiIO, key: ImGuiKey, down: bool) #foreign libImGui;
ImGuiIO_AddKeyAnalogEvent :: (self: *ImGuiIO, key: ImGuiKey, down: bool, v: float32) #foreign libImGui;
ImGuiIO_AddMousePosEvent :: (self: *ImGuiIO, x: float32, y: float32) #foreign libImGui;
ImGuiIO_AddMouseButtonEvent :: (self: *ImGuiIO, button: s32, down: bool) #foreign libImGui;
ImGuiIO_AddMouseWheelEvent :: (self: *ImGuiIO, wheel_x: float32, wheel_y: float32) #foreign libImGui;
ImGuiIO_AddMouseSourceEvent :: (self: *ImGuiIO, source: ImGuiMouseSource) #foreign libImGui;
ImGuiIO_AddFocusEvent :: (self: *ImGuiIO, focused: bool) #foreign libImGui;
ImGuiIO_AddInputCharacter :: (self: *ImGuiIO, c: u32) #foreign libImGui;
ImGuiIO_AddInputCharacterUTF16 :: (self: *ImGuiIO, c: ImWchar16) #foreign libImGui;
ImGuiIO_AddInputCharactersUTF8 :: (self: *ImGuiIO, str: *s8) #foreign libImGui;
ImGuiIO_SetKeyEventNativeData :: (self: *ImGuiIO, key: ImGuiKey, native_keycode: s32, native_scancode: s32) #foreign libImGui;
ImGuiIO_SetKeyEventNativeDataEx :: (self: *ImGuiIO, key: ImGuiKey, native_keycode: s32, native_scancode: s32, native_legacy_index: s32) #foreign libImGui;
ImGuiIO_SetAppAcceptingEvents :: (self: *ImGuiIO, accepting_events: bool) #foreign libImGui;
ImGuiIO_ClearEventsQueue :: (self: *ImGuiIO) #foreign libImGui;
ImGuiIO_ClearInputKeys :: (self: *ImGuiIO) #foreign libImGui;
ImGuiIO_ClearInputMouse :: (self: *ImGuiIO) #foreign libImGui;

ImGuiIO_ClearInputCharacters :: (self: *ImGuiIO) #foreign libImGui;

ImGuiInputTextCallbackData_t :: struct {
    Ctx:            *ImGuiContext;
    EventFlag:      ImGuiInputTextFlags;
    Flags:          ImGuiInputTextFlags;
    UserData:       *void;

    EventChar:      ImWchar;
    EventKey:       ImGuiKey;
    Buf:            *s8;
    BufTextLen:     s32;
    BufSize:        s32;
    BufDirty:       bool;
    CursorPos:      s32;
    SelectionStart: s32;
    SelectionEnd:   s32;
}

ImGuiInputTextCallbackData_DeleteChars :: (self: *ImGuiInputTextCallbackData, pos: s32, bytes_count: s32) #foreign libImGui;
ImGuiInputTextCallbackData_InsertChars :: (self: *ImGuiInputTextCallbackData, pos: s32, text: *s8, text_end: *s8) #foreign libImGui;
ImGuiInputTextCallbackData_SelectAll :: (self: *ImGuiInputTextCallbackData) #foreign libImGui;
ImGuiInputTextCallbackData_ClearSelection :: (self: *ImGuiInputTextCallbackData) #foreign libImGui;
ImGuiInputTextCallbackData_HasSelection :: (self: *ImGuiInputTextCallbackData) -> bool #foreign libImGui;

ImGuiSizeCallbackData_t :: struct {
    UserData:    *void;
    Pos:         ImVec2;
    CurrentSize: ImVec2;
    DesiredSize: ImVec2;
}

ImGuiPayload_t :: struct {
    Data:           *void;
    DataSize:       s32;

    SourceId:       ImGuiID;
    SourceParentId: ImGuiID;
    DataFrameCount: s32;
    DataType:       [33] s8;
    Preview:        bool;
    Delivery:       bool;

    #scope_module
    _:              [0] u8 #align 8; // Force ImGuiPayload_t alignment to match the C/C++ equivalent
    #scope_export
}

ImGuiPayload_Clear :: (self: *ImGuiPayload) #foreign libImGui;
ImGuiPayload_IsDataType :: (self: *ImGuiPayload, type: *s8) -> bool #foreign libImGui;
ImGuiPayload_IsPreview :: (self: *ImGuiPayload) -> bool #foreign libImGui;
ImGuiPayload_IsDelivery :: (self: *ImGuiPayload) -> bool #foreign libImGui;

ImGuiTextFilter_ImGuiTextRange_t :: struct {
    b: *s8;
    e: *s8;
}

ImGuiTextFilter_ImGuiTextRange_empty :: (self: *ImGuiTextFilter_ImGuiTextRange) -> bool #foreign libImGui;
ImGuiTextFilter_ImGuiTextRange_split :: (self: *ImGuiTextFilter_ImGuiTextRange, separator: s8, out: *ImVector_ImGuiTextRange) #foreign libImGui;

ImGuiTextFilter_t :: struct {
    InputBuf:  [256] s8;
    Filters:   ImVector_ImGuiTextRange;
    CountGrep: s32;

    #scope_module
    _:         [0] u8 #align 8; // Force ImGuiTextFilter_t alignment to match the C/C++ equivalent
    #scope_export
}

ImGuiTextFilter_Draw :: (self: *ImGuiTextFilter, label: *s8, width: float32) -> bool #foreign libImGui;
ImGuiTextFilter_PassFilter :: (self: *ImGuiTextFilter, text: *s8, text_end: *s8) -> bool #foreign libImGui;
ImGuiTextFilter_Build :: (self: *ImGuiTextFilter) #foreign libImGui;
ImGuiTextFilter_Clear :: (self: *ImGuiTextFilter) #foreign libImGui;
ImGuiTextFilter_IsActive :: (self: *ImGuiTextFilter) -> bool #foreign libImGui;

ImGuiTextBuffer_t :: struct {
    Buf: ImVector_char;
}

ImGuiTextBuffer_begin :: (self: *ImGuiTextBuffer) -> *s8 #foreign libImGui;
ImGuiTextBuffer_end :: (self: *ImGuiTextBuffer) -> *s8 #foreign libImGui;
ImGuiTextBuffer_size :: (self: *ImGuiTextBuffer) -> s32 #foreign libImGui;
ImGuiTextBuffer_empty :: (self: *ImGuiTextBuffer) -> bool #foreign libImGui;
ImGuiTextBuffer_clear :: (self: *ImGuiTextBuffer) #foreign libImGui;
ImGuiTextBuffer_resize :: (self: *ImGuiTextBuffer, size: s32) #foreign libImGui;
ImGuiTextBuffer_reserve :: (self: *ImGuiTextBuffer, capacity: s32) #foreign libImGui;
ImGuiTextBuffer_c_str :: (self: *ImGuiTextBuffer) -> *s8 #foreign libImGui;
ImGuiTextBuffer_append :: (self: *ImGuiTextBuffer, str: *s8, str_end: *s8) #foreign libImGui;
ImGuiTextBuffer_appendf :: (self: *ImGuiTextBuffer, fmt: *s8, __args: ..Any) #foreign libImGui;
ImGuiTextBuffer_appendfv :: (self: *ImGuiTextBuffer, fmt: *s8, args: C_Va_List_Arg) #foreign libImGui;

ImGuiStoragePair_t :: struct {
    key: ImGuiID;
    union {
        val_i: s32;
        val_f: float32;
        val_p: *void;
    };
}

ImGuiStorage_t :: struct {
    Data: ImVector_ImGuiStoragePair;
}

ImGuiStorage_Clear :: (self: *ImGuiStorage) #foreign libImGui;
ImGuiStorage_GetInt :: (self: *ImGuiStorage, key: ImGuiID, default_val: s32) -> s32 #foreign libImGui;
ImGuiStorage_SetInt :: (self: *ImGuiStorage, key: ImGuiID, val: s32) #foreign libImGui;
ImGuiStorage_GetBool :: (self: *ImGuiStorage, key: ImGuiID, default_val: bool) -> bool #foreign libImGui;
ImGuiStorage_SetBool :: (self: *ImGuiStorage, key: ImGuiID, val: bool) #foreign libImGui;
ImGuiStorage_GetFloat :: (self: *ImGuiStorage, key: ImGuiID, default_val: float32) -> float32 #foreign libImGui;
ImGuiStorage_SetFloat :: (self: *ImGuiStorage, key: ImGuiID, val: float32) #foreign libImGui;
ImGuiStorage_GetVoidPtr :: (self: *ImGuiStorage, key: ImGuiID) -> *void #foreign libImGui;
ImGuiStorage_SetVoidPtr :: (self: *ImGuiStorage, key: ImGuiID, val: *void) #foreign libImGui;

ImGuiStorage_GetIntRef :: (self: *ImGuiStorage, key: ImGuiID, default_val: s32) -> *s32 #foreign libImGui;
ImGuiStorage_GetBoolRef :: (self: *ImGuiStorage, key: ImGuiID, default_val: bool) -> *bool #foreign libImGui;
ImGuiStorage_GetFloatRef :: (self: *ImGuiStorage, key: ImGuiID, default_val: float32) -> *float32 #foreign libImGui;
ImGuiStorage_GetVoidPtrRef :: (self: *ImGuiStorage, key: ImGuiID, default_val: *void) -> **void #foreign libImGui;

ImGuiStorage_BuildSortByKey :: (self: *ImGuiStorage) #foreign libImGui;

ImGuiStorage_SetAllInt :: (self: *ImGuiStorage, val: s32) #foreign libImGui;

ImGuiListClipper_t :: struct {
    Ctx:              *ImGuiContext;
    DisplayStart:     s32;
    DisplayEnd:       s32;
    ItemsCount:       s32;
    ItemsHeight:      float32;
    StartPosY:        float32;
    StartSeekOffsetY: float64;
    TempData:         *void;
}

ImGuiListClipper_Begin :: (self: *ImGuiListClipper, items_count: s32, items_height: float32) #foreign libImGui;
ImGuiListClipper_End :: (self: *ImGuiListClipper) #foreign libImGui;
ImGuiListClipper_Step :: (self: *ImGuiListClipper) -> bool #foreign libImGui;

ImGuiListClipper_IncludeItemByIndex :: (self: *ImGuiListClipper, item_index: s32) #foreign libImGui;
ImGuiListClipper_IncludeItemsByIndex :: (self: *ImGuiListClipper, item_begin: s32, item_end: s32) #foreign libImGui;

ImGuiListClipper_SeekCursorForItem :: (self: *ImGuiListClipper, item_index: s32) #foreign libImGui;

ImGuiListClipper_IncludeRangeByIndices :: (self: *ImGuiListClipper, item_begin: s32, item_end: s32) #foreign libImGui;
ImGuiListClipper_ForceDisplayRangeByIndices :: (self: *ImGuiListClipper, item_begin: s32, item_end: s32) #foreign libImGui;

ImColor_t :: struct {
    Value: ImVec4;
}

ImColor_SetHSV :: (self: *ImColor, h: float32, s: float32, v: float32, a: float32) #foreign libImGui;
ImColor_HSV :: (h: float32, s: float32, v: float32, a: float32) -> ImColor #foreign libImGui;

ImGuiMultiSelectFlags_ :: enum u32 {
    None                  :: 0;
    SingleSelect          :: 1;
    NoSelectAll           :: 2;
    NoRangeSelect         :: 4;
    NoAutoSelect          :: 8;
    NoAutoClear           :: 16;
    NoAutoClearOnReselect :: 32;
    BoxSelect1d           :: 64;
    BoxSelect2d           :: 128;
    BoxSelectNoScroll     :: 256;
    ClearOnEscape         :: 512;
    ClearOnClickVoid      :: 1024;
    ScopeWindow           :: 2048;
    ScopeRect             :: 4096;
    SelectOnClick         :: 8192;
    SelectOnClickRelease  :: 16384;

    NavWrapX              :: 65536;

    ImGuiMultiSelectFlags_None                  :: None;
    ImGuiMultiSelectFlags_SingleSelect          :: SingleSelect;
    ImGuiMultiSelectFlags_NoSelectAll           :: NoSelectAll;
    ImGuiMultiSelectFlags_NoRangeSelect         :: NoRangeSelect;
    ImGuiMultiSelectFlags_NoAutoSelect          :: NoAutoSelect;
    ImGuiMultiSelectFlags_NoAutoClear           :: NoAutoClear;
    ImGuiMultiSelectFlags_NoAutoClearOnReselect :: NoAutoClearOnReselect;
    ImGuiMultiSelectFlags_BoxSelect1d           :: BoxSelect1d;
    ImGuiMultiSelectFlags_BoxSelect2d           :: BoxSelect2d;
    ImGuiMultiSelectFlags_BoxSelectNoScroll     :: BoxSelectNoScroll;
    ImGuiMultiSelectFlags_ClearOnEscape         :: ClearOnEscape;
    ImGuiMultiSelectFlags_ClearOnClickVoid      :: ClearOnClickVoid;
    ImGuiMultiSelectFlags_ScopeWindow           :: ScopeWindow;
    ImGuiMultiSelectFlags_ScopeRect             :: ScopeRect;
    ImGuiMultiSelectFlags_SelectOnClick         :: SelectOnClick;
    ImGuiMultiSelectFlags_SelectOnClickRelease  :: SelectOnClickRelease;

    ImGuiMultiSelectFlags_NavWrapX              :: NavWrapX;
}

ImGuiMultiSelectIO_t :: struct {
    Requests:      ImVector_ImGuiSelectionRequest;
    RangeSrcItem:  ImGuiSelectionUserData;
    NavIdItem:     ImGuiSelectionUserData;
    NavIdSelected: bool;
    RangeSrcReset: bool;
    ItemsCount:    s32;
}

ImGuiSelectionRequestType :: enum u32 {
    None     :: 0;
    SetAll   :: 1;
    SetRange :: 2;

    ImGuiSelectionRequestType_None     :: None;
    ImGuiSelectionRequestType_SetAll   :: SetAll;
    ImGuiSelectionRequestType_SetRange :: SetRange;
}

ImGuiSelectionRequest_t :: struct {
    _Type:          ImGuiSelectionRequestType;
    Selected:       bool;
    RangeDirection: ImS8;
    RangeFirstItem: ImGuiSelectionUserData;
    RangeLastItem:  ImGuiSelectionUserData;
}

ImGuiSelectionBasicStorage_t :: struct {
    Size:                    s32;
    PreserveOrder:           bool;
    UserData:                *void;
    AdapterIndexToStorageId: #type (self: *ImGuiSelectionBasicStorage, idx: s32) -> ImGuiID #c_call;
    _SelectionOrder:         s32;
    _Storage:                ImGuiStorage;
}

ImGuiSelectionBasicStorage_ApplyRequests :: (self: *ImGuiSelectionBasicStorage, ms_io: *ImGuiMultiSelectIO) #foreign libImGui;
ImGuiSelectionBasicStorage_Contains :: (self: *ImGuiSelectionBasicStorage, id: ImGuiID) -> bool #foreign libImGui;
ImGuiSelectionBasicStorage_Clear :: (self: *ImGuiSelectionBasicStorage) #foreign libImGui;
ImGuiSelectionBasicStorage_Swap :: (self: *ImGuiSelectionBasicStorage, r: *ImGuiSelectionBasicStorage) #foreign libImGui;
ImGuiSelectionBasicStorage_SetItemSelected :: (self: *ImGuiSelectionBasicStorage, id: ImGuiID, selected: bool) #foreign libImGui;
ImGuiSelectionBasicStorage_GetNextSelectedItem :: (self: *ImGuiSelectionBasicStorage, opaque_it: **void, out_id: *ImGuiID) -> bool #foreign libImGui;
ImGuiSelectionBasicStorage_GetStorageIdFromIndex :: (self: *ImGuiSelectionBasicStorage, idx: s32) -> ImGuiID #foreign libImGui;

ImGuiSelectionExternalStorage_t :: struct {
    UserData:               *void;
    AdapterSetItemSelected: #type (self: *ImGuiSelectionExternalStorage, idx: s32, selected: bool) -> void #c_call;
}

ImGuiSelectionExternalStorage_ApplyRequests :: (self: *ImGuiSelectionExternalStorage, ms_io: *ImGuiMultiSelectIO) #foreign libImGui;

ImDrawCallback :: #type (parent_list: *ImDrawList, cmd: *ImDrawCmd) -> void #c_call;

ImDrawCmd_t :: struct {
    ClipRect:               ImVec4;
    TextureId:              ImTextureID;
    VtxOffset:              u32;
    IdxOffset:              u32;
    ElemCount:              u32;
    UserCallback:           ImDrawCallback;
    UserCallbackData:       *void;
    UserCallbackDataSize:   s32;
    UserCallbackDataOffset: s32;
}

ImDrawCmd_GetTexID :: (self: *ImDrawCmd) -> ImTextureID #foreign libImGui;

ImDrawVert_t :: struct {
    pos: ImVec2;
    uv:  ImVec2;
    col: ImU32;
}

ImDrawCmdHeader_t :: struct {
    ClipRect:  ImVec4;
    TextureId: ImTextureID;
    VtxOffset: u32;

    #scope_module
    _:         [0] u8 #align 8; // Force ImDrawCmdHeader_t alignment to match the C/C++ equivalent
    #scope_export
}

ImDrawChannel_t :: struct {
    _CmdBuffer: ImVector_ImDrawCmd;
    _IdxBuffer: ImVector_ImDrawIdx;
}

ImDrawListSplitter_t :: struct {
    _Current:  s32;
    _Count:    s32;
    _Channels: ImVector_ImDrawChannel;
}

ImDrawListSplitter_Clear :: (self: *ImDrawListSplitter) #foreign libImGui;
ImDrawListSplitter_ClearFreeMemory :: (self: *ImDrawListSplitter) #foreign libImGui;
ImDrawListSplitter_Split :: (self: *ImDrawListSplitter, draw_list: *ImDrawList, count: s32) #foreign libImGui;
ImDrawListSplitter_Merge :: (self: *ImDrawListSplitter, draw_list: *ImDrawList) #foreign libImGui;
ImDrawListSplitter_SetCurrentChannel :: (self: *ImDrawListSplitter, draw_list: *ImDrawList, channel_idx: s32) #foreign libImGui;

ImDrawFlags_ :: enum u32 {
    None                    :: 0;
    Closed                  :: 1;
    RoundCornersTopLeft     :: 16;
    RoundCornersTopRight    :: 32;
    RoundCornersBottomLeft  :: 64;
    RoundCornersBottomRight :: 128;
    RoundCornersNone        :: 256;
    RoundCornersTop         :: 48;
    RoundCornersBottom      :: 192;
    RoundCornersLeft        :: 80;
    RoundCornersRight       :: 160;
    RoundCornersAll         :: 240;
    RoundCornersDefault_    :: 240;
    RoundCornersMask_       :: 496;

    ImDrawFlags_None                    :: None;
    ImDrawFlags_Closed                  :: Closed;
    ImDrawFlags_RoundCornersTopLeft     :: RoundCornersTopLeft;
    ImDrawFlags_RoundCornersTopRight    :: RoundCornersTopRight;
    ImDrawFlags_RoundCornersBottomLeft  :: RoundCornersBottomLeft;
    ImDrawFlags_RoundCornersBottomRight :: RoundCornersBottomRight;
    ImDrawFlags_RoundCornersNone        :: RoundCornersNone;
    ImDrawFlags_RoundCornersTop         :: RoundCornersTop;
    ImDrawFlags_RoundCornersBottom      :: RoundCornersBottom;
    ImDrawFlags_RoundCornersLeft        :: RoundCornersLeft;
    ImDrawFlags_RoundCornersRight       :: RoundCornersRight;
    ImDrawFlags_RoundCornersAll         :: RoundCornersAll;
    ImDrawFlags_RoundCornersDefault_    :: RoundCornersDefault_;
    ImDrawFlags_RoundCornersMask_       :: RoundCornersMask_;
}

ImDrawListFlags_ :: enum u32 {
    None                   :: 0;
    AntiAliasedLines       :: 1;
    AntiAliasedLinesUseTex :: 2;
    AntiAliasedFill        :: 4;
    AllowVtxOffset         :: 8;

    ImDrawListFlags_None                   :: None;
    ImDrawListFlags_AntiAliasedLines       :: AntiAliasedLines;
    ImDrawListFlags_AntiAliasedLinesUseTex :: AntiAliasedLinesUseTex;
    ImDrawListFlags_AntiAliasedFill        :: AntiAliasedFill;
    ImDrawListFlags_AllowVtxOffset         :: AllowVtxOffset;
}

ImDrawList_t :: struct {
    CmdBuffer:         ImVector_ImDrawCmd;
    IdxBuffer:         ImVector_ImDrawIdx;
    VtxBuffer:         ImVector_ImDrawVert;
    Flags:             ImDrawListFlags;

    _VtxCurrentIdx:    u32;
    _Data:             *ImDrawListSharedData;
    _VtxWritePtr:      *ImDrawVert;
    _IdxWritePtr:      *ImDrawIdx;
    _Path:             ImVector_ImVec2;
    _CmdHeader:        ImDrawCmdHeader;
    _Splitter:         ImDrawListSplitter;
    _ClipRectStack:    ImVector_ImVec4;
    _TextureIdStack:   ImVector_ImTextureID;
    _CallbacksDataBuf: ImVector_ImU8;
    _FringeScale:      float32;
    _OwnerName:        *s8;
}

ImDrawList_PushClipRect :: (self: *ImDrawList, clip_rect_min: ImVec2, clip_rect_max: ImVec2, intersect_with_current_clip_rect: bool) #foreign libImGui;
ImDrawList_PushClipRectFullScreen :: (self: *ImDrawList) #foreign libImGui;
ImDrawList_PopClipRect :: (self: *ImDrawList) #foreign libImGui;
ImDrawList_PushTextureID :: (self: *ImDrawList, texture_id: ImTextureID) #foreign libImGui;
ImDrawList_PopTextureID :: (self: *ImDrawList) #foreign libImGui;
ImDrawList_GetClipRectMin :: (self: *ImDrawList) -> ImVec2 #foreign libImGui;
ImDrawList_GetClipRectMax :: (self: *ImDrawList) -> ImVec2 #foreign libImGui;

ImDrawList_AddLine :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddLineEx :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, col: ImU32, thickness: float32) #foreign libImGui;
ImDrawList_AddRect :: (self: *ImDrawList, p_min: ImVec2, p_max: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddRectEx :: (self: *ImDrawList, p_min: ImVec2, p_max: ImVec2, col: ImU32, rounding: float32, flags: ImDrawFlags, thickness: float32) #foreign libImGui;
ImDrawList_AddRectFilled :: (self: *ImDrawList, p_min: ImVec2, p_max: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddRectFilledEx :: (self: *ImDrawList, p_min: ImVec2, p_max: ImVec2, col: ImU32, rounding: float32, flags: ImDrawFlags) #foreign libImGui;
ImDrawList_AddRectFilledMultiColor :: (self: *ImDrawList, p_min: ImVec2, p_max: ImVec2, col_upr_left: ImU32, col_upr_right: ImU32, col_bot_right: ImU32, col_bot_left: ImU32) #foreign libImGui;
ImDrawList_AddQuad :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, p3: ImVec2, p4: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddQuadEx :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, p3: ImVec2, p4: ImVec2, col: ImU32, thickness: float32) #foreign libImGui;
ImDrawList_AddQuadFilled :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, p3: ImVec2, p4: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddTriangle :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, p3: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddTriangleEx :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, p3: ImVec2, col: ImU32, thickness: float32) #foreign libImGui;
ImDrawList_AddTriangleFilled :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, p3: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddCircle :: (self: *ImDrawList, center: ImVec2, radius: float32, col: ImU32) #foreign libImGui;
ImDrawList_AddCircleEx :: (self: *ImDrawList, center: ImVec2, radius: float32, col: ImU32, num_segments: s32, thickness: float32) #foreign libImGui;
ImDrawList_AddCircleFilled :: (self: *ImDrawList, center: ImVec2, radius: float32, col: ImU32, num_segments: s32) #foreign libImGui;
ImDrawList_AddNgon :: (self: *ImDrawList, center: ImVec2, radius: float32, col: ImU32, num_segments: s32) #foreign libImGui;
ImDrawList_AddNgonEx :: (self: *ImDrawList, center: ImVec2, radius: float32, col: ImU32, num_segments: s32, thickness: float32) #foreign libImGui;
ImDrawList_AddNgonFilled :: (self: *ImDrawList, center: ImVec2, radius: float32, col: ImU32, num_segments: s32) #foreign libImGui;
ImDrawList_AddEllipse :: (self: *ImDrawList, center: ImVec2, radius: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddEllipseEx :: (self: *ImDrawList, center: ImVec2, radius: ImVec2, col: ImU32, rot: float32, num_segments: s32, thickness: float32) #foreign libImGui;
ImDrawList_AddEllipseFilled :: (self: *ImDrawList, center: ImVec2, radius: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddEllipseFilledEx :: (self: *ImDrawList, center: ImVec2, radius: ImVec2, col: ImU32, rot: float32, num_segments: s32) #foreign libImGui;
ImDrawList_AddText :: (self: *ImDrawList, pos: ImVec2, col: ImU32, text_begin: *s8) #foreign libImGui;
ImDrawList_AddTextEx :: (self: *ImDrawList, pos: ImVec2, col: ImU32, text_begin: *s8, text_end: *s8) #foreign libImGui;
ImDrawList_AddTextImFontPtr :: (self: *ImDrawList, font: *ImFont, font_size: float32, pos: ImVec2, col: ImU32, text_begin: *s8) #foreign libImGui;
ImDrawList_AddTextImFontPtrEx :: (self: *ImDrawList, font: *ImFont, font_size: float32, pos: ImVec2, col: ImU32, text_begin: *s8, text_end: *s8, wrap_width: float32, cpu_fine_clip_rect: *ImVec4) #foreign libImGui;
ImDrawList_AddBezierCubic :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, p3: ImVec2, p4: ImVec2, col: ImU32, thickness: float32, num_segments: s32) #foreign libImGui;
ImDrawList_AddBezierQuadratic :: (self: *ImDrawList, p1: ImVec2, p2: ImVec2, p3: ImVec2, col: ImU32, thickness: float32, num_segments: s32) #foreign libImGui;

ImDrawList_AddPolyline :: (self: *ImDrawList, points: *ImVec2, num_points: s32, col: ImU32, flags: ImDrawFlags, thickness: float32) #foreign libImGui;
ImDrawList_AddConvexPolyFilled :: (self: *ImDrawList, points: *ImVec2, num_points: s32, col: ImU32) #foreign libImGui;
ImDrawList_AddConcavePolyFilled :: (self: *ImDrawList, points: *ImVec2, num_points: s32, col: ImU32) #foreign libImGui;

ImDrawList_AddImage :: (self: *ImDrawList, user_texture_id: ImTextureID, p_min: ImVec2, p_max: ImVec2) #foreign libImGui;
ImDrawList_AddImageEx :: (self: *ImDrawList, user_texture_id: ImTextureID, p_min: ImVec2, p_max: ImVec2, uv_min: ImVec2, uv_max: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddImageQuad :: (self: *ImDrawList, user_texture_id: ImTextureID, p1: ImVec2, p2: ImVec2, p3: ImVec2, p4: ImVec2) #foreign libImGui;
ImDrawList_AddImageQuadEx :: (self: *ImDrawList, user_texture_id: ImTextureID, p1: ImVec2, p2: ImVec2, p3: ImVec2, p4: ImVec2, uv1: ImVec2, uv2: ImVec2, uv3: ImVec2, uv4: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_AddImageRounded :: (self: *ImDrawList, user_texture_id: ImTextureID, p_min: ImVec2, p_max: ImVec2, uv_min: ImVec2, uv_max: ImVec2, col: ImU32, rounding: float32, flags: ImDrawFlags) #foreign libImGui;

ImDrawList_PathClear :: (self: *ImDrawList) #foreign libImGui;
ImDrawList_PathLineTo :: (self: *ImDrawList, pos: ImVec2) #foreign libImGui;
ImDrawList_PathLineToMergeDuplicate :: (self: *ImDrawList, pos: ImVec2) #foreign libImGui;
ImDrawList_PathFillConvex :: (self: *ImDrawList, col: ImU32) #foreign libImGui;
ImDrawList_PathFillConcave :: (self: *ImDrawList, col: ImU32) #foreign libImGui;
ImDrawList_PathStroke :: (self: *ImDrawList, col: ImU32, flags: ImDrawFlags, thickness: float32) #foreign libImGui;
ImDrawList_PathArcTo :: (self: *ImDrawList, center: ImVec2, radius: float32, a_min: float32, a_max: float32, num_segments: s32) #foreign libImGui;
ImDrawList_PathArcToFast :: (self: *ImDrawList, center: ImVec2, radius: float32, a_min_of_12: s32, a_max_of_12: s32) #foreign libImGui;
ImDrawList_PathEllipticalArcTo :: (self: *ImDrawList, center: ImVec2, radius: ImVec2, rot: float32, a_min: float32, a_max: float32) #foreign libImGui;
ImDrawList_PathEllipticalArcToEx :: (self: *ImDrawList, center: ImVec2, radius: ImVec2, rot: float32, a_min: float32, a_max: float32, num_segments: s32) #foreign libImGui;
ImDrawList_PathBezierCubicCurveTo :: (self: *ImDrawList, p2: ImVec2, p3: ImVec2, p4: ImVec2, num_segments: s32) #foreign libImGui;
ImDrawList_PathBezierQuadraticCurveTo :: (self: *ImDrawList, p2: ImVec2, p3: ImVec2, num_segments: s32) #foreign libImGui;
ImDrawList_PathRect :: (self: *ImDrawList, rect_min: ImVec2, rect_max: ImVec2, rounding: float32, flags: ImDrawFlags) #foreign libImGui;

ImDrawList_AddCallback :: (self: *ImDrawList, callback: ImDrawCallback, userdata: *void) #foreign libImGui;
ImDrawList_AddCallbackEx :: (self: *ImDrawList, callback: ImDrawCallback, userdata: *void, userdata_size: u64) #foreign libImGui;

ImDrawList_AddDrawCmd :: (self: *ImDrawList) #foreign libImGui;
ImDrawList_CloneOutput :: (self: *ImDrawList) -> *ImDrawList #foreign libImGui;

ImDrawList_ChannelsSplit :: (self: *ImDrawList, count: s32) #foreign libImGui;
ImDrawList_ChannelsMerge :: (self: *ImDrawList) #foreign libImGui;
ImDrawList_ChannelsSetCurrent :: (self: *ImDrawList, n: s32) #foreign libImGui;

ImDrawList_PrimReserve :: (self: *ImDrawList, idx_count: s32, vtx_count: s32) #foreign libImGui;
ImDrawList_PrimUnreserve :: (self: *ImDrawList, idx_count: s32, vtx_count: s32) #foreign libImGui;
ImDrawList_PrimRect :: (self: *ImDrawList, a: ImVec2, b: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_PrimRectUV :: (self: *ImDrawList, a: ImVec2, b: ImVec2, uv_a: ImVec2, uv_b: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_PrimQuadUV :: (self: *ImDrawList, a: ImVec2, b: ImVec2, c: ImVec2, d: ImVec2, uv_a: ImVec2, uv_b: ImVec2, uv_c: ImVec2, uv_d: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_PrimWriteVtx :: (self: *ImDrawList, pos: ImVec2, uv: ImVec2, col: ImU32) #foreign libImGui;
ImDrawList_PrimWriteIdx :: (self: *ImDrawList, idx: ImDrawIdx) #foreign libImGui;
ImDrawList_PrimVtx :: (self: *ImDrawList, pos: ImVec2, uv: ImVec2, col: ImU32) #foreign libImGui;

ImDrawList__ResetForNewFrame :: (self: *ImDrawList) #foreign libImGui;
ImDrawList__ClearFreeMemory :: (self: *ImDrawList) #foreign libImGui;
ImDrawList__PopUnusedDrawCmd :: (self: *ImDrawList) #foreign libImGui;
ImDrawList__TryMergeDrawCmds :: (self: *ImDrawList) #foreign libImGui;
ImDrawList__OnChangedClipRect :: (self: *ImDrawList) #foreign libImGui;
ImDrawList__OnChangedTextureID :: (self: *ImDrawList) #foreign libImGui;
ImDrawList__OnChangedVtxOffset :: (self: *ImDrawList) #foreign libImGui;
ImDrawList__SetTextureID :: (self: *ImDrawList, texture_id: ImTextureID) #foreign libImGui;
ImDrawList__CalcCircleAutoSegmentCount :: (self: *ImDrawList, radius: float32) -> s32 #foreign libImGui;
ImDrawList__PathArcToFastEx :: (self: *ImDrawList, center: ImVec2, radius: float32, a_min_sample: s32, a_max_sample: s32, a_step: s32) #foreign libImGui;
ImDrawList__PathArcToN :: (self: *ImDrawList, center: ImVec2, radius: float32, a_min: float32, a_max: float32, num_segments: s32) #foreign libImGui;

ImDrawData_t :: struct {
    Valid:            bool;
    CmdListsCount:    s32;
    TotalIdxCount:    s32;
    TotalVtxCount:    s32;
    CmdLists:         ImVector_ImDrawListPtr;
    DisplayPos:       ImVec2;
    DisplaySize:      ImVec2;
    FramebufferScale: ImVec2;
    OwnerViewport:    *ImGuiViewport;
}

ImDrawData_Clear :: (self: *ImDrawData) #foreign libImGui;
ImDrawData_AddDrawList :: (self: *ImDrawData, draw_list: *ImDrawList) #foreign libImGui;
ImDrawData_DeIndexAllBuffers :: (self: *ImDrawData) #foreign libImGui;
ImDrawData_ScaleClipRects :: (self: *ImDrawData, fb_scale: ImVec2) #foreign libImGui;

ImFontConfig_t :: struct {
    FontData:             *void;
    FontDataSize:         s32;
    FontDataOwnedByAtlas: bool;
    MergeMode:            bool;
    PixelSnapH:           bool;
    FontNo:               s32;
    OversampleH:          s32;
    OversampleV:          s32;
    SizePixels:           float32;

    GlyphOffset:          ImVec2;
    GlyphRanges:          *ImWchar;
    GlyphMinAdvanceX:     float32;
    GlyphMaxAdvanceX:     float32;
    GlyphExtraAdvanceX:   float32;
    FontBuilderFlags:     u32;
    RasterizerMultiply:   float32;
    RasterizerDensity:    float32;
    EllipsisChar:         ImWchar;

    Name:                 [40] s8;
    DstFont:              *ImFont;
}

ImFontGlyph_t :: struct {
    #scope_module
    __bindings_generator_bit_byte_0: u8;
    #scope_export

    #scope_module
    __bindings_generator_bit_byte_1: u8;
    #scope_export
    #scope_module
    __bindings_generator_bit_byte_2: u8;
    #scope_export
    #scope_module
    __bindings_generator_bit_byte_3: u8;
    #scope_export
    AdvanceX: float32;
    X0:       float32;
    Y0:       float32;
    X1:       float32;
    Y1:       float32;
    U0:       float32;
    V0:       float32;
    U1:       float32;
    V1:       float32;
}

set_Colored :: (fields: *ImFontGlyph_t, value: bool) {
    if value fields.__bindings_generator_bit_byte_0 |= cast(u8)(1 << 0);
    else     fields.__bindings_generator_bit_byte_0 &= ~cast(u8)(1 << 0);
}
get_Colored :: (fields: ImFontGlyph_t) -> bool {
    return (fields.__bindings_generator_bit_byte_0 & (1 << 0)) != 0;
}

set_Visible :: (fields: *ImFontGlyph_t, value: bool) {
    if value fields.__bindings_generator_bit_byte_0 |= cast(u8)(1 << 1);
    else     fields.__bindings_generator_bit_byte_0 &= ~cast(u8)(1 << 1);
}
get_Visible :: (fields: ImFontGlyph_t) -> bool {
    return (fields.__bindings_generator_bit_byte_0 & (1 << 1)) != 0;
}

set_Codepoint :: (fields: *ImFontGlyph_t, value: u32) {
    fields.__bindings_generator_bit_byte_0 = (fields.__bindings_generator_bit_byte_0 & ~cast(u8)(0xfc)) | cast(u8)(((cast,no_check(u64) value >> 0) & 0x3f) << 2);
    fields.__bindings_generator_bit_byte_1 = (fields.__bindings_generator_bit_byte_1 & ~cast(u8)(0xff)) | cast(u8)(((cast,no_check(u64) value >> 6) & 0xff) << 0);
    fields.__bindings_generator_bit_byte_2 = (fields.__bindings_generator_bit_byte_2 & ~cast(u8)(0xff)) | cast(u8)(((cast,no_check(u64) value >> 14) & 0xff) << 0);
    fields.__bindings_generator_bit_byte_3 = (fields.__bindings_generator_bit_byte_3 & ~cast(u8)(0xff)) | cast(u8)(((cast,no_check(u64) value >> 22) & 0xff) << 0);
}
get_Codepoint :: (fields: ImFontGlyph_t) -> u32 {
    raw: u64 = 0;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_0 >> 2) & 0x3f) << 0;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_1 >> 0) & 0xff) << 6;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_2 >> 0) & 0xff) << 14;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_3 >> 0) & 0xff) << 22;
    return cast,no_check(u32) raw;
}

ImFontGlyphRangesBuilder_t :: struct {
    UsedChars: ImVector_ImU32;
}

ImFontGlyphRangesBuilder_Clear :: (self: *ImFontGlyphRangesBuilder) #foreign libImGui;
ImFontGlyphRangesBuilder_GetBit :: (self: *ImFontGlyphRangesBuilder, n: u64) -> bool #foreign libImGui;
ImFontGlyphRangesBuilder_SetBit :: (self: *ImFontGlyphRangesBuilder, n: u64) #foreign libImGui;
ImFontGlyphRangesBuilder_AddChar :: (self: *ImFontGlyphRangesBuilder, c: ImWchar) #foreign libImGui;
ImFontGlyphRangesBuilder_AddText :: (self: *ImFontGlyphRangesBuilder, text: *s8, text_end: *s8) #foreign libImGui;
ImFontGlyphRangesBuilder_AddRanges :: (self: *ImFontGlyphRangesBuilder, ranges: *ImWchar) #foreign libImGui;
ImFontGlyphRangesBuilder_BuildRanges :: (self: *ImFontGlyphRangesBuilder, out_ranges: *ImVector_ImWchar) #foreign libImGui;

ImFontAtlasCustomRect_t :: struct {
    X:             u16;
    Y:             u16;

    Width:         u16;
    Height:        u16;
    #scope_module
    __bindings_generator_bit_byte_0: u8;
    #scope_export
    #scope_module
    __bindings_generator_bit_byte_1: u8;
    #scope_export
    #scope_module
    __bindings_generator_bit_byte_2: u8;
    #scope_export
    #scope_module
    __bindings_generator_bit_byte_3: u8;
    #scope_export

    GlyphAdvanceX: float32;
    GlyphOffset:   ImVec2;
    Font:          *ImFont;
}

set_GlyphID :: (fields: *ImFontAtlasCustomRect_t, value: u32) {
    fields.__bindings_generator_bit_byte_0 = (fields.__bindings_generator_bit_byte_0 & ~cast(u8)(0xff)) | cast(u8)(((cast,no_check(u64) value >> 0) & 0xff) << 0);
    fields.__bindings_generator_bit_byte_1 = (fields.__bindings_generator_bit_byte_1 & ~cast(u8)(0xff)) | cast(u8)(((cast,no_check(u64) value >> 8) & 0xff) << 0);
    fields.__bindings_generator_bit_byte_2 = (fields.__bindings_generator_bit_byte_2 & ~cast(u8)(0xff)) | cast(u8)(((cast,no_check(u64) value >> 16) & 0xff) << 0);
    fields.__bindings_generator_bit_byte_3 = (fields.__bindings_generator_bit_byte_3 & ~cast(u8)(0x7f)) | cast(u8)(((cast,no_check(u64) value >> 24) & 0x7f) << 0);
}
get_GlyphID :: (fields: ImFontAtlasCustomRect_t) -> u32 {
    raw: u64 = 0;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_0 >> 0) & 0xff) << 0;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_1 >> 0) & 0xff) << 8;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_2 >> 0) & 0xff) << 16;
    raw |= ((cast(u64) fields.__bindings_generator_bit_byte_3 >> 0) & 0x7f) << 24;
    return cast,no_check(u32) raw;
}

set_GlyphColored :: (fields: *ImFontAtlasCustomRect_t, value: bool) {
    if value fields.__bindings_generator_bit_byte_3 |= cast(u8)(1 << 7);
    else     fields.__bindings_generator_bit_byte_3 &= ~cast(u8)(1 << 7);
}
get_GlyphColored :: (fields: ImFontAtlasCustomRect_t) -> bool {
    return (fields.__bindings_generator_bit_byte_3 & (1 << 7)) != 0;
}

ImFontAtlasCustomRect_IsPacked :: (self: *ImFontAtlasCustomRect) -> bool #foreign libImGui;

ImFontAtlasFlags_ :: enum u32 {
    None               :: 0;
    NoPowerOfTwoHeight :: 1;
    NoMouseCursors     :: 2;
    NoBakedLines       :: 4;

    ImFontAtlasFlags_None               :: None;
    ImFontAtlasFlags_NoPowerOfTwoHeight :: NoPowerOfTwoHeight;
    ImFontAtlasFlags_NoMouseCursors     :: NoMouseCursors;
    ImFontAtlasFlags_NoBakedLines       :: NoBakedLines;
}

ImFontAtlas_t :: struct {
    Flags:              ImFontAtlasFlags;
    TexID:              ImTextureID;
    TexDesiredWidth:    s32;
    TexGlyphPadding:    s32;
    UserData:           *void;

    Locked:             bool;
    TexReady:           bool;
    TexPixelsUseColors: bool;
    TexPixelsAlpha8:    *u8;
    TexPixelsRGBA32:    *u32;
    TexWidth:           s32;
    TexHeight:          s32;
    TexUvScale:         ImVec2;
    TexUvWhitePixel:    ImVec2;
    Fonts:              ImVector_ImFontPtr;
    CustomRects:        ImVector_ImFontAtlasCustomRect;
    Sources:            ImVector_ImFontConfig;
    TexUvLines:         [33] ImVec4;

    FontBuilderIO:      *ImFontBuilderIO;
    FontBuilderFlags:   u32;

    PackIdMouseCursors: s32;
    PackIdLines:        s32;

    #scope_module
    _:                  [0] u8 #align 8; // Force ImFontAtlas_t alignment to match the C/C++ equivalent
    #scope_export
}

ImFontAtlas_AddFont :: (self: *ImFontAtlas, font_cfg: *ImFontConfig) -> *ImFont #foreign libImGui;
ImFontAtlas_AddFontDefault :: (self: *ImFontAtlas, font_cfg: *ImFontConfig) -> *ImFont #foreign libImGui;
ImFontAtlas_AddFontFromFileTTF :: (self: *ImFontAtlas, filename: *s8, size_pixels: float32, font_cfg: *ImFontConfig, glyph_ranges: *ImWchar) -> *ImFont #foreign libImGui;
ImFontAtlas_AddFontFromMemoryTTF :: (self: *ImFontAtlas, font_data: *void, font_data_size: s32, size_pixels: float32, font_cfg: *ImFontConfig, glyph_ranges: *ImWchar) -> *ImFont #foreign libImGui;
ImFontAtlas_AddFontFromMemoryCompressedTTF :: (self: *ImFontAtlas, compressed_font_data: *void, compressed_font_data_size: s32, size_pixels: float32, font_cfg: *ImFontConfig, glyph_ranges: *ImWchar) -> *ImFont #foreign libImGui;
ImFontAtlas_AddFontFromMemoryCompressedBase85TTF :: (self: *ImFontAtlas, compressed_font_data_base85: *s8, size_pixels: float32, font_cfg: *ImFontConfig, glyph_ranges: *ImWchar) -> *ImFont #foreign libImGui;
ImFontAtlas_ClearInputData :: (self: *ImFontAtlas) #foreign libImGui;
ImFontAtlas_ClearFonts :: (self: *ImFontAtlas) #foreign libImGui;
ImFontAtlas_ClearTexData :: (self: *ImFontAtlas) #foreign libImGui;
ImFontAtlas_Clear :: (self: *ImFontAtlas) #foreign libImGui;

ImFontAtlas_Build :: (self: *ImFontAtlas) -> bool #foreign libImGui;
ImFontAtlas_GetTexDataAsAlpha8 :: (self: *ImFontAtlas, out_pixels: **u8, out_width: *s32, out_height: *s32, out_bytes_per_pixel: *s32) #foreign libImGui;
ImFontAtlas_GetTexDataAsRGBA32 :: (self: *ImFontAtlas, out_pixels: **u8, out_width: *s32, out_height: *s32, out_bytes_per_pixel: *s32) #foreign libImGui;
ImFontAtlas_IsBuilt :: (self: *ImFontAtlas) -> bool #foreign libImGui;
ImFontAtlas_SetTexID :: (self: *ImFontAtlas, id: ImTextureID) #foreign libImGui;

ImFontAtlas_GetGlyphRangesDefault :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;
ImFontAtlas_GetGlyphRangesGreek :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;
ImFontAtlas_GetGlyphRangesKorean :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;
ImFontAtlas_GetGlyphRangesJapanese :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;
ImFontAtlas_GetGlyphRangesChineseFull :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;
ImFontAtlas_GetGlyphRangesChineseSimplifiedCommon :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;
ImFontAtlas_GetGlyphRangesCyrillic :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;
ImFontAtlas_GetGlyphRangesThai :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;
ImFontAtlas_GetGlyphRangesVietnamese :: (self: *ImFontAtlas) -> *ImWchar #foreign libImGui;

ImFontAtlas_AddCustomRectRegular :: (self: *ImFontAtlas, width: s32, height: s32) -> s32 #foreign libImGui;
ImFontAtlas_AddCustomRectFontGlyph :: (self: *ImFontAtlas, font: *ImFont, id: ImWchar, width: s32, height: s32, advance_x: float32, offset: ImVec2) -> s32 #foreign libImGui;
ImFontAtlas_GetCustomRectByIndex :: (self: *ImFontAtlas, index: s32) -> *ImFontAtlasCustomRect #foreign libImGui;

ImFontAtlas_CalcCustomRectUV :: (self: *ImFontAtlas, rect: *ImFontAtlasCustomRect, out_uv_min: *ImVec2, out_uv_max: *ImVec2) #foreign libImGui;

ImFont_t :: struct {
    IndexAdvanceX:       ImVector_float;
    FallbackAdvanceX:    float32;
    FontSize:            float32;

    IndexLookup:         ImVector_ImU16;
    Glyphs:              ImVector_ImFontGlyph;
    FallbackGlyph:       *ImFontGlyph;

    ContainerAtlas:      *ImFontAtlas;
    Sources:             *ImFontConfig;
    SourcesCount:        s16;
    EllipsisCharCount:   s16;
    EllipsisChar:        ImWchar;
    FallbackChar:        ImWchar;
    EllipsisWidth:       float32;
    EllipsisCharStep:    float32;
    Scale:               float32;
    Ascent:              float32;
    Descent:             float32;
    MetricsTotalSurface: s32;
    DirtyLookupTables:   bool;
    Used8kPagesMap:      [1] ImU8;

    #scope_module
    _:                   [0] u8 #align 8; // Force ImFont_t alignment to match the C/C++ equivalent
    #scope_export
}

ImFont_FindGlyph :: (self: *ImFont, c: ImWchar) -> *ImFontGlyph #foreign libImGui;
ImFont_FindGlyphNoFallback :: (self: *ImFont, c: ImWchar) -> *ImFontGlyph #foreign libImGui;
ImFont_GetCharAdvance :: (self: *ImFont, c: ImWchar) -> float32 #foreign libImGui;
ImFont_IsLoaded :: (self: *ImFont) -> bool #foreign libImGui;
ImFont_GetDebugName :: (self: *ImFont) -> *s8 #foreign libImGui;

ImFont_CalcTextSizeA :: (self: *ImFont, size: float32, max_width: float32, wrap_width: float32, text_begin: *s8) -> ImVec2 #foreign libImGui;
ImFont_CalcTextSizeAEx :: (self: *ImFont, size: float32, max_width: float32, wrap_width: float32, text_begin: *s8, text_end: *s8, remaining: **s8) -> ImVec2 #foreign libImGui;
ImFont_CalcWordWrapPositionA :: (self: *ImFont, scale: float32, text: *s8, text_end: *s8, wrap_width: float32) -> *s8 #foreign libImGui;
ImFont_RenderChar :: (self: *ImFont, draw_list: *ImDrawList, size: float32, pos: ImVec2, col: ImU32, c: ImWchar) #foreign libImGui;
ImFont_RenderText :: (self: *ImFont, draw_list: *ImDrawList, size: float32, pos: ImVec2, col: ImU32, clip_rect: ImVec4, text_begin: *s8, text_end: *s8, wrap_width: float32, cpu_fine_clip: bool) #foreign libImGui;

ImFont_BuildLookupTable :: (self: *ImFont) #foreign libImGui;
ImFont_ClearOutputData :: (self: *ImFont) #foreign libImGui;
ImFont_GrowIndex :: (self: *ImFont, new_size: s32) #foreign libImGui;
ImFont_AddGlyph :: (self: *ImFont, src_cfg: *ImFontConfig, c: ImWchar, x0: float32, y0: float32, x1: float32, y1: float32, u0: float32, v0: float32, u1: float32, v1: float32, advance_x: float32) #foreign libImGui;
ImFont_AddRemapChar :: (self: *ImFont, dst: ImWchar, src: ImWchar, overwrite_dst: bool) #foreign libImGui;
ImFont_IsGlyphRangeUnused :: (self: *ImFont, c_begin: u32, c_last: u32) -> bool #foreign libImGui;

ImGuiViewportFlags_ :: enum u32 {
    None              :: 0;
    IsPlatformWindow  :: 1;
    IsPlatformMonitor :: 2;
    OwnedByApp        :: 4;

    ImGuiViewportFlags_None              :: None;
    ImGuiViewportFlags_IsPlatformWindow  :: IsPlatformWindow;
    ImGuiViewportFlags_IsPlatformMonitor :: IsPlatformMonitor;
    ImGuiViewportFlags_OwnedByApp        :: OwnedByApp;
}

ImGuiViewport_t :: struct {
    ID:                ImGuiID;
    Flags:             ImGuiViewportFlags;
    Pos:               ImVec2;
    Size:              ImVec2;
    WorkPos:           ImVec2;
    WorkSize:          ImVec2;

    PlatformHandle:    *void;
    PlatformHandleRaw: *void;
}

ImGuiViewport_GetCenter :: (self: *ImGuiViewport) -> ImVec2 #foreign libImGui;
ImGuiViewport_GetWorkCenter :: (self: *ImGuiViewport) -> ImVec2 #foreign libImGui;

ImGuiPlatformIO_t :: struct {
    Platform_GetClipboardTextFn:  #type (ctx: *ImGuiContext) -> *s8 #c_call;
    Platform_SetClipboardTextFn:  #type (ctx: *ImGuiContext, text: *s8) -> void #c_call;
    Platform_ClipboardUserData:   *void;

    Platform_OpenInShellFn:       #type (ctx: *ImGuiContext, path: *s8) -> bool #c_call;
    Platform_OpenInShellUserData: *void;

    Platform_SetImeDataFn:        #type (ctx: *ImGuiContext, viewport: *ImGuiViewport, data: *ImGuiPlatformImeData) -> void #c_call;
    Platform_ImeUserData:         *void;

    Platform_LocaleDecimalPoint:  ImWchar;

    Renderer_RenderState:         *void;
}

ImGuiPlatformImeData_t :: struct {
    WantVisible:     bool;
    InputPos:        ImVec2;
    InputLineHeight: float32;
}

ImageImVec4 :: (user_texture_id: ImTextureID, image_size: ImVec2, uv0: ImVec2, uv1: ImVec2, tint_col: ImVec4, border_col: ImVec4) #foreign libImGui "ImGui_ImageImVec4";

PushButtonRepeat :: (repeat: bool) #foreign libImGui "ImGui_PushButtonRepeat";
PopButtonRepeat :: () #foreign libImGui "ImGui_PopButtonRepeat";
PushTabStop :: (tab_stop: bool) #foreign libImGui "ImGui_PushTabStop";
PopTabStop :: () #foreign libImGui "ImGui_PopTabStop";
GetContentRegionMax :: () -> ImVec2 #foreign libImGui "ImGui_GetContentRegionMax";
GetWindowContentRegionMin :: () -> ImVec2 #foreign libImGui "ImGui_GetWindowContentRegionMin";
GetWindowContentRegionMax :: () -> ImVec2 #foreign libImGui "ImGui_GetWindowContentRegionMax";

BeginChildFrame :: (id: ImGuiID, size: ImVec2) -> bool #foreign libImGui "ImGui_BeginChildFrame";
BeginChildFrameEx :: (id: ImGuiID, size: ImVec2, window_flags: ImGuiWindowFlags) -> bool #foreign libImGui "ImGui_BeginChildFrameEx";
EndChildFrame :: () #foreign libImGui "ImGui_EndChildFrame";

ShowStackToolWindow :: (p_open: *bool) #foreign libImGui "ImGui_ShowStackToolWindow";
ComboObsolete :: (label: *s8, current_item: *s32, old_callback: #type (user_data: *void, idx: s32, out_text: **s8) -> bool #c_call, user_data: *void, items_count: s32) -> bool #foreign libImGui "ImGui_ComboObsolete";
ComboObsoleteEx :: (label: *s8, current_item: *s32, old_callback: #type (user_data: *void, idx: s32, out_text: **s8) -> bool #c_call, user_data: *void, items_count: s32, popup_max_height_in_items: s32) -> bool #foreign libImGui "ImGui_ComboObsoleteEx";
ListBoxObsolete :: (label: *s8, current_item: *s32, old_callback: #type (user_data: *void, idx: s32, out_text: **s8) -> bool #c_call, user_data: *void, items_count: s32) -> bool #foreign libImGui "ImGui_ListBoxObsolete";
ListBoxObsoleteEx :: (label: *s8, current_item: *s32, old_callback: #type (user_data: *void, idx: s32, out_text: **s8) -> bool #c_call, user_data: *void, items_count: s32, height_in_items: s32) -> bool #foreign libImGui "ImGui_ListBoxObsoleteEx";

SetItemAllowOverlap :: () #foreign libImGui "ImGui_SetItemAllowOverlap";

PushAllowKeyboardFocus :: (tab_stop: bool) #foreign libImGui "ImGui_PushAllowKeyboardFocus";
PopAllowKeyboardFocus :: () #foreign libImGui "ImGui_PopAllowKeyboardFocus";

#scope_file
SDL_Window :: SDL.SDL_Window;
#scope_export

#scope_file
SDL_Renderer :: SDL.SDL_Renderer;
#scope_export

#scope_file
_SDL_GameController :: SDL.SDL_GameController;
#scope_export

#scope_file
SDL_Event :: SDL.SDL_Event;
#scope_export

ImTextureData_t :: struct {}
ImTextureData :: ImTextureData_t;

SDL2_InitForOpenGL :: (window: *SDL_Window, sdl_gl_context: *void) -> bool #foreign libImGui "cImGui_ImplSDL2_InitForOpenGL";
SDL2_InitForVulkan :: (window: *SDL_Window) -> bool #foreign libImGui "cImGui_ImplSDL2_InitForVulkan";
SDL2_InitForD3D :: (window: *SDL_Window) -> bool #foreign libImGui "cImGui_ImplSDL2_InitForD3D";
SDL2_InitForMetal :: (window: *SDL_Window) -> bool #foreign libImGui "cImGui_ImplSDL2_InitForMetal";
SDL2_InitForSDLRenderer :: (window: *SDL_Window, renderer: *SDL_Renderer) -> bool #foreign libImGui "cImGui_ImplSDL2_InitForSDLRenderer";
SDL2_InitForOther :: (window: *SDL_Window) -> bool #foreign libImGui "cImGui_ImplSDL2_InitForOther";
SDL2_Shutdown :: () #foreign libImGui "cImGui_ImplSDL2_Shutdown";
SDL2_NewFrame :: () #foreign libImGui "cImGui_ImplSDL2_NewFrame";
SDL2_ProcessEvent :: (event: *SDL_Event) -> bool #foreign libImGui "cImGui_ImplSDL2_ProcessEvent";

ImplSDL2_GamepadMode :: enum u32 {
    AutoFirst :: 0;
    AutoAll   :: 1;
    Manual    :: 2;

    ImGui_ImplSDL2_GamepadMode_AutoFirst :: AutoFirst;
    ImGui_ImplSDL2_GamepadMode_AutoAll   :: AutoAll;
    ImGui_ImplSDL2_GamepadMode_Manual    :: Manual;
}

SDL2_SetGamepadMode :: (mode: ImplSDL2_GamepadMode) #foreign libImGui "cImGui_ImplSDL2_SetGamepadMode";
SDL2_SetGamepadModeEx :: (mode: ImplSDL2_GamepadMode, manual_gamepads_array: **_SDL_GameController, manual_gamepads_count: s32) #foreign libImGui "cImGui_ImplSDL2_SetGamepadModeEx";

OpenGL3_Init :: () -> bool #foreign libImGui "cImGui_ImplOpenGL3_Init";
OpenGL3_InitEx :: (glsl_version: *s8) -> bool #foreign libImGui "cImGui_ImplOpenGL3_InitEx";
OpenGL3_Shutdown :: () #foreign libImGui "cImGui_ImplOpenGL3_Shutdown";
OpenGL3_NewFrame :: () #foreign libImGui "cImGui_ImplOpenGL3_NewFrame";
OpenGL3_RenderDrawData :: (draw_data: *ImDrawData) #foreign libImGui "cImGui_ImplOpenGL3_RenderDrawData";

OpenGL3_CreateFontsTexture :: () -> bool #foreign libImGui "cImGui_ImplOpenGL3_CreateFontsTexture";
OpenGL3_DestroyFontsTexture :: () #foreign libImGui "cImGui_ImplOpenGL3_DestroyFontsTexture";
OpenGL3_CreateDeviceObjects :: () -> bool #foreign libImGui "cImGui_ImplOpenGL3_CreateDeviceObjects";
OpenGL3_DestroyDeviceObjects :: () #foreign libImGui "cImGui_ImplOpenGL3_DestroyDeviceObjects";

#scope_file

SDL :: #import "SDL";
