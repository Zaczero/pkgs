#include "imgui.h"

#include <cstddef>
#include <cstdio>

#define TYPE(T) std::printf("type|%s|%zu|%zu\n", #T, sizeof(T), alignof(T))
#define FIELD(T, F) std::printf("field|%s|%s|%zu\n", #T, #F, offsetof(T, F))
#define VALUE(T, V) std::printf("value|%s|%s|%lld\n", #T, #V, (long long)(V))

int main() {
    TYPE(ImGuiIO);
    FIELD(ImGuiIO, DisplaySize);
    FIELD(ImGuiIO, DeltaTime);
    FIELD(ImGuiIO, ConfigFlags);
    FIELD(ImGuiIO, BackendFlags);
    FIELD(ImGuiIO, WantCaptureMouse);
    FIELD(ImGuiIO, WantCaptureKeyboard);

    TYPE(ImGuiStyle);
    FIELD(ImGuiStyle, Alpha);
    FIELD(ImGuiStyle, WindowPadding);
    FIELD(ImGuiStyle, WindowRounding);
    FIELD(ImGuiStyle, FramePadding);
    FIELD(ImGuiStyle, Colors);

    TYPE(ImDrawData);
    FIELD(ImDrawData, Valid);
    FIELD(ImDrawData, CmdListsCount);
    FIELD(ImDrawData, TotalIdxCount);
    FIELD(ImDrawData, TotalVtxCount);
    FIELD(ImDrawData, CmdLists);
    FIELD(ImDrawData, DisplayPos);
    FIELD(ImDrawData, DisplaySize);
    FIELD(ImDrawData, FramebufferScale);

    TYPE(ImDrawList);
    FIELD(ImDrawList, CmdBuffer);
    FIELD(ImDrawList, IdxBuffer);
    FIELD(ImDrawList, VtxBuffer);
    FIELD(ImDrawList, _VtxCurrentIdx);

    TYPE(ImDrawCmd);
    FIELD(ImDrawCmd, ClipRect);
    FIELD(ImDrawCmd, TextureId);
    FIELD(ImDrawCmd, VtxOffset);
    FIELD(ImDrawCmd, IdxOffset);
    FIELD(ImDrawCmd, ElemCount);
    FIELD(ImDrawCmd, UserCallback);
    FIELD(ImDrawCmd, UserCallbackData);

    TYPE(ImDrawVert);
    FIELD(ImDrawVert, pos);
    FIELD(ImDrawVert, uv);
    FIELD(ImDrawVert, col);

    TYPE(ImFontAtlas);
    FIELD(ImFontAtlas, Flags);
    FIELD(ImFontAtlas, TexID);
    FIELD(ImFontAtlas, TexWidth);
    FIELD(ImFontAtlas, TexHeight);
    FIELD(ImFontAtlas, TexPixelsAlpha8);
    FIELD(ImFontAtlas, TexPixelsRGBA32);
    FIELD(ImFontAtlas, Fonts);

    TYPE(ImVec2);
    FIELD(ImVec2, x);
    FIELD(ImVec2, y);
    TYPE(ImVec4);
    FIELD(ImVec4, x);
    FIELD(ImVec4, y);
    FIELD(ImVec4, z);
    FIELD(ImVec4, w);

    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_None);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_AlwaysAutoResize);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_HorizontalScrollbar);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_NoTitleBar);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_NoResize);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_NoMove);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_NoScrollbar);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_NoCollapse);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_NoSavedSettings);
    VALUE(ImGuiWindowFlags, ImGuiWindowFlags_NoInputs);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_None);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_Resizable);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_Reorderable);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_Hideable);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_Sortable);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_RowBg);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_BordersOuter);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_Borders);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_NoBordersInBody);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_ScrollX);
    VALUE(ImGuiTableFlags, ImGuiTableFlags_ScrollY);
    VALUE(ImGuiTableColumnFlags, ImGuiTableColumnFlags_None);
    VALUE(ImGuiTableColumnFlags, ImGuiTableColumnFlags_DefaultHide);
    VALUE(ImGuiTableColumnFlags, ImGuiTableColumnFlags_DefaultSort);
    VALUE(ImGuiTableColumnFlags, ImGuiTableColumnFlags_WidthStretch);
    VALUE(ImGuiTableColumnFlags, ImGuiTableColumnFlags_WidthFixed);
    VALUE(ImGuiSelectableFlags, ImGuiSelectableFlags_None);
    VALUE(ImGuiSelectableFlags, ImGuiSelectableFlags_SpanAllColumns);
    VALUE(ImGuiSelectableFlags, ImGuiSelectableFlags_AllowDoubleClick);
    VALUE(ImGuiTreeNodeFlags, ImGuiTreeNodeFlags_None);
    VALUE(ImGuiTreeNodeFlags, ImGuiTreeNodeFlags_Selected);
    VALUE(ImGuiTreeNodeFlags, ImGuiTreeNodeFlags_DefaultOpen);
    VALUE(ImGuiTreeNodeFlags, ImGuiTreeNodeFlags_Leaf);
    VALUE(ImGuiTreeNodeFlags, ImGuiTreeNodeFlags_SpanAvailWidth);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_Alpha);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_WindowPadding);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_WindowRounding);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_CellPadding);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_ChildBorderSize);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_FrameBorderSize);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_FrameRounding);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_IndentSpacing);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_PopupBorderSize);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_PopupRounding);
    VALUE(ImGuiStyleVar, ImGuiStyleVar_WindowBorderSize);
    VALUE(ImGuiCol, ImGuiCol_Text);
    VALUE(ImGuiCol, ImGuiCol_TextDisabled);
    VALUE(ImGuiCol, ImGuiCol_WindowBg);
    VALUE(ImGuiCol, ImGuiCol_Border);
    VALUE(ImGuiCol, ImGuiCol_FrameBg);
    VALUE(ImGuiCol, ImGuiCol_Button);
    VALUE(ImGuiCol, ImGuiCol_ButtonHovered);
    VALUE(ImGuiCol, ImGuiCol_ButtonActive);
    VALUE(ImGuiCol, ImGuiCol_Header);
    VALUE(ImGuiCol, ImGuiCol_HeaderHovered);
    VALUE(ImGuiCol, ImGuiCol_HeaderActive);
    VALUE(ImGuiCol, ImGuiCol_MenuBarBg);
    VALUE(ImGuiCol, ImGuiCol_PopupBg);
    VALUE(ImGuiCol, ImGuiCol_SliderGrab);
    VALUE(ImGuiCond, ImGuiCond_None);
    VALUE(ImGuiCond, ImGuiCond_Always);
    VALUE(ImGuiCond, ImGuiCond_Once);
    VALUE(ImGuiCond, ImGuiCond_FirstUseEver);
    VALUE(ImGuiSortDirection, ImGuiSortDirection_None);
    VALUE(ImGuiSortDirection, ImGuiSortDirection_Ascending);
    VALUE(ImGuiSortDirection, ImGuiSortDirection_Descending);

}
