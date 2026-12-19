I :: #import "ImGui";
#assert I.ImGuiDir_None == -1 && I.ImGuiSortDirection_None == 0;
#assert I.ImGuiDir_COUNT == 4 && I.ImGuiMouseSource_COUNT == 3;
#assert I.ImplSDL2_GamepadMode.AutoFirst == .ImGui_ImplSDL2_GamepadMode_AutoFirst;

inspect_draw :: (list: *I.ImDrawList, cmd: *I.ImDrawCmd) #c_call {
    observed := cast(**I.ImDrawList) cmd.UserCallbackData;
    observed.* = list;
}

main :: () -> s32 {
    if !I.DebugCheckVersionAndDataLayout(xx I.IMGUI_VERSION.data,
        size_of(I.ImGuiIO), size_of(I.ImGuiStyle), size_of(I.ImVec2), size_of(I.ImVec4),
        size_of(I.ImDrawVert), size_of(I.ImDrawIdx)) return 8;
    observed: *I.ImDrawList;
    ctx := I.CreateContext();
    if !ctx return 1;
    defer I.DestroyContext(ctx);
    io := I.GetIO();
    io.IniFilename = null;
    io.DisplaySize.x = 640;
    io.DisplaySize.y = 480;
    io.DeltaTime = 0.016;
    pixels: *u8;
    w, h, stride: s32;
    I.ImFontAtlas_GetTexDataAsRGBA32(io.Fonts, *pixels, *w, *h, *stride);
    if !pixels || w < 1 || h < 1 || stride != 4 return 2;
    for 0..1 {
        I.NewFrame();
        I.SetNextWindowSize(.{240, 160}, 0);
        if I.Begin(xx "Frame".data) {
            size := I.GetWindowSize();
            if size.x != 240 || size.y != 160 return 9;
            // Follow the callback through the C bridge and the actual command buffer.
            list := I.GetWindowDrawList();
            observed = null;
            I.ImDrawList_AddCallback(list, inspect_draw, *observed);
            for i: 0..list.CmdBuffer.Size-1 {
                cmd := *list.CmdBuffer.Data[i];
                if cmd.UserCallbackData == *observed {
                    if cmd.UserCallback != inspect_draw return 4;
                    cmd.UserCallback(list, cmd);
                }
            }
            if observed != list return 5;
            I.Button(xx "Button".data);
            I.Text(xx "Value %d".data, cast(s32) 42);
            v: float32 = 0.5;
            enabled := true;
            I.SliderFloat(xx "Slider".data, *v, 0, 1);
            I.Checkbox(xx "Checkbox".data, *enabled);
        }
        I.End();
        I.Render();
    }
    if !observed return 6;
    draw := I.GetDrawData();
    if !draw || !draw.Valid || draw.CmdListsCount < 1 || draw.TotalVtxCount < 1 || draw.TotalIdxCount < 1 return 3;
    return 0;
}
