// Preserve common C++ call shapes when the C bridge spells overloads with Ex.
#scope_file
Label :: type_of(GetVersion());
#scope_export
CreateContext :: () -> *ImGuiContext { return CreateContext(null); }
DestroyContext :: () { DestroyContext(null); }
Begin :: (name: Label, open: *bool = null) -> bool { return Begin(name, open, 0); }
Button :: (label: Label, size: ImVec2) -> bool { return ButtonEx(label, size); }
SliderFloat :: (label: Label, value: *float32, low: float32, high: float32, format: Label, flags: ImGuiSliderFlags = 0) -> bool {
    return SliderFloatEx(label, value, low, high, format, flags);
}
OpenGL3_Init :: (glsl_version: Label) -> bool { return OpenGL3_InitEx(glsl_version); }
