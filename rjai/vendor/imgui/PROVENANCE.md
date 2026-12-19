# Dear ImGui 1.91.9b

Source: [Dear ImGui release archive](https://github.com/ocornut/imgui/archive/refs/tags/v1.91.9b.tar.gz).

Released March 17, 2025. The downloaded archive SHA256 is
`8e1bbc76c71d74fef2fb85db7e7ca8eba13d6a86623c54992b60162db554ffdb`.
This subset contains the core and SDL2/OpenGL3 backends, not `imgui_demo.cpp`.
`PROVENANCE.md` is the only addition to the selected upstream files.

## License

Dear ImGui is distributed under the MIT license. Retain `LICENSE.txt` and its
copyright notice with the provider.

The [MIT terms](LICENSE.txt) also apply to these embedded components under
their respective notices:

- ProggyClean.ttf in [imgui_draw.cpp](imgui_draw.cpp): Copyright (c) 2004,
  2005 Tristan Grimmer.
- Khronos OpenGL declarations in [imgui_impl_opengl3_loader.h](backends/imgui_impl_opengl3_loader.h):
  Copyright 2013-2020 The Khronos Group Inc. The loader itself carries its
  own public-domain dedication in that file.

The RJAI archives supply the C adapter, not the Dear ImGui or SDL2 libraries.
See [the module guide](../../modules/ImGui/provider.md) for matching libraries,
the Dear Bindings generator and the adapter’s own notice.
