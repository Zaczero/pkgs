# OpenGL procedure tables

On Linux, `#import "GL"` uses the system `libGL` and X11. Install their
linker files for the target.

On Windows, link the SDK opengl32 and kernel32 libraries and use a current
WGL context. On macOS, use OpenGL.framework with a current NSOpenGLContext.
The default resolver looks up extensions through WGL (falling back to the
linked DLL for core exports) or the framework. A failed provider lookup
clears the destination table. No context or library handle is transferred.

Make a context current before calling `gl_load(*gl)` and check context support
before using an extension. The default table covers desktop GL through 4.6 and
selected extensions. Use `#import "GL"(ENABLE_ALL_EXTENSIONS = true)` for the
full GL registry, including ES names. This is not a separate ES loader.

## Binding sources

`gl_core.jai` and `gl_all.jai` are Jai adaptations of `gl.xml`, `glx.xml`
and `wgl.xml` from the Khronos OpenGL Registry. Copyright 2013-2026 The
Khronos Group Inc. See [Apache License 2.0](LICENSE.txt). Registry commit:
`1cdd228e34966dd6b95bd203e9f84faba0f371a1`.
