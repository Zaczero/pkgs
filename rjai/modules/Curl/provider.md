# System libcurl

Install libcurl for the target. For `#run`, also put the host library on the
host loader’s search path. Use only APIs and options supported by the installed
version. Mail needs SMTP, MIME and (for STARTTLS) TLS support.

- **Linux:** Install the libcurl development package (`libcurl.so` for linking,
  `libcurl.so.4` at runtime).
- **macOS:** Link the SDK’s `-lcurl`.
- **Windows:** Build upstream curl as a shared library with MSVC in Release
  mode. `curl.exe` alone is not enough. Use these CMake options for x64,
  replacing `-A x64` with `-A ARM64` for ARM64:

  ```text
  -A x64 -DBUILD_SHARED_LIBS=ON -DBUILD_STATIC_LIBS=OFF
  -DCURL_USE_SCHANNEL=ON -DENABLE_UNICODE=ON -DCURL_USE_LIBPSL=OFF
  ```

  Put the target `libcurl.lib` on the linker path and `libcurl.dll` and its
  dependencies on the executable’s search path. Mail rejects attachments on
  non-Unicode Windows builds.

Use `curl_long` for C `long` varargs and `getinfo` output (32 bits on Windows,
64 on macOS and Linux). `curl_off_t` stays 64 bits. Do not mix host and target
layouts in cross-build `#run` calls.

## Binding sources

The bindings use libclang 21.1.8, glibc 2.44 and the public curl 8.23.0 headers
from the x86-64 development package in NixOS 26.05.11150 (`825e2028c29b`).
The combined header digest (SHA-256 of the `sha256sum` output for
`curl/*.h` in filename order under `include`, C locale) is
`bd9afb07d8a699e614d8e9c79688672ae393437ecb1d430fd1e1e0b458d41aee`.

Both Linux `libcurl.so` inputs exported the same 100 `curl_` names:

- x86-64, 8.23.0, SHA-256 `1a1e89e7434223e7da2ddce076009cc8ba1f4adbebb01c8fa154bcca013ecd33`.
- AArch64, 8.22.0, SHA-256 `0d9ac5f705e33ee2668df5339bfdba31a7b69957e1cdac78c071d3d621b1ad87`.
