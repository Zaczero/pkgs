# Invoked after FreeType's project() loads the C toolchain. Capture ordinary
# and cached toolchain variables alike, using CMake's compile/link precedence.
# Darwin's -isysroot comes from the Apple platform setting, not the
# generic cross-toolchain variables. Record the effective SDK, never its
# spelling, through the same compile/link identity calculation.
if(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
  if(NOT IS_ABSOLUTE "${CMAKE_OSX_SYSROOT}" OR NOT IS_DIRECTORY "${CMAKE_OSX_SYSROOT}")
    message(FATAL_ERROR "Expected an absolute macOS SDK directory: ${CMAKE_OSX_SYSROOT}")
  endif()
  foreach(root CMAKE_SYSROOT CMAKE_SYSROOT_COMPILE CMAKE_SYSROOT_LINK)
    if(${root} AND NOT "${${root}}" STREQUAL "${CMAKE_OSX_SYSROOT}")
      message(FATAL_ERROR "${root} conflicts with CMAKE_OSX_SYSROOT")
    endif()
  endforeach()
  file(WRITE "${CMAKE_BINARY_DIR}/jai-compile-sysroot" "${CMAKE_OSX_SYSROOT}")
  file(WRITE "${CMAKE_BINARY_DIR}/jai-link-sysroot" "${CMAKE_OSX_SYSROOT}")
  return()
endif()

if(DEFINED CMAKE_SYSROOT_COMPILE)
  file(WRITE "${CMAKE_BINARY_DIR}/jai-compile-sysroot" "${CMAKE_SYSROOT_COMPILE}")
else()
  file(WRITE "${CMAKE_BINARY_DIR}/jai-compile-sysroot" "${CMAKE_SYSROOT}")
endif()
if(DEFINED CMAKE_SYSROOT_LINK)
  file(WRITE "${CMAKE_BINARY_DIR}/jai-link-sysroot" "${CMAKE_SYSROOT_LINK}")
else()
  file(WRITE "${CMAKE_BINARY_DIR}/jai-link-sysroot" "${CMAKE_SYSROOT}")
endif()

# FreeType adds a DLL version resource to both targets. llvm-ar would archive
# the raw .res as a non-COFF member of the static library. Keep the resource
# on the DLL, where Windows can consume it.
if(WIN32 AND NOT BUILD_SHARED_LIBS)
  set_source_files_properties("${CMAKE_SOURCE_DIR}/src/base/ftver.rc"
    PROPERTIES HEADER_FILE_ONLY TRUE)
endif()
