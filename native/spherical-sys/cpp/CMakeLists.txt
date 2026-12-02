cmake_minimum_required(VERSION 3.18)
project(gometry_spherical LANGUAGES CXX)

# The extracted upstream sources live in the CMake build directory. Map both
# that tree and this package so debug paths and __FILE__ are checkout-independent.
# In GDB, use `set substitute-path gometry-spherical-build <build-dir>` and
# `set substitute-path gometry-spherical-source <package-dir>` to inspect them.
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  add_compile_options(
    "-ffile-prefix-map=${CMAKE_CURRENT_BINARY_DIR}=gometry-spherical-build"
    "-ffile-prefix-map=${CMAKE_CURRENT_SOURCE_DIR}=gometry-spherical-source")
endif()

# MSVC diagnoses lambdas in the pinned S2/Abseil headers as unevaluated
# operands (C3477) in C++17 mode. S2 reads this setting from the cache;
# its headers, Abseil, and the bridge must all use the same dialect.
if(MSVC)
  set(CMAKE_CXX_STANDARD 20 CACHE STRING "Spherical backend C++ dialect" FORCE)
  # C++ exceptions are translated at the C ABI. Unwind C++ objects in the
  # dependencies as well as in the bridge that catches those exceptions.
  add_compile_options(/EHsc)
else()
  set(CMAKE_CXX_STANDARD 17)
endif()
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(ABSL_BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(ABSL_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
set(ABSL_PROPAGATE_CXX_STD ON CACHE BOOL "" FORCE)
set(BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
set(S2_ENABLE_INSTALL OFF CACHE BOOL "" FORCE)
set(S2_USE_SYSTEM_INCLUDES ON CACHE BOOL "" FORCE)

# Both sources travel with the source artifact. Configuration never downloads.
file(ARCHIVE_EXTRACT INPUT "${GOMETRY_ABSEIL_ARCHIVE}"
     DESTINATION "${CMAKE_CURRENT_BINARY_DIR}/sources")
file(ARCHIVE_EXTRACT INPUT "${GOMETRY_S2_ARCHIVE}"
     DESTINATION "${CMAKE_CURRENT_BINARY_DIR}/sources")
# The pinned S2 release needs Abseil's public exception API, structural index
# admission and exact endpoint contacts in zero-separation construction.
# Keep these changes in one reviewable upstream-source patch; remove individual
# hunks when S2 supplies the fixes.
# Archives are freshly extracted above on each configure, so applying the patch
# never depends on an earlier configure's modified source tree.
find_package(Git REQUIRED)
function(patch_bundled_source directory patch)
  execute_process(
    COMMAND "${CMAKE_COMMAND}" -E env
            "GIT_CEILING_DIRECTORIES=${CMAKE_CURRENT_BINARY_DIR}/sources"
            "${GIT_EXECUTABLE}" apply --whitespace=nowarn
            "${CMAKE_CURRENT_SOURCE_DIR}/${patch}"
    WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/sources/${directory}"
    RESULT_VARIABLE patch_result
    ERROR_VARIABLE patch_error)
  if(NOT patch_result EQUAL 0)
    message(FATAL_ERROR "Cannot apply ${patch} to ${directory}: ${patch_error}")
  endif()
endfunction()
patch_bundled_source(s2geometry-0.14.0 s2-compatibility.patch)
patch_bundled_source(abseil-cpp-20260817.0 abseil-compatibility.patch)
configure_file(index_limits.h
    "${CMAKE_CURRENT_BINARY_DIR}/sources/s2geometry-0.14.0/src/s2/gometry_index_limits.h"
    COPYONLY)

add_subdirectory("${CMAKE_CURRENT_BINARY_DIR}/sources/abseil-cpp-20260817.0"
                 abseil EXCLUDE_FROM_ALL)
add_subdirectory("${CMAKE_CURRENT_BINARY_DIR}/sources/s2geometry-0.14.0"
                 s2 EXCLUDE_FROM_ALL)

add_library(gometry_spherical STATIC bridge.cc selected_query.cc direct_ops.cc)
target_include_directories(gometry_spherical SYSTEM PRIVATE
  "${CMAKE_CURRENT_BINARY_DIR}/sources/s2geometry-0.14.0/src"
  "${CMAKE_CURRENT_BINARY_DIR}/sources/abseil-cpp-20260817.0")
target_link_libraries(gometry_spherical PRIVATE s2)
if(MSVC)
  # S2's directory-local definitions do not reach this header consumer.
  target_compile_definitions(gometry_spherical PRIVATE _USE_MATH_DEFINES NOMINMAX)
  target_compile_options(gometry_spherical PRIVATE /W4 /WX)
else()
  target_compile_options(gometry_spherical PRIVATE -Wall -Wextra -Werror)
endif()

# Reverse postorder puts every archive after all of its dependents, including
# diamonds in the Abseil graph. Interface-only targets participate in ordering.
function(visit_native target)
  if(NOT TARGET "${target}")
    return()
  endif()
  get_target_property(alias "${target}" ALIASED_TARGET)
  if(alias)
    set(target "${alias}")
  endif()
  get_property(visited GLOBAL PROPERTY GOMETRY_NATIVE_VISITED)
  if("${target}" IN_LIST visited)
    return()
  endif()
  set_property(GLOBAL APPEND PROPERTY GOMETRY_NATIVE_VISITED "${target}")
  get_target_property(type "${target}" TYPE)
  if(type STREQUAL "INTERFACE_LIBRARY")
    get_target_property(dependencies "${target}" INTERFACE_LINK_LIBRARIES)
  else()
    get_target_property(dependencies "${target}" LINK_LIBRARIES)
  endif()
  foreach(dependency IN LISTS dependencies)
    string(REGEX REPLACE "^\\$<LINK_ONLY:(.*)>$" "\\1" dependency "${dependency}")
    visit_native("${dependency}")
  endforeach()
  if(type STREQUAL "STATIC_LIBRARY")
    set_property(GLOBAL APPEND PROPERTY GOMETRY_NATIVE_ARCHIVES "${target}")
  endif()
endfunction()

visit_native(gometry_spherical)
get_property(archives GLOBAL PROPERTY GOMETRY_NATIVE_ARCHIVES)
list(REVERSE archives)
set(manifest "")
foreach(archive IN LISTS archives)
  install(FILES "$<TARGET_FILE:${archive}>" DESTINATION lib)
  string(APPEND manifest "$<TARGET_FILE_BASE_NAME:${archive}>\n")
endforeach()
file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/native-libraries.txt"
     CONTENT "${manifest}")
install(FILES "${CMAKE_CURRENT_BINARY_DIR}/native-libraries.txt" DESTINATION .)
