// Finds the libraries a generator names and reads the symbols they export,
// which decide the `#foreign` library of every function and variable.
//
// Read target-native export tables and archive indexes, never load a library.

#scope_module

#load "native_symbols.jai";

// Results describe only this scanner's file and symbol-table inspection, not
// whether a later Jai loader or native linker will select the same provider.
Library_Inspection_Status :: enum {
    IO_FAILURE;
    UNSUPPORTED;
    MALFORMED;
    NO_SYMBOL_TABLE;  // A valid object without an index: its exports are unknown.
    VALID_NO_SYMBOLS; // No externally visible symbols, not an unknown set.
    SYMBOLS_FOUND;
    GENERATION_FAILURE;
}

find_libraries :: (generation: *Generator_State) {
    if !generation.success return;
    generator := generation.generator;
    options := *generator.options;
    for * options.libraries {
        add_library(generation, it, options.library_search_paths, false);
        if !generation.success return;
    }
    for * options.system_libraries {
        add_library(generation, it, options.system_library_search_paths, true);
        if !generation.success return;
    }
    validate_library_identifiers(generation);
}

// A visitor can replace or grow the public array, or edit the bytes in an
// existing record. Keep the inspected provider with the map, never a pointer
// from the public graph to private data that expires on return.
Library_Symbols :: struct {
    using #as symbols: Name_Map;
    filename, path: string;
    is_system, is_static: bool;
    exports_known: bool;
}

validate_library_providers :: (generation: *Generator_State) -> bool {
    generator := generation.generator;
    options := *generator.options;
    if options.os != generation.library_os || options.cpu != generation.library_cpu
        || options.generated_library_path_prefix != generation.library_prefix
    {
        report_error(generation, "Bindings_Generator: set the target and library prefix before generation, not in a callback.");
        return false;
    }
    for * generation.library_symbols {
        if it_index < generator.libraries.count {
            current := *generator.libraries[it_index];
            if current.filename == it.filename && current.path == it.path
                && current.is_system == it.is_system && current.is_static == it.is_static continue;
        }
        report_error(generation, "Bindings_Generator: callback changed library % (%). Set the provider and order in the options; rename only its identifier.", it_index, it.filename);
        return false;
    }
    return generation.success;
}

validate_library_identifiers :: (generation: *Generator_State) -> bool {
    libraries := generation.generator.libraries;
    names: Name_Map;
    names.allocator = generation.allocator;
    defer dispose_name_map(*names);
    for * libraries {
        if !it.identifier {
            report_error(generation, "Bindings_Generator: library % has no identifier.", it.filename);
            return false;
        }
        if it_index >= generation.library_symbols.count && it.path {
            report_error(generation, "Bindings_Generator: set filename, not the inspection path, on appended library %.", it.identifier);
            return false;
        }
        if libraries.count == 1 break;
        prior := cast(*Generator_Library) map_find(*names, it.identifier);
        if prior {
            report_error(generation, "Bindings_Generator: % and % share the library identifier %. Set distinct Library.identifier values.", prior.filename, it.filename, it.identifier);
            return false;
        }
        if !map_set(*names, it.identifier, it) {
            report_error(generation, "Bindings_Generator: could not record the identifier of library %.", it.filename);
            return false;
        }
    }
    return generation.success;
}

library_search_path :: (generation: *Generator_State, directory: string, name: string, child := "") -> string {
    if !generation.success return "";
    push_allocator(generation.allocator);
    // The path can also appear in source consumed on another host. Use
    // portable separators; path_join preserves verbatim Windows roots.
    path := path_join(directory, name, child);
    if !path {
        report_error(generation, "Bindings_Generator: could not build library search path for %.", name);
        return "";
    }
    array_add(*generation.owned_strings, path);
    return path;
}

// A separator in the projected operand turns even a system request into
// a path. The output prefix relocates that path, not the inspection roots.
project_library_request :: (filename: string, prefix: string, is_system: bool) -> bool {
    return !is_system || contains_any_character(filename, "/\\") || contains_any_character(prefix, "/\\");
}

// Bare Unix system names use -l: "geom.core" and "libgeom.core" both
// inspect libgeom.core.so, never a sibling geom.core.so. A project may
// instead have either spelling, with the authored stem taking priority.
add_unix_library_candidates :: (
    generation: *Generator_State, candidates: *[..] string, path: string, project: bool,
) -> bool {
    macos := generation.generator.options.os == .MACOS;
    leaf := path_filename(path);
    if !project {
        // Darwin ld searches SDK text stubs before dynamic images. Don't
        // inspect an unrelated binary when a stub wins the lookup.
        if !begins_with(leaf, "lib") path = format_operation_string(generation, "%lib%", path_strip_filename(path), leaf);
        if macos && !add_graph_items(generation, candidates,
            format_operation_string(generation, "%.tbd", path),
            format_operation_string(generation, "%.dylib", path),
        ) return false;
        return add_graph_items(generation, candidates,
            format_operation_string(generation, "%.so", path),
            format_operation_string(generation, "%.a", path),
        );
    }
    shared := ifx macos then ".dylib" else ".so";
    if !add_graph_items(generation, candidates, path,
        format_operation_string(generation, "%%", path, shared),
        format_operation_string(generation, "%.a", path),
    ) return false;
    if begins_with(leaf, "lib") return true;
    directory := path_strip_filename(path);
    return add_graph_items(generation, candidates,
        format_operation_string(generation, "%lib%%", directory, leaf, shared),
        format_operation_string(generation, "%lib%.a", directory, leaf),
    );
}

add_library :: (generation: *Generator_State, library: *Library, search_paths: [] string, is_system: bool) {
    if !generation.success return;
    generator := generation.generator;
    entry: Generator_Library;
    symbols: Name_Map;
    symbols.allocator = generation.allocator;
    defer dispose_name_map(*symbols);
    entry.filename  = library.filename;
    entry.is_system = is_system;
    identifier_owned := !library.identifier;
    path_owned: bool;
    defer {
        if identifier_owned free(entry.identifier.data, generation.allocator);
        if path_owned free(entry.path.data, generation.allocator);
    }
    windows := generator.options.os == .WINDOWS;
    base := ifx windows then windows_library_base(library.filename) else strip_library_extension(library.filename);
    entry.identifier = ifx library.identifier then library.identifier else identifier_from_file_name(generation, path_filename(base));
    if !generation.success return;

    project := project_library_request(library.filename, generator.options.generated_library_path_prefix, is_system);
    has_path := path_filename(library.filename) != library.filename;
    exact := system_library_filename(library.filename, generator.options.os);
    // Unix project generators also accept bare stems like a.fat. If the
    // literal file is absent, emit the selected filename with its suffix.
    if project exact = !project_library_stem(library.filename) && (windows || has_path || exact);
    candidates: [..] string;
    candidates.allocator = generation.allocator;
    defer array_free(candidates);
    directories := search_paths;
    current_directory := string.["."];
    if !directories.count || has_path directories = current_directory;
    // Keep the framework request for #library,system; only the inspector
    // needs the path to the executable inside the bundle.
    framework_suffix := ".framework";
    if !project && generator.options.os == .MACOS && !has_path
        && ends_with(library.filename, framework_suffix) && library.filename.count > framework_suffix.count
    {
        executable := slice(library.filename, 0, library.filename.count - framework_suffix.count);
        for directory: directories {
            candidate := library_search_path(generation, directory, library.filename, executable);
            stub := format_operation_string(generation, "%.tbd", path_strip_extension(candidate));
            if !add_graph_items(generation, *candidates, stub, candidate) return;
        }
    } else {
        for directory: directories {
            stem := ifx has_path then library.filename else library_search_path(generation, directory, library.filename);
            if !generation.success return;
            if exact {
                if !project && generator.options.os == .MACOS && ends_with(stem, ".dylib") {
                    stub := format_operation_string(generation, "%.tbd", path_strip_extension(stem));
                    if !add_graph_items(generation, *candidates, stub) return;
                }
                if !add_graph_items(generation, *candidates, stem) return;
            } else if windows {
                // The linked archive, not a sibling DLL, decides data storage.
                if project {
                    if !add_graph_items(generation, *candidates, stem) return;
                    if !add_graph_items(generation, *candidates, format_operation_string(generation, "%.dll.lib", stem)) return;
                }
                if !add_graph_items(generation, *candidates, format_operation_string(generation, "%.lib", stem)) return;
            } else if !add_unix_library_candidates(generation, *candidates, stem, project) return;
        }
        if windows && !exact {
            for directory: directories {
                stem := ifx has_path then library.filename else library_search_path(generation, directory, library.filename);
                if !add_graph_items(generation, *candidates, format_operation_string(generation, "%.dll", stem)) return;
            }
        }
    }

    // Stop at the first linker input, not the first one with an export
    // map. A script, for example, hides an archive with the same stem.
    // Only a Unix project request can skip a *known empty* provider for
    // another directory: the generated path names that directory explicitly.
    selected, empty_directory: string;
    status := Library_Inspection_Status.IO_FAILURE;
    for candidate: candidates {
        if selected && path_strip_filename(candidate) == empty_directory continue;
        result, is_static := inspect_library_file(generation, candidate, *symbols);
        if !generation.success return;
        if result == .IO_FAILURE continue;
        next_directory := result == .VALID_NO_SYMBOLS && !windows && !is_system;
        if !selected || !next_directory {
            selected = candidate;
            status = result;
            entry.is_static = is_static;
        }
        if !next_directory break;
        empty_directory = path_strip_filename(candidate);
    }

    exports_known := status == .SYMBOLS_FOUND || status == .VALID_NO_SYMBOLS;
    // Keep an unsupported literal request as authored. An inferred path,
    // even one without a readable symbol table, must survive printing.
    if selected && (exports_known || selected != library.filename) {
        entry.path = copy_graph_string(generation, selected);
        if !generation.success return;
        path_owned = true;
    }
    if !exports_known && generation.log_results {
        if selected {
            log("Warning: could not inspect exports of \"%\". Keeping declarations not claimed by another library.", selected);
        } else {
            log(
                "Warning: could not read exported symbols for library \"%\" (tried \"%\"). Check Generate_Bindings_Options.%. Linker resolution still uses this library for symbols no inspected library claims.",
                library.filename, join_temporary(candidates, "\", \""),
                ifx is_system then "system_libraries and system_library_search_paths" else "libraries and library_search_paths",
            );
        }
    }
    if !publish_library_symbols(generation, entry, *symbols, exports_known) return;
    identifier_owned = false;
    path_owned = false;
}

publish_library_symbols :: (generation: *Generator_State, library: Generator_Library, symbols: *Name_Map, exports_known: bool) -> bool {
    // The public record and its private symbol map are one lookup unit.
    generator := generation.generator;
    library_count := generator.libraries.count;
    symbols_count := generation.library_symbols.count;
    if library_count != symbols_count || library_count < 0 ||
       library_count > generator.libraries.allocated ||
       symbols_count > generation.library_symbols.allocated ||
       (generator.libraries.allocated > 0 && !generator.libraries.data) ||
       (generation.library_symbols.allocated > 0 && !generation.library_symbols.data) {
        report_error(generation, "Bindings_Generator: library records and symbol maps are inconsistent.");
        return false;
    }
    target_count, count_valid := checked_symbol_add(library_count, 1);
    if !count_valid {
        report_error(generation, "Bindings_Generator: library count overflows.");
        return false;
    }

    provider: Library_Symbols;
    provider.symbols = symbols.*;
    provider.filename = copy_operation_string(generation, library.filename);
    provider.path = ifx library.path == library.filename then provider.filename else copy_operation_string(generation, library.path);
    if !generation.success return false;
    provider.is_system = library.is_system;
    provider.is_static = library.is_static;
    provider.exports_known = exports_known;

    if target_count <= generator.libraries.allocated && target_count <= generation.library_symbols.allocated {
        generator.libraries.data[library_count] = library;
        generation.library_symbols.data[symbols_count] = provider;
        generator.libraries.count = target_count;
        generation.library_symbols.count = target_count;
        symbols.* = .{};
        return true;
    }

    old_capacity := ifx generator.libraries.allocated > generation.library_symbols.allocated then generator.libraries.allocated else generation.library_symbols.allocated;
    capacity, capacity_valid := capacity_for_growth(old_capacity, size_of(Generator_Library), size_of(Library_Symbols));
    if !capacity_valid {
        report_error(generation, "Bindings_Generator: could not calculate paired library storage capacity.");
        return false;
    }
    if capacity < target_count {
        report_error(generation, "Bindings_Generator: paired library storage capacity is too small.");
        return false;
    }
    library_owner := ifx generator.libraries.allocator.proc then generator.libraries.allocator else generation.allocator;
    symbols_owner := ifx generation.library_symbols.allocator.proc then generation.library_symbols.allocator else generation.allocator;
    library_storage := NewArray(capacity, Generator_Library, initialized = false, allocator = library_owner);
    library_storage_owned := true;
    defer if library_storage_owned free(library_storage.data, library_owner);
    if !library_storage.data {
        report_error(generation, "Bindings_Generator: could not reserve library record storage.");
        return false;
    }
    symbols_storage := NewArray(capacity, Library_Symbols, initialized = false, allocator = symbols_owner);
    symbols_storage_owned := true;
    defer if symbols_storage_owned free(symbols_storage.data, symbols_owner);
    if !symbols_storage.data {
        report_error(generation, "Bindings_Generator: could not reserve library symbol storage.");
        return false;
    }
    // Both replacement buffers are complete before either live descriptor changes.
    if library_count > 0 {
        for index: 0..library_count - 1 {
            library_storage[index] = generator.libraries[index];
            symbols_storage[index] = generation.library_symbols[index];
        }
    }

    candidate_libraries: [..] Generator_Library;
    candidate_libraries.data = library_storage.data;
    candidate_libraries.count = library_count;
    candidate_libraries.allocated = capacity;
    candidate_libraries.allocator = library_owner;
    candidate_symbols: [..] Library_Symbols;
    candidate_symbols.data = symbols_storage.data;
    candidate_symbols.count = symbols_count;
    candidate_symbols.allocated = capacity;
    candidate_symbols.allocator = symbols_owner;

    old_libraries := generator.libraries;
    old_symbols := generation.library_symbols;
    generator.libraries = candidate_libraries;
    generation.library_symbols = candidate_symbols;
    generator.libraries.data[library_count] = library;
    generation.library_symbols.data[symbols_count] = provider;
    generator.libraries.count = target_count;
    generation.library_symbols.count = target_count;
    symbols.* = .{};
    library_storage_owned = false;
    symbols_storage_owned = false;

    free(old_libraries.data, old_libraries.allocator);
    free(old_symbols.data, old_symbols.allocator);
    return true;
}

// Capture the failed operation's error before cleanup can replace it.
library_read_error :: (generation: *Generator_State, path: string) {
    #if OS == .WINDOWS {
        error := Parser_Win.GetLastError();
        report_error(generation, "Bindings_Generator: could not read % (Windows error %).", path, error);
    } else {
        error := errno();
        report_error(generation, "Bindings_Generator: could not read % (errno %).", path, error);
    }
}

// The whole file and whether the read completed; an empty file is distinct
// from an I/O failure and is classified at the inspection boundary.
read_library_file :: (generation: *Generator_State, path: string) -> string, bool {
    #if OS == .WINDOWS {
        // A directory cannot be opened as an ordinary file on Windows.
        attributes := parser_path_attributes(path);
        if attributes == Parser_Win.INVALID_FILE_ATTRIBUTES {
            error := Parser_Win.GetLastError();
            if error != Parser_Win.ERROR_FILE_NOT_FOUND && error != Parser_Win.ERROR_PATH_NOT_FOUND
                report_error(generation, "Bindings_Generator: could not inspect % (Windows error %).", path, error);
            return "", false;
        }
        if attributes & Parser_Win.FILE_ATTRIBUTE_DIRECTORY return "", false;
        descriptor := open_file_descriptor(path, Parser_Win.GENERIC_READ, Parser_Win.OPEN_EXISTING, log_errors = false);
        if descriptor == null {
            library_read_error(generation, path);
            return "", false;
        }
        defer close_file_descriptor(descriptor, true);
        size: Parser_Win.LARGE_INTEGER;
        if Parser_Win.GetFileSizeEx(descriptor, *size) == .FALSE {
            library_read_error(generation, path);
            return "", false;
        }
        return read_library_bytes(generation, path, descriptor, size.QuadPart);
    } else {
        // Open once. Inspect the opened file, not stale path metadata;
        // an unrelated FIFO must not make a stem lookup wait for a writer.
        descriptor := open_file_descriptor(path, O_RDONLY | O_NONBLOCK | O_NOCTTY, log_errors = false);
        if descriptor < 0 {
            error := errno();
            if error != ENOENT report_error(generation, "Bindings_Generator: could not open % (errno %).", path, error);
            return "", false;
        }
        defer close(descriptor);
        info: stat_t;
        if fstat(descriptor, *info) != 0 {
            library_read_error(generation, path);
            return "", false;
        }
        if !S_ISREG(info.st_mode) return "", false;
        return read_library_bytes(generation, path, descriptor, info.st_size);
    }
}

read_library_bytes :: (generation: *Generator_State, path: string, descriptor: $Descriptor, length: s64) -> string, bool {
    if length < 0 {
        report_error(generation, "Bindings_Generator: invalid file size for %.", path);
        return "", false;
    }
    if length == 0 return "", true;
    data: string;
    data.data = alloc(length, generation.allocator);
    if !data.data {
        report_error(generation, "Bindings_Generator: could not allocate the library file buffer.");
        return "", false;
    }
    while data.count < length {
        got := read_from_descriptor(descriptor, data.data + data.count, length - data.count);
        if got <= 0 {
            if got < 0 library_read_error(generation, path);
            else report_error(generation, "Bindings_Generator: unexpected end of library file %.", path);
            free(data.data, generation.allocator);
            return "", false;
        }
        data.count += got;
    }
    return data, true;
}

inspect_library_file :: (generation: *Generator_State, path: string, symbols: *Name_Map) -> Library_Inspection_Status, bool {
    data, read_successfully := read_library_file(generation, path);
    if !read_successfully {
        if !generation.success return .GENERATION_FAILURE, false;
        return .IO_FAILURE, false;
    }
    is_static: bool;
    status := inspect_library_symbols(generation, data, symbols, path, *is_static);
    free(data.data, generation.allocator);
    return status, is_static;
}

inspect_library_symbols :: (generation: *Generator_State, data: string, symbols: *Name_Map, path: string, is_static: *bool = null) -> Library_Inspection_Status {
    options := *generation.generator.options;
    if !data.count {
        if options.os == .LINUX return .UNSUPPORTED; // Even an empty linker script shadows its siblings.
        symbol_file_error(generation, path, "empty file");
        return .MALFORMED;
    }
    if options.os == .MACOS && ends_with(path, ".tbd") return .UNSUPPORTED;
    image := ifx options.os == .MACOS then mach_slice(data, options.cpu) else data;
    if begins_with(image, "!<arch>\n") return read_archive_symbols(generation, image, symbols, path, is_static);
    if options.os == .MACOS || options.os == .WINDOWS {
        before := symbols.count;
        ok := ifx options.os == .MACOS then read_mach_exports(generation, image, symbols) else read_pe_exports(generation, image, symbols);
        if !generation.success return .GENERATION_FAILURE;
        if !ok {
            symbol_file_error(generation, path, "invalid export table or incompatible target image");
            return .MALFORMED;
        }
        if symbols.count > before return .SYMBOLS_FOUND;
        return .VALID_NO_SYMBOLS;
    }
    if data.count >= 4 && data[0] == 0x7F && data[1] == #char "E" && data[2] == #char "L" && data[3] == #char "F" {
        return read_elf_symbols(generation, data, symbols, path);
    }
    return .UNSUPPORTED;
}

// SystemFilename uses known native suffixes, not any dot: for example
// the logical system name foo.custom requests foo.custom.lib on Windows.
system_library_filename :: (name: string, os: Operating_System_Tag) -> bool {
    if os == .MACOS && ends_with(name, ".tbd") return true;
    if ends_with(name, ".a") || ends_with(name, ".dylib") || ends_with(name, ".so") || contains(name, ".so.") return true;
    return name.count > 4 && (ends_with_nocase(name, ".dll") || ends_with_nocase(name, ".lib"));
}

// Match project_library_stem: SDL2-2.0 and peer.so.debug.2 are stems,
// while peer.so.1.2 and a trailing dot select an exact file.
project_library_stem :: (filename: string) -> bool {
    name := path_filename(filename);
    if !name || name == "." || name == ".." return false;
    if contains(filename, ".framework") {
        // Foo.framework/Foo and Foo.framework/Versions/A/Foo are binaries.
        parent := trim_right(path_strip_filename(filename), "/\\");
        version := trim_right(path_strip_filename(parent), "/\\");
        if path_filename(version) == "Versions" parent = trim_right(path_strip_filename(version), "/\\");
        if ends_with(parent, ".framework") && path_strip_extension(path_filename(parent)) == name return false;
    }
    extension, found := path_extension(name);
    if !found return name != ".a" && name != ".lib" && name != ".dylib" && name != ".dll" && name != ".so";
    if !extension return false;
    for extension if !is_digit(it) return false;
    so := find_index_from_right(name, ".so.");
    if so < 0 return true;
    for i: so + 4..name.count - 1 if !is_digit(name[i]) && name[i] != #char "." return true;
    return false;
}

// Only the generated identifier drops the suffix. Never change the spelling
// passed to the filesystem, including on case-sensitive cross hosts.
windows_library_base :: (filename: string) -> string {
    for suffix: string.[".dll.lib", ".lib", ".dll"] {
        matches := ifx OS == .WINDOWS then ends_with_nocase(filename, suffix) else ends_with(filename, suffix);
        if matches && path_filename(filename).count > suffix.count
            return slice(filename, 0, filename.count - suffix.count);
    }
    return filename;
}

strip_library_extension :: (filename: string) -> string {
    name := path_filename(filename);
    for suffix: string.[".so", ".a", ".dylib", ".dll", ".lib"] {
        index := find_index_from_left(name, suffix);
        if index > 0 {
            // libvulkan.so.1 keeps everything before ".so".
            rest := slice(name, index + suffix.count, name.count - index - suffix.count);
            if !rest || rest[0] == #char "." return slice(filename, 0, filename.count - name.count + index);
        }
    }
    return filename;
}

identifier_from_file_name :: (generation: *Generator_State, name: string) -> string {
    result := ifx name && is_digit(name[0])
        then copy_graph_string(generation, tprint("_%", name))
        else copy_graph_string(generation, name);
    if !generation.success return "";
    for i: 0..result.count - 1 {
        c := result[i];
        result[i] = ifx is_alnum(c) then cast(u8) to_lower(c) else #char "_";
    }
    return result;
}

// `filename` retains the declared request; `path` is the inspected artifact.
// The printer consumes this projection so exact file requests keep their identity.
library_declaration_path :: (library: Generator_Library, prefix := "") -> string {
    request := library.filename;
    if !library.path || !project_library_request(request, prefix, library.is_system) return request;
    // The directory of a bare system request is not part of its declaration.
    leaf := path_filename(request);
    path := library.path;
    if library.is_system && request == leaf path = path_filename(path);
    selected := path_filename(path);
    // Preserve a stem only when the compiler can infer that suffix from
    // the same name. An added lib prefix or a dotted literal must not be
    // cut back to another (possibly nonexistent) file.
    if selected.count > leaf.count && begins_with(selected, leaf) && selected[leaf.count] == #char "."
        && project_library_stem(request)
        return slice(path, 0, path.count - selected.count + leaf.count);
    return path;
}

symbol_file_error :: (generation: *Generator_State, path: string, reason: string) {
    report_error(generation, "Bindings_Generator: invalid library file \"%\": %.", path, reason);
}

checked_byte_slice :: (data: string, offset: s64, width: s64) -> string, bool {
    if offset < 0 || width < 0 || offset > data.count return "", false;
    if width > data.count - offset return "", false;
    return slice(data, offset, width), true;
}

checked_symbol_size :: (value: u64) -> s64, bool {
    if value > cast(u64) S64_MAX return 0, false;
    return cast(s64) value, true;
}

checked_symbol_add :: (first: s64, second: s64) -> s64, bool {
    if first < 0 || second < 0 return 0, false;
    if first > S64_MAX - second return 0, false;
    return first + second, true;
}

checked_symbol_multiply :: (first: s64, second: s64) -> s64, bool {
    if first < 0 || second < 0 return 0, false;
    if first != 0 && second > S64_MAX / first return 0, false;
    return first * second, true;
}

read_symbol_little_endian :: (data: string, offset: s64, width: s64) -> u64, bool {
    if width <= 0 || width > 8 return 0, false;
    bytes, slice_valid := checked_byte_slice(data, offset, width);
    if !slice_valid return 0, false;
    result: u64;
    for index: 0..width - 1 result |= cast(u64) bytes[index] << (index * 8);
    return result, true;
}

read_symbol_big_endian :: (data: string, offset: s64, width: s64) -> u64, bool {
    if width <= 0 || width > 8 return 0, false;
    bytes, slice_valid := checked_byte_slice(data, offset, width);
    if !slice_valid return 0, false;
    result: u64;
    for index: 0..width - 1 result = (result << 8) | cast(u64) bytes[index];
    return result, true;
}

archive_member_size :: (generation: *Generator_State, path: string, header: string) -> s64, bool {
    result: s64;
    saw_digit := false;
    saw_padding := false;
    for index: 48..57 {
        byte := header[index];
        if byte >= #char "0" && byte <= #char "9" {
            if saw_padding {
                symbol_file_error(generation, path, "archive member size has digits after padding");
                return 0, false;
            }
            digit := cast(s64) (byte - #char "0");
            if result > (S64_MAX - digit) / 10 {
                symbol_file_error(generation, path, "archive member size overflows");
                return 0, false;
            }
            result = result * 10 + digit;
            saw_digit = true;
        } else if byte == #char " " {
            if saw_digit saw_padding = true;
        } else {
            symbol_file_error(generation, path, "archive member size is not a nonnegative decimal");
            return 0, false;
        }
    }
    if !saw_digit {
        symbol_file_error(generation, path, "archive member size is empty");
        return 0, false;
    }
    return result, true;
}

Archive_Member_Kind :: enum {
    MEMBER;
    METADATA;
}

Archive_Member :: struct {
    offset: s64;
    kind: Archive_Member_Kind;
    import_name: string;
}

Archive_Symbol_Index :: struct {
    body: string;
    wide: bool;
}

is_archive_metadata_name :: (name: string) -> bool {
    if name == "/" || name == "/SYM64" || name == "/SYM64/" || name == "//" return true;
    if begins_with(name, "/<") || begins_with(name, "__.SYMDEF") || begins_with(name, "__.GHSYMDEF") return true;
    return false;
}

find_archive_member :: (members: [] Archive_Member, offset: s64) -> Archive_Member, bool {
    lower := 0;
    upper := members.count;
    while lower < upper {
        middle := lower + (upper - lower) / 2;
        if members[middle].offset < offset lower = middle + 1;
        else                         upper = middle;
    }
    if lower == members.count || members[lower].offset != offset return .{}, false;
    return members[lower], true;
}

archive_padding_matches :: (body: string, cursor: s64, count: s64, allow_newline: bool) -> bool {
    if count == 0 return true;
    for index: 0..count - 1 {
        byte := body[cursor + index];
        if byte == 0 continue;
        if allow_newline && byte == 0x0A continue;
        return false;
    }
    return true;
}

archive_index_symbols :: (generation: *Generator_State, body: string, members: [] Archive_Member, symbols: *Name_Map, path: string, wide: bool) -> bool {
    width := ifx wide then 8 else 4;
    raw_count, raw_count_valid := read_symbol_big_endian(body, 0, width);
    if !raw_count_valid {
        symbol_file_error(generation, path, "archive symbol index count is truncated");
        return false;
    }
    count, count_valid := checked_symbol_size(raw_count);
    if !count_valid {
        symbol_file_error(generation, path, "archive symbol index count is not representable");
        return false;
    }
    offset_array_size, offset_array_valid := checked_symbol_multiply(count, width);
    if !offset_array_valid {
        symbol_file_error(generation, path, "archive symbol index offset array overflows");
        return false;
    }
    names_start, names_start_valid := checked_symbol_add(width, offset_array_size);
    if !names_start_valid || names_start > body.count {
        symbol_file_error(generation, path, "archive symbol index offset array is truncated");
        return false;
    }

    cursor := names_start;
    if count > 0 {
        for index: 0..count - 1 {
            offset_delta, offset_delta_valid := checked_symbol_multiply(index, width);
            if !offset_delta_valid {
                symbol_file_error(generation, path, "archive symbol index offset position overflows");
                return false;
            }
            offset_position, offset_position_valid := checked_symbol_add(width, offset_delta);
            if !offset_position_valid {
                symbol_file_error(generation, path, "archive symbol index offset position overflows");
                return false;
            }
            raw_member_offset, raw_member_offset_valid := read_symbol_big_endian(body, offset_position, width);
            if !raw_member_offset_valid {
                symbol_file_error(generation, path, "archive symbol index offset is truncated");
                return false;
            }
            member_offset, member_offset_valid := checked_symbol_size(raw_member_offset);
            if !member_offset_valid || member_offset < 8 {
                symbol_file_error(generation, path, "archive symbol index member offset is invalid");
                return false;
            }
            member, found := find_archive_member(members, member_offset);
            if !found {
                symbol_file_error(generation, path, "archive symbol index offset does not name a framed archive member");
                return false;
            }
            if member.kind != .MEMBER {
                symbol_file_error(generation, path, "archive symbol index points to archive metadata");
                return false;
            }

            if cursor >= body.count {
                symbol_file_error(generation, path, "archive symbol index has fewer names than its count");
                return false;
            }
            name_end := cursor;
            while name_end < body.count && body[name_end] != 0 name_end += 1;
            if name_end == body.count {
                symbol_file_error(generation, path, "archive symbol index name is not NUL-terminated");
                return false;
            }
            if name_end == cursor {
                symbol_file_error(generation, path, "archive symbol index contains an empty name");
                return false;
            }
            name := ifx member.import_name then member.import_name else slice(body, cursor, name_end - cursor);
            if !store_library_symbol(generation, symbols, name, imported = member.import_name.count > 0) return false;
            cursor = name_end + 1;
        }
    }
    if cursor > body.count {
        symbol_file_error(generation, path, "archive symbol index names exceed the member body");
        return false;
    }
    remaining := body.count - cursor;
    // LLVM aligns GNU indexes, including /SYM64/, to two bytes; BFD /SYM64/ uses eight.
    padding_two := (2 - cursor % 2) % 2;
    if remaining == padding_two && archive_padding_matches(body, cursor, padding_two, true) return true;
    if wide {
        padding_eight := (8 - cursor % 8) % 8;
        if remaining == padding_eight && archive_padding_matches(body, cursor, padding_eight, false) return true;
    }
    if remaining == 0 && generation.generator.options.os == .WINDOWS return true; // ar supplies external padding
    if remaining == 0 {
        symbol_file_error(generation, path, "archive symbol index alignment padding is truncated");
    } else {
        symbol_file_error(generation, path, "archive symbol index has bytes after its counted names or invalid alignment padding");
    }
    return false;
}

// Resolve index offsets only after the complete member-boundary map is known.
frame_archive :: (generation: *Generator_State, data: string, path: string, members: *[..] Archive_Member, indexes: *[..] Archive_Symbol_Index) -> bool {
    position := 8;
    while position < data.count {
        header, header_valid := checked_byte_slice(data, position, 60);
        if !header_valid {
            symbol_file_error(
                generation,
                path,
                tprint("archive member header is truncated at byte % of % bytes", position, data.count),
            );
            return false;
        }
        if header[58] != 0x60 || header[59] != 0x0A {
            symbol_file_error(generation, path, "archive member header has an invalid trailer");
            return false;
        }
        name := trim_right(slice(header, 0, 16), " ");
        size, size_valid := archive_member_size(generation, path, header);
        if !size_valid return false;
        body_start, body_start_valid := checked_symbol_add(position, 60);
        if !body_start_valid {
            symbol_file_error(generation, path, "archive member body offset overflows");
            return false;
        }
        body, body_valid := checked_byte_slice(data, body_start, size);
        if !body_valid {
            symbol_file_error(generation, path, "archive member body is truncated");
            return false;
        }
        options := *generation.generator.options;
        if options.os == .MACOS {
            name, body = darwin_member(name, body);
            if !name {
                symbol_file_error(generation, path, "invalid BSD archive member name");
                return false;
            }
        }
        member: Archive_Member;
        member.offset = position;
        if is_archive_metadata_name(name) {
            member.kind = .METADATA;
        } else if options.os == .WINDOWS {
            valid, import_name := coff_member(body, options.cpu);
            if !valid {
                symbol_file_error(generation, path, "invalid or incompatible COFF member");
                return false;
            }
            member.import_name = import_name;
        } else if options.os == .MACOS && !mach_header_matches(body, options.cpu, 1) {
            symbol_file_error(generation, path, "invalid or incompatible Mach-O member");
            return false;
        }
        if !add_graph_items(generation, members, member) return false;
        if options.os == .MACOS {
            if begins_with(name, "__.SYMDEF") {
                wide := begins_with(name, "__.SYMDEF_64");
                if !add_graph_items(generation, indexes, Archive_Symbol_Index.{body, wide}) return false;
            }
        } else if name == "/" || name == "/SYM64/" {
            if !add_graph_items(generation, indexes, Archive_Symbol_Index.{body, name == "/SYM64/"}) return false;
        }
        body_end, body_end_valid := checked_symbol_add(body_start, size);
        if !body_end_valid {
            symbol_file_error(generation, path, "archive member body end overflows");
            return false;
        }
        next_position := body_end;
        if size & 1 {
            padding, padding_valid := checked_byte_slice(data, body_end, 1);
            if !padding_valid {
                symbol_file_error(generation, path, "archive member alignment padding is truncated");
                return false;
            }
            if padding[0] != 0x0A {
                symbol_file_error(generation, path, "archive member alignment padding is not a newline");
                return false;
            }
            padded_position, padded_position_valid := checked_symbol_add(body_end, 1);
            if !padded_position_valid {
                symbol_file_error(generation, path, "archive member alignment offset overflows");
                return false;
            }
            next_position = padded_position;
        }
        position = next_position;
    }
    return true;
}

read_archive_symbols :: (generation: *Generator_State, data: string, symbols: *Name_Map, path: string, is_static: *bool) -> Library_Inspection_Status {
    symbol_count_before := symbols.count;
    members: [..] Archive_Member;
    members.allocator = generation.allocator;
    defer array_free(members);
    indexes: [..] Archive_Symbol_Index;
    indexes.allocator = generation.allocator;
    defer array_free(indexes);
    if !frame_archive(generation, data, path, *members, *indexes) return .MALFORMED;
    os := generation.generator.options.os;
    // Unindexed Windows archive members don't participate in MSVC name lookup.
    if !indexes.count && os == .WINDOWS return .VALID_NO_SYMBOLS;
    if is_static {
        is_static.* = true;
        if os == .WINDOWS {
            for members if it.import_name is_static.* = false;
        }
    }
    if !indexes.count {
        for members if it.kind == .MEMBER return .NO_SYMBOL_TABLE;
        return .VALID_NO_SYMBOLS;
    }
    for indexes {
        if os == .MACOS {
            if !read_ranlib_symbols(generation, it.body, members, symbols, it.wide) {
                symbol_file_error(generation, path, "invalid Darwin archive symbol index");
                return .MALFORMED;
            }
            continue;
        }
        if os == .WINDOWS && it_index > 0 {
            if it_index != 1 || !validate_coff_index(it.body, members) {
                symbol_file_error(generation, path, "invalid COFF second linker member");
                return .MALFORMED;
            }
            continue;
        }
        if !archive_index_symbols(generation, it.body, members, symbols, path, it.wide) return .MALFORMED;
    }
    if symbols.count > symbol_count_before return .SYMBOLS_FOUND;
    return .VALID_NO_SYMBOLS;
}

ELF_SHT_NULL   :: 0;
ELF_SHT_DYNSYM :: 11;
ELF_SHT_SYMTAB :: 2;
ELF_SHT_STRTAB :: 3;
ELF_SHN_UNDEF  :: 0;
ELF_STB_GLOBAL :: 1;
ELF_STB_WEAK   :: 2;
ELF_SHN_LOPROC :: 0xFF00;
ELF_SHN_HIPROC :: 0xFF1F;
ELF_SHN_LOOS :: 0xFF20;
ELF_SHN_HIOS :: 0xFF3F;
ELF_SHN_LORESERVE :: ELF_SHN_LOPROC;
ELF_SHN_XINDEX :: 0xFFFF;
ELF_PN_XNUM    :: 0xFFFF;

Elf_Section :: struct {
    type:       s64;
    offset:     s64;
    size:       s64;
    link:       s64;
    entry_size: s64;
}

Elf_String_Section :: struct {
    offset: s64;
    size: s64;
}

elf_section_header :: (data: string, header_offset: s64, entry_size: s64) -> string, bool {
    if entry_size < 64 return "", false;
    return checked_byte_slice(data, header_offset, 64);
}

elf_section_type :: (data: string, header_offset: s64, entry_size: s64) -> s64, bool {
    header, header_valid := elf_section_header(data, header_offset, entry_size);
    if !header_valid return 0, false;
    raw_type, type_valid := read_symbol_little_endian(header, 4, 4);
    if !type_valid return 0, false;
    return cast(s64) raw_type, true;
}

elf_section :: (data: string, header_offset: s64, entry_size: s64) -> Elf_Section, bool {
    result: Elf_Section;
    if entry_size < 64 return result, false;
    header, header_valid := checked_byte_slice(data, header_offset, entry_size);
    if !header_valid return result, false;

    raw_offset, raw_offset_valid := read_symbol_little_endian(header, 0x18, 8);
    if !raw_offset_valid return result, false;
    raw_size, raw_size_valid := read_symbol_little_endian(header, 0x20, 8);
    if !raw_size_valid return result, false;
    raw_link, raw_link_valid := read_symbol_little_endian(header, 0x28, 4);
    if !raw_link_valid return result, false;
    raw_entry_size, raw_entry_size_valid := read_symbol_little_endian(header, 0x38, 8);
    if !raw_entry_size_valid return result, false;

    type_value, type_valid := read_symbol_little_endian(header, 4, 4);
    if !type_valid return .{}, false;
    offset_value, offset_valid := checked_symbol_size(raw_offset);
    if !offset_valid return .{}, false;
    size_value, size_valid := checked_symbol_size(raw_size);
    if !size_valid return .{}, false;
    link_value, link_valid := checked_symbol_size(raw_link);
    if !link_valid return .{}, false;
    entry_size_value, entry_size_valid := checked_symbol_size(raw_entry_size);
    if !entry_size_valid return .{}, false;
    result.type = cast(s64) type_value;
    result.offset = offset_value;
    result.size = size_value;
    result.link = link_value;
    result.entry_size = entry_size_value;
    return result, true;
}

elf_string_section :: (data: string, header_offset: s64, entry_size: s64) -> Elf_String_Section, bool {
    result: Elf_String_Section;
    header, header_valid := elf_section_header(data, header_offset, entry_size);
    if !header_valid return result, false;
    raw_offset, raw_offset_valid := read_symbol_little_endian(header, 0x18, 8);
    if !raw_offset_valid return result, false;
    raw_size, raw_size_valid := read_symbol_little_endian(header, 0x20, 8);
    if !raw_size_valid return result, false;
    offset_value, offset_valid := checked_symbol_size(raw_offset);
    if !offset_valid return .{}, false;
    size_value, size_valid := checked_symbol_size(raw_size);
    if !size_valid return .{}, false;
    result.offset = offset_value;
    result.size = size_value;
    return result, true;
}

read_elf_symbol_section :: (generation: *Generator_State, data: string, symbol_section: Elf_Section, section_offset: s64, section_entry_size: s64, section_count: s64, symbols: *Name_Map, path: string, unsupported: *bool) -> bool {
    entry_size := symbol_section.entry_size;
    if entry_size < 24 {
        symbol_file_error(generation, path, "ELF symbol entry size is smaller than 24 bytes");
        return false;
    }
    if symbol_section.size % entry_size != 0 {
        symbol_file_error(generation, path, "ELF symbol section size is not an integral number of entries");
        return false;
    }
    _, symbol_span_valid := checked_byte_slice(data, symbol_section.offset, symbol_section.size);
    if !symbol_span_valid {
        symbol_file_error(generation, path, "ELF symbol section lies outside the file");
        return false;
    }
    if symbol_section.link < 0 || symbol_section.link >= section_count {
        symbol_file_error(generation, path, "ELF symbol section has an invalid string-table link");
        return false;
    }
    link_delta, link_delta_valid := checked_symbol_multiply(symbol_section.link, section_entry_size);
    if !link_delta_valid {
        symbol_file_error(generation, path, "ELF string-table section position overflows");
        return false;
    }
    string_header_offset, string_header_offset_valid := checked_symbol_add(section_offset, link_delta);
    if !string_header_offset_valid {
        symbol_file_error(generation, path, "ELF string-table section position overflows");
        return false;
    }
    string_type, string_type_valid := elf_section_type(data, string_header_offset, section_entry_size);
    if !string_type_valid {
        symbol_file_error(generation, path, "ELF string-table section header is truncated");
        return false;
    }
    if string_type != ELF_SHT_STRTAB {
        symbol_file_error(generation, path, "ELF symbol section link does not name a string table");
        return false;
    }
    string_section, string_section_valid := elf_string_section(data, string_header_offset, section_entry_size);
    if !string_section_valid {
        symbol_file_error(generation, path, "ELF string-table section contains an unrepresentable byte span");
        return false;
    }
    strings, strings_valid := checked_byte_slice(data, string_section.offset, string_section.size);
    if !strings_valid {
        symbol_file_error(generation, path, "ELF symbol string table lies outside the file");
        return false;
    }
    if strings.count == 0 || strings[0] != 0 {
        symbol_file_error(generation, path, "ELF symbol string table is empty or lacks its initial NUL");
        return false;
    }

    symbol_count := symbol_section.size / entry_size;
    if symbol_count == 0 return true;
    for entry_index: 0..symbol_count - 1 {
        entry_delta, entry_delta_valid := checked_symbol_multiply(entry_index, entry_size);
        if !entry_delta_valid {
            symbol_file_error(generation, path, "ELF symbol entry position overflows");
            return false;
        }
        entry_offset, entry_offset_valid := checked_symbol_add(symbol_section.offset, entry_delta);
        if !entry_offset_valid {
            symbol_file_error(generation, path, "ELF symbol entry position overflows");
            return false;
        }
        entry, entry_valid := checked_byte_slice(data, entry_offset, entry_size);
        if !entry_valid {
            symbol_file_error(generation, path, "ELF symbol entry is truncated");
            return false;
        }
        raw_name_offset, raw_name_offset_valid := read_symbol_little_endian(entry, 0, 4);
        if !raw_name_offset_valid {
            symbol_file_error(generation, path, "ELF symbol name offset is truncated");
            return false;
        }
        name_offset, name_offset_valid := checked_symbol_size(raw_name_offset);
        if !name_offset_valid || name_offset >= strings.count {
            symbol_file_error(generation, path, "ELF symbol name offset is outside its string table");
            return false;
        }
        info := entry[4];
        raw_section_index, section_index_valid := read_symbol_little_endian(entry, 6, 2);
        if !section_index_valid {
            symbol_file_error(generation, path, "ELF symbol section index is truncated");
            return false;
        }

        name_end := name_offset;
        while name_end < strings.count && strings[name_end] != 0 name_end += 1;
        if name_end == strings.count {
            symbol_file_error(generation, path, "ELF symbol name is not NUL-terminated");
            return false;
        }
        binding := info >> 4;
        if raw_section_index == cast(u64) ELF_SHN_XINDEX {
            unsupported.* = true;
            symbol_file_error(generation, path, "extended ELF symbol section indexes are unsupported");
            return false;
        }
        if raw_section_index == cast(u64) ELF_SHN_UNDEF || (binding != cast(u8) ELF_STB_GLOBAL && binding != cast(u8) ELF_STB_WEAK) continue;
        // Processor- and OS-reserved values are not ordinary section indexes.
        processor_reserved := raw_section_index >= cast(u64) ELF_SHN_LOPROC && raw_section_index <= cast(u64) ELF_SHN_HIPROC;
        os_reserved := raw_section_index >= cast(u64) ELF_SHN_LOOS && raw_section_index <= cast(u64) ELF_SHN_HIOS;
        if processor_reserved || os_reserved continue;
        if raw_section_index < cast(u64) ELF_SHN_LORESERVE {
            if raw_section_index >= cast(u64) section_count {
                symbol_file_error(generation, path, "ordinary ELF symbol section index is outside the section table");
                return false;
            }
        }
        if name_end == name_offset continue;

        name := slice(strings, name_offset, name_end - name_offset);
        at := find_index_from_left(name, #char "@");
        if at > 0 name.count = at;
        key := copy_operation_string(generation, name);
        if !generation.success return false;
        if !map_set(symbols, key, null) {
            report_error(generation, "Bindings_Generator: could not store an ELF symbol.");
            return false;
        }
    }
    return true;
}

read_elf_symbols :: (generation: *Generator_State, data: string, symbols: *Name_Map, path: string) -> Library_Inspection_Status {
    symbol_count_before := symbols.count;
    unsupported: bool;
    parsed := parse_elf_symbols(generation, data, symbols, path, *unsupported);
    if parsed {
        if symbols.count > symbol_count_before return .SYMBOLS_FOUND;
        return .VALID_NO_SYMBOLS;
    }
    if unsupported return .UNSUPPORTED;
    if generation.success return .NO_SYMBOL_TABLE;
    return .MALFORMED;
}

parse_elf_symbols :: (generation: *Generator_State, data: string, symbols: *Name_Map, path: string, unsupported: *bool) -> bool {
    ident, ident_valid := checked_byte_slice(data, 0, 16);
    if !ident_valid {
        symbol_file_error(generation, path, "ELF identification is truncated");
        return false;
    }
    if ident[4] != 2 {
        unsupported.* = true;
        symbol_file_error(generation, path, "unsupported ELF class; only ELF64 is supported");
        return false;
    }
    if ident[5] != 1 {
        unsupported.* = true;
        symbol_file_error(generation, path, "unsupported ELF byte order; only little-endian is supported");
        return false;
    }
    if ident[6] != 1 {
        unsupported.* = true;
        symbol_file_error(generation, path, "unsupported ELF identification version");
        return false;
    }

    header, header_valid := checked_byte_slice(data, 0, 64);
    if !header_valid {
        symbol_file_error(generation, path, "ELF64 header is truncated");
        return false;
    }
    version, version_valid := read_symbol_little_endian(header, 0x14, 4);
    if !version_valid || version != 1 {
        unsupported.* = true;
        symbol_file_error(generation, path, "unsupported ELF header version");
        return false;
    }
    raw_header_size, header_size_valid := read_symbol_little_endian(header, 0x34, 2);
    if !header_size_valid || raw_header_size != cast(u64) 64 {
        symbol_file_error(generation, path, "ELF64 header size is not 64 bytes");
        return false;
    }
    raw_section_offset, raw_section_offset_valid := read_symbol_little_endian(header, 0x28, 8);
    if !raw_section_offset_valid {
        symbol_file_error(generation, path, "ELF section-table offset is truncated");
        return false;
    }
    section_offset, section_offset_valid := checked_symbol_size(raw_section_offset);
    if !section_offset_valid {
        symbol_file_error(generation, path, "ELF section-table offset is not representable");
        return false;
    }
    raw_section_entry_size, raw_section_entry_size_valid := read_symbol_little_endian(header, 0x3A, 2);
    if !raw_section_entry_size_valid {
        symbol_file_error(generation, path, "ELF section-entry size is truncated");
        return false;
    }
    section_entry_size, section_entry_size_valid := checked_symbol_size(raw_section_entry_size);
    if !section_entry_size_valid {
        symbol_file_error(generation, path, "ELF section-entry size is not representable");
        return false;
    }
    raw_section_count, raw_section_count_valid := read_symbol_little_endian(header, 0x3C, 2);
    if !raw_section_count_valid {
        symbol_file_error(generation, path, "ELF section count is truncated");
        return false;
    }
    section_count, section_count_valid := checked_symbol_size(raw_section_count);
    if !section_count_valid {
        symbol_file_error(generation, path, "ELF section count is not representable");
        return false;
    }
    raw_program_count, program_count_valid := read_symbol_little_endian(header, 0x38, 2);
    if !program_count_valid {
        symbol_file_error(generation, path, "ELF program-header count is truncated");
        return false;
    }
    raw_section_names_index, section_names_index_valid := read_symbol_little_endian(header, 0x3E, 2);
    if !section_names_index_valid {
        symbol_file_error(generation, path, "ELF section-name index is truncated");
        return false;
    }
    if section_count == 0 && section_offset != 0 {
        unsupported.* = true;
        symbol_file_error(generation, path, "ELF extended section numbering is unsupported");
        return false;
    }
    if section_count >= ELF_SHN_LORESERVE {
        unsupported.* = true;
        symbol_file_error(generation, path, "ELF extended section numbering is unsupported");
        return false;
    }
    if raw_program_count == cast(u64) ELF_PN_XNUM {
        unsupported.* = true;
        symbol_file_error(generation, path, "ELF extended program-header numbering is unsupported");
        return false;
    }
    if raw_section_names_index == cast(u64) ELF_SHN_XINDEX {
        unsupported.* = true;
        symbol_file_error(generation, path, "ELF extended section-name indexing is unsupported");
        return false;
    }
    if section_count == 0 {
        if raw_section_names_index != 0 {
            symbol_file_error(generation, path, "ELF section-name index is outside the empty section table");
            return false;
        }
        return false;
    }
    if section_offset == 0 {
        symbol_file_error(generation, path, "ELF section table has a zero offset");
        return false;
    }
    if section_entry_size < 64 {
        symbol_file_error(generation, path, "ELF section entry size is smaller than 64 bytes");
        return false;
    }
    if raw_section_names_index != 0 && raw_section_names_index >= cast(u64) section_count {
        symbol_file_error(generation, path, "ELF section-name index is outside the section table");
        return false;
    }
    table_size, table_size_valid := checked_symbol_multiply(section_entry_size, section_count);
    if !table_size_valid {
        symbol_file_error(generation, path, "ELF section-table size overflows");
        return false;
    }
    _, section_table_valid := checked_byte_slice(data, section_offset, table_size);
    if !section_table_valid {
        symbol_file_error(generation, path, "ELF section table lies outside the file");
        return false;
    }
    null_section, null_section_valid := elf_section(data, section_offset, section_entry_size);
    if !null_section_valid {
        symbol_file_error(generation, path, "ELF null section header is truncated or contains an unrepresentable field");
        return false;
    }
    if null_section.type != ELF_SHT_NULL || null_section.offset != 0 || null_section.size != 0 || null_section.link != 0 || null_section.entry_size != 0 {
        symbol_file_error(generation, path, "ELF section zero is not the required null section");
        return false;
    }

    for wanted: s64.[ELF_SHT_DYNSYM, ELF_SHT_SYMTAB] {
        found_kind := false;
        for index: 0..section_count - 1 {
            section_delta, section_delta_valid := checked_symbol_multiply(index, section_entry_size);
            if !section_delta_valid {
                symbol_file_error(generation, path, "ELF section-header position overflows");
                return false;
            }
            header_offset, header_offset_valid := checked_symbol_add(section_offset, section_delta);
            if !header_offset_valid {
                symbol_file_error(generation, path, "ELF section-header position overflows");
                return false;
            }
            section_type, section_type_valid := elf_section_type(data, header_offset, section_entry_size);
            if !section_type_valid {
                symbol_file_error(generation, path, "ELF section type is truncated");
                return false;
            }
            if section_type != wanted continue;
            symbol_section, symbol_section_valid := elf_section(data, header_offset, section_entry_size);
            if !symbol_section_valid {
                symbol_file_error(generation, path, "ELF symbol section header contains an unrepresentable field");
                return false;
            }
            found_kind = true;
            if !read_elf_symbol_section(generation, data, symbol_section, section_offset, section_entry_size, section_count, symbols, path, unsupported) return false;
        }
        if found_kind return true;
    }
    return false;
}
