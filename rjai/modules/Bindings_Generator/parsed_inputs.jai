// Retain exactly the source files observed by a bindings generator.
Parsed_Inputs :: struct {
    directory: string;
    count: s64;
}

retain_parsed_input :: (filename: string, contents: string, data: *void) -> bool {
    inputs := cast(*Parsed_Inputs) data;
    if !write_entire_file(tprint("%/%.path", inputs.directory, inputs.count), filename)
        return false;
    if !write_entire_file(tprint("%/%.contents", inputs.directory, inputs.count), contents)
        return false;
    inputs.count += 1;
    return true;
}
