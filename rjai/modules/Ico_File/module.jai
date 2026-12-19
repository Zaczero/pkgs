// Decode limits apply before allocating output or inflater buffers. Directory
// aliases each count as a frame because each publishes independent storage.
#module_parameters(MAX_DECODE_PIXELS: s64 = 16 * 1024 * 1024,
                   MAX_PNG_STREAM_BYTES: s64 = 64 * 1024 * 1024);

#import "Basic";
#if OS != .WASM { File :: #import "File"; }
#import "Crc";
#import "Sort";
#import "stb_image";

#scope_export

// Owned encoded file bytes, caller-borrowed
// RGBA inputs, and allocator-owned decoded frames.
// Encoding values name input policy; AUTO is deterministic and has no
// ambient size pyramid or hidden resizing option.
Ico_Encoding :: enum u8 {
    AUTO :: 0;
    DIB  :: 1;
    PNG  :: 2;
}

// Pixel contract: tight top-down straight RGBA8; input views are
// borrowed and reader-produced views are owned until free_ico_images.
Ico_Image :: struct {
    width: s32;
    height: s32;
    pixels: []u8;
}

// Filename and encoded-bitmap inputs prepare one aspect-fitted frame
// no larger than 256x256. Raw Ico_Image constructors preserve their dimensions.
// Success returns a caller-owned ICO byte string using allocator; failure returns
// an empty string and logs once when log_errors is true.
#if OS != .WASM {
create_ico_file_from_bitmap_filename :: (
    filename: string,
    encoding := Ico_Encoding.AUTO,
    log_errors := true,
    allocator := context.allocator
) -> string {
    state: Ico_State;
    state.allocator = allocator;
    if filename.count <= 0 || !filename.data {
        ico_fail(*state, .INVALID_INPUT);
    } else {
        contents, success := File.read_entire_file(filename, log_errors = false, allocator = allocator);
        if !success {
            ico_fail(*state, .IO);
        } else {
            defer if contents.data free(contents.data, allocator);
            image, decoded := ico_decode_bitmap_source(contents, *state);
            if decoded {
                defer ico_preparation_free(*image, allocator);
                frame := Ico_Image.{
                    width = image.width,
                    height = image.height,
                    pixels = image.pixels
                };
                result := ico_encode_one(frame, encoding, *state);
                if state.error == .NONE return result;
                if result.data free(result.data, allocator);
            }
        }
    }
    if log_errors ico_report_failure(*state, "create icon from bitmap", filename);
    return "";
}
}

// The encoded bytes are borrowed BMP or PNG data; the filename and
// memory paths share preparation, encoding selection, error and ownership rules.
create_ico_file_from_bitmap_data :: (
    data: string,
    encoding := Ico_Encoding.AUTO,
    log_errors := true,
    allocator := context.allocator
) -> string {
    state: Ico_State;
    state.allocator = allocator;
    image, decoded := ico_decode_bitmap_source(data, *state);
    if decoded {
        defer ico_preparation_free(*image, allocator);
        frame := Ico_Image.{
            width = image.width,
            height = image.height,
            pixels = image.pixels
        };
        result := ico_encode_one(frame, encoding, *state);
        if state.error == .NONE return result;
        if result.data free(result.data, allocator);
    }
    if log_errors ico_report_failure(*state, "create icon from bitmap data", "");
    return "";
}

// raw-frame constructors borrow their pixel views and never resize.
create_ico_file :: (
    image: Ico_Image,
    encoding := Ico_Encoding.AUTO,
    log_errors := true,
    allocator := context.allocator
) -> string {
    state: Ico_State;
    state.allocator = allocator;
    result := ico_encode_one(image, encoding, *state);
    if state.error == .NONE return result;
    if result.data free(result.data, allocator);
    if log_errors ico_report_failure(*state, "create icon", "");
    return "";
}

create_ico_file :: (
    images: []Ico_Image,
    encoding := Ico_Encoding.AUTO,
    log_errors := true,
    allocator := context.allocator
) -> string {
    state: Ico_State;
    state.allocator = allocator;
    result := ico_encode_many(images, encoding, *state);
    if state.error == .NONE return result;
    if result.data free(result.data, allocator);
    if log_errors ico_report_failure(*state, "create icons", "");
    return "";
}

// Readers validate and decode every entry before publishing anything.
// On success, image and pixel storage is owned by allocator and released by
// free_ico_images; on failure the result is empty and success is false.
#if OS != .WASM {
read_ico_file :: (
    filename: string,
    log_errors := true,
    allocator := context.allocator
) -> images: []Ico_Image, success: bool {
    state: Ico_State;
    state.allocator = allocator;
    if filename.count <= 0 || !filename.data {
        ico_fail(*state, .INVALID_INPUT);
    } else {
        contents, read_success := File.read_entire_file(filename, log_errors = false, allocator = allocator);
        if !read_success {
            ico_fail(*state, .IO);
        } else {
            defer if contents.data free(contents.data, allocator);
            decoded_images, read_success := ico_decode_container(contents, *state);
            if read_success return decoded_images, true;
            if decoded_images.data free_ico_images(*decoded_images, allocator);
        }
    }
    if log_errors ico_report_failure(*state, "read icon file", filename);
    return .{}, false;
}
}

read_ico_data :: (
    data: string,
    log_errors := true,
    allocator := context.allocator
) -> images: []Ico_Image, success: bool {
    state: Ico_State;
    state.allocator = allocator;
    decoded_images, read_success := ico_decode_container(data, *state);
    if read_success return decoded_images, true;
    if decoded_images.data free_ico_images(*decoded_images, allocator);
    if log_errors ico_report_failure(*state, "read icon data", "");
    return .{}, false;
}

// Returns a borrowed best-fit frame pointer, or null for invalid input.
select_ico_image :: (images: []Ico_Image, width: s32, height: s32) -> *Ico_Image {
    if !images.data || images.count <= 0 || width <= 0 || height <= 0 return null;

    selected := -1;
    selected_sufficient := false;
    selected_area: u64 = 0;
    selected_distance: u64 = U64_MAX;
    for i: 0..images.count-1 {
        image := images.data[i];
        if image.width <= 0 || image.height <= 0
           || image.width > 256 || image.height > 256 {
            return null;
        }
        if image.width == width && image.height == height return images.data + i;
        sufficient := image.width >= width && image.height >= height;
        area := cast(u64) image.width * cast(u64) image.height;
        distance: u64 = 0;
        if sufficient {
            distance = cast(u64) (image.width - width)
                + cast(u64) (image.height - height);
        } else {
            if image.width < width distance += cast(u64) (width - image.width);
            if image.height < height distance += cast(u64) (height - image.height);
        }

        if selected < 0
           || (sufficient && !selected_sufficient)
           || (sufficient == selected_sufficient && sufficient && area < selected_area)
           || (sufficient == selected_sufficient && !sufficient && area > selected_area)
           || (sufficient == selected_sufficient && area == selected_area && distance < selected_distance) {
            selected = i;
            selected_sufficient = sufficient;
            selected_area = area;
            selected_distance = distance;
        }
    }
    if selected < 0 return null;
    return images.data + selected;
}

free_ico_images :: (images: *[]Ico_Image, allocator := context.allocator) {
    if !images return;
    if images.data {
        for i: 0..images.count-1 {
            if images.data[i].pixels.data free(images.data[i].pixels.data, allocator);
            images.data[i] = .{};
        }
        free(images.data, allocator);
    }
    images.* = .{};
}

// The filename writer builds the entire ICO before opening the file.
// File I/O failure returns false and may leave a partial file.
#if OS != .WASM {
write_ico_file :: (
    filename: string,
    image: Ico_Image,
    encoding := Ico_Encoding.AUTO,
    log_errors := true
) -> bool {
    bytes := create_ico_file(image, encoding, log_errors = log_errors);
    if !bytes.data return false;
    defer free(bytes.data);
    success := File.write_entire_file(filename, bytes);
    if !success && log_errors log_error("Ico_File could not write '%'.", filename);
    return success;
}

write_ico_file :: (
    filename: string,
    images: []Ico_Image,
    encoding := Ico_Encoding.AUTO,
    log_errors := true
) -> bool {
    bytes := create_ico_file(images, encoding, log_errors = log_errors);
    if !bytes.data return false;
    defer free(bytes.data);
    success := File.write_entire_file(filename, bytes);
    if !success && log_errors log_error("Ico_File could not write '%'.", filename);
    return success;
}
}

#scope_file

#load "internal.jai"
#load "png.jai"
#load "bmp.jai"
#load "container.jai"
