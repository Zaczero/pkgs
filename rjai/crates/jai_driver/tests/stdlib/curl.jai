#import "Basic";
Curl :: #import "Curl";

Body :: struct {
    bytes: [7]u8;
    used: u64;
}

receive :: (bytes: *u8, size: u64, count: u64, output: *void) -> u64 #c_call {
    length := size * count;
    if !length return 0;
    body := cast(*Body) output;
    if body.used + length > cast(u64) body.bytes.count return 0;
    for i: 0..length-1 body.bytes[body.used + i] = bytes[i];
    body.used += length;
    return length;
}

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    easy := Curl.curl_easy_init();
    assert(easy != null);
    defer Curl.curl_easy_cleanup(easy);
    url := to_c_string(tprint("http://127.0.0.1:%/probe", args[1]));
    defer free(url);
    body: Body;
    result := Curl.curl_easy_setopt(easy, .URL, url);
    assert(result == .CURLE_OK);
    result = Curl.curl_easy_setopt(easy, .WRITEFUNCTION, receive);
    assert(result == .CURLE_OK);
    result = Curl.curl_easy_setopt(easy, .WRITEDATA, *body);
    assert(result == .CURLE_OK);
    result = Curl.curl_easy_perform(easy);
    assert(result == .CURLE_OK);
    status: s64;
    result = Curl.curl_easy_getinfo(easy, .RESPONSE_CODE, *status);
    assert(result == .CURLE_OK && status == 201);
    assert(body.used == 7);
    for byte, i: "curl-ok" assert(body.bytes[i] == byte);
}

// Exercise the compiler host's FFI (including C varargs) without a transfer.
#run {
    easy := Curl.curl_easy_init();
    assert(easy != null);
    defer Curl.curl_easy_cleanup(easy);
    mime := Curl.curl_mime_init(easy);
    assert(mime != null);
    defer Curl.curl_mime_free(mime);
    part := Curl.curl_mime_addpart(mime);
    assert(part != null);
    result := Curl.curl_mime_data(part, "probe", 5);
    assert(result == .CURLE_OK);
    result = Curl.curl_easy_setopt(easy, .MIMEPOST, mime);
    assert(result == .CURLE_OK);
    status: s64 = -1;
    result = Curl.curl_easy_getinfo(easy, .RESPONSE_CODE, *status);
    assert(result == .CURLE_OK && status == 0);
}
