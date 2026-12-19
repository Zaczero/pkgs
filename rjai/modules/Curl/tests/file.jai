// Run with the file URI of a seven-byte file containing "curl-ok".
#import "Basic";
C :: #import "Curl";

#if OS == .WINDOWS {
    #assert size_of(C.curl_long) == 4;
    #assert size_of(C.curl_socket_t) == 8;
    #assert size_of(C.curl_waitfd) == 16;
} else {
    #assert size_of(C.curl_long) == 8;
    #assert size_of(C.curl_socket_t) == 4;
    #assert size_of(C.curl_waitfd) == 8;
}
#assert size_of(C.curl_off_t) == 8;
#assert C.CURLcode.CURLE_OK == .OK;
#assert C.CURLcode.COULDNT_CONNECT == .CURLE_COULDNT_CONNECT;
#assert C.CURLcode.LAST == .CURL_LAST;

// Only host/target invariant signatures here: cross builds can have different C longs.
#run {
    easy := C.curl_easy_init();
    assert(easy != null);
    defer C.curl_easy_cleanup(easy);
    mime := C.curl_mime_init(easy);
    assert(mime != null);
    defer C.curl_mime_free(mime);
    part := C.curl_mime_addpart(mime);
    assert(part != null);
    assert(C.curl_mime_data(part, "host", 4) == .CURLE_OK);
}

Body :: struct { bytes: [7] u8; used: u64; }
receive :: (bytes: *u8, size: u64, count: u64, output: *void) -> u64 #c_call {
    length := size * count;
    body := cast(*Body) output;
    if !length || length > cast(u64) 7 - body.used return 0;
    for i: 0..length-1 body.bytes[body.used + i] = bytes[i];
    body.used += length;
    return length;
}

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    assert(args.count == 2);
    assert(C.curl_global_init(C.CURL_GLOBAL_DEFAULT) == .CURLE_OK);
    defer C.curl_global_cleanup();
    easy := C.curl_easy_init();
    assert(easy != null);
    defer C.curl_easy_cleanup(easy);
    body: Body;
    protocols: *u8 = "file";
    assert(C.curl_easy_setopt(easy, .PROTOCOLS_STR, protocols) == .CURLE_OK);
    url := to_c_string(args[1]);
    defer free(url);
    assert(C.curl_easy_setopt(easy, .URL, url) == .CURLE_OK);
    assert(C.curl_easy_setopt(easy, .TIMEOUT, cast(C.curl_long) 5) == .CURLE_OK);
    assert(C.curl_easy_setopt(easy, .WRITEFUNCTION, receive) == .CURLE_OK);
    assert(C.curl_easy_setopt(easy, .WRITEDATA, *body) == .CURLE_OK);
    assert(C.curl_easy_perform(easy) == .OK);
    assert(body.used == 7);
    for byte, i: "curl-ok" assert(body.bytes[i] == byte);
    status: C.curl_long = -1;
    assert(C.curl_easy_getinfo(easy, .RESPONSE_CODE, *status) == .CURLE_OK);
    assert(status == 0);
    bytes: C.curl_off_t = -1;
    assert(C.curl_easy_getinfo(easy, .SIZE_DOWNLOAD_T, *bytes) == .CURLE_OK);
    assert(bytes == 7);
}
