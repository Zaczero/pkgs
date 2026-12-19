// SMTP policy built on the generated Curl bindings.
#scope_export

#import "Basic";
#import "String";
#import "Curl";

Mail_Server :: struct {
    host: string;  // Host only; bracket IPv6 literals, e.g. [::1].
    port: int;
    enable_ssl: bool;
    username: string;
    password: string;  // Requires a username when nonempty.
}

Mail_Attachment :: struct {
    path: string;
    filename: string;
    content_type: string;
}

Mail_Message :: struct {
    from: string;
    to: [] string;
    subject: string;
    body: string;
    html: bool;
    // CC and BCC are recipient arrays matching `to`; only CC is
    // emitted as a message header, while both arrays enter the SMTP envelope.
    cc: [] string;
    bcc: [] string;
    // Attachments identify files by path and allow caller-selected
    // names and MIME types; empty values use the path basename and octet-stream.
    attachments: [] Mail_Attachment;
}

// In a multithreaded process, initialize libcurl before starting threads:
// check curl_global_init(CURL_GLOBAL_DEFAULT) for .CURLE_OK and postpone
// curl_global_cleanup until all libcurl users have finished.
// Send synchronously. Supply bare envelope addresses (no ASCII whitespace,
// control bytes, angle brackets or commas). Keep attachment files readable
// through return. Header fields reject CR, LF and NUL. The UTF-8 body is
// counted, not a C string.
// enable_ssl requires STARTTLS (submission, usually port 587), not
// implicit TLS. A false result does not guarantee that no recipient got mail.
mail_send :: (server: Mail_Server, message: Mail_Message) -> bool {
    if !server.host || server.port <= 0 || server.port > 65535 ||
        (!server.username && server.password) || !message.to || invalid_address(message.from) return false;
    if invalid_field(server.host) || invalid_field(server.username) || invalid_field(server.password) ||
        invalid_field(message.subject) return false;
    if malformed(message.body) || malformed(message.attachments) return false;
    // Host is not a URL: do not let userinfo or a path override the endpoint.
    bracketed := server.host[0] == #char "[" && server.host[server.host.count-1] == #char "]";
    for server.host if it <= 32 || it == 127 || (!bracketed && it == #char ":") ||
        it == #char "\\" || it == #char "@" || it == #char "/" ||
        it == #char "?" || it == #char "#" return false;
    for message.attachments {
        // libcurl also uses the path basename as the default filename.
        if !it.path || invalid_field(it.path) || invalid_field(it.filename) ||
            invalid_field(it.content_type) return false;
    }

    recipients, headers: *Curl.curl_slist;
    defer Curl.curl_slist_free_all(recipients);
    defer Curl.curl_slist_free_all(headers);
    if !mail_append_slist(*headers, message.from, "From: ") return false;
    if !add_recipients(*recipients, *headers, message.to, "To: ") return false;
    if !add_recipients(*recipients, *headers, message.cc, "Cc: ") return false;
    if !add_recipients(*recipients, *headers, message.bcc, "") return false;
    if !mail_append_slist(*headers, message.subject, "Subject: ") return false;
    if !mail_append_slist(*headers, "Content-Type: multipart/mixed") return false;

    easy := Curl.curl_easy_init();
    if easy == null return false;
    defer Curl.curl_easy_cleanup(easy);
    mime := Curl.curl_mime_init(easy);
    if mime == null return false;
    defer Curl.curl_mime_free(mime);
    part := Curl.curl_mime_addpart(mime);
    if part == null return false;
    content_type: *u8 = "text/plain; charset=utf-8";
    if message.html content_type = "text/html; charset=utf-8";
    if Curl.curl_mime_type(part, content_type) != .CURLE_OK return false;
    // NULL clears the part rather than setting a zero-length payload.
    body := message.body.data;
    if !body body = "";
    if Curl.curl_mime_data(part, body, cast(u64) message.body.count) != .CURLE_OK return false;
    if Curl.curl_mime_encoder(part, "base64") != .CURLE_OK return false;
    #if OS == .WINDOWS {
        // Never let an ANSI build interpret UTF-8 bytes as code-page paths.
        if message.attachments {
            version := Curl.curl_version_info(.FIRST);
            if !version || !(version.features & Curl.CURL_VERSION_UNICODE) return false;
        }
    }
    for message.attachments {
        part = Curl.curl_mime_addpart(mime);
        if part == null return false;
        path := mail_c_string(it.path);
        if !path return false;
        defer free(path);
        if Curl.curl_mime_filedata(part, path) != .CURLE_OK return false;
        if it.filename {
            name := mail_c_string(it.filename);
            if !name return false;
            defer free(name);
            if Curl.curl_mime_filename(part, name) != .CURLE_OK return false;
        }
        attachment_type: *u8 = "application/octet-stream";
        if it.content_type attachment_type = mail_c_string(it.content_type);
        if !attachment_type return false;
        defer if it.content_type free(attachment_type);
        if Curl.curl_mime_type(part, attachment_type) != .CURLE_OK return false;
        if Curl.curl_mime_encoder(part, "base64") != .CURLE_OK return false;
    }

    if !set_string(easy, .URL, server.host, "smtp://") return false;
    if Curl.curl_easy_setopt(easy, .PORT, cast(Curl.curl_long) server.port) != .CURLE_OK return false;
    if !set_string(easy, .MAIL_FROM, message.from) return false;
    if Curl.curl_easy_setopt(easy, .MAIL_RCPT, recipients) != .CURLE_OK return false;
    if Curl.curl_easy_setopt(easy, .MIMEPOST, mime) != .CURLE_OK return false;
    if Curl.curl_easy_setopt(easy, .HTTPHEADER, headers) != .CURLE_OK return false;
    if server.username {
        if !set_string(easy, .USERNAME, server.username) return false;
        if !set_string(easy, .PASSWORD, server.password) return false;
    }
    if server.enable_ssl {
        // CURLOPT_USE_SSL takes a C long, even with older enum headers.
        if Curl.curl_easy_setopt(easy, .USE_SSL, cast(Curl.curl_long) Curl.CURLUSESSL_ALL) != .CURLE_OK return false;
    }
    return Curl.curl_easy_perform(easy) == .CURLE_OK;
}

#scope_file

malformed :: (view: $T) -> bool #no_context {
    return view.count < 0 || (view.count > 0 && view.data == null);
}

invalid_address :: (value: string) -> bool #no_context {
    if !value || malformed(value) return true;
    for value if it <= 32 || it == 127 || it == #char "<" || it == #char ">" || it == #char "," return true;
    return false;
}

invalid_field :: (value: string) -> bool #no_context {
    if malformed(value) return true;
    for value if it == 0 || it == 10 || it == 13 return true;
    return false;
}

add_recipients :: (recipients: **Curl.curl_slist, headers: **Curl.curl_slist, addresses: [] string, header: string) -> bool {
    if malformed(addresses) return false;
    for addresses {
        if invalid_address(it) || !mail_append_slist(recipients, it) return false;
    }
    if !header || !addresses return true;
    joined, ok := join(..addresses, separator = ", ");
    if !ok return false;
    defer free(joined.data);
    return mail_append_slist(headers, joined, header);
}

mail_append_slist :: (list: **Curl.curl_slist, value: string, prefix := "") -> bool {
    text := mail_c_string(value, prefix);
    if !text return false;
    defer free(text);
    appended := Curl.curl_slist_append(list.*, text);
    if !appended return false;
    list.* = appended;
    return true;
}

// join checks length arithmetic and allocation. The caller owns the result.
mail_c_string :: (value: string, prefix := "") -> *u8 {
    text, ok := join(prefix, value, "\0");
    if !ok return null;
    return text.data;
}

// The string options used here copy their input before returning.
set_string :: (easy: *Curl.CURL, option: Curl.CURLoption, value: string, prefix := "") -> bool {
    text := mail_c_string(value, prefix);
    if !text return false;
    defer free(text);
    result := Curl.curl_easy_setopt(easy, option, text);
    if option == .PASSWORD memset(text, 0, value.count);
    return result == .CURLE_OK;
}
