#import "Basic";
Mail :: #import "Mail";
String :: #import "String";

main :: () {
    args := get_command_line_arguments();
    defer array_free(args);
    port, ok := String.parse_int(*args[1]);
    assert(ok);
    server: Mail.Mail_Server;
    server.host = "127.0.0.1";
    server.port = port;
    message: Mail.Mail_Message;
    message.from = "sender@example.test";
    addresses: [..] string;
    defer array_free(addresses);
    array_add(*addresses, "to@example.test");
    message.to = addresses;
    message.subject = "Loopback";
    body := sprint("Your key: %", "café");
    defer free(body);
    message.body = body;
    assert(Mail.mail_send(server, message));

    message.html = true;
    message.body = "<p>café</p>";
    message.cc = string.["copy@example.test"];
    message.bcc = string.["blind@example.test"];
    file: Mail.Mail_Attachment;
    file.path = "payload";
    file.filename = "renamed.bin";
    file.content_type = "application/x-fixture";
    message.attachments = Mail.Mail_Attachment.[file];
    assert(Mail.mail_send(server, message));

    server.enable_ssl = true;
    assert(!Mail.mail_send(server, message));
    server.enable_ssl = false;

    // Every remaining send must fail locally, before a TCP connection.
    invalid := message;
    invalid.subject = "Loopback\r\nCc: injected@example.test";
    assert(!Mail.mail_send(server, invalid));
    invalid = message;
    file.path = "payload\0ignored";
    invalid.attachments = Mail.Mail_Attachment.[file];
    assert(!Mail.mail_send(server, invalid));

    invalid = message;
    invalid.from = "<sender@example.test>";
    assert(!Mail.mail_send(server, invalid));
    invalid = message;
    invalid.to = string.["to@example.test,other@example.test"];
    assert(!Mail.mail_send(server, invalid));
    invalid = message;
    invalid.cc = string.["copy @example.test"];
    assert(!Mail.mail_send(server, invalid));
    invalid = message;
    invalid.bcc = string.[""];
    assert(!Mail.mail_send(server, invalid));
    invalid.bcc = string.["blind\x7f@example.test"];
    assert(!Mail.mail_send(server, invalid));

    invalid = message;
    invalid.body.count = -1;
    assert(!Mail.mail_send(server, invalid));
    invalid.body.count = 1;
    invalid.body.data = null;
    assert(!Mail.mail_send(server, invalid));
}
