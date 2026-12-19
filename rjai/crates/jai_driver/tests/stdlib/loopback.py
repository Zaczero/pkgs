"""Exercise the stock clients against one disposable loopback endpoint per test."""

import os
import select
import socket
import subprocess
import sys
from contextlib import contextmanager
from email import policy
from email.parser import BytesParser
from pathlib import Path


@contextmanager
def accept(listener):
    conn, _ = listener.accept()
    with conn:
        conn.settimeout(5)
        with conn.makefile('rb') as reader:

            def line(allow_eof=False):
                raw = reader.readline(8192)
                if allow_eof and not raw:
                    return None
                assert raw.endswith(b'\r\n'), raw
                return raw[:-2]

            yield line, conn.sendall


def http(listener):
    with accept(listener) as (line, send):
        assert line() == b'GET /probe HTTP/1.1'
        while line():
            pass
        send(
            b'HTTP/1.1 201 Created\r\nContent-Length: 7\r\nConnection: close\r\n\r\ncurl-ok'
        )


def smtp(listener, recipients):
    with accept(listener) as (line, send):
        send(b'220 localhost fixture\r\n')
        assert line().startswith(b'EHLO ')
        send(b'250 localhost\r\n')
        if not recipients:
            # No STARTTLS advertised: required encryption must prevent even MAIL FROM.
            command = line(allow_eof=True)
            if command is not None:
                assert command == b'QUIT', command
                send(b'221 Bye\r\n')
            return
        assert line() == b'MAIL FROM:<sender@example.test>'
        send(b'250 OK\r\n')
        for name in recipients:
            assert line() == b'RCPT TO:<' + name + b'@example.test>'
            send(b'250 OK\r\n')
        assert line() == b'DATA'
        send(b'354 Send message\r\n')
        data = bytearray()
        for chunk in iter(line, b'.'):
            data.extend(chunk.removeprefix(b'.') + b'\r\n')
            assert len(data) < 65536
        send(b'250 Accepted\r\n')
        assert line() == b'QUIT'
        send(b'221 Bye\r\n')
    assert b'blind@example.test' not in data.lower()
    msg = BytesParser(policy=policy.strict).parsebytes(bytes(data))
    assert msg['From'] == 'sender@example.test'
    assert msg['To'] == 'to@example.test'
    assert msg['Subject'] == 'Loopback'
    assert 'Bcc' not in msg
    assert msg.get_content_type() == 'multipart/mixed'
    return msg


def mail(listener):
    plain = smtp(listener, [b'to'])
    assert 'Cc' not in plain
    (body,) = plain.iter_parts()
    assert body.get_content_type() == 'text/plain'
    assert body.get_content() == 'Your key: café'
    html = smtp(listener, [b'to', b'copy', b'blind'])
    assert html['Cc'] == 'copy@example.test'
    body, attachment = html.iter_parts()
    assert body.get_content_type() == 'text/html'
    assert body.get_content() == '<p>café</p>'
    assert attachment.get_content_disposition() == 'attachment'
    assert attachment.get_content_type() == 'application/x-fixture'
    assert attachment.get_filename() == 'renamed.bin'
    assert attachment['Content-Transfer-Encoding'] == 'base64'
    assert attachment.get_payload(decode=True) == Path('payload').read_bytes()
    smtp(listener, [])


with socket.create_server(('127.0.0.1', 0)) as server:
    server.settimeout(5)
    Path('payload').write_bytes(bytes(range(256)) + b'\r\n.\r\n')
    env = {k: v for k, v in os.environ.items() if not k.lower().endswith('_proxy')}
    env['NO_PROXY'] = '*'
    env['LD_LIBRARY_PATH'] = str(Path('provider').resolve(strict=True))
    with subprocess.Popen(
        ['./client', str(server.getsockname()[1])], env=env
    ) as client:
        try:
            {'curl': http, 'mail': mail}[sys.argv[1]](server)
            assert client.wait(timeout=5) == 0
            # Even a connection abandoned before the greeting is observable here.
            assert not select.select([server], [], [], 0)[0], 'unexpected connection'
        finally:
            client.kill()
