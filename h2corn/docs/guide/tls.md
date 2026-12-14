---
description: Terminate TLS 1.2/1.3 and mutual TLS directly in h2corn with Rustls, and inspect negotiated parameters from ASGI.
---

# Direct TLS

h2corn terminates TLS directly using [Rustls](https://github.com/rustls/rustls) (**TLS 1.2 and TLS 1.3 only**) when [`--certfile`](../configuration.md#option-certfile) and [`--keyfile`](../configuration.md#option-keyfile) are configured:

```bash
h2corn hello:app \
  --bind 0.0.0.0:8443 \
  --certfile /etc/ssl/example/fullchain.pem \
  --keyfile /etc/ssl/example/privkey.pem
```

ALPN advertises `h2,http/1.1` by default, or `h2` only with [`--no-http1`](../configuration.md#option-http1). Encrypted private keys, legacy TLS versions, and OpenSSL cipher strings are unsupported; decrypt keys before startup.

To serve HTTP/2 and [keep WebSockets on HTTP/1.1](websockets.md#keep-websockets-on-http11), use `--no-h2-extended-connect`. This changes HTTP/2 settings, not ALPN.

## Mutual TLS

Provide [`--cafile`](../configuration.md#option-cafile) and set [`--client-cert-mode`](../configuration.md#option-client_cert_mode) to `optional` or `required` (default `none`):

```bash
h2corn hello:app \
  --certfile /etc/ssl/example/fullchain.pem \
  --keyfile /etc/ssl/example/privkey.pem \
  --cafile /etc/ssl/example/client-ca.pem \
  --client-cert-mode required
```

`optional` verifies a client certificate if presented; `required` rejects the handshake without a valid one. Either mode requires `--cafile`, `--certfile`, and `--keyfile`.

## Reading the connection from an application

When h2corn terminates TLS, `scope["extensions"]["tls"]` carries the [ASGI TLS extension](../api/scopes.md#h2corn.types.HTTPExtensions.tls) version 0.2 (`spec_version` is omitted). The key is absent behind a TLS-terminating proxy:

```python title="partial application fragment"
async def app(scope, receive, send):
    tls = scope['extensions'].get('tls')
    if tls is None:
        return  # not terminated by h2corn
    chain = tls['client_cert_chain']  # PEM strings, leaf first
    name = tls['client_cert_name']    # RFC 4514 leaf DN, or None
    version = tls['tls_version']      # 0x0304 for TLS 1.3
    suite = tls['cipher_suite']       # e.g. 0x1302
```

Every certificate in a non-empty `client_cert_chain` passed verification against `--cafile`; failed handshakes never reach the application, so `client_cert_error` is always `None`.

Each scope gets its own TLS dictionary. Its immutable values, including the certificate chain tuple, are shared across scopes on the connection. Editing the dictionary does not change the connection's TLS facts or what another scope receives. Put application metadata in a namespaced key in the outer `scope["extensions"]` dict.

## Rotation and restart

The supervisor reads PEM files once at startup while privileged (so keys may stay `root:root` `0600`) and shares the compiled acceptor across workers. `SIGHUP` reloads application code only.

To rotate certificates: write complete replacement files, set permissions, atomically rename into place, validate with `h2corn` [`--check-config`](../configuration.md#command-check_config), and restart the supervisor (or run a second process with [`--reuse-port`](../configuration.md#option-reuse_port) before stopping the old one).

## Restrictions

- TCP listeners only (`unix:` listeners with TLS fail validation).
- Custom cipher lists, CRLs/OCSP stapling, and multi-domain SNI routing belong in a TLS edge proxy; see [Behind a reverse proxy](proxy.md#behind-a-reverse-proxy).

When moving TLS to a proxy, [unset inherited TLS paths](../configuration.md#command-unset)
(`certfile`, `keyfile`, and `cafile` if set) and set `client_cert_mode` to `none`.
