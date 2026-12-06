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

## Mutual TLS

Provide [`--ca-certs`](../configuration.md#option-ca_certs) and set [`--client-cert-mode`](../configuration.md#option-client_cert_mode) to `optional` or `required` (default `none`):

```bash
h2corn hello:app \
  --certfile /etc/ssl/example/fullchain.pem \
  --keyfile /etc/ssl/example/privkey.pem \
  --ca-certs /etc/ssl/example/client-ca.pem \
  --client-cert-mode required
```

`optional` verifies a client certificate if presented; `required` rejects the handshake without a valid one. Either mode requires `--ca-certs`, `--certfile`, and `--keyfile`.

If a proxy now terminates TLS and forwards to h2corn over a trusted private network,
[unset both inherited keypair paths](../configuration.md#command-unset). If the
base also verifies client certificates, unset `ca_certs` and set
`client_cert_mode` to `none` in the same override layer. Empty certificate,
key, and CA paths are errors: an empty shell substitution cannot turn off TLS.

## Reading the connection from an application

When h2corn terminates TLS, `scope["extensions"]["tls"]` carries the [ASGI TLS extension](../api/scopes.md#h2corn.types.HTTPExtensions.tls) (absent behind a TLS-terminating proxy):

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

Every certificate in a non-empty `client_cert_chain` passed verification against `--ca-certs`; failed handshakes never reach the application, so `client_cert_error` is always `None`. Known extension mappings (including `tls`) are shared per connection and read-only; copy before mutating, or attach custom keys to the outer `scope["extensions"]` dict.

## Rotation and restart

The supervisor reads PEM files once at startup while privileged (so keys may stay `root:root` `0600`) and shares the compiled acceptor across workers. `SIGHUP` reloads application code only.

To rotate certificates: write complete replacement files, set permissions, atomically rename into place, validate with `h2corn` [`--check-config`](../configuration.md#command-check_config), and restart the supervisor (or run a second process with [`--reuse-port`](../configuration.md#option-reuse_port) before stopping the old one).

## Restrictions

- TCP listeners only (`unix:` listeners with TLS fail validation).
- Custom cipher lists, CRLs/OCSP stapling, and multi-domain SNI routing belong in a TLS edge proxy; see [Behind a reverse proxy](proxy.md#behind-a-reverse-proxy).
