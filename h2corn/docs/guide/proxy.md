---
description: Run h2corn behind nginx, Caddy, or HAProxy over a private h2c upstream with trusted forwarding headers.
---

# Behind a reverse proxy

Terminate TLS and negotiate ALPN at the reverse proxy. Forward ordinary HTTP requests to h2corn over cleartext HTTP/2 (`h2c` [prior knowledge](https://www.rfc-editor.org/rfc/rfc9113.html#section-3.3)) on a private TCP or Unix socket. Keeping those requests on HTTP/2 avoids HTTP/1.1 downgrade framing ambiguities ([request smuggling](https://portswigger.net/web-security/request-smuggling/advanced/http2-downgrading)). To terminate TLS directly instead, see [Direct TLS](tls.md).

<figure class="proxy-route">
  <div class="hops" role="img" aria-label="A public client reaches the reverse proxy over HTTPS. Inside the private trust boundary the proxy forwards ordinary requests to h2corn over cleartext HTTP/2 with prior knowledge.">
    <p><strong>Client</strong><br>Public network</p>
    <span>HTTPS</span>
    <div class="private">
      <strong>Private trust boundary</strong>
      <p><strong>Reverse proxy</strong><br>TLS edge / ALPN</p>
      <span>h2c</span>
      <p><strong>h2corn</strong><br>ASGI application</p>
    </div>
  </div>
  <figcaption>h2corn trusts forwarding metadata only from allowlisted proxy peers.</figcaption>
</figure>

## Proxy requirements

| Proxy | Required capability | Syntax check |
| --- | --- | --- |
| nginx | 1.29.4+ (`proxy_http_version 2`, `ngx_http_v2_module`) | `nginx -V`, `nginx -t` |
| Caddy | `reverse_proxy` with `h2c://` upstream | `caddy validate` |
| HAProxy | 2.4+ (`proto h2`, RFC 8441, PROXY protocol v2) | `haproxy -c` |

## Proxy headers and PROXY protocol

Both mechanisms are opt-in and restricted to peers in [`--trusted-peers`](../configuration.md#option-trusted_peers):

- **[`--proxy-headers`](../configuration.md#option-proxy_headers)** uses `X-Forwarded-For` and `X-Forwarded-Proto` by default. [`--forwarded-fields`](../configuration.md#option-forwarded_fields) replaces that list. Keep `for,proto` when adding `host`, `port` or a [mount prefix](#mount-paths). For [RFC 7239](https://datatracker.ietf.org/doc/html/rfc7239) `Forwarded`, select `forwarded` alone. Empty field or peer lists fail validation with `--proxy-headers`.
- **[`--proxy-protocol`](../configuration.md#option-proxy_protocol) `v1|v2`** parses HAProxy's [PROXY protocol](https://github.com/haproxy/haproxy/blob/master/doc/proxy-protocol.txt) preamble for transport-level client addresses when the proxy is configured to send it.

Have the edge overwrite every selected header. With `--proxy-headers` enabled,
h2corn removes recognized forwarding headers it doesn't use from `scope["headers"]`,
including underscore spellings such as `X_Forwarded_For`. This includes all
forwarding headers it recognizes from untrusted peers.

Validate the public hostname and port at the edge. Send that authority as `Host`
(or HTTP/2 `:authority`) on both HTTP and WebSocket routes. For example, for
`https://example.com:8443`, send `Host: example.com:8443`. Trusted forwarded
host and port values can override `scope["server"]`, but don't rewrite `Host`.
Starlette and FastAPI use `Host` when present to build absolute URLs.

h2corn reads `X-Forwarded-For` or `Forwarded` from right to left, skipping addresses in `--trusted-peers` until it finds the first untrusted address.

The single-edge templates overwrite `X-Forwarded-For` with the direct client address (`$remote_addr` in nginx, `%[src]` in HAProxy) so untrusted client values are discarded at the edge. With several trusted proxies, append instead (`proxy_add_x_forwarded_for`, `option forwardfor`, or Caddy's default) and include every upstream proxy in `--trusted-peers`.

The client address and port in `scope["client"]` and the access log come from the
same hop. For example, `X-Forwarded-For: 203.0.113.10` gives `("203.0.113.10", 0)`
and the log omits the unknown port. An explicit port, as in
`Forwarded: for="[2001:db8::1]:41234"`, appears in both.

## Mount paths

Compare the public path with the path in h2corn's access log. Set
[`--root-path`](../configuration.md#option-root_path) for the mount the proxy **keeps**
and [`--stripped-prefix`](../configuration.md#option-stripped_prefix) for the part it
**removes**. For a public request to `/edge/app/posts/`:

| Path reaching h2corn | Server options |
| --- | --- |
| `/edge/app/posts/` | `--root-path /edge/app` |
| `/app/posts/` | `--stripped-prefix /edge --root-path /app` |
| `/posts/` | `--stripped-prefix /edge/app` |

All three give the app `root_path="/edge/app"` and `path="/edge/app/posts/"`.
For both HTTP and WebSockets, h2corn restores only the stripped part to `path`.
It never guesses from matching segments: `/app/app/posts/` can be a valid path.
`raw_path`, `query_string` and request policy matching still use the request as
received. In the middle row, match policies against `/app/posts/`.

If the mount varies, have the trusted proxy overwrite `X-Forwarded-Prefix`.
Select **either** `prefix` for a retained mount **or** `stripped-prefix` for a
removed one. For the middle row, a loopback proxy sending `X-Forwarded-Prefix: /edge`
lets you replace `--stripped-prefix /edge` with:

```bash
h2corn hello:app --proxy-headers --trusted-peers 127.0.0.1 \
  --forwarded-fields for,proto,stripped-prefix --root-path /app
```

Don't repeat the same mount in the header and configuration. Stripped parts
come before retained parts; within each group the header comes first. Use
decoded paths starting with `/` (`/a%20b` stays literal). Trailing slashes are
removed, `/` means no mount and relative header values are ignored.

**Check through the public proxy.** For a route registered at `/posts/`, request
`/edge/app/posts?sort=a`. Check that the slash redirect points to
`https://example.com:8443/edge/app/posts/?sort=a` on the example origin above.
Follow it and check a generated link and a WebSocket connection under the same
mount, using `wss://example.com:8443/edge/app/ws` for a `/ws` route.

## nginx

[nginx](https://nginx.org/) added `h2c` upstreams in 1.29.4 (`proxy_http_version 2` with an `http://` upstream, built with `ngx_http_v2_module`). The [1.29.4 release notes](https://blog.nginx.org/blog/nginx-open-source-1-29-3-and-1-29-4) note that initial HTTP/2 upstream support sends one request per upstream connection without multiplexing; size `keepalive` accordingly.

nginx does not translate HTTP/1.1 WebSocket `Upgrade` into [RFC 8441](https://datatracker.ietf.org/doc/html/rfc8441) extended `CONNECT`, so route WebSocket locations over HTTP/1.1 and keep h2corn HTTP/1 enabled (see [WebSockets](websockets.md#http2-only-deployment)).

```nginx title="nginx.conf (configuration template)"
--8<-- "nginx.conf"
```

```bash
h2corn hello:app \
  --bind 127.0.0.1:8000 \
  --proxy-headers \
  --forwarded-fields for,proto,host,port \
  --trusted-peers 127.0.0.1,::1
```

## Caddy

[Caddy](https://caddyserver.com/) speaks `h2c` upstream via `h2c://` in [`reverse_proxy`](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy). The template routes HTTP/1.1 WebSocket upgrades over HTTP/1.1 and ordinary requests over h2c. It matches `Upgrade: websocket` and the `upgrade` token in the comma-separated `Connection` header, both case-insensitively. Keep h2corn HTTP/1 enabled for this split.

```caddy title="Caddyfile (configuration template)"
--8<-- "Caddyfile"
```

Caddy sets `X-Forwarded-For`, `X-Forwarded-Proto`, and `X-Forwarded-Host` by default:

```bash
h2corn hello:app \
  --bind 127.0.0.1:8000 \
  --proxy-headers \
  --forwarded-fields for,proto,host \
  --trusted-peers 127.0.0.1,::1
```

## HAProxy

[HAProxy](https://www.haproxy.com/) 2.4+ speaks `h2c` upstream (`proto h2`), supports PROXY protocol v2 (`send-proxy-v2`), and supports [RFC 8441](https://datatracker.ietf.org/doc/html/rfc8441) WebSockets over HTTP/2 ([release notes](https://www.haproxy.com/blog/announcing-haproxy-2-4)). The template below uses pure HTTP/2 (`--no-http1`), which requires RFC 8441 WebSocket clients; for HTTP/1.1 WebSocket clients, split WebSocket routes onto an HTTP/1.1 backend and omit `--no-http1`.

```text title="haproxy.cfg (configuration template)"
--8<-- "haproxy.cfg"
```

```bash
h2corn hello:app \
  --bind 127.0.0.1:8000 \
  --proxy-protocol v2 \
  --proxy-headers \
  --forwarded-fields for,proto,host,port \
  --trusted-peers 127.0.0.1,::1,unix \
  --no-http1
```

## Docker bridge or overlay

If the proxy runs in a container, attach it and h2corn to a dedicated backend
network and publish only the proxy's HTTPS port. Terminate TLS at the proxy;
forward ordinary HTTP requests over cleartext HTTP/2 on that private network.
Have the proxy replace client-supplied forwarding headers as in the
[nginx](#nginx), [Caddy](#caddy), or [HAProxy](#haproxy) recipe above. Keep HTTP/1 enabled
if the proxy uses it for WebSocket upgrades; an HTTP/2-only listener requires
[extended CONNECT](websockets.md#http2-only-deployment) on the upstream hop.

Set [`--trusted-peers`](../configuration.md#option-trusted_peers) to the bridge or
overlay CIDRs that contain the proxy addresses **as seen by h2corn**, not the
public clients' CIDRs. For a dedicated `172.30.0.0/24` backend, the h2corn service in Compose would use:

```yaml title="Compose service settings (configuration template)"
environment:
  H2CORN_BIND: "0.0.0.0:8000"
  H2CORN_PROXY_HEADERS: "true"
  H2CORN_TRUSTED_PEERS: "172.30.0.0/24"
```

The bind is inside the container; do not add a `ports` entry for h2corn in this
layout. Trusting a subnet lets **every** peer in it supply forwarding headers.
Keep unrelated containers off it or narrow the allowlist to the proxy addresses.
Do not use all private address space as an allowlist.

For a host-based proxy, publish h2corn on loopback or a private interface
firewalled to the proxy, and restrict `--trusted-peers` to the actual proxy peers.
A loopback mapping does not isolate the backend from local processes or other
containers. See Docker's [port publishing guidance](https://docs.docker.com/engine/network/port-publishing/)
for the additional loopback restriction on Engine versions before 28.0.0.
