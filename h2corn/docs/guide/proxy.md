---
description: Run h2corn behind nginx, Caddy, or HAProxy over a private h2c upstream with trusted forwarding headers.
---

# Behind a reverse proxy

Terminate client TLS and ALPN at the reverse proxy, and connect to h2corn over cleartext HTTP/2 (`h2c` [prior knowledge](https://www.rfc-editor.org/rfc/rfc9113.html#section-3.3)) on a private TCP or Unix socket. Keeping the internal hop on HTTP/2 avoids HTTP/1.1 downgrade framing ambiguities ([request smuggling](https://portswigger.net/web-security/request-smuggling/advanced/http2-downgrading)). To terminate TLS directly instead, see [Direct TLS](tls.md).

<figure markdown>

```mermaid
flowchart LR
  accTitle: h2corn reverse proxy protocol and trust topology
  accDescr: A client reaches a TLS-terminating reverse proxy over HTTPS. The proxy reaches h2corn over cleartext HTTP/2 prior knowledge inside a private trust boundary. Only the proxy peer is allowed to supply forwarding identity headers.

  client["client / browser<br>public network"]
  subgraph boundary["private trust boundary"]
    direction LR
    proxy["reverse proxy<br>TLS edge / ALPN"]
    app["h2corn<br>ASGI application"]
    proxy -- "h2c" --> app
  end
  client -- "HTTPS" --> proxy
```

  <figcaption>The edge terminates client TLS; the private hop uses h2c and trusts forwarding metadata only from allowlisted proxy peers.</figcaption>
</figure>

## Proxy requirements

| Proxy | Required capability | Syntax check |
| --- | --- | --- |
| nginx | 1.29.4+ (`proxy_http_version 2`, `ngx_http_v2_module`) | `nginx -V`, `nginx -t` |
| Caddy | `reverse_proxy` with `h2c://` upstream | `caddy validate` |
| HAProxy | 2.4+ (`proto h2`, RFC 8441, PROXY protocol v2) | `haproxy -c` |

## Proxy headers and PROXY protocol

Both mechanisms are opt-in and restricted to peers in [`--trusted-peers`](../configuration.md#option-trusted_peers):

- **[`--proxy-headers`](../configuration.md#option-proxy_headers)** interprets `X-Forwarded-For` and `X-Forwarded-Proto` by default. Select additional `X-Forwarded-*` facts with [`--forwarded-fields`](../configuration.md#option-forwarded_fields) `for,proto,host,port,prefix`, or `--forwarded-fields forwarded` for [RFC 7239](https://datatracker.ietf.org/doc/html/rfc7239) `Forwarded` (dialects cannot be combined). Starting with `--proxy-headers` and an empty `--forwarded-fields` or `--trusted-peers` fails validation.
- **[`--proxy-protocol`](../configuration.md#option-proxy_protocol) `v1|v2`** parses HAProxy's [PROXY protocol](https://github.com/haproxy/haproxy/blob/master/doc/proxy-protocol.txt) preamble for transport-level client addresses when the proxy is configured to send it.

With `--proxy-headers` enabled, h2corn strips every recognized forwarding header (including underscore spellings such as `X_Forwarded_For`) that is not selected or arrives from an untrusted peer before building `scope["headers"]`; selected headers from trusted peers remain visible to the application.

When evaluating `X-Forwarded-For` or `Forwarded`, h2corn walks from the right, skipping hops in `--trusted-peers` and picking the first untrusted address. The single-edge templates below overwrite `X-Forwarded-For` with the direct client address (`$remote_addr` in nginx, `%[src]` in HAProxy) so untrusted client values are discarded at the edge. Behind a multi-hop trusted proxy chain, append instead (`proxy_add_x_forwarded_for`, `option forwardfor`, or Caddy's default) and include every upstream proxy in `--trusted-peers`.

## Docker bridge or overlay

If the proxy runs in a container, attach it and h2corn to a dedicated backend
network and publish only the proxy's HTTPS port. Terminate TLS at the proxy;
keep cleartext HTTP/2 between the proxy and h2corn on that private network.
Have the proxy replace client-supplied forwarding headers as in the
[single-edge templates](#proxy-headers-and-proxy-protocol). Keep HTTP/1 enabled
if the proxy uses it for WebSocket upgrades; an HTTP/2-only listener requires
[extended CONNECT](websockets.md#http2-only-deployment) on the upstream hop.

Set [`--trusted-peers`](../configuration.md#option-trusted_peers) to the bridge or
overlay CIDRs that contain the proxy addresses **as seen by h2corn**, not the
public clients' CIDRs. For example, on a dedicated backend with subnet
`172.30.0.0/24`, add this to the h2corn service in Compose. Replace the subnet
with your backend network's actual subnet:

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

If the proxy runs on the Docker host and must reach a published port, limit the
host mapping to loopback (for example, `"127.0.0.1:8000:8000"` in the service's
`ports` list) or a non-public interface firewalled to the proxy. Use the actual
peer address or CIDR even for this mapping when possible. Use
`H2CORN_TRUSTED_PEERS="*"` only with such a restricted publication and only if
**every** peer that can reach h2corn is trusted. The host mapping does not prevent
other containers on the backend network or other local processes from
connecting and supplying forged client identity. Do not combine `"*"` with public
publication, direct routing to the container from untrusted networks, or a
shared backend network. Docker Engine versions before 28.0.0 do not guarantee
[loopback publication isolation](https://docs.docker.com/engine/network/port-publishing/)
from hosts on the same local link.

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

[Caddy](https://caddyserver.com/) speaks `h2c` upstream via `h2c://` in [`reverse_proxy`](https://caddyserver.com/docs/caddyfile/directives/reverse_proxy). The template splits HTTP/1.1 WebSocket `Upgrade` traffic to an HTTP/1.1 upstream; keep h2corn HTTP/1 enabled.

```caddy title="Caddyfile (configuration template)"
--8<-- "Caddyfile"
```

Run h2corn with the same proxy flags as nginx above (add `unix` to `--trusted-peers` if using a Unix socket).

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
