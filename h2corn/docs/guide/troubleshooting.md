---
description: Diagnose protocol mismatches, WebSocket 502s, proxy identity, bind errors, TLS, reload, and systemd failures.
---

# Troubleshooting

## Protocol mismatch (`400`, `502`, reset, invalid HTTP/2 preface)

Test HTTP/1.1 vs cleartext HTTP/2 directly against the listener:

```bash
curl --http1.1 -v http://127.0.0.1:8000/
curl --http2-prior-knowledge -v http://127.0.0.1:8000/
```

For direct TLS, use `curl --http2 https://...`. Omit [`--no-http1`](../configuration.md#option-http1) unless every client and proxy route uses HTTP/2.

## WebSocket `502` behind a proxy

Ordinary HTTP requests succeed but WebSocket upgrades fail: the proxy is forwarding an HTTP/1.1 `Upgrade` over an `h2c` upstream without RFC 8441 translation. Route WebSocket paths over HTTP/1.1 and keep HTTP/1 enabled on h2corn, or use an end-to-end RFC 8441 path; see [Proxy recipes](proxy.md#nginx) and [WebSockets](websockets.md#http2-only-deployment).

## Forwarded client identity is wrong

The app sees the proxy IP or `http` scheme instead of the client's: verify all three flags match the upstream proxy's peer address and header dialect:

- [`--proxy-headers`](../configuration.md#option-proxy_headers) is enabled.
- [`--trusted-peers`](../configuration.md#option-trusted_peers) includes the proxy's source IP/CIDR or `unix`.
- [`--forwarded-fields`](../configuration.md#option-forwarded_fields) lists the headers sent (`for,proto,...` for `X-Forwarded-*`, or `forwarded` for RFC 7239).

See [Proxy headers and PROXY protocol](proxy.md#proxy-headers-and-proxy-protocol).

## Bind, UDS, or pidfile failure

Check for an occupied port (`ss -ltnp 'sport = :8000'`) or directory permissions. Remove a stale Unix socket only after confirming no live listener owns it; [`--unix-permissions`](../configuration.md#option-unix_permissions) sets the socket mode, not its parent directory. Embedded [`Server`][h2corn.Server] rejects combining [`pidfile`](../configuration.md#option-pidfile) with `user`/`group`; use the CLI or [`serve()`][h2corn.serve].

## Lifespan startup or shutdown failure

Run `h2corn --check-config` to separate config/TLS errors from app import or lifespan failures. A worker whose lifespan startup fails or outlives [`--timeout-lifespan-startup`](../configuration.md#option-timeout_lifespan_startup) logs one `worker_failed` record with the reason and the application's traceback, if it raised one. Before the server has become ready, the supervisor then stops and exits 1 instead of repeating startup; see [startup failures](operations.md#startup-failures) for what happens after that. Under `lifespan=on`, apps without lifespan support fail startup (`auto` skips it). If you raise [`--timeout-lifespan-shutdown`](../configuration.md#option-timeout_lifespan_shutdown), raise the service manager's [shutdown budget](operations.md#shutdown-budget) to match.

## Worker crash loop or healthcheck replacement

Inspect the **first worker traceback** (reproduce in foreground with `--workers 1 --log-format json --no-access-log` under the service user). If a running worker is repeatedly replaced on healthcheck timeout, profile for synchronous code blocking the event loop.

## TLS or ALPN failure

Inspect the negotiated certificate and ALPN protocol:

```bash
openssl s_client -connect 127.0.0.1:8443 -alpn h2 -servername example.com </dev/null
```

Direct TLS requires unencrypted PEM files and a TCP listener; `--no-http1` advertises `h2` only. Rotating PEM files requires a supervisor restart (see [Direct TLS](tls.md#rotation-and-restart)).

## `SIGHUP` did not pick up config or TLS changes

`SIGHUP` reloads application code only; validate changes with `--check-config` and restart the supervisor (see [What `SIGHUP` reloads](operations.md#what-sighup-reloads)).

## `uvloop` missing

Install `h2corn[uvloop]` in the active environment ([Installation](../installation.md#optional-uvloop-extra)) or pass [`--loop asyncio`](../configuration.md#option-loop). `--loop auto` falls back to `asyncio` automatically.

## systemd unit stays in `activating`

`READY=1` is sent only after every worker is serving. Inspect unit properties and logs:

```bash
systemctl show myapp.service -p Type -p NotifyAccess -p MainPID -p SubState
journalctl -u myapp.service -b
```

Verify `Type=notify`, `NotifyAccess=main`, that `ExecStart` execs h2corn directly as `MainPID`, and that `--reload` is not set. See the [full systemd unit](operations.md#full-systemd-unit).
