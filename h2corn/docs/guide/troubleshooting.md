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

If one probe fails, check which protocol the proxy uses on the [upstream hop](proxy.md).
For a TLS listener, use `curl --http2` with its HTTPS URL instead.

## WebSocket `502` behind a proxy

If ordinary requests succeed, check whether the proxy sends WebSocket `Upgrade`
over HTTP/1.1 or extended `CONNECT` over HTTP/2. Compare the route with the
[WebSocket transport requirements](websockets.md#http2-only-deployment).

## Forwarded client identity is wrong

Run `h2corn --print-config` with the deployed settings and check that
`proxy_headers` is enabled. Compare `trusted_peers` with the proxy's source
address as seen by h2corn, and `forwarded_fields` with the headers the proxy
actually sends. See [Proxy headers and PROXY protocol](proxy.md#proxy-headers-and-proxy-protocol).

## Mounted routes return 404 or redirects lose the public URL

- **Missing or doubled mount:** Compare the public path with h2corn's access
  log. Configure only the removed part as `--stripped-prefix`, leaving the
  retained mount in `--root-path`. If the proxy sends `X-Forwarded-Prefix`,
  check its [mount mode](proxy.md#mount-paths) instead of setting that part twice.
- **Wrong host or missing port:** Check the `Host` header reaching Starlette,
  even if `scope["server"]` is correct. Set the validated public authority at
  the proxy on both routes, including any nondefault port. In the nginx
  template, `$host` alone omits the port. For a single site on 8443, use
  `proxy_set_header Host example.com:8443;` in both locations.
- **HTTP or WS instead of HTTPS or WSS:** Check the proxy sends the public
  scheme on both requests and that `--forwarded-fields` includes `proto` for
  `X-Forwarded-Proto`. Verify the [proxy trust settings](#forwarded-client-identity-is-wrong).

Repeat the [public redirect and WebSocket checks](proxy.md#mount-paths).

## Bind, UDS, or pidfile failure

- **TCP:** Check for an occupied port with `ss -ltnp 'sport = :8000'`.
- **Unix socket:** Check directory permissions. Remove a stale socket only after confirming no live listener owns it; [`--unix-permissions`](../configuration.md#option-unix_permissions) sets the socket mode, not its parent directory.
- **Pidfile:** Embedded [`Server`][h2corn.Server] rejects combining [`pidfile`](../configuration.md#option-pidfile) with `user`/`group`; use the CLI or [`run()`][h2corn.run].

## Lifespan startup or shutdown failure

Run `h2corn --check-config` with the deployed settings. This does not start
the app. Check the `phase` and `detail` of `worker_failed` to distinguish
an import or factory error from a [lifespan failure](operations.md#startup-failures).
If a rolling update logged `replacement_aborted`, fix the error and send
`SIGHUP` again. Verify that requests reach the new code, not just that the
service still responds.
For timeouts during shutdown, compare the service manager's deadline with the
[shutdown budget](operations.md#shutdown-budget).

## Worker crash loop or healthcheck replacement

Reproduce in the foreground as the service user with `--workers 1 --log-format json --no-access-log`. Inspect the **first worker traceback**. If a running worker is repeatedly replaced on healthcheck timeout, profile for synchronous code blocking the event loop.

## TLS or ALPN failure

Inspect the negotiated certificate and ALPN protocol:

```bash
openssl s_client -connect 127.0.0.1:8443 -alpn h2 -servername example.com </dev/null
```

Check that the certificate is the one you deployed and that `ALPN protocol: h2`
appears. See [Direct TLS](tls.md) for listener and certificate requirements.

## `SIGHUP` did not pick up config or TLS changes

[`SIGHUP` reloads application code](operations.md#what-sighup-reloads), not configuration or certificates. Validate the new settings with `h2corn --check-config`, then restart the supervisor.

## `uvloop` missing

Check `loop` in `h2corn --print-config`. If `uvloop` was explicitly selected,
[install the extra](../installation.md#optional-uvloop-extra) in the service
environment or select [`asyncio`](../configuration.md#option-loop).

## systemd unit stays in `activating`

`READY=1` is sent only after every worker is serving. Inspect unit properties and logs:

```bash
systemctl show myapp.service -p Type -p NotifyAccess -p MainPID -p SubState
journalctl -u myapp.service -b
```

Verify `Type=notify`, `NotifyAccess=main`, that `ExecStart` execs h2corn directly as `MainPID`, and that `--reload` is not set. See the [full systemd unit](operations.md#full-systemd-unit).
