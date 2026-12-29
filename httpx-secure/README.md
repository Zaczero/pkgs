# httpx-secure

<a id="why-use-this"></a>

Block requests to private and non-global IP addresses in an existing
[HTTPX](https://www.python-httpx.org/) or [HTTPX2](https://pypi.org/project/httpx2/)
`Client` or `AsyncClient`. Add your own destination rules without changing how
you make requests. Python 3.11+, with blocking I/O, asyncio or
[Trio](https://trio.readthedocs.io/).

## Installation

If your project already uses HTTPX 0.28.1+ with HTTPcore 1.0.9+, or HTTPX2
2.18.2+, run `pip install httpx-secure`. Otherwise choose one:

```sh
pip install 'httpx-secure[httpx]'
# or
pip install 'httpx-secure[httpx2]'
```

**Upgrading from 2.x?** The bare package no longer installs HTTPX. If you relied
on that, switch to `httpx-secure[httpx]`. Denials raised by the helper still
match `httpx.RequestError`; [errors you construct yourself](#ssrfprotectionerror)
are now client-independent.
Pass a `bool` for `check_globally_reachable` and return `True` or `False`
from custom validators. Wrong option types, including a non-integer
`dns_cache_size`, now raise `TypeError`.

HTTPX2 is a separate client library, not the HTTP/2 protocol. For HTTP/2 install
`httpx[http2]` or `httpx2[http2]` and pass `http2=True` to your client.

## Quick Start

Configure a direct client before making requests. For HTTPX2, replace
`import httpx` with `import httpx2 as httpx` in these examples. Both clients
can coexist: the helper uses the instance you pass, not the installation order.

For synchronous requests:

```python
import httpx
from httpx_secure import SSRFProtectionError, httpx_ssrf_protection

with httpx.Client(trust_env=False) as client:
    httpx_ssrf_protection(client)
    try:
        client.get("http://127.0.0.1/private")
    except SSRFProtectionError:
        print("Destination not allowed")
```

For asyncio or Trio, configure the client the same way. Only the request
and context manager are asynchronous:

```python
import asyncio
import httpx
from httpx_secure import SSRFProtectionError, httpx_ssrf_protection

async def main():
    async with httpx.AsyncClient(trust_env=False) as client:
        httpx_ssrf_protection(client)
        try:
            await client.get("http://127.0.0.1/private")
        except SSRFProtectionError:
            print("Destination not allowed")

asyncio.run(main())  # Destination not allowed
```

The returned object is the same client. Keep using its ordinary `get`, `post`,
`send`, `stream` and context-manager interfaces. Your client still owns
timeouts, authentication, TLS configuration and response streaming.
See [connection authorization](#connection-authorization) for the policy boundary.

## Moving from 1.x

Use a [direct client](#supported-clients). Keep `httpx_ssrf_protection(client)`
and any `custom_validator`. Remove code that patches a request hook or restores
the URL: since 2.x the helper checks new connections without
rewriting the request.

To show a useful error without exposing a URL, resolved address or TLS details,
catch exceptions around the request itself. For example, to display the status
of a configured endpoint that supports `HEAD`:

```python
import httpx
from httpx_secure import SSRFProtectionError

async def check_endpoint(client: httpx.AsyncClient, url: str) -> str:
    try:
        response = await client.head(url)
    except SSRFProtectionError:
        return "Destination not allowed"
    except httpx.ConnectTimeout:
        return "Connection timed out"
    except httpx.ConnectError:
        return "Could not establish a connection"
    except httpx.RequestError:
        return "Request failed"
    return f"HTTP {response.status_code}"
```

Pass the protected `AsyncClient` from the quick start. For a `Client`, use the
same exception handlers around `client.head(url)` without `await`.

For a download or webhook, handle errors on that operation instead of
sending a preliminary `HEAD`. `ConnectError`
alone doesn't distinguish a DNS failure from a refused connection or a TLS error.
Use a generic response for end users. Don't forward exception text, request data or endpoint details.

## Custom Validation

A validator receives the logical hostname, selected `IPv4Address` or
`IPv6Address`, and effective destination port. For `Client`, return a `bool`
directly. For `AsyncClient`, the validator can also be asynchronous. Use an
async validator for I/O so you don't block the event loop. The global-address
check runs first and cannot be overridden by an accepting custom validator.

The validator checks the selected endpoint, not every DNS answer or every request.
Apply URL rules such as allowed schemes to each request, including redirects.
For example, to restrict connections to port 443:

```python
import asyncio
import httpx
from httpx_secure import httpx_ssrf_protection

def https_port_only(hostname, address, port):
    return port == 443

async def main():
    async with httpx.AsyncClient(trust_env=False) as client:
        httpx_ssrf_protection(client, custom_validator=https_port_only)
        # Make requests with client here.

asyncio.run(main())
```

Set `check_globally_reachable=False` only when your custom validator owns the
entire destination policy, such as explicitly permitting a particular internal
service. A custom validator is required in that configuration.

## Supported Clients

Call the helper before sharing the client. A newly created client or a client
inside its context manager is supported. Already-used clients are supported
when every response has finished or been closed and no requests remain active
or queued.

The helper retains the existing client, standard `HTTPTransport` or
`AsyncHTTPTransport` instances, connection pools, SSL contexts, HTTP-version
settings, limits and direct mounts.
Existing idle HTTP/1.1 and HTTP/2 connections expire before reuse. Their pools close
them on the next request or during client closure.

Setup fails before changing any route when the client has:

- HTTP, HTTPS or SOCKS proxy routes, including environment-created proxy mounts;
- Unix-domain sockets, custom transports or custom network backends;
- custom client routing instead of the client's normal transport selection;
- active requests, pending requests or open streamed responses; or
- unsupported transport/connection state.

For an intended direct client, `trust_env=False` avoids environment-created proxy
routes. `trust_env=True` is supported when no proxy route is actually configured;
existing environment-derived SSL trust is retained. The helper does not remove
proxies or silently fall back to weaker protection for unsupported routes.

`trust_env=False` also disables the client's `SSL_CERT_FILE` and `SSL_CERT_DIR`
settings. To use system certificate stores with a direct client, pass an explicit
SSL context through `verify=`, as shown in
[HTTPX's SSL configuration guide](https://www.python-httpx.org/advanced/ssl/).
The helper preserves that context.

Sharing a transport between clients also shares its connector policy. Configure
such transports exclusively; do not mutate routing or replace transports after
installation. You can then share a `Client` between threads. Its validator must
be thread-safe: different destinations can be checked concurrently. Don't use
the same client inside its validator, as the nested request may have to wait
for the outer request. Configure and use an `AsyncClient` on its owning async
runtime.

<a id="how-it-works"></a>

## Connection Authorization

**A hostname may establish TCP contact with a denied address, but no TLS
handshake or HTTP data is sent to it.** IP literals are checked before opening
a socket. For a hostname without a cached decision:

- `Client` uses the standard blocking backend to connect, checks the actual
  peer IP and port, then uses that same socket or closes it on rejection.
- `AsyncClient` uses AnyIO to select an address with plain TCP probes, closes
  the selected probe and connects to the approved numeric IP.

Both clients use the approved numeric address on a cache hit and raise cached
denials without opening a socket. A failed numeric connection
does not fall back to an unvalidated hostname. The original hostname stays in
use for pooling, certificate verification/SNI, cookies and Host authority.
Redirects that need another connection receive that destination's policy check.

Authorization lasts for the established connection's lifetime. The bounded
address-selection cache stores approved selections and denials; expiry affects
new connections, not requests on an established socket. `dns_cache_size=0` or
`dns_cache_ttl=0` disables this cache, not connection reuse. To apply a changed
policy immediately, close the client and configure a new one.

The default check uses Python's `ipaddress.is_global` classification and also
blocks multicast, site-local, scoped IPv6, non-global IPv4-mapped IPv6, and
non-global IPv4 addresses embedded in the well-known NAT64 prefix. It is an
endpoint-IP policy, not a network firewall or a policy for what an authorized
remote application may do. Caller-supplied Host/SNI overrides and the client's
trusted routing configuration remain the caller's responsibility.

## API Reference

### httpx_ssrf_protection

Accepts an existing `Client` or `AsyncClient` from HTTPX or HTTPX2 and returns
that **same instance**.
See [the function reference](https://github.com/Zaczero/pkgs/blob/main/httpx-secure/httpx_secure/__init__.py)
or `help(httpx_ssrf_protection)` for its signature and defaults.

| Parameter | Meaning |
| --- | --- |
| `client` | Quiescent existing client with supported direct routes. |
| `check_globally_reachable` | Apply the global-IP and NAT64 checks. |
| `custom_validator` | Optional `(hostname, address, port) -> bool` policy; required when the global check is disabled. Only `AsyncClient` accepts awaitables. |
| `dns_cache_size` | Maximum cached selections/denials; zero disables retention. Keys distinguish hostname, port and local bind address. |
| `dns_cache_ttl` | Cache lifetime in seconds, applied to new connections. |
| `happy_eyeballs_delay` | `AsyncClient` only. Seconds between hostname-selection probe attempts (default 0.25). |

The request's connect timeout covers waiting for a shared decision, address
selection, validation and TCP connection per attempt. Blocking DNS, socket calls
and synchronous validators cannot always be interrupted at the deadline. Give
blocking validators their own timeouts. Both clients discard late validator
results. `Client` also closes a socket if the blocking connect finishes too late.
Retries, TLS, pool, read and write timeouts retain the client's normal behavior.
Validator exceptions propagate; temporary failures and cancellation are not
cached as denials.

`TypeError` reports a wrong argument or validator result type. `ValueError`
reports an out-of-range value, unsupported route or invalid option combination.
`RuntimeError` reports a closed/already-protected client or setup attempted during
active use. Finish or close outstanding responses before retrying setup.

### SSRFProtectionError

Catch `SSRFProtectionError` for either client. Denials raised by the helper
also match the requesting client's `RequestError`, not the other client's.
Each failure is a fresh exception with the current `request`, logical `hostname`,
selected `ip_addr` (`IPv4Address`, `IPv6Address`, or `None` for an invalid address)
and effective `port`.
Use `exc.reason` for metrics or handling instead of parsing the message:

- `non_global`: the selected address failed the global unicast check.
- `custom_validation_failed`: your `custom_validator` returned `False`.
- `invalid_ip`: the selected peer address could not be parsed.

The helper's denial messages include the port but omit the hostname, IP and
request URL. Treat the structured endpoint and request fields as sensitive.
Copies and pickles retain the reason, exception type and endpoint, not the live
request. Older pickles and errors constructed without a reason have `reason=None`.

Its `invalid_ip`, `non_global` and `custom_validation_failed` classmethods construct
unbound errors without a client-specific base class. Return `False` from a
validator for a normal denial; exceptions you raise yourself propagate unchanged.
DNS/connection failures use your client's `ConnectError`, and connect deadlines
use `ConnectTimeout`. Catch those separately when deciding whether to retry.

## Support

[Issues and questions](https://github.com/Zaczero/pkgs/issues) ·
[Private security reports](https://github.com/Zaczero/pkgs/security/advisories/new) ·
[Premium support](https://monicz.dev/#get-in-touch)
