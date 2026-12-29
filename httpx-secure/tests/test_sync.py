"""Exercise real blocking clients against the same HTTP/1.1 and HTTP/2 servers."""

from __future__ import annotations

import socket
from concurrent.futures import ThreadPoolExecutor
from ipaddress import ip_address
from threading import Condition, Event

import httpx2
import pytest
from anyio.from_thread import start_blocking_portal

from httpx_secure import SSRFProtectionError, _policy, _sync, httpx_ssrf_protection


@pytest.fixture
def serve(server_factory):
    # Only the test server needs an event loop. Client calls run in ordinary threads.
    with start_blocking_portal() as portal:

        def start(**options):
            return portal.wrap_async_context_manager(server_factory(**options))

        yield start


def protect_local(client, **options):
    return httpx_ssrf_protection(
        client,
        check_globally_reachable=False,
        custom_validator=lambda _host, ip, _port: ip.is_loopback,
        **options,
    )


def test_hostname_denial_closes_before_tls_and_caches_no_request(api):
    with (
        socket.create_server(('127.0.0.1', 0)) as listener,
        api.Client(trust_env=False) as client,
    ):
        listener.settimeout(3)
        port = listener.getsockname()[1]
        httpx_ssrf_protection(client)
        with pytest.raises(api.RequestError) as first:
            client.post(f'https://localhost:{port}/one', content=b'not sent')
        with listener.accept()[0] as peer:
            peer.settimeout(3)
            assert peer.recv(1) == b''
        with pytest.raises(SSRFProtectionError) as second:
            client.get(f'https://localhost:{port}/two')
        with pytest.raises(SSRFProtectionError):
            client.get(f'http://127.0.0.1:{port}/literal')
        listener.setblocking(False)
        with pytest.raises(BlockingIOError):
            listener.accept()
    assert isinstance(first.value, SSRFProtectionError)
    assert isinstance(second.value, api.RequestError)
    assert first.value is not second.value
    assert first.value.request.url.path == '/one'
    assert second.value.request.url.path == '/two'
    assert first.value.reason == second.value.reason == 'non_global'
    assert f'port {port}' in str(second.value)
    for detail in ('127.0.0.1', 'localhost', '/two'):
        assert detail not in repr(second.value)
    assert second.value.hostname == 'localhost'
    assert second.value.ip_addr == ip_address('127.0.0.1')
    assert second.value.port == port


@pytest.mark.parametrize('http2', [False, True], ids=['http1', 'http2'])
def test_approved_peer_carries_tls_and_relative_redirect_without_redial(
    api, serve, tls_contexts, http2
):
    server_tls, client_tls = tls_contexts
    responses = {
        '/start': (302, [('Location', '/finish'), ('Set-Cookie', 'a=b; Path=/')], b'')
    }
    with serve(tls=server_tls, http2=http2, responses=responses) as server:
        with api.Client(
            verify=client_tls, http2=http2, trust_env=False, follow_redirects=True
        ) as client:
            protect_local(client)
            response = client.get(f'https://localhost:{server.port}/start')
        assert response.content == b'OK'
        assert response.http_version == ('HTTP/2' if http2 else 'HTTP/1.1')
        assert server.accepted == 1
        first, second = server.requests
        assert first.connection == second.connection
        assert first.sni == 'localhost'
        assert (
            second.headers[':authority' if http2 else 'host']
            == f'localhost:{server.port}'
        )
        assert second.headers['cookie'] == 'a=b'


@pytest.mark.parametrize('http2', [False, True], ids=['http1', 'http2'])
def test_setup_expires_existing_idle_connection(api, serve, tls_contexts, http2):
    server_tls, client_tls = tls_contexts
    with serve(tls=server_tls, http2=http2) as server:
        with api.Client(verify=client_tls, trust_env=False, http2=http2) as client:
            url = f'https://localhost:{server.port}'
            client.get(f'{url}/before')
            pool = client._transport._pool
            httpx_ssrf_protection(client)
            assert client._transport._pool is pool
            with pytest.raises(SSRFProtectionError):
                client.get(f'{url}/after')
        assert [r.path for r in server.requests] == ['/before']


def test_redirect_checks_destination_on_another_mount(api, serve):
    with serve() as destination:
        target = f'http://127.0.0.1:{destination.port}/target'
        mounted = api.HTTPTransport(local_address='127.0.0.1')
        with (
            serve(responses={'/post': (307, [('Location', target)], b'')}) as origin,
            api.Client(
                trust_env=False,
                follow_redirects=True,
                mounts={'http://127.0.0.1': mounted, 'https://127.0.0.1': mounted},
            ) as client,
        ):
            httpx_ssrf_protection(
                client,
                check_globally_reachable=False,
                custom_validator=lambda _host, ip, port: (
                    ip.is_loopback and port == origin.port
                ),
            )
            with pytest.raises(SSRFProtectionError) as caught:
                client.post(
                    f'http://localhost:{origin.port}/post', content=b'origin only'
                )
            assert str(caught.value.request.url) == target
            assert origin.requests[0].body == b'origin only'
            assert not destination.requests


def test_active_mount_rejects_setup_without_changing_idle_route(api, serve):
    with (
        serve() as server,
        api.Client(
            trust_env=False, mounts={'http://localhost': api.HTTPTransport()}
        ) as client,
    ):
        url = f'http://127.0.0.1:{server.port}'
        client.get(url)
        with client.stream('GET', f'http://localhost:{server.port}/active'):
            with pytest.raises(
                RuntimeError, match='finish or close outstanding responses'
            ):
                httpx_ssrf_protection(client)
            client.get(url)
        assert server.requests[0].connection == server.requests[-1].connection
        httpx_ssrf_protection(client)
        with pytest.raises(SSRFProtectionError):
            client.get(url)


@pytest.mark.parametrize('route', ['proxy', 'uds', 'mock'])
def test_non_direct_routes_rejected_before_changing_other_pools(api, route):
    if route == 'proxy':
        transport = api.HTTPTransport(proxy='http://proxy.invalid')
    elif route == 'uds':
        transport = api.HTTPTransport(uds='/unused.sock')
    else:
        transport = api.MockTransport(lambda _request: api.Response(200))
    with api.Client(trust_env=False, mounts={'https://': transport}) as client:
        pool = client._transport._pool
        backend = pool._network_backend
        with pytest.raises(ValueError, match=r'not supported|unsupported transport'):
            httpx_ssrf_protection(client)
        assert pool._network_backend is backend


def test_cache_reuses_selected_address_until_ttl_without_reselecting_by_name(
    api, serve, monkeypatch
):
    clock = [1.0]
    monkeypatch.setattr(_policy, 'monotonic', lambda: clock[0])
    calls = []
    resolve = socket.getaddrinfo

    def lookup(host, *args, **kwargs):
        if host == 'example.test':
            calls.append(host)
            host = '127.0.0.1'
        return resolve(host, *args, **kwargs)

    with serve() as server, api.Client(trust_env=False) as client:
        monkeypatch.setattr(socket, 'getaddrinfo', lookup)
        protect_local(client, dns_cache_ttl=2)
        url = f'http://example.test:{server.port}'
        client.get(f'{url}/first', headers={'Connection': 'close'})
        client.get(f'{url}/cached', headers={'Connection': 'close'})
        assert calls == ['example.test']
        clock[0] += 2
        client.get(f'{url}/expired')
        assert calls == ['example.test', 'example.test']
        assert server.accepted == 3
        assert [r.path for r in server.requests] == ['/first', '/cached', '/expired']


@pytest.mark.parametrize('options', [{'dns_cache_size': 0}, {'dns_cache_ttl': 0}])
def test_disabled_cache_checks_each_new_connection_within_its_deadline(
    api, serve, options
):
    calls = []

    def validate(host, ip, port):
        calls.append(ip)
        return ip.is_loopback

    with serve(host='::1') as server, api.Client(trust_env=False) as client:
        httpx_ssrf_protection(
            client, check_globally_reachable=False, custom_validator=validate, **options
        )
        url = f'http://[::1]:{server.port}'
        with pytest.raises(api.ConnectTimeout):
            client.get(f'{url}/expired', timeout=0)
        assert calls == []
        client.get(f'{url}/first', headers={'Connection': 'close'})
        client.get(f'{url}/second')
        assert calls == [ip_address('::1'), ip_address('::1')]
        assert server.requests[0].headers['host'] == f'[::1]:{server.port}'


def test_native_retry_after_dns_failure_checks_only_the_connected_peer(
    api, serve, monkeypatch
):
    resolve = socket.getaddrinfo
    attempts = []
    calls = []

    def lookup(host, *args, **kwargs):
        if host == 'example.test':
            attempts.append(host)
            if len(attempts) == 1:
                raise socket.gaierror(socket.EAI_AGAIN, 'temporary failure')
            host = '::1'
        return resolve(host, *args, **kwargs)

    def validate(host, ip, port):
        calls.append((host, ip, port))
        return ip.is_loopback

    with (
        serve(host='::1') as server,
        api.Client(transport=api.HTTPTransport(retries=1), trust_env=False) as client,
    ):
        monkeypatch.setattr(socket, 'getaddrinfo', lookup)
        httpx_ssrf_protection(
            client, check_globally_reachable=False, custom_validator=validate
        )
        assert client.get(f'http://example.test:{server.port}/retry').content == b'OK'
        assert attempts == ['example.test', 'example.test']
        assert calls == [('example.test', ip_address('::1'), server.port)]
        assert server.accepted == 1


def test_invalid_validator_settings_leave_client_unchanged(api):
    async def validate(host, ip, port):
        return True

    class AsyncValidator:
        __call__ = staticmethod(validate)

    with api.Client(trust_env=False) as client:
        for validator in (validate, AsyncValidator()):
            with pytest.raises(TypeError, match='synchronous'):
                httpx_ssrf_protection(client, custom_validator=validator)
        with pytest.raises(ValueError, match='AsyncClient'):
            httpx_ssrf_protection(client, happy_eyeballs_delay=0.1)
        with pytest.raises(ValueError, match='custom_validator'):
            httpx_ssrf_protection(client, check_globally_reachable=False)
        assert httpx_ssrf_protection(client) is client


def test_validator_failure_never_publishes_a_decision_or_reuses_its_stream(api, serve):
    async def unexpected():
        return True

    failure = TimeoutError('policy unavailable')
    calls = []

    def validate(host, ip, port):
        calls.append(port)
        if len(calls) == 1:
            return unexpected()
        if len(calls) == 2:
            raise failure
        return ip.is_loopback

    with serve() as server, api.Client(trust_env=False) as client:
        httpx_ssrf_protection(
            client, check_globally_reachable=False, custom_validator=validate
        )
        url = f'http://localhost:{server.port}'
        with pytest.raises(TypeError, match='return a bool, got coroutine'):
            client.get(f'{url}/invalid')
        with pytest.raises(TimeoutError) as caught:
            client.get(f'{url}/failed')
        assert caught.value is failure
        assert client.get(f'{url}/ok').content == b'OK'
        assert len(calls) == 3
        assert [r.path for r in server.requests] == ['/ok']


def test_validator_over_deadline_closes_connection_and_does_not_publish(
    api, serve, monkeypatch
):
    now = [1.0]
    calls = []
    monkeypatch.setattr(_sync, 'monotonic', lambda: now[0])

    def validate(host, ip, port):
        calls.append(host)
        now[0] += 2
        return ip.is_loopback

    with serve() as server, api.Client(trust_env=False) as client:
        httpx_ssrf_protection(
            client, check_globally_reachable=False, custom_validator=validate
        )
        url = f'http://localhost:{server.port}'
        with pytest.raises(api.ConnectTimeout) as caught:
            client.get(f'{url}/late', timeout=1)
        assert caught.value.request.url.path == '/late'
        assert client.get(f'{url}/ok', timeout=5).content == b'OK'
        assert calls == ['localhost', 'localhost']
        assert [r.path for r in server.requests] == ['/ok']


@pytest.mark.parametrize('owner_fails', [False, True], ids=['denial', 'exception'])
def test_threads_share_decisions_not_requests_or_waiter_deadlines(
    api, monkeypatch, owner_fails
):
    entered, release, waiting = Event(), Event(), Event()
    calls = []

    class ObservedCondition(Condition):
        def wait(self, timeout=None):
            waiting.set()
            return super().wait(timeout)

    def deny(host, ip, port):
        calls.append(port)
        if port == 8001 and not entered.is_set():
            entered.set()
            assert release.wait(5)
            if owner_fails:
                raise ValueError('validator unavailable')
        return False

    def request(path, port=8001):
        with pytest.raises(SSRFProtectionError) as caught:
            client.get(f'http://127.0.0.1:{port}/{path}')
        assert caught.value.request.url.path == f'/{path}'
        return caught.value

    monkeypatch.setattr(_sync, 'Condition', ObservedCondition)
    with (
        api.Client(trust_env=False) as client,
        ThreadPoolExecutor(max_workers=2) as workers,
    ):
        httpx_ssrf_protection(
            client, check_globally_reachable=False, custom_validator=deny
        )
        owner = workers.submit(request, 'owner')
        try:
            assert entered.wait(5)
            request('independent', port=8002)
            with pytest.raises(api.ConnectTimeout) as caught:
                client.get('http://127.0.0.1:8001/timeout', timeout=0.05)
            assert caught.value.request.url.path == '/timeout'
            assert waiting.is_set()
            waiting.clear()
            waiter = workers.submit(request, 'waiter')
            assert waiting.wait(5)
        finally:
            release.set()
        denial = waiter.result(timeout=5)
        if owner_fails:
            with pytest.raises(ValueError, match='validator unavailable'):
                owner.result(timeout=5)
            assert calls == [8001, 8002, 8001]
        else:
            assert owner.result(timeout=5) is not denial
            assert calls == [8001, 8002]


def test_httpx2_websocket_obeys_sync_client_policy():
    with (
        httpx_ssrf_protection(httpx2.Client(trust_env=False)) as client,
        pytest.raises(SSRFProtectionError) as caught,
        client.websocket('ws://127.0.0.1/events'),
    ):
        pytest.fail('unexpected connection')
    assert isinstance(caught.value, httpx2.RequestError)
    assert caught.value.request.url.path == '/events'
