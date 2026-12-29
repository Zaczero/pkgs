from __future__ import annotations

import asyncio
import copy
import pickle
import re
import subprocess
import sys
from importlib.util import module_from_spec, spec_from_file_location
from ipaddress import ip_address
from pathlib import Path

import anyio
import httpx
import httpx2
import pytest

import httpx_secure
from httpx_secure import (
    SSRFProtectionError,
    _AddressPolicy,
    httpx_ssrf_protection,
)
from httpx_secure._policy import DNSCache, Rules

pytestmark = pytest.mark.anyio


def test_only_the_callers_client_is_imported(api):
    # The pytest process already has both libraries loaded via conftest.
    script = """
import asyncio, importlib, sys
sys.path.insert(0, sys.argv[1])
from httpx_secure import httpx_ssrf_protection
assert not {'httpx', 'httpx2', 'httpcore', 'httpcore2'} & sys.modules.keys()

async def main():
    api = importlib.import_module(sys.argv[2])
    with api.Client(trust_env=False) as client:
        assert httpx_ssrf_protection(client) is client
    async with api.AsyncClient(trust_env=False) as client:
        assert httpx_ssrf_protection(client) is client
    other = 'httpx2' if api.__name__ == 'httpx' else 'httpx'
    assert other not in sys.modules
    assert other.replace('httpx', 'httpcore') not in sys.modules

asyncio.run(main())
"""
    root = Path(httpx_secure.__file__).parents[1]
    subprocess.run(
        [sys.executable, '-I', '-c', script, root, api.__name__], check=True, timeout=15
    )


def test_readme_examples(api, tmp_path, capsys):
    readme = (Path(__file__).parents[1] / 'README.md').read_text(encoding='utf-8')
    examples = re.findall(r'^```python\n(.*?)^```$', readme, re.MULTILINE | re.DOTALL)
    assert len(examples) == readme.count('```python')
    check_endpoint = None
    for index, source in enumerate(examples):
        if api is httpx2:
            source = source.replace('import httpx\n', 'import httpx2 as httpx\n')
        # Keep a loader for asyncio debug tracebacks without relying on a
        # directory cache to notice files created in the same clock tick.
        script = tmp_path / f'example_{index}.py'
        script.write_text(source, encoding='utf-8')
        spec = spec_from_file_location(script.stem, script)
        assert spec is not None and spec.loader is not None
        module = module_from_spec(spec)
        spec.loader.exec_module(module)
        if hasattr(module, 'check_endpoint'):
            check_endpoint = module.check_endpoint
    assert capsys.readouterr().out == 'Destination not allowed\n' * 2

    async def check():
        assert check_endpoint is not None
        async with api.AsyncClient(trust_env=False) as client:
            httpx_ssrf_protection(client)
            return await check_endpoint(client, 'http://127.0.0.1/')

    assert asyncio.run(check()) == 'Destination not allowed'


@pytest.mark.parametrize(
    'address',
    [
        '127.0.0.1',
        '::1',
        '192.168.1.1',
        '10.0.0.1',
        '172.16.0.1',
        '169.254.1.1',
        'fe80::1',
        'fc00::1',
        '64:ff9b::7f00:1',
        '64:ff9b::c0a8:101',
        '64:ff9b::6440:1',
    ],
)
async def test_blocks_non_global_literals(api, address):
    host = f'[{address}]' if ':' in address else address
    async with httpx_ssrf_protection(api.AsyncClient(trust_env=False)) as client:
        with pytest.raises(SSRFProtectionError) as caught:
            await client.get(f'http://{host}/blocked')
    assert caught.value.reason == 'non_global'
    assert 'globally reachable' in str(caught.value)
    assert address not in str(caught.value)
    assert caught.value.ip_addr == ip_address(address)
    assert caught.value.hostname == address
    assert caught.value.port == 80
    assert caught.value.request.url.path == '/blocked'


def test_invalid_ip_error_keeps_raw_peer_out_of_diagnostics():
    error = SSRFProtectionError.invalid_ip(
        'bad address',
        hostname='bad address',
        port=80,
    )

    assert error.reason == 'invalid_ip'
    assert 'invalid peer IP address' in str(error)
    assert 'bad address' not in repr(error)


@pytest.mark.parametrize(
    'address',
    ['8.8.8.8', '1.1.1.1', '2001:4860:4860::8888', '64:ff9b::808:808'],
)
async def test_global_literal_policy_needs_no_resolution(address):
    policy = _AddressPolicy(
        cache=DNSCache(10, 60),
        connect_error=OSError,
        rules=Rules(True, None, SSRFProtectionError),
        happy_eyeballs_delay=0.25,
    )
    with anyio.CancelScope() as scope:
        endpoint = await policy.admit(address, 443, None, scope)
    assert endpoint.address == address
    assert endpoint.port == 443
    assert endpoint.local_address is None


async def test_cached_denials_are_fresh_and_bound_to_current_request(api):
    calls = []

    async def deny(hostname, address, port):
        calls.append((hostname, address, port))
        return False

    async with httpx_ssrf_protection(
        api.AsyncClient(trust_env=False), custom_validator=deny
    ) as client:
        with pytest.raises(SSRFProtectionError) as first:
            await client.get('https://8.8.8.8/first')
        with pytest.raises(api.RequestError) as second:
            await client.get('https://8.8.8.8/second')
    other = httpx if api is httpx2 else httpx2
    for error in (first.value, second.value):
        assert isinstance(error, SSRFProtectionError)
        assert isinstance(error, api.RequestError)
        assert not isinstance(error, other.RequestError)
        assert isinstance(error.request, api.Request)
        assert error.reason == 'custom_validation_failed'
        assert 'custom_validator returned False' in str(error)
    assert calls == [('8.8.8.8', ip_address('8.8.8.8'), 443)]
    assert first.value is not second.value
    assert first.value.request.url.path == '/first'
    assert second.value.request.url.path == '/second'


async def test_httpx2_websocket_uses_the_clients_connection_policy():
    async with httpx_ssrf_protection(httpx2.AsyncClient(trust_env=False)) as client:
        with pytest.raises(SSRFProtectionError) as caught:
            async with client.websocket('ws://127.0.0.1/events'):
                pytest.fail('unexpected connection')
    assert isinstance(caught.value, httpx2.RequestError)
    assert caught.value.request.url.path == '/events'


async def test_global_check_can_be_disabled_with_custom_policy(api, server_factory):
    seen = []

    def allow(hostname, address, port):
        seen.append((hostname, address, port))
        return address.is_loopback

    async with server_factory() as server:
        async with httpx_ssrf_protection(
            api.AsyncClient(trust_env=False),
            check_globally_reachable=False,
            custom_validator=allow,
        ) as client:
            response = await client.get(f'http://127.0.0.1:{server.port}/allowed')
        assert response.content == b'OK'
        assert seen == [('127.0.0.1', ip_address('127.0.0.1'), server.port)]


async def test_disabling_global_check_requires_custom_validator(api):
    async with api.AsyncClient(trust_env=False) as client:
        with pytest.raises(ValueError, match='custom_validator must be provided'):
            httpx_ssrf_protection(client, check_globally_reachable=False)


async def test_validator_must_resolve_to_a_bool(api):
    async def bad_result(host, ip, port):
        return 'no'

    async with api.AsyncClient(trust_env=False) as client:
        httpx_ssrf_protection(
            client, check_globally_reachable=False, custom_validator=bad_result
        )
        with pytest.raises(TypeError, match='return a bool'):
            await client.get('http://127.0.0.1/')


@pytest.mark.parametrize(
    'address',
    ['224.0.0.1', 'ff0e::1', '::ffff:127.0.0.1', '64:ff9b::e000:1'],
)
async def test_blocks_multicast_and_mapped_literals(api, address):
    host = f'[{address}]' if ':' in address else address
    async with httpx_ssrf_protection(api.AsyncClient(trust_env=False)) as client:
        with pytest.raises(SSRFProtectionError):
            await client.get(f'http://{host}/blocked')


async def test_client_denial_copy_and_pickle(api):
    async with httpx_ssrf_protection(api.AsyncClient(trust_env=False)) as client:
        with pytest.raises(api.RequestError) as caught:
            await client.get('http://127.0.0.1:8080/private')
    check_unbound_copies(caught.value)


def test_standalone_denial_copy_and_pickle():
    check_unbound_copies(
        SSRFProtectionError.non_global(
            '127.0.0.1',
            hostname='localhost',
            ip_addr=ip_address('127.0.0.1'),
            port=8080,
        )
    )


def check_unbound_copies(error):
    for cloned in (
        copy.copy(error),
        copy.deepcopy(error),
        pickle.loads(pickle.dumps(error)),  # ruff: ignore[suspicious-pickle-usage] - Round-trip our own locally constructed exception.
    ):
        assert type(cloned) is type(error)
        assert str(cloned) == str(error)
        assert cloned.reason == error.reason == 'non_global'
        assert cloned.hostname == error.hostname
        assert cloned.ip_addr == ip_address('127.0.0.1')
        assert cloned.port == 8080
        with pytest.raises(RuntimeError, match='request'):
            _ = cloned.request


@pytest.mark.parametrize(
    'kwargs',
    [
        {'dns_cache_size': -1},
        {'dns_cache_ttl': 10**400},
        {'dns_cache_ttl': -1.0},
        {'dns_cache_ttl': float('nan')},
        {'happy_eyeballs_delay': -0.1},
        {'happy_eyeballs_delay': float('inf')},
    ],
)
async def test_rejects_invalid_numeric_parameters(api, kwargs):
    async with api.AsyncClient(trust_env=False) as client:
        with pytest.raises(ValueError, match='must be a '):
            httpx_ssrf_protection(client, **kwargs)


@pytest.mark.parametrize(
    'option',
    [
        'dns_cache_size',
        'dns_cache_ttl',
        'happy_eyeballs_delay',
        'check_globally_reachable',
    ],
)
async def test_wrong_type_names_the_option_without_echoing_its_value(api, option):
    async with api.AsyncClient(trust_env=False) as client:
        with pytest.raises(TypeError, match=rf'{option} must be .*got str') as caught:
            httpx_ssrf_protection(client, **{option: 'private-value'})
        assert 'private-value' not in str(caught.value)


@pytest.mark.parametrize(
    'option', ['dns_cache_size', 'dns_cache_ttl', 'happy_eyeballs_delay']
)
async def test_bool_is_not_a_numeric_setting(api, option):
    async with api.AsyncClient(trust_env=False) as client:
        with pytest.raises(TypeError, match=rf'{option} must be .*got bool'):
            httpx_ssrf_protection(client, **{option: False})


async def test_cache_size_does_not_round_a_float(api):
    async with api.AsyncClient(trust_env=False) as client:
        with pytest.raises(TypeError, match='dns_cache_size must be an int, got float'):
            httpx_ssrf_protection(client, dns_cache_size=1.0)
