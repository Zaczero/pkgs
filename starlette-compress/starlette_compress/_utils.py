from __future__ import annotations

from enum import StrEnum
from functools import lru_cache
from typing import cast

from starlette.datastructures import MutableHeaders

TYPE_CHECKING = False
if TYPE_CHECKING:
    from collections.abc import Iterable

    from starlette.types import Message


class StartVerdict(StrEnum):
    SKIP = 'skip'
    BUFFERED = 'buffered'
    STREAMING = 'streaming'


_SUPPORTED_ENCODINGS = frozenset({'br', 'gzip', 'zstd'})
_MUTABLE_RESPONSE_HEADERS = frozenset({
    b'content-encoding',
    b'content-length',
    b'etag',
    b'vary',
})
_INTEGRITY_DIGEST_HEADERS = frozenset({
    b'content-digest',
    b'content-md5',
    b'digest',
    b'repr-digest',
})


def mutable_response_headers(message: Message) -> MutableHeaders:
    """Return a case-insensitive view, coalescing repeated Vary fields."""
    raw = message.get('headers')
    raw_headers: list[tuple[bytes, bytes]]
    if raw is None:
        raw_headers = []
        message['headers'] = raw_headers
    elif isinstance(raw, list):
        raw_headers = cast('list[tuple[bytes, bytes]]', raw)
    else:
        raw_headers = list(raw)
        message['headers'] = raw_headers
    vary_values: list[bytes] | None = None
    for index, (name, value) in enumerate(raw_headers):
        lower_name = name if name.islower() else name.lower()
        if name != lower_name and lower_name in _MUTABLE_RESPONSE_HEADERS:
            raw_headers[index] = (lower_name, value)
        if lower_name == b'vary':
            if vary_values is None:
                vary_values = []
            vary_values.append(value)

    headers = MutableHeaders(raw=raw_headers)
    if vary_values is not None and len(vary_values) > 1:
        headers['Vary'] = b', '.join(vary_values).decode('latin-1')
    return headers


def ensure_vary_accept_encoding(headers: MutableHeaders) -> None:
    """Add ``Accept-Encoding`` to ``Vary`` without duplicating or extending ``*``."""
    existing = headers.get('vary')
    if not existing:
        headers['Vary'] = 'Accept-Encoding'
        return
    tokens = [token.strip() for token in existing.split(',') if token.strip()]
    if any(token == '*' for token in tokens):
        headers['Vary'] = '*'
        return
    if any(token.lower() == 'accept-encoding' for token in tokens):
        return
    headers['Vary'] = f'{", ".join(tokens)}, Accept-Encoding'


def weaken_strong_etag(headers: MutableHeaders) -> None:
    """Weaken a strong ``ETag`` (RFC 9110 §8.8.3.3) when applying Content-Encoding."""
    etag = headers.get('etag')
    if etag is None:
        return
    stripped = etag.strip()
    if stripped and not stripped.startswith(('W/', 'w/')):
        headers['ETag'] = f'W/{stripped}'


def has_no_transform(headers: Iterable[tuple[bytes, bytes]] | None) -> bool:
    """Whether any ``Cache-Control`` header includes the ``no-transform`` directive."""
    if not headers:
        return False
    for name, value in headers:
        if (name if name.islower() else name.lower()) != b'cache-control':
            continue
        for directive in value.split(b','):
            token = directive.split(b'=', maxsplit=1)[0].strip().lower()
            if token == b'no-transform':
                return True
    return False


def normalize_start_headers(message: Message) -> Message:
    """Ensure ``http.response.start`` holds a reusable header list without exhausting iterators."""
    raw_headers = message.get('headers')
    if raw_headers is None or isinstance(raw_headers, list):
        return message
    return {**message, 'headers': list(raw_headers)}


def _accepts_encoding_quality(params: list[str]) -> bool:
    for param in params:
        key, _, value = param.strip().partition('=')
        if key.strip().lower() != 'q':
            continue
        try:
            return float(value) > 0
        except ValueError:
            return False
    return True


@lru_cache(maxsize=128)
def parse_accept_encoding(accept_encoding: str) -> frozenset[str]:
    """Parse the accept encoding header and return a set of supported encodings.

    >>> sorted(parse_accept_encoding('br;q=1.0, gzip;q=0.8, *;q=0.1'))
    ['br', 'gzip', 'zstd']
    """
    accepted: set[str] = set()
    rejected: set[str] = set()
    wildcard = False

    for item in accept_encoding.split(','):
        coding, separator, params = item.partition(';')
        coding = coding.strip().lower()
        if not coding:
            continue

        if not separator or _accepts_encoding_quality(params.split(';')):
            if coding == '*':
                wildcard = True
            elif coding in _SUPPORTED_ENCODINGS:
                accepted.add(coding)
        else:
            rejected.add(coding)
            accepted.discard(coding)

    if wildcard:
        accepted.update(_SUPPORTED_ENCODINGS - rejected)

    return frozenset(accepted)


# Based on
# - https://github.com/h5bp/server-configs-nginx/blob/main/h5bp/web_performance/compression.conf#L38
# - https://developers.cloudflare.com/speed/optimization/content/compression/
DEFAULT_CONTENT_TYPES: frozenset[str] = frozenset({
    'application/atom+xml',
    'application/connect+json',
    'application/connect+proto',
    'application/eot',
    'application/font-sfnt',
    'application/font-woff',
    'application/font',
    'application/geo+json',
    'application/gpx+xml',
    'application/graphql+json',
    'application/javascript-binast',
    'application/javascript',
    'application/json',
    'application/ld+json',
    'application/manifest+json',
    'application/opentype',
    'application/otf',
    'application/proto',
    'application/protobuf',
    'application/rdf+xml',
    'application/rss+xml',
    'application/truetype',
    'application/ttf',
    'application/vnd.api+json',
    'application/vnd.google.protobuf',
    'application/vnd.mapbox-vector-tile',
    'application/vnd.ms-fontobject',
    'application/wasm',
    'application/x-google-protobuf',
    'application/x-httpd-cgi',
    'application/x-javascript',
    'application/x-opentype',
    'application/x-otf',
    'application/x-perl',
    'application/x-protobuf',
    'application/x-ttf',
    'application/x-web-app-manifest+json',
    'application/xhtml+xml',
    'application/xml',
    'font/eot',
    'font/otf',
    'font/ttf',
    'font/x-woff',
    'image/bmp',
    'image/svg+xml',
    'image/vnd.microsoft.icon',
    'image/x-icon',
    'multipart/bag',
    'multipart/mixed',
    'text/cache-manifest',
    'text/calendar',
    'text/css',
    'text/event-stream',
    'text/html',
    'text/javascript',
    'text/js',
    'text/markdown',
    'text/plain',
    'text/richtext',
    'text/vcard',
    'text/vnd.rim.location.xloc',
    'text/vtt',
    'text/x-component',
    'text/x-cross-domain-policy',
    'text/x-java-source',
    'text/x-markdown',
    'text/x-script',
    'text/xml',
})

# Content types that commit early, bypass minimum_size, and flush per ASGI body message.
DEFAULT_STREAMING_CONTENT_TYPES: frozenset[str] = frozenset({
    'text/event-stream',
})


def classify_start_message(
    message: Message,
    content_types: frozenset[str] = DEFAULT_CONTENT_TYPES,
    streaming_content_types: frozenset[str] = DEFAULT_STREAMING_CONTENT_TYPES,
) -> StartVerdict:
    """Classify whether a response start should be compressed.

    Returns:
        ``skip`` — leave the response untouched (wrong status, range, precompressed,
        or non-compressible content type).
        ``buffered`` — compress with deferred start (ordinary types).
        ``streaming`` — compress with early-commit / per-message flush policy.
    """
    status: int = message.get('status', 200)
    # 1xx informational, 204 No Content, 205 Reset Content, 206 Partial Content,
    # 304 Not Modified must not be body-transformed.
    if status < 200 or status in (204, 205, 206, 304):
        return StartVerdict.SKIP

    raw_headers = message.get('headers')
    if not raw_headers:
        return StartVerdict.SKIP

    content_type: bytes | None = None
    for name, value in raw_headers:
        name = name.lower()
        if name == b'content-encoding':
            for encoding in value.split(b','):
                encoding = encoding.strip()
                if encoding and encoding.lower() != b'identity':
                    return StartVerdict.SKIP
        elif name == b'content-type':
            content_type = value
        elif (
            name == b'content-range'
            or name in _INTEGRITY_DIGEST_HEADERS
            or (
                name == b'cache-control'
                and any(
                    directive.split(b'=', maxsplit=1)[0].strip().lower()
                    == b'no-transform'
                    for directive in value.split(b',')
                )
            )
        ):
            return StartVerdict.SKIP

    if content_type is None:
        return StartVerdict.SKIP

    basic_content_type = content_type.split(b';', maxsplit=1)[0].strip()
    try:
        media_type = basic_content_type.decode('ascii').lower()
    except UnicodeDecodeError:
        return StartVerdict.SKIP

    if media_type not in content_types:
        return StartVerdict.SKIP
    if media_type in streaming_content_types:
        return StartVerdict.STREAMING
    return StartVerdict.BUFFERED
