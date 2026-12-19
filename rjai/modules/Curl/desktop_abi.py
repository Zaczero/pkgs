"""Map C long and platform socket declarations in the pinned libcurl parse."""

import sys
from hashlib import sha256
from pathlib import Path

source = Path(sys.argv[1]).read_text()
if (
    sha256(source.encode()).hexdigest()
    != 'b91bf5ae0e2e0f563b33edeb6ffc4aeff42711e01431fc3f78725c729e3e5a5c'
):
    sys.exit('curl input changed; review desktop ABI differences before regenerating')

# CURL_LAST breaks the CURLE_ prefix shared by all actual error codes.
# Retain C spellings and values first, then expose the same short names
# as CURLMcode and CURLSHcode without changing generic prefix detection.
head, body = source.split('CURLcode :: enum u32 {')
codes, tail = body.split('}', 1)
aliases = []
for entry in codes.splitlines():
    if entry.strip():
        name = entry.split()[0]
        short = 'LAST' if name == 'CURL_LAST' else name.removeprefix('CURLE_')
        aliases.append(f'    {short} :: {name};\n')
source = head + 'CURLcode :: enum u32 {' + codes + '\n' + ''.join(aliases) + '}' + tail

lines = []
for line in source.splitlines(keepends=True):
    if line.startswith('CURL_FORMAT_CURL_OFF_T ::'):
        lines.append("""#if OS == .WINDOWS {
    CURL_FORMAT_CURL_OFF_T :: "lld";
    CURL_FORMAT_CURL_OFF_TU :: "llu";
    CURL_SOCKET_BAD :: cast(u64) 0xffffffffffffffff;
    curl_socklen_t :: s32;
    curl_socket_t :: u64;
} else {
""")
    elif line.startswith('CURL_SOCKET_BAD ::'):
        line += 'curl_socklen_t :: u32;\ncurl_socket_t :: s32;\n}\n'
    elif line.startswith(('curl_socklen_t ::', 'curl_socket_t ::')):
        continue
    elif line.startswith('    sa_family:'):
        line = """    #if OS == .MACOS {
        sa_len: u8;
        sa_family: u8;
    } else {
        sa_family: u16;
    }
"""
    elif line.strip().startswith((
        'namelength:',
        'contentslength:',
        'bufferlength:',
        'flags:',
        'hardlinks:',
        'ssl_version_num:',
        'curl_chunk_bgn_callback ',
        'curl_chunk_end_callback ',
        'curl_global_init',
        'curl_multi_timer_callback ',
        'curl_multi_timeout ',
    )):
        line = line.replace('s64', 'curl_long')
    elif line.startswith('CURL') and not line.startswith('CURL_ZERO_TERMINATED '):
        line = line.replace('cast(s64)', 'cast(curl_long)').replace(
            'cast(u64)', 'cast(curl_ulong)'
        )
    lines.append(line)
Path('generated.jai').write_text(''.join(lines))
