"""Share SDL2 declarations, isolating platform data from the pinned x64 parse."""

import sys
from hashlib import sha256
from pathlib import Path

source = Path(sys.argv[1]).read_text()
if (
    sha256(source.encode()).hexdigest()
    != 'fc07511d2412d85dd45091c91d2f4080b9af039dd3953d665d84c0e0f2fd1fe9'
):
    sys.exit('SDL2 input changed; review desktop ABI differences before regenerating')


def guard(start, end, condition='OS == .LINUX', alternative=''):
    global source
    first = source.index(start)
    last = source.index(end, first)
    block = source[first:last].rstrip()
    tail = ' else {\n' + alternative + '\n}' if alternative else ''
    source = (
        source[:first] + f'#if {condition} {{\n{block}\n}}{tail}\n\n' + source[last:]
    )


guard('__LINUX__ ::', 'SDL_SIZE_MAX ::')
guard(
    'SDL_PRIs64 ::',
    'SDL_PRIs32 ::',
    alternative="""SDL_PRIs64 :: "lld";
SDL_PRIu64 :: "llu";
SDL_PRIx64 :: "llx";
SDL_PRIX64 :: "llX";""",
)
guard(
    'SDL_PATCHLEVEL ::',
    'SDL_INIT_TIMER ::',
    alternative='SDL_PATCHLEVEL :: cast(s32) 10;',
)
guard('XlibSpecificationRelease ::', 'SDL_METALVIEW_TAG ::')
guard(
    'C_Va_List_Cursor ::',
    'SDL_GetPlatform ::',
    'OS != .WINDOWS && CPU == .X64',
    'C_Va_List_Arg :: *u8;',
)
guard('SDL_CreateThread ::', 'SDL_GetThreadName ::', 'OS != .WINDOWS')
guard('SDL_LinuxSetThreadPriority ::', 'SDL_IsTablet ::')
guard('wl_display ::', 'SDL_SYSWM_TYPE ::')
guard(
    'SDL_SysWMmsg ::',
    'SDL_GameControllerButtonBind_Enum ::',
    alternative='#load "desktop_wm.jai";',
)

# generate.jai appends unscoped enum aliases separately from the X11 types.
guard('XOMOrientation_LTR_TTB :: XOrientation.', 'SDL_SYSWM_UNKNOWN ::')

lines = []
for line in source.splitlines(keepends=True):
    if line.startswith((
        'SDL_wcs',
        'SDL_hid_',
        '    serial_number:',
        '    manufacturer_string:',
        '    product_string:',
    )):
        line = line.replace('*s32', '*SDL_WChar')
    if line.startswith((
        'SDL_ltoa ',
        'SDL_ultoa ',
        'SDL_strtol ',
        'SDL_strtoul ',
        'SDL_lround ',
        'SDL_lroundf ',
        'SDL_threadID ',
    )):
        line = line.replace('s64', 'SDL_Long').replace('u64', 'SDL_ULong')
    if line.strip() == 'stdio:   struct {':
        indent = line[: line.index('stdio')]
        fields = ('#if OS == .WINDOWS {', '    windowsio: SDL_WindowsIO;', '}')
        lines.extend(indent + field + '\n' for field in fields)
    lines.append(line)
Path('generated.jai').write_text(''.join(lines))
