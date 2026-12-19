"""Select the Dear Bindings definitions backed by vendor/imgui (no imgui_demo.cpp)."""

import re
import sys
from pathlib import Path


# Bindings_Generator selects the corresponding declarations from the archive index.
# Only accept the pinned generator's one-statement forwarding definitions.
def without_demo(source):
    for name in (
        'ShowDemoWindow',
        'ShowAboutWindow',
        'ShowStyleEditor',
        'ShowStyleSelector',
        'ShowFontSelector',
        'ShowUserGuide',
    ):
        pattern = (
            rf'^CIMGUI_API +(void|bool) +cimgui::ImGui_{name}\(.*\)\n'
            rf'\{{\n +(return )?::ImGui::{name}\(.*\);\n\}}\n'
        )
        source, count = re.subn(pattern, '', source, flags=re.MULTILINE)
        if count != 1:
            raise ValueError(
                f'expected one Dear Bindings adapter for {name}, got {count}'
            )
    return source


if __name__ == '__main__':
    source = Path(__file__).parent / 'bridge' / 'dcimgui.cpp'
    selected = without_demo(source.read_text(encoding='utf-8'))
    with Path(sys.argv[1]).open('x', encoding='utf-8') as output:
        output.write(selected)
