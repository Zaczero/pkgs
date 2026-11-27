"""Package-local pre-build hook validating the source-bound gometry runtime."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from properdocs.config.defaults import ProperDocsConfig

_ROOT = Path(__file__).resolve().parents[2]


def on_pre_build(*, config: ProperDocsConfig) -> None:
    """Reject stale gometry imports before ProperDocs reads pages."""
    del config
    tools = _ROOT / 'tools'
    if str(tools) not in sys.path:
        sys.path.insert(0, str(tools))
    from _gatelib import prepend_tools_import_paths, require_runtime

    prepend_tools_import_paths()
    require_runtime(_ROOT)
