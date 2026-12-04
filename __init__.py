from __future__ import annotations

import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

try:
    from .snapshot import atomic_write_yaml, utc_now_iso, write_domain_snapshot
except ImportError:
    from snapshot import atomic_write_yaml, utc_now_iso, write_domain_snapshot