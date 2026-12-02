# Ensures the repository root (containing the `pointwise_delivery` package) is
# on sys.path when pytest collects tests from `tests/` without an install.
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
