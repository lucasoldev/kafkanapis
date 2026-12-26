"""Compatibility entry point for the original control panel prototype."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.control_panel import main

if __name__ == "__main__":
    main()
