"""Enable `python -m argus` invocation."""

from __future__ import annotations

from argus.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
