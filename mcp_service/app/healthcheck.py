"""HEALTHCHECK do container: GET http://127.0.0.1:<PORT>/health responde 200. Sai com 0 ou 1."""
from __future__ import annotations

import os
import sys
import urllib.request


def saudavel() -> bool:
    porta = os.environ.get("PORT", "8095")
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{porta}/health", timeout=4) as r:
            return r.status == 200
    except Exception:  # noqa: BLE001
        return False


if __name__ == "__main__":
    sys.exit(0 if saudavel() else 1)
