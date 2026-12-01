"""Teste de saúde do container (HEALTHCHECK do Dockerfile), conforme o papel:

- AI_ROLE=worker: o processo de fundo não abre porta; ele grava um batimento a cada 30 s
  (`ARQUIVO_BATIMENTO`). Saudável = batimento com menos de 3 minutos.
- qualquer outro papel: GET http://127.0.0.1:<PORT>/health responde 200.

Sai com 0 (saudável) ou 1. Sem isso, o worker era marcado como "unhealthy" e o Docker
o substituía a cada ~2 minutos (01/12/2026).
"""
from __future__ import annotations

import os
import sys
import time
import urllib.request

ARQUIVO_BATIMENTO = os.environ.get("AI_WORKER_HEARTBEAT_FILE", "/tmp/ai-worker-batimento")
LIMITE_S = 180


def saudavel() -> bool:
    if os.environ.get("AI_ROLE") == "worker":
        try:
            return time.time() - os.path.getmtime(ARQUIVO_BATIMENTO) < LIMITE_S
        except OSError:
            return False
    porta = os.environ.get("PORT", "8090")
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{porta}/health", timeout=4) as r:
            return r.status == 200
    except Exception:  # noqa: BLE001
        return False


if __name__ == "__main__":
    sys.exit(0 if saudavel() else 1)
