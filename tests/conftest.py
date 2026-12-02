"""Isolamento comum dos testes."""
from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _telas_aposentadas_sem_banco(monkeypatch):
    """O menu lê `telas_aposentadas` do banco (com cache). Nos testes, sem banco: cai no padrão.

    Evita tentar conectar ao Postgres e vazar o cache de um teste para o outro. Os testes
    de tests/test_telas_aposentadas.py trocam o `get_conn` por um banco de mentira.
    """
    import telas_aposentadas

    def _sem_banco():
        raise RuntimeError("sem banco nos testes")

    monkeypatch.setattr(telas_aposentadas, "get_conn", _sem_banco)
    telas_aposentadas.invalidar()
    yield
    telas_aposentadas.invalidar()
