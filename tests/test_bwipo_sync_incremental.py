"""03/12: ponto de partida do Incremental do espelho Bwipo.

Antes o Incremental partia do maior last_sync_at entre `deals` e `run`, e `run` era gravado no
início e na falha do sync. Um sync interrompido adiantava o ponto e o que faltou baixar sumia
(3.890 negócios com etapa errada no espelho em 03/12).
"""
from datetime import datetime, timedelta, timezone

import pytest

from routes import bwipo_sync as bs


class _Cur:
    """Guarda as linhas de bwipo_sync_metadata gravadas por _set_meta."""

    def __init__(self, meta):
        self.meta = meta  # entity -> (last_sync_at, status)
        self._res = None

    def execute(self, sql, params=()):
        if "INSERT INTO bwipo_sync_metadata" in sql:
            entity, quando, _full_at, _rec, status, _err, _full = params
            self.meta[entity] = (quando, status)
        elif "FROM bwipo_sync_metadata" in sql:
            entity = params[0]
            linha = self.meta.get(entity)
            self._res = (linha[0],) if linha and linha[1] == "completed" else None
        else:
            self._res = None

    def fetchone(self):
        return self._res

    def close(self):
        pass


class _Conn:
    def __init__(self, meta):
        self.meta = meta

    def cursor(self, *a, **k):
        return _Cur(self.meta)

    def commit(self):
        pass

    def rollback(self):
        pass

    def close(self):
        pass


AGORA = datetime.now(timezone.utc)


def test_sem_ponto_gravado_vira_full():
    assert bs._resolve_sync_window(_Cur({}), "delta") == (True, None)


def test_parte_do_ponto_menos_a_folga_e_ignora_o_run():
    ponto = AGORA - timedelta(hours=2)
    cur = _Cur({
        bs.PONTO_INCREMENTAL: (ponto, "completed"),
        "run": (AGORA, "error"),          # sync que falhou agora: não conta
        "deals": (AGORA, "completed"),    # fim de um sync: não conta
    })
    full, since = bs._resolve_sync_window(cur, "delta")
    assert full is False
    esperado = (ponto - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    assert since == esperado


def test_mais_de_sete_dias_sem_sync_bom_vira_full_em_vez_de_cortar():
    cur = _Cur({bs.PONTO_INCREMENTAL: (AGORA - timedelta(days=8), "completed")})
    assert bs._resolve_sync_window(cur, "delta") == (True, None)


def test_full_pedido_continua_full():
    cur = _Cur({bs.PONTO_INCREMENTAL: (AGORA, "completed")})
    assert bs._resolve_sync_window(cur, "full") == (True, None)


@pytest.fixture
def sync_falso(monkeypatch):
    meta = {}
    monkeypatch.setattr(bs, "configured", lambda: True)
    monkeypatch.setattr(bs, "get_conn", lambda: _Conn(meta))
    monkeypatch.setattr(bs, "_sync_pipelines", lambda cur, task, full: 2)
    monkeypatch.setattr(bs, "_sync_contacts", lambda *a, **k: 0)
    monkeypatch.setattr(bs, "_rebuild_user_depara", lambda cur, task: 0)
    if not bs._sync_lock.locked():
        bs._sync_lock.acquire()
    return meta


def _task():
    return {"id": "t", "mode": "delta", "status": "running", "progress": 0,
            "message": "", "log": [], "cancelled": False}


def test_sync_bom_grava_o_ponto_com_a_hora_do_inicio(sync_falso, monkeypatch):
    ponto_antigo = AGORA - timedelta(hours=3)
    sync_falso[bs.PONTO_INCREMENTAL] = (ponto_antigo, "completed")
    monkeypatch.setattr(bs, "_sync_deals", lambda *a, **k: (10, []))
    antes = datetime.now(timezone.utc)
    task = _task()
    bs._run_sync(task, "delta")
    depois = datetime.now(timezone.utc)
    assert task["status"] == "completed"
    ponto, status = sync_falso[bs.PONTO_INCREMENTAL]
    assert status == "completed" and antes <= ponto <= depois
    # O ponto é o INÍCIO: o `run` concluído fica igual ou depois dele.
    assert sync_falso["run"][0] >= ponto


def test_sync_que_falha_nao_avanca_o_ponto(sync_falso, monkeypatch):
    ponto_antigo = AGORA - timedelta(hours=3)
    sync_falso[bs.PONTO_INCREMENTAL] = (ponto_antigo, "completed")

    def quebra(*a, **k):
        raise RuntimeError("API caiu no meio")

    monkeypatch.setattr(bs, "_sync_deals", quebra)
    task = _task()
    bs._run_sync(task, "delta")
    assert task["status"] == "error"
    assert sync_falso[bs.PONTO_INCREMENTAL] == (ponto_antigo, "completed")
    # O próximo Incremental ainda parte do ponto antigo.
    full, since = bs._resolve_sync_window(_Cur(sync_falso), "delta")
    assert full is False
    assert since == (ponto_antigo - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def test_sync_cancelado_nao_avanca_o_ponto(sync_falso, monkeypatch):
    ponto_antigo = AGORA - timedelta(hours=3)
    sync_falso[bs.PONTO_INCREMENTAL] = (ponto_antigo, "completed")
    task = _task()

    def cancela(*a, **k):
        task["cancelled"] = True
        return (5, [])

    monkeypatch.setattr(bs, "_sync_deals", cancela)
    bs._run_sync(task, "delta")
    assert task["status"] == "cancelled"
    assert sync_falso[bs.PONTO_INCREMENTAL] == (ponto_antigo, "completed")
