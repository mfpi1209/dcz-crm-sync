"""03/12: o funil do Sync Bwipo conta ao vivo na API (como o Kanban), com cache em segundo plano."""
import time

import pytest
from flask import Flask

from routes import bwipo_sync as bs

LINHAS = [
    {"pipeline_name": "Pipeline Principal", "stage_name": "Aguardando Resposta", "slug": "aguardando-resposta",
     "stage_id": "s1", "position": 1, "is_won": False, "is_lost": False, "is_incoming": False, "color": None, "total": 5003},
    {"pipeline_name": "Pipeline Principal", "stage_name": "Perdido", "slug": "perdido",
     "stage_id": "s2", "position": 2, "is_won": False, "is_lost": True, "is_incoming": False, "color": None, "total": 97889},
]


class _Cur:
    def __init__(self):
        self.n = 0

    def execute(self, sql, params=()):
        self.n += 1

    def fetchall(self):
        return [dict(r) for r in LINHAS]

    def fetchone(self):
        return {"cnt": 278}


class _Conn:
    def cursor(self, *a, **k):
        return _Cur()

    def close(self):
        pass


@pytest.fixture
def cliente(monkeypatch):
    monkeypatch.setattr(bs, "get_conn", lambda: _Conn())
    monkeypatch.setattr(bs, "configured", lambda: True)
    bs._funil_cache.update(contagens=None, novos_hoje=None, ts=0.0, rodando=False)
    app = Flask("t")
    app.add_url_rule("/f", view_func=bs.api_bwipo_funnel.__wrapped__ if hasattr(bs.api_bwipo_funnel, "__wrapped__") else bs.api_bwipo_funnel)
    yield app.test_client()
    bs._funil_cache.update(contagens=None, novos_hoje=None, ts=0.0, rodando=False)


def test_sem_cache_responde_do_espelho_e_dispara_contagem(cliente, monkeypatch):
    disparos = []
    monkeypatch.setattr(bs.threading, "Thread", lambda target, args, daemon: type("T", (), {"start": lambda self: disparos.append(args)})())
    d = cliente.get("/f").get_json()["data"]
    assert d["fonte"] == "espelho"
    assert [s["count"] for s in d["stages"]] == [5003, 97889]
    assert disparos == [(["s1", "s2"],)]


def test_com_cache_usa_os_totais_da_api(cliente, monkeypatch):
    bs._funil_cache.update(contagens={"s1": 1858, "s2": 98000}, novos_hoje=280, ts=time.time())
    monkeypatch.setattr(bs.threading, "Thread", lambda *a, **k: pytest.fail("cache fresco não recontar"))
    d = cliente.get("/f").get_json()["data"]
    assert d["fonte"] == "ao_vivo"
    assert [s["count"] for s in d["stages"]] == [1858, 98000]
    assert d["new_today"] == 280 and d["total"] == 1858 + 98000


def test_contagem_ao_vivo_pergunta_o_total_por_etapa(monkeypatch):
    pedidos = []
    monkeypatch.setattr(bs, "deal_total", lambda extra: pedidos.append(extra) or 7)
    monkeypatch.setattr(bs, "count_created_between", lambda a, b: 3)
    bs._funil_cache.update(contagens=None, rodando=True)
    bs._contar_funil_ao_vivo(["s1", "s2"])
    assert pedidos == [{"stageId": "s1"}, {"stageId": "s2"}]
    assert bs._funil_cache["contagens"] == {"s1": 7, "s2": 7}
    assert bs._funil_cache["novos_hoje"] == 3 and bs._funil_cache["rodando"] is False
