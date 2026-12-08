"""07/12: o Atualizar do funil da home dispara o Incremental do Bwipo em segundo plano.

Os leads de hoje saem do espelho, que só andava com o botão Incremental; às 16h50 a home
mostrava 234 (espelho parado às 12h25) e o Bwipo, 465.
"""
from datetime import datetime, timedelta, timezone

import pytest
from flask import Flask

from routes import bwipo_sync as bs
from routes import kommo_sync as ks

AGORA = datetime.now(timezone.utc)


@pytest.fixture
def sync(monkeypatch):
    """Troca a thread do sync por um registro; garante o lock solto antes e depois."""
    iniciados = []
    if bs._sync_lock.locked():
        bs._sync_lock.release()
    monkeypatch.setattr(bs, "configured", lambda: True)
    monkeypatch.setattr(bs, "_iniciar_sync_com_lock", lambda mode: iniciados.append(mode) or "t1")
    yield iniciados
    if bs._sync_lock.locked():
        bs._sync_lock.release()


def test_comeca_o_incremental_e_fica_com_o_lock(sync, monkeypatch):
    monkeypatch.setattr(bs, "_ultimo_incremental", lambda: AGORA - timedelta(hours=4))
    assert bs.disparar_incremental() == {"iniciado": True, "rodando": True, "task_id": "t1"}
    assert sync == ["delta"]
    assert bs._sync_lock.locked()  # o _run_sync solta no fim
    assert bs.estado_incremental()["rodando"] is True


def test_sem_sync_anterior_tambem_comeca(sync, monkeypatch):
    monkeypatch.setattr(bs, "_ultimo_incremental", lambda: None)
    assert bs.disparar_incremental()["iniciado"] is True


def test_com_sync_rodando_nao_comeca_outro(sync, monkeypatch):
    monkeypatch.setattr(bs, "_ultimo_incremental", lambda: AGORA - timedelta(hours=4))
    bs._sync_lock.acquire()
    r = bs.disparar_incremental()
    assert r == {"iniciado": False, "rodando": True, "motivo": "em_andamento"}
    assert sync == []


def test_ultimo_ha_menos_de_um_minuto_nao_comeca_e_solta_o_lock(sync, monkeypatch):
    monkeypatch.setattr(bs, "_ultimo_incremental", lambda: datetime.now(timezone.utc) - timedelta(seconds=20))
    r = bs.disparar_incremental()
    assert r["iniciado"] is False and r["rodando"] is False and r["motivo"] == "recente"
    assert sync == []
    assert not bs._sync_lock.locked()


def test_sem_token_nao_comeca(sync, monkeypatch):
    monkeypatch.setattr(bs, "configured", lambda: False)
    assert bs.disparar_incremental() == {"iniciado": False, "rodando": False, "motivo": "sem_token"}
    assert not bs._sync_lock.locked()


def test_falha_ao_comecar_solta_o_lock(sync, monkeypatch):
    monkeypatch.setattr(bs, "_ultimo_incremental", lambda: None)

    def quebra(mode):
        raise RuntimeError("x")

    monkeypatch.setattr(bs, "_iniciar_sync_com_lock", quebra)
    with pytest.raises(RuntimeError):
        bs.disparar_incremental()
    assert not bs._sync_lock.locked()


def test_rota_post_e_get(sync, monkeypatch):
    monkeypatch.setattr(bs, "_ultimo_incremental", lambda: AGORA - timedelta(hours=1))
    app = Flask(__name__)
    app.register_blueprint(ks.kommo_bp)
    c = app.test_client()
    r = c.post("/api/kommo/funnel-espelho").get_json()
    assert r["ok"] and r["iniciado"] and r["rodando"]
    g = c.get("/api/kommo/funnel-espelho").get_json()
    assert g["ok"] and g["rodando"] is True and g["ultimo"]
    bs._sync_lock.release()
    assert c.get("/api/kommo/funnel-espelho").get_json()["rodando"] is False
