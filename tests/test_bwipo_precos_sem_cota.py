"""Subir preço no CRM sem cota (01/12/2026): só o PREÇO SIAA vai para o produto.

As cotas que já estão no produto ficam como estão (canal e desconto), só o preço
base delas acompanha o novo PREÇO SIAA, como já acontecia com as cotas não
escolhidas. Nenhuma cota é criada, e produto que não existe não é criado.
Sem HTTP, sem banco.
"""

from __future__ import annotations

import io
import os
import sys

import openpyxl
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from routes import bwipo_precos as bp  # noqa: E402
from openpyxl.reader.excel import load_workbook as _real_load_workbook  # noqa: E402


@pytest.fixture(autouse=True)
def _detalhe_e_o_proprio_produto(monkeypatch):
    # Estes testes já montam o produto completo; o GET de detalhe (que a
    # lista não substitui) tem teste próprio em test_bwipo_precos_grade.py.
    monkeypatch.setattr(bp, "_detalhe_produto", lambda p: p)


@pytest.fixture(autouse=True)
def _ambiente(monkeypatch):
    monkeypatch.setattr(bp.openpyxl, "load_workbook", _real_load_workbook)
    monkeypatch.setattr(bp.time, "sleep", lambda s: None)
    monkeypatch.setattr(bp, "_rodar_em_segundo_plano", lambda fn: fn())
    monkeypatch.setattr(bp, "_POS_JOBS", {})


def _buf(header, rows):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(header)
    for r in rows:
        ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return buf


# ── Graduação ─────────────────────────────────────────────────────────────
GRAD_HEAD = ["CÓDIGO", "CURSOS", "DURAÇÃO", "GRAU", "SUBMODALIDADE", "CANAL",
             "PREÇO SIAA", "DESCONTO 1 SEMESTRE", "VALOR COM DESCONTO"]


def _grad_xlsx():
    return _buf(GRAD_HEAD, [
        ["1", "Administração", 8, "Bacharelado", "EAD", "BALCÃO ESTRATÉGICO", 500, 40, 300],
        ["1", "Administração", 8, "Bacharelado", "EAD", "MAR ABERTO", 500, 50, 250],
        ["2", "Curso Novo", 8, "Bacharelado", "EAD", "BALCÃO ESTRATÉGICO", 400, 40, 240],
    ])


def _grad_prod():
    return {
        "id": "g1", "name": "Administração", "sku": "ADMINISTRACAOEAD", "description": "d",
        "price": "450.00", "unit": "matrícula", "type": "PRODUCT", "kind": "COURSE", "isActive": True,
        "courseConfig": {
            "mode": "EAD", "level": "GRADUATION", "grau": "Bacharelado", "semester": 8,
            "gradeUrl": "g", "postSalePipelineId": "pipe", "channel": "Balcão Estratégico",
            "discountPercent": 30.0,
            "pricingOptions": [
                {"price": 450.0, "months": None, "channel": "Balcão Estratégico", "installments": None, "discountPercent": 30.0},
                {"price": 450.0, "months": None, "channel": "Mar Aberto", "installments": None, "discountPercent": 45.0},
            ],
        },
    }


def test_grad_sem_cota_so_muda_o_preco(monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append((m, p, body)) or {})
    item = bp.parse_workbook(_grad_xlsx())["cursos"][0]
    r = bp._apply_prices(_grad_prod(), item, set(), sem_cota=True)
    assert r == {"acao": "atualizado", "id": "g1"}
    [(m, path, body)] = chamadas
    assert (m, path) == ("PUT", "/api/products/g1")
    assert body["price"] == "500.00"
    c = body["course"]
    assert c["channel"] == "Balcão Estratégico" and c["discountPercent"] == 30.0
    assert c["gradeUrl"] == "g" and c["postSalePipelineId"] == "pipe" and c["semester"] == 8
    assert c["pricingOptions"] == [
        {"price": 500.0, "months": None, "channel": "Balcão Estratégico", "installments": None, "discountPercent": 30.0},
        {"price": 500.0, "months": None, "channel": "Mar Aberto", "installments": None, "discountPercent": 45.0},
    ]


def test_grad_sem_cota_nao_cria_produto(monkeypatch):
    monkeypatch.setattr(bp, "bwipo_request", lambda *a, **k: pytest.fail("não devia chamar o CRM"))
    item = bp.parse_workbook(_grad_xlsx())["cursos"][1]
    with pytest.raises(bp.BwipoComercialError):
        bp._apply_prices(None, item, set(), sem_cota=True)


@pytest.fixture
def client(monkeypatch):
    from flask import Flask
    app = Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(bp.bwipo_precos_bp)
    c = app.test_client()
    with c.session_transaction() as s:
        s["authenticated"] = True
        s["role"] = "admin"
        s["username"] = "teste"
    return c


class _Conn:
    def close(self):
        pass


def test_rota_grad_sem_cota_atualiza_existente_e_pula_novo(client, monkeypatch):
    chamadas, snaps = [], []
    monkeypatch.setattr(bp, "_list_products", lambda: [_grad_prod()])
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append((m, p)) or {})
    monkeypatch.setattr(bp, "get_conn", lambda: _Conn())
    monkeypatch.setattr(bp, "_save_snapshot", lambda conn, fn, parsed, canais, resumo: snaps.append((canais, resumo)) or 7)
    r = client.post("/api/bwipo-precos/aplicar", data={
        "file": (_grad_xlsx(), "g.xlsx"), "canais": "[]", "sem_cota": "1",
    }, content_type="multipart/form-data")
    body = r.get_json()
    assert r.status_code == 200, body
    assert chamadas == [("PUT", "/api/products/g1")]
    acoes = {x["curso"]: x["acao"] for x in body["resultados"]}
    assert acoes == {"Administração": "atualizado", "Curso Novo": "pulado"}
    assert body["resumo"]["sem_cota"] is True
    [(canais, _resumo)] = snaps
    assert canais == [bp.SEM_COTA_ROTULO]


def test_rota_grad_sem_cota_desligado_continua_exigindo_cota(client, monkeypatch):
    monkeypatch.setattr(bp, "_list_products", lambda: pytest.fail("não devia ler o CRM"))
    r = client.post("/api/bwipo-precos/aplicar", data={
        "file": (_grad_xlsx(), "g.xlsx"), "canais": "[]",
    }, content_type="multipart/form-data")
    assert r.status_code == 400


# ── Pós ───────────────────────────────────────────────────────────────────
POS_HEAD = ["PRODUTO", "CURSOS", "CERTIFICADORA", "ÁREA DE ATUAÇÃO", "CANAL", "DURAÇÃO", "PARCELAS",
            "PREÇO SIAA", "DESCONTO", "VALOR COM DESCONTO", "OBS", "COD_CURSO", "SKU_CRM", "STATUS_CRM"]
RH6 = "ADMINISTRACAO DE RECURSOS HUMANOSPós6 meses"


def _pos_xlsx():
    return _buf(POS_HEAD, [
        ["PÓS EAD", "Administração De Recursos Humanos", "C", "G", "ESQUENTA BLACK", "6 meses", "12 parcelas",
         209.9, 0.35, 136.435, "", "1", RH6, "Ativo"],
    ])


def _pos_prod():
    return {
        "id": "a", "name": "Administração de Recursos Humanos", "sku": RH6, "description": "d",
        "price": "200.00", "unit": "matrícula", "type": "PRODUCT", "kind": "COURSE", "isActive": True,
        "courseConfig": {
            "level": "POST_GRADUATION", "mode": "EAD", "grau": None, "semester": None, "gradeUrl": None,
            "postSalePipelineId": "pipe", "channel": "Antigo", "discountPercent": 10.0,
            "pricingOptions": [{"price": 200.0, "months": 6, "channel": "Antigo", "installments": 12, "discountPercent": 10.0}],
        },
    }


def test_pos_sem_cota_so_muda_o_preco(monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append((m, p, body)) or {})
    item = bp.parse_pos_workbook(_pos_xlsx())["cursos"][0]
    r = bp._apply_prices_pos(_pos_prod(), item, set(), sem_cota=True)
    assert r == {"acao": "atualizado", "id": "a"}
    [(_m, _p, body)] = chamadas
    assert body["price"] == "209.90"
    c = body["course"]
    assert c["channel"] == "Antigo" and c["discountPercent"] == 10.0
    assert c["pricingOptions"] == [{"price": 209.9, "months": 6, "channel": "Antigo", "installments": 12, "discountPercent": 10.0}]


def test_rota_pos_sem_cota(client, monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "_list_products", lambda: [_pos_prod()])
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append((m, p)) or {})
    r = client.post("/api/bwipo-precos/pos/aplicar", data={
        "file": (_pos_xlsx(), "p.xlsx"), "canais": "[]", "sem_cota": "1",
    }, content_type="multipart/form-data")
    body = r.get_json()
    assert r.status_code == 200, body
    st = client.get(f"/api/bwipo-precos/pos/aplicar/{body['job_id']}").get_json()
    assert st["status"] == "fim" and chamadas == [("PUT", "/api/products/a")]
    assert st["resultados"][0]["acao"] == "atualizado"


def test_rota_pos_sem_cota_desligado_continua_exigindo_cota(client, monkeypatch):
    monkeypatch.setattr(bp, "_list_products", lambda: pytest.fail("não devia ler o CRM"))
    r = client.post("/api/bwipo-precos/pos/aplicar", data={"file": (_pos_xlsx(), "p.xlsx"), "canais": "[]"},
                    content_type="multipart/form-data")
    assert r.status_code == 400
