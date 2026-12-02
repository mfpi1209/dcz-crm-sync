"""Cota "Valor SIAA" no CRM (02/12/2026): o valor cheio (PREÇO SIAA) com 0% de desconto.

É uma cota opcional, na Graduação e na Pós, com o identificador `__SIAA__` (o mesmo
"Preço SIAA" dos sites e da IA). Não vem da planilha: sai do PREÇO SIAA de cada
curso, por isso não entra no histórico de preços. Sem HTTP, sem banco.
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
def _ambiente(monkeypatch):
    # Os testes já montam o produto completo; o GET de detalhe tem teste próprio
    # em test_bwipo_precos_grade.py.
    monkeypatch.setattr(bp, "_detalhe_produto", lambda p: p)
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


GRAD_HEAD = ["CÓDIGO", "CURSOS", "DURAÇÃO", "GRAU", "SUBMODALIDADE", "CANAL",
             "PREÇO SIAA", "DESCONTO 1 SEMESTRE", "VALOR COM DESCONTO"]


def _grad_xlsx():
    return _buf(GRAD_HEAD, [
        ["1", "Administração", 8, "Bacharelado", "EAD", "BALCÃO ESTRATÉGICO", 500, 40, 300],
        ["1", "Administração", 8, "Bacharelado", "EAD", "MAR ABERTO", 500, 50, 250],
    ])


def _grad_prod(opcoes=None):
    return {
        "id": "g1", "name": "Administração", "sku": "ADMINISTRACAOEAD", "description": "d",
        "price": "450.00", "unit": "matrícula", "type": "PRODUCT", "kind": "COURSE", "isActive": True,
        "courseConfig": {
            "mode": "EAD", "level": "GRADUATION", "grau": "Bacharelado", "semester": 8,
            "gradeUrl": "g", "postSalePipelineId": "pipe", "channel": "Balcão Estratégico", "discountPercent": 30.0,
            "pricingOptions": opcoes if opcoes is not None else [
                {"price": 450.0, "months": None, "channel": "Balcão Estratégico", "installments": None, "discountPercent": 30.0},
            ],
        },
    }


def _item_grad():
    return bp.parse_workbook(_grad_xlsx())["cursos"][0]


def test_linha_valor_siaa_sai_do_preco_siaa_com_zero_de_desconto():
    rows = bp._rows_para_subir(_item_grad(), {bp.SIAA_COTA, "BALCÃO ESTRATÉGICO"})
    assert [r["canal"] for r in rows] == ["BALCÃO ESTRATÉGICO", bp.SIAA_COTA]
    siaa = rows[1]
    assert siaa["label"] == "Valor SIAA" and float(siaa["base"]) == 500
    assert float(siaa["desconto"]) == 0 and float(siaa["final"]) == 500


def test_planilha_nao_ganha_o_canal_valor_siaa():
    """Fica fora do histórico de preços: não é um canal da planilha."""
    parsed = bp.parse_workbook(_grad_xlsx())
    assert bp.SIAA_COTA not in {c["canal"] for c in parsed["canais"]}
    assert bp.SIAA_COTA not in parsed["cursos"][0]["canais"]


def test_grad_cria_a_cota_valor_siaa(monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append(body) or {})
    bp._apply_prices(_grad_prod(), _item_grad(), {"BALCÃO ESTRATÉGICO", bp.SIAA_COTA})
    c = chamadas[0]["course"]
    assert c["channel"] == "Balcão Estratégico" and c["discountPercent"] == 40.0
    assert {o["channel"]: o["discountPercent"] for o in c["pricingOptions"]} == {
        "Balcão Estratégico": 40.0, "Valor SIAA": 0.0,
    }
    assert all(o["price"] == 500.0 for o in c["pricingOptions"])


def test_grad_atualiza_a_cota_valor_siaa_que_ja_existe(monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append(body) or {})
    prod = _grad_prod([{"price": 450.0, "months": None, "channel": "Valor SIAA", "installments": None, "discountPercent": 5.0}])
    bp._apply_prices(prod, _item_grad(), {bp.SIAA_COTA})
    c = chamadas[0]["course"]
    assert c["pricingOptions"] == [
        {"price": 500.0, "months": None, "channel": "Valor SIAA", "installments": None, "discountPercent": 0.0},
    ]
    assert c["channel"] == "Valor SIAA" and c["discountPercent"] == 0.0


@pytest.fixture
def client():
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


def test_rota_preview_grad_oferece_valor_siaa(client, monkeypatch):
    monkeypatch.setattr(bp, "_list_products", lambda: [_grad_prod()])
    r = client.post("/api/bwipo-precos/preview", data={"file": (_grad_xlsx(), "g.xlsx")},
                    content_type="multipart/form-data")
    body = r.get_json()
    assert r.status_code == 200, body
    assert body["canais"][-1] == {"canal": bp.SIAA_COTA, "label": "Valor SIAA", "base": False, "cursos": 1}
    cotas = {c["canal"]: c for c in body["linhas"][0]["cotas"]}
    assert cotas[bp.SIAA_COTA] == {"canal": bp.SIAA_COTA, "label": "Valor SIAA", "desconto": 0.0, "final": 500.0}


def test_rota_aplicar_grad_aceita_so_valor_siaa(client, monkeypatch):
    chamadas, snaps = [], []
    monkeypatch.setattr(bp, "_list_products", lambda: [_grad_prod()])
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append((m, p, body)) or {})
    monkeypatch.setattr(bp, "get_conn", lambda: _Conn())
    monkeypatch.setattr(bp, "_save_snapshot", lambda conn, fn, parsed, canais, resumo: snaps.append(canais) or 1)
    r = client.post("/api/bwipo-precos/aplicar", data={
        "file": (_grad_xlsx(), "g.xlsx"), "canais": f'["{bp.SIAA_COTA}"]',
    }, content_type="multipart/form-data")
    assert r.status_code == 200, r.get_json()
    [(_m, _p, body)] = chamadas
    assert [o["channel"] for o in body["course"]["pricingOptions"]] == ["Balcão Estratégico", "Valor SIAA"]
    assert snaps == [[bp.SIAA_COTA]]


def test_rota_aplicar_grad_valor_siaa_por_curso(client, monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "_list_products", lambda: [_grad_prod()])
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append(body) or {})
    monkeypatch.setattr(bp, "get_conn", lambda: _Conn())
    monkeypatch.setattr(bp, "_save_snapshot", lambda *a: 1)
    r = client.post("/api/bwipo-precos/aplicar", data={
        "file": (_grad_xlsx(), "g.xlsx"), "canais": '["BALCÃO ESTRATÉGICO"]',
        "por_curso": '{"administracao|bacharelado": ["%s"]}' % bp.SIAA_COTA,
    }, content_type="multipart/form-data")
    assert r.status_code == 200, r.get_json()
    assert "Valor SIAA" in [o["channel"] for o in chamadas[0]["course"]["pricingOptions"]]


# ── Pós ───────────────────────────────────────────────────────────────────
POS_HEAD = ["PRODUTO", "CURSOS", "CERTIFICADORA", "ÁREA DE ATUAÇÃO", "CANAL", "DURAÇÃO", "PARCELAS",
            "PREÇO SIAA", "DESCONTO", "VALOR COM DESCONTO", "OBS", "COD_CURSO", "SKU_CRM", "STATUS_CRM"]
RH6 = "ADMINISTRACAO DE RECURSOS HUMANOSPós6 meses"


def _pos_xlsx():
    return _buf(POS_HEAD, [
        ["PÓS EAD", "Administração De Recursos Humanos", "C", "G", "EX ALUNO", "6 meses", "12 parcelas",
         209.9, 0.35, 136.435, "", "1", RH6, "Ativo"],
    ])


def _pos_prod():
    return {
        "id": "a", "name": "Administração de Recursos Humanos", "sku": RH6, "description": "d",
        "price": "200.00", "unit": "matrícula", "type": "PRODUCT", "kind": "COURSE", "isActive": True,
        "courseConfig": {"level": "POST_GRADUATION", "mode": "EAD", "channel": "Antigo", "discountPercent": 10.0,
                         "pricingOptions": []},
    }


def test_pos_cria_a_cota_valor_siaa_com_meses_e_parcelas(monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append(body) or {})
    item = bp.parse_pos_workbook(_pos_xlsx())["cursos"][0]
    bp._apply_prices_pos(_pos_prod(), item, {"EX ALUNO", bp.SIAA_COTA})
    opts = {o["channel"]: o for o in chamadas[0]["course"]["pricingOptions"]}
    assert opts["Valor SIAA"] == {"price": 209.9, "months": 6, "channel": "Valor SIAA",
                                  "installments": 12, "discountPercent": 0.0}
    assert opts["Ex Aluno"]["discountPercent"] == 35.0


def test_rota_pos_preview_e_aplicar_com_valor_siaa(client, monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "_list_products", lambda: [_pos_prod()])
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append(body) or {})
    pv = client.post("/api/bwipo-precos/pos/preview", data={"file": (_pos_xlsx(), "p.xlsx")},
                     content_type="multipart/form-data").get_json()
    assert pv["canais"][-1] == {"canal": bp.SIAA_COTA, "label": "Valor SIAA", "base": False, "cursos": 1}
    r = client.post("/api/bwipo-precos/pos/aplicar", data={
        "file": (_pos_xlsx(), "p.xlsx"), "canais": f'["{bp.SIAA_COTA}"]',
    }, content_type="multipart/form-data")
    body = r.get_json()
    assert r.status_code == 200, body
    st = client.get(f"/api/bwipo-precos/pos/aplicar/{body['job_id']}").get_json()
    assert st["status"] == "fim" and st["resultados"][0]["ok"] is True
    assert [o["channel"] for o in chamadas[0]["course"]["pricingOptions"]] == ["Valor SIAA"]
