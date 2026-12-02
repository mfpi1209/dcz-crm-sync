"""Nome do produto de Pós no CRM (01/12/2026): vem da coluna CURSOS, com acento.

Maiúscula no começo de cada palavra, conectivos (de, da, do, e, em, com, para…)
minúsculos e siglas (MBA, TEA, IA, ESG…) em maiúsculas. Só a parte do nome que
é o curso muda; um sufixo que já esteja no CRM fica. Sem HTTP, sem banco.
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


@pytest.mark.parametrize("planilha,esperado", [
    ("Administração De Recursos Humanos", "Administração de Recursos Humanos"),
    ("Aprendizado De Máquina (Machine Learning)", "Aprendizado de Máquina (Machine Learning)"),
    ("Educação Especial Com Ênfase Em Tea (Transtorno Do Espectro Autista)",
     "Educação Especial com Ênfase em TEA (Transtorno do Espectro Autista)"),
    ("Mba Em Chief Data Officer (Cdo)", "MBA em Chief Data Officer (CDO)"),
    ("Eja - Educação De Jovens E Adultos", "EJA - Educação de Jovens e Adultos"),
    ("Inteligência Para Treinamento E Desenvolvimento (Ted) Corporativo",
     "Inteligência para Treinamento e Desenvolvimento (TED) Corporativo"),
    ("Terapia Cognitivo-Comportamental", "Terapia Cognitivo-Comportamental"),
    ("Design Instrucional E Pedagogia Do E-Learning", "Design Instrucional e Pedagogia do E-Learning"),
    ("A Arte De Ensinar", "A Arte de Ensinar"),
    ("ADMINISTRAÇÃO PÚBLICA", "Administração Pública"),
])
def test_nome_curso_pos(planilha, esperado):
    assert bp.nome_curso_pos(planilha) == esperado


@pytest.mark.parametrize("nome_crm,curso,esperado", [
    ("ADMINISTRACAO DE RECURSOS HUMANOS", "Administração De Recursos Humanos", "Administração de Recursos Humanos"),
    ("ADMINISTRACAO  DE RECURSOS HUMANOS ", "Administração De Recursos Humanos", "Administração de Recursos Humanos"),
    ("ADMINISTRACAO DE RECURSOS HUMANOS - 6 MESES", "Administração De Recursos Humanos",
     "Administração de Recursos Humanos - 6 MESES"),
    ("Outro Nome Qualquer", "Administração De Recursos Humanos", "Outro Nome Qualquer"),
    ("ADMINISTRACAO DE RECURSOS HUMANOSX", "Administração De Recursos Humanos", "ADMINISTRACAO DE RECURSOS HUMANOSX"),
])
def test_nome_produto_pos_so_troca_a_parte_do_curso(nome_crm, curso, esperado):
    assert bp.nome_produto_pos(nome_crm, curso) == esperado


POS_HEAD = ["PRODUTO", "CURSOS", "CERTIFICADORA", "ÁREA DE ATUAÇÃO", "CANAL", "DURAÇÃO", "PARCELAS",
            "PREÇO SIAA", "DESCONTO", "VALOR COM DESCONTO", "OBS", "COD_CURSO", "SKU_CRM", "STATUS_CRM"]
RH6 = "ADMINISTRACAO DE RECURSOS HUMANOSPós6 meses"


def _pos_item(monkeypatch):
    monkeypatch.setattr(bp.openpyxl, "load_workbook", _real_load_workbook)
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(POS_HEAD)
    ws.append(["PÓS EAD", "Administração De Recursos Humanos", "C", "G", "ESQUENTA BLACK", "6 meses",
               "12 parcelas", 209.9, 0.35, 136.435, "", "1", RH6, "Ativo"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return bp.parse_pos_workbook(buf)["cursos"][0]


def _prod(nome):
    return {
        "id": "a", "name": nome, "sku": RH6, "description": "d", "price": "200.00", "unit": "matrícula",
        "type": "PRODUCT", "kind": "COURSE", "isActive": True,
        "courseConfig": {"level": "POST_GRADUATION", "mode": "EAD", "channel": "Antigo", "discountPercent": 10.0,
                         "pricingOptions": []},
    }


def test_apply_pos_corrige_o_nome_do_produto(monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append(body) or {})
    item = _pos_item(monkeypatch)
    r = bp._apply_prices_pos(_prod("ADMINISTRACAO DE RECURSOS HUMANOS"), item, {"ESQUENTA BLACK"})
    assert chamadas[0]["name"] == "Administração de Recursos Humanos"
    assert r["nome"] == "Administração de Recursos Humanos" and r["nome_antes"] == "ADMINISTRACAO DE RECURSOS HUMANOS"


def test_apply_pos_sem_cota_tambem_corrige_o_nome(monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append(body) or {})
    item = _pos_item(monkeypatch)
    bp._apply_prices_pos(_prod("ADMINISTRACAO DE RECURSOS HUMANOS"), item, set(), sem_cota=True)
    assert chamadas[0]["name"] == "Administração de Recursos Humanos"


def test_apply_pos_nome_igual_nao_marca_troca(monkeypatch):
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: {})
    item = _pos_item(monkeypatch)
    r = bp._apply_prices_pos(_prod("Administração de Recursos Humanos"), item, {"ESQUENTA BLACK"})
    assert "nome_antes" not in r


def test_preview_pos_conta_os_nomes_que_vao_mudar(monkeypatch):
    from flask import Flask
    monkeypatch.setattr(bp.openpyxl, "load_workbook", _real_load_workbook)
    monkeypatch.setattr(bp, "_list_products", lambda: [_prod("ADMINISTRACAO DE RECURSOS HUMANOS")])
    app = Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(bp.bwipo_precos_bp)
    c = app.test_client()
    with c.session_transaction() as s:
        s["authenticated"] = True
        s["role"] = "admin"
        s["username"] = "teste"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(POS_HEAD)
    ws.append(["PÓS EAD", "Administração De Recursos Humanos", "C", "G", "ESQUENTA BLACK", "6 meses",
               "12 parcelas", 209.9, 0.35, 136.435, "", "1", RH6, "Ativo"])
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    r = c.post("/api/bwipo-precos/pos/preview", data={"file": (buf, "p.xlsx")}, content_type="multipart/form-data")
    body = r.get_json()
    assert r.status_code == 200, body
    assert body["renomear"] == 1
    assert body["renomear_exemplos"] == [{"de": "ADMINISTRACAO DE RECURSOS HUMANOS",
                                          "para": "Administração de Recursos Humanos"}]
