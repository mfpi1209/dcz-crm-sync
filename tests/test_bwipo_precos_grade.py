"""Subida de preço não apaga a grade curricular do curso (02/12/2026).

A lista de produtos do CRM traz o `courseConfig` sem grade e sem cotas. O PUT
regrava o curso inteiro, e `gradeUrl` nulo apaga a grade: foi assim que a
subida de Graduação apagou a grade de 113 cursos. Antes do PUT, o produto é
lido por inteiro (`GET /api/products/:id`) e a grade volta igual.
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
def _ambiente(monkeypatch):
    monkeypatch.setattr(bp.openpyxl, "load_workbook", _real_load_workbook)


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

GRADE = {
    "gradeUrl": "/api/storage/org/automation-media/grade_1.pdf",
    "gradeFileName": "Grade Curricular - Administração (Bacharelado).pdf",
    "gradeMime": "application/pdf",
}

# Como vem da lista: sem grade e sem cotas.
LISTA = {
    "id": "g1", "name": "Administração", "sku": "ADMINISTRACAOEAD", "description": "d",
    "price": "450.00", "unit": "matrícula", "type": "PRODUCT", "kind": "COURSE", "isActive": True,
    "courseConfig": {"mode": "EAD", "level": "GRADUATION", "grau": "Bacharelado", "semester": 8},
}

# Como vem do detalhe.
DETALHE = {
    **LISTA,
    "courseConfig": {
        "id": "cc1", "organizationId": "org", "productId": "g1",
        "mode": "EAD", "level": "GRADUATION", "grau": "Bacharelado", "semester": 8,
        **GRADE,
        "postSalePipelineId": None, "channel": "Balcão Estratégico", "discountPercent": "30",
        "pricingOptions": [
            {"price": 450.0, "months": None, "channel": "Balcão Estratégico",
             "installments": None, "discountPercent": 30.0},
        ],
        "classes": [{"id": "t1"}],
        "createdAt": "x", "updatedAt": "y",
    },
}


def _grad_item():
    xlsx = _buf(GRAD_HEAD, [
        ["1", "Administração", 8, "Bacharelado", "EAD", "BALCÃO ESTRATÉGICO", 500, 40, 300],
    ])
    return bp.parse_workbook(xlsx)["cursos"][0]


def _fake_crm(detalhe):
    chamadas = []

    def fake(m, p, body=None):
        chamadas.append((m, p, body))
        if m == "GET":
            return {"product": detalhe}
        return {}

    return chamadas, fake


@pytest.mark.parametrize("sem_cota", [False, True])
def test_graduacao_mantem_a_grade_que_a_lista_nao_traz(monkeypatch, sem_cota):
    chamadas, fake = _fake_crm(DETALHE)
    monkeypatch.setattr(bp, "bwipo_request", fake)
    selected = set() if sem_cota else {"BALCÃO ESTRATÉGICO"}
    bp._apply_prices(LISTA, _grad_item(), selected, sem_cota=sem_cota)
    assert [(m, p) for m, p, _ in chamadas] == [("GET", "/api/products/g1"), ("PUT", "/api/products/g1")]
    course = chamadas[1][2]["course"]
    for k, v in GRADE.items():
        assert course[k] == v


def test_graduacao_sem_detalhe_nao_sobe(monkeypatch):
    chamadas = []
    monkeypatch.setattr(bp, "bwipo_request", lambda m, p, body=None: chamadas.append(m) or {})
    with pytest.raises(bp.BwipoComercialError):
        bp._apply_prices(LISTA, _grad_item(), {"BALCÃO ESTRATÉGICO"})
    assert chamadas == ["GET"]


def test_pos_mantem_a_grade_e_nao_manda_turmas(monkeypatch):
    detalhe = {
        **DETALHE,
        "name": "MBA em Gestão", "sku": "MBA EM GESTAOPós6 meses",
        "courseConfig": {**DETALHE["courseConfig"], "level": "POSTGRADUATE", "semester": 6},
    }
    lista = {**LISTA, "name": "MBA em Gestão", "sku": "MBA EM GESTAOPós6 meses",
             "courseConfig": {"mode": "EAD", "level": "POSTGRADUATE", "semester": 6}}
    chamadas, fake = _fake_crm(detalhe)
    monkeypatch.setattr(bp, "bwipo_request", fake)
    item = {"curso": "MBA em Gestão", "meses": 6, "parcelas": 12,
            "canais": {"BALCÃO": {"canal": "BALCÃO", "label": "Balcão", "base": 300.0, "desconto": 10.0}}}
    monkeypatch.setattr(bp, "_linhas_e_base", lambda it, sel, sc: ([], item["canais"]["BALCÃO"]))
    bp._apply_prices_pos(lista, item, set(), sem_cota=True)
    put = [b for m, _, b in chamadas if m == "PUT"][0]
    course = put["course"]
    for k, v in GRADE.items():
        assert course[k] == v
    assert "classes" not in course and "organizationId" not in course
