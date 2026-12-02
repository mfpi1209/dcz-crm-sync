"""Preço da Pós no site www.eduit.com.br (02/12/2026).

As ofertas de Pós (`cursos.tipo = 'pos'`) casam por nome do curso (`cursos.titulo`)
+ meses da oferta ("12 Meses", ou o fim da chave "Curso - 6 Meses"). O valor vai
para `curso_ofertas.valor`; `cursos.preco` só muda pela oferta da duração que o
curso mostra (`cursos.duracao`). Roda sem banco: conexão falsa que guarda cada SQL.
"""

from __future__ import annotations

import io
from decimal import Decimal

import openpyxl
import pytest

from services.site_eduit_precos import OfertaPos, aplicar, meses_oferta, planejar_pos


class _Cur:
    def __init__(self, conn):
        self.conn = conn

    def execute(self, sql, params=None):
        self.conn.sqls.append((" ".join(sql.split()), params))

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class _Conn:
    def __init__(self):
        self.sqls, self.commits, self.rollbacks = [], 0, 0

    def cursor(self):
        return _Cur(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def _of(oid, cid, titulo, meses_txt, valor, preco_curso, dur_curso, chave=None):
    return OfertaPos(oid, cid, titulo, chave if chave is not None else f"{titulo} - {meses_txt}",
                     meses_txt, Decimal(str(valor)) if valor is not None else None,
                     Decimal(str(preco_curso)) if preco_curso is not None else None, dur_curso)


PRECOS = {("mba em comunicacao e marketing", 6): 199, ("mba em comunicacao e marketing", 12): 176,
          ("design de interiores", 12): 180}


def _preco(titulo, meses):
    from routes.bwipo_precos import _fold  # mesmo fold sem acento do painel
    return PRECOS.get((_fold(titulo), meses))


def test_meses_da_oferta_pela_duracao_ou_pela_chave():
    assert meses_oferta(_of(1, 1, "X", "12 Meses", 1, 1, "12 Meses")) == 12
    assert meses_oferta(_of(1, 1, "X", "R$ 170", 1, 1, "12 Meses", chave="X - 6 Meses")) == 6
    assert meses_oferta(_of(1, 1, "X", "R$ 170", 1, 1, "12 Meses", chave="X")) is None


def test_planejar_pos_troca_oferta_e_so_a_principal_mexe_no_curso():
    ofertas = [
        _of(142, 141, "Mba Em Comunicação E Marketing", "12 Meses", 176, 176, "12 Meses"),
        _of(143, 141, "Mba Em Comunicação E Marketing", "6 Meses", 176, 176, "12 Meses"),
        _of(129, 129, "Design De Interiores", "12 Meses", 170, 170, "12 Meses"),
    ]
    p = planejar_pos(ofertas, _preco)
    assert p["iguais"] == 1
    assert p["trocas"] == [
        {"oferta_id": 143, "curso_id": 141, "chave": "Mba Em Comunicação E Marketing - 6 Meses",
         "de": 176, "para": 199, "preco_curso": False},
        {"oferta_id": 129, "curso_id": 129, "chave": "Design De Interiores - 12 Meses",
         "de": 170, "para": 180, "preco_curso": True},
    ]


def test_planejar_pos_curso_divergente_na_oferta_principal_entra():
    p = planejar_pos([_of(129, 129, "Design De Interiores", "12 Meses", 180, 150, "12 Meses")], _preco)
    assert p["iguais"] == 0 and p["trocas"][0]["preco_curso"] is True


def test_planejar_pos_reporta_sem_preco_e_sem_duracao():
    ofertas = [
        _of(1, 1, "Curso Fora", "12 Meses", 100, 100, "12 Meses"),
        _of(2, 2, "Outro", "R$ 170", 100, 100, "12 Meses", chave="Outro"),
    ]
    p = planejar_pos(ofertas, _preco)
    assert p["trocas"] == [] and p["sem_preco"] == ["Curso Fora - 12 Meses"] and p["sem_duracao"] == ["Outro"]


def test_aplicar_pos_so_grava_cursos_preco_na_oferta_principal():
    plano = planejar_pos([
        _of(143, 141, "Mba Em Comunicação E Marketing", "6 Meses", 176, 176, "12 Meses"),
        _of(129, 129, "Design De Interiores", "12 Meses", 170, 170, "12 Meses"),
    ], _preco)
    conn = _Conn()
    r = aplicar(conn, plano)
    assert conn.sqls == [
        ("UPDATE curso_ofertas SET valor = %s WHERE id = %s", (199, 143)),
        ("UPDATE curso_ofertas SET valor = %s WHERE id = %s", (180, 129)),
        ("UPDATE cursos SET preco = %s WHERE id = %s", (180, 129)),
    ]
    assert conn.commits == 1 and r["atualizados"] == 2
    assert r["sem_preco"] == [] and r["sem_duracao"] == [] and r["sem_chave"] == []


# ── Rota: o índice de preço da Pós é o mesmo dos sites Wix ───────────────
# O módulo carrega um .pyc de Python 3.14 (produção); em outra versão o teste é pulado.

HEAD = ["PRODUTO", "CURSOS", "CERTIFICADORA", "ÁREA DE ATUAÇÃO", "CANAL", "DURAÇÃO", "PARCELAS",
        "PREÇO SIAA", "DESCONTO", "VALOR COM DESCONTO", "OBS", "COD_CURSO", "SKU_CRM", "STATUS_CRM"]


def _xlsx():
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(HEAD)
    for canal, desc in (("EX ALUNO", 0.3), ("BALCÃO/COMERCIAL 10%", 0.1)):
        for dur, siaa in (("6 meses", 221.02), ("9 meses", 210.49)):
            ws.append(["PÓS EAD", "Administração De Recursos Humanos", "Cruzeiro - Pós Graduação Ead", "G",
                       canal, dur, "12 parcelas", siaa, desc, round(siaa * (1 - desc), 3), "", "1", "SKU", "Ativo"])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_rota_preco_de_pos_por_canal_e_siaa():
    ap = pytest.importorskip("routes.atualizar_preco_app", exc_type=ImportError)
    preco = ap._eduit_pos_preco_de(_xlsx(), "EX ALUNO")
    assert preco("Administração de Recursos Humanos", 6) == round(221.02 * 0.7)
    assert preco("ADMINISTRACAO DE RECURSOS HUMANOS", 9) == round(210.49 * 0.7)
    siaa = ap._eduit_pos_preco_de(_xlsx(), ap.SIAA_SENTINEL)
    assert siaa("Administração De Recursos Humanos", 6) == 221
    assert preco("Curso Que Não Existe", 6) is None


def test_rota_campos_do_site_eduit_pos():
    ap = pytest.importorskip("routes.atualizar_preco_app", exc_type=ImportError)
    assert [c["key"] for c in ap._EDUIT_POS_CAMPOS] == ["valor"]


def test_core_wix_pos_conta_iguais_e_nao_encontrados():
    """O "0 atualizados" do Site Cruzeiro (02/12) era item já igual à planilha;
    a resposta passa a dizer quantos estavam iguais e quais não casaram."""
    ap = pytest.importorskip("routes.atualizar_preco_app", exc_type=ImportError)
    headers, rows = ap._read_xlsx_rows(_xlsx())
    itens = [
        {"_id": "1", "curso": "Administracao De Recursos Humanos", "duracao": "6 Meses", "valorSite": "221"},
        {"_id": "2", "curso": "Administracao De Recursos Humanos", "duracao": "9 Meses", "valorSite": "100"},
        {"_id": "3", "curso": "Ciências Jurídicas", "duracao": "6 Meses", "valorSite": "300"},
    ]
    gravados = []
    r = ap._atualizar_pos_canais_core(
        [{"campo": "valorSite", "canal": ap.SIAA_SENTINEL}], headers, rows, "CANAL", "PREÇO SIAA",
        lambda: itens, ap._WIX_POS_CAMPOS_CFG, ap._fmt_val_wix12,
        lambda iid, data: gravados.append((iid, data["valorSite"])),
    )
    assert gravados == [("2", "210")]
    assert r["atualizados"] == 1 and r["iguais"] == 1
    assert r["nao_encontrados"] == ["Ciências Jurídicas (6 Meses)"]
