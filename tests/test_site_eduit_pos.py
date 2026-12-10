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

from services.site_eduit_precos import OfertaPos, aplicar_pos, meses_oferta, planejar_pos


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


def test_planejar_pos_troca_preco_e_curso_segue_a_duracao_exibida():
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
         "de": 170, "para": 180, "preco_curso": False},
    ]
    # 12 meses (176) é a menor mensalidade do MBA e o curso já mostra isso; Design muda o preço.
    assert p["cursos"] == [{"curso_id": 129, "titulo": "Design De Interiores", "duracao": "12 Meses", "preco": 180}]
    assert p["regravar"] == [] and p["criar"] == []


def test_planejar_pos_curso_divergente_so_mexe_no_curso():
    p = planejar_pos([_of(129, 129, "Design De Interiores", "12 Meses", 180, 150, "12 Meses")], _preco)
    assert p["iguais"] == 1 and p["trocas"] == []
    assert p["cursos"] == [{"curso_id": 129, "titulo": "Design De Interiores", "duracao": "12 Meses", "preco": 180}]


def test_planejar_pos_reporta_sem_preco_e_sem_duracao():
    ofertas = [
        _of(1, 1, "Curso Fora", "12 Meses", 100, 100, "12 Meses"),
        _of(2, 2, "Outro", "R$ 170", 100, 100, "12 Meses", chave="Outro"),
    ]
    p = planejar_pos(ofertas, _preco)
    assert p["trocas"] == [] and p["sem_preco"] == ["Curso Fora - 12 Meses"] and p["sem_duracao"] == ["Outro"]
    assert p["regravar"] == [] and p["criar"] == [] and p["cursos"] == []


# ── Durações iguais às da planilha (08/12/2026) ──────────────────────────
# Oferta com duração que a planilha não tem vira uma das durações que faltam; o que
# ainda faltar é criado. O curso mostra a duração de menor mensalidade (empate: a
# maior) e essa oferta fica com o menor id, porque o site abre na primeira oferta.

TCC = "Terapia Cognitivo Comportamental"
P2 = {(TCC, 6): 232, (TCC, 9): 210, ("Direito Com Ênfase Em Ia", 6): 284, ("Direito Com Ênfase Em Ia", 9): 284,
      ("Direito Do Trabalho", 6): 305, ("Direito Do Trabalho", 9): 295, ("Prótese Ocular", 12): 263,
      ("Educação Infantil", 6): 210, ("Educação Infantil", 9): 189}
PARC = {6: 12, 9: 15, 12: 17}


def _p2(titulo, meses):
    return P2.get((titulo, meses))


def _parc(titulo, meses):
    return PARC.get(meses)


def _ofp(oid, cid, titulo, meses_txt, valor, preco_curso, dur_curso, chave=None, parcelas=17):
    return _of(oid, cid, titulo, meses_txt, valor, preco_curso, dur_curso, chave)._replace(
        parcelas=parcelas, modalidade="EAD", formacao=None)


def test_oferta_de_12_meses_vira_9_e_cria_a_de_6():
    p = planejar_pos([_ofp(418, 357, TCC, "12 Meses", 168, 168, "12 Meses")], _p2, _parc)
    assert p["regravar"] == [{
        "oferta_id": 418, "curso_id": 357, "de": f"{TCC} - 12 Meses",
        "chave": f"{TCC} - 9 Meses", "duracao": "9 Meses", "parcelas": 15,
        "modalidade": "EAD", "formacao": None, "valor": 210, "valor_de": 168,
    }]
    assert p["criar"] == [{"curso_id": 357, "chave": f"{TCC} - 6 Meses", "duracao": "6 Meses",
                           "parcelas": 12, "modalidade": "EAD", "formacao": None, "valor": 232}]
    assert p["cursos"] == [{"curso_id": 357, "titulo": TCC, "duracao": "9 Meses", "preco": 210}]
    assert p["trocas"] == [] and p["iguais"] == 0 and p["sem_preco"] == []


def test_empate_de_mensalidade_mostra_a_maior_duracao():
    p = planejar_pos([_ofp(162, 159, "Direito Com Ênfase Em Ia", "12 Meses", 202, 202, "12 Meses",
                           chave="Direito com Ênfase em IA - 12 Meses")], _p2, _parc)
    assert p["regravar"][0]["duracao"] == "9 Meses"
    assert p["regravar"][0]["chave"] == "Direito com Ênfase em IA - 9 Meses"
    assert p["criar"][0]["chave"] == "Direito com Ênfase em IA - 6 Meses"
    assert p["cursos"][0]["duracao"] == "9 Meses"


def test_duracao_exibida_vai_para_a_primeira_oferta():
    ofertas = [
        _ofp(166, 163, "Direito Do Trabalho", "6 Meses", 305, 305, "6 Meses", parcelas=11),
        _ofp(167, 163, "Direito Do Trabalho", "9 Meses", 295, 305, "6 Meses", parcelas=14),
    ]
    p = planejar_pos(ofertas, _p2, _parc)
    # troca o conteúdo das duas linhas: as parcelas de cada oferta vão junto
    assert [(r["oferta_id"], r["duracao"], r["parcelas"], r["valor"]) for r in p["regravar"]] == [
        (166, "9 Meses", 14, 295), (167, "6 Meses", 11, 305)]
    assert p["criar"] == [] and p["trocas"] == []
    assert p["cursos"] == [{"curso_id": 163, "titulo": "Direito Do Trabalho", "duracao": "9 Meses", "preco": 295}]


def test_curso_com_12_meses_na_planilha_continua_com_12():
    p = planejar_pos([_ofp(9, 9, "Prótese Ocular", "12 Meses", 263, 263, "12 Meses")], _p2, _parc)
    assert p["iguais"] == 1
    assert p["regravar"] == [] and p["criar"] == [] and p["cursos"] == [] and p["trocas"] == []


def test_duracao_que_falta_no_site_e_criada():
    p = planejar_pos([_ofp(5, 5, "Educação Infantil", "6 Meses", 210, 210, "6 Meses", parcelas=11)], _p2, _parc)
    # 9 meses é mais barato e vai para a primeira oferta (parcelas da planilha);
    # a de 6 meses é recriada com o conteúdo que a oferta 5 tinha (parcelas 11).
    assert [(r["oferta_id"], r["duracao"], r["parcelas"], r["valor"]) for r in p["regravar"]] == [(5, "9 Meses", 15, 189)]
    assert p["criar"] == [{"curso_id": 5, "chave": "Educação Infantil - 6 Meses", "duracao": "6 Meses",
                           "parcelas": 11, "modalidade": "EAD", "formacao": None, "valor": 210}]


def test_duracao_suja_no_site_de_curso_da_planilha_e_corrigida():
    p = planejar_pos([_ofp(7, 357, TCC, "R$ 170", 170, 170, "12 Meses", chave=f"{TCC} - 12 Meses")], _p2, _parc)
    assert p["sem_duracao"] == [] and p["regravar"][0]["duracao"] == "9 Meses"


def test_mais_ofertas_que_duracoes_nao_apaga_nem_move():
    ofertas = [
        _ofp(1, 357, TCC, "6 Meses", 232, 232, "6 Meses", parcelas=12),
        _ofp(2, 357, TCC, "9 Meses", 200, 232, "6 Meses", parcelas=15),
        _ofp(3, 357, TCC, "12 Meses", 168, 232, "6 Meses"),
    ]
    p = planejar_pos(ofertas, _p2, _parc)
    assert p["regravar"] == [] and p["criar"] == []
    assert p["trocas"] == [{"oferta_id": 2, "curso_id": 357, "chave": f"{TCC} - 9 Meses",
                            "de": 200, "para": 210, "preco_curso": False}]
    assert p["sem_preco"] == [f"{TCC} - 12 Meses"]
    assert p["iguais"] == 1


def test_aplicar_pos_grava_tudo_numa_transacao():
    plano = planejar_pos([
        _ofp(418, 357, TCC, "12 Meses", 168, 168, "12 Meses"),
        _of(129, 129, "Design De Interiores", "12 Meses", 170, 170, "12 Meses"),
    ], lambda t, m: _p2(t, m) or _preco(t, m), _parc)
    conn = _Conn()
    r = aplicar_pos(conn, plano)
    assert conn.sqls == [
        ("UPDATE curso_ofertas SET chave = %s, duracao = %s, parcelas = %s, modalidade = %s, formacao = %s, "
         "valor = %s WHERE id = %s", (f"{TCC} - 9 Meses", "9 Meses", 15, "EAD", None, 210, 418)),
        ("UPDATE curso_ofertas SET valor = %s WHERE id = %s", (180, 129)),
        ("INSERT INTO curso_ofertas (curso_id, chave, duracao, parcelas, modalidade, formacao, valor) "
         "VALUES (%s, %s, %s, %s, %s, %s, %s)", (357, f"{TCC} - 6 Meses", "6 Meses", 12, "EAD", None, 232)),
        ("UPDATE cursos SET duracao = %s, preco = %s WHERE id = %s", ("9 Meses", 210, 357)),
        ("UPDATE cursos SET duracao = %s, preco = %s WHERE id = %s", ("12 Meses", 180, 129)),
    ]
    assert conn.commits == 1
    assert r["atualizados"] == 3
    assert r["linhas"] == [
        {"chave": f"{TCC} - 9 Meses", "de": 168, "para": 210, "ok": True},
        {"chave": "Design De Interiores - 12 Meses", "de": 170, "para": 180, "ok": True},
        {"chave": f"{TCC} - 6 Meses", "de": None, "para": 232, "ok": True},
    ]
    assert r["ajustes"] == [
        f"{TCC} - 12 Meses → {TCC} - 9 Meses",
        f"Criada: {TCC} - 6 Meses",
        f"{TCC} abre em 9 Meses (R$ 210)",
        "Design De Interiores abre em 12 Meses (R$ 180)",
    ]


def test_aplicar_pos_sem_mudanca_nao_grava_nada():
    conn = _Conn()
    r = aplicar_pos(conn, planejar_pos([_ofp(9, 9, "Prótese Ocular", "12 Meses", 263, 263, "12 Meses")], _p2, _parc))
    assert conn.sqls == [] and r["atualizados"] == 0 and r["iguais"] == 1 and r["ajustes"] == []


def test_aplicar_pos_desfaz_tudo_se_falhar():
    class _Quebra(_Conn):
        def cursor(self):
            c = _Cur(self)

            def execute(sql, params=None):
                raise RuntimeError("caiu")
            c.execute = execute
            return c
    conn = _Quebra()
    with pytest.raises(RuntimeError):
        aplicar_pos(conn, planejar_pos([_ofp(418, 357, TCC, "12 Meses", 168, 168, "12 Meses")], _p2, _parc))
    assert conn.rollbacks == 1 and conn.commits == 0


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


def test_rota_parcelas_de_pos_pela_planilha():
    ap = pytest.importorskip("routes.atualizar_preco_app", exc_type=ImportError)
    parcelas = ap._eduit_pos_parcelas_de(_xlsx())
    assert parcelas("Administração de Recursos Humanos", 6) == 12
    assert parcelas("Administração de Recursos Humanos", 12) is None
    assert parcelas("Curso Que Não Existe", 6) is None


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
