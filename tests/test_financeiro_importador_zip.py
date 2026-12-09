"""Importação do .zip exportado do portal: um .xlsx por polo, aba "Comissão Detalhado" (09/12/2026)."""
import io
import zipfile
from datetime import datetime

import openpyxl
import pytest

from financeiro import importador as imp

CAB = ["Código Instituição", "Nome Instituição", "RGM Aluno", "Nome  do Aluno", "Curso", "Nr. Titulo", "Tipo Titulo",
       "Data Pgto", "Tipo Pgto.", "Descrição Comissão", "Valor Pago", "Valor Comissão"]


def _linha(rgm, titulo, pago, com, dia=5):
    return [18.0, "UNICID - GRADUAÇÃO EAD", float(rgm), "ALUNO TESTE", "CST EM LOGÍSTICA", titulo, "MENSALIDADE",
            datetime(2026, 8, dia, 21, 0), "PIX", "Comissão por percentual de 30.00% -> Padrão", pago, com]


def _xlsx(polo, linhas, total, cab=CAB, aba="Comissão Detalhado"):
    wb = openpyxl.Workbook()
    wb.active.title = "Conta Corrente Lançamentos"
    wb.active.append(["Lançamento", "Valor"])            # aba que não vale
    ws = wb.create_sheet(aba)
    ws.append([None])                                     # logo
    ws.append([None])
    ws.append([f"Relatório Comissão ({polo})"])
    ws.append([None])
    ws.append(["Total Comissão: R$", total])
    ws.append(cab)
    for l in linhas:
        ws.append(l)
    b = io.BytesIO()
    wb.save(b)
    return b.getvalue()


def _zip(arquivos: dict) -> bytes:
    b = io.BytesIO()
    with zipfile.ZipFile(b, "w") as z:
        for nome, conteudo in arquivos.items():
            z.writestr(nome, conteudo)
    return b.getvalue()


def test_zip_junta_as_planilhas_pela_aba_comissao_detalhado():
    a = _xlsx("43 - POLO SP_SANTANA 2", [_linha(49850784, "26205/06", 249.91, 74.97), _linha(50335243, "26202/04", 100.0, 30.0)], 104.97)
    # segunda planilha com as colunas em outra ordem: casa pelo nome
    ordem = [CAB[i] for i in (2, 0, 1, 3, 4, 5, 6, 7, 8, 9, 11, 10)]
    l = _linha(42415926, "26204/05", 200.0, 60.0)
    b = _xlsx("45 - POLO SP_MORUMBI", [[l[i] for i in (2, 0, 1, 3, 4, 5, 6, 7, 8, 9, 11, 10)]], 60.0, cab=ordem)
    z = _zip({"rel_a.xlsx": a, "pasta/rel_b.xlsx": b, "__MACOSX/._rel_a.xlsx": b"lixo", "leia-me.txt": b"x"})

    cab, linhas, conf = imp.ler_arquivo_conferido(z, "relatorio.zip")
    assert cab[-1] == imp.COLUNA_ARQUIVO and len(linhas) == 3
    p = imp.anexar_conferencia(imp.preparar(cab, linhas, set()), conf)
    assert p["ok"] and p["totais"]["validas"] == 3 and p["totais"]["invalidas"] == 0
    n = {x["normalizado"]["rgm"]: x for x in p["linhas"]}
    assert set(n) == {"49850784", "50335243", "42415926"}            # RGM decimal (49850784.0) sem o ".0"
    assert n["42415926"]["normalizado"]["valor_comissao"] == 6000      # coluna trocada de lugar lida certo
    assert n["49850784"]["normalizado"]["data_pagamento"] == "2026-08-06"   # 21h = meia-noite UTC do dia seguinte
    assert n["42415926"]["bruto"]["arquivo_origem"] == "rel_b.xlsx"
    assert {c["titulo"] for c in conf} == {"Relatório Comissão (43 - POLO SP_SANTANA 2)", "Relatório Comissão (45 - POLO SP_MORUMBI)"}
    assert all(c["confere"] for c in conf) and "aviso" not in p["totais"]
    assert p["totais"]["arquivos"] == conf


def test_zip_avisa_quando_a_soma_difere_do_total_declarado():
    a = _xlsx("43", [_linha(49850784, "26205/06", 249.91, 74.97)], 80.00)
    cab, linhas, conf = imp.ler_arquivo_conferido(_zip({"a.xlsx": a}), "r.zip")
    p = imp.anexar_conferencia(imp.preparar(cab, linhas, set()), conf)
    assert conf[0]["comissao_declarada"] == 8000 and conf[0]["comissao_lida"] == 7497 and conf[0]["confere"] is False
    assert "diferente do declarado em 1 de 1" in p["totais"]["aviso"]


def test_mesmo_pagamento_em_duas_planilhas_conta_uma_vez():
    l = _linha(49850784, "26205/06", 249.91, 74.97)
    z = _zip({"a.xlsx": _xlsx("43", [l], 74.97), "b.xlsx": _xlsx("43", [l], 74.97)})
    p = imp.preparar(*imp.ler_arquivo_conferido(z, "r.zip")[:2], set())
    assert p["totais"]["validas"] == 1 and p["totais"]["duplicadas_arquivo"] == 1


def test_xlsx_avulso_com_cabecalho_abaixo_do_titulo():
    cab, linhas, conf = imp.ler_arquivo_conferido(_xlsx("43", [_linha(49850784, "26205/06", 249.91, 74.97)], 74.97), "um.xlsx")
    assert imp.detectar_colunas(cab)[1] == [] and len(linhas) == 1
    assert conf[0]["comissao_declarada"] == 7497 and conf[0]["comissao_lida"] == 7497


@pytest.mark.parametrize("arquivos,erro", [
    ({"leia-me.txt": b"x"}, "não tem planilha"),
    ({"a.xlsx": None}, "colunas obrigatórias ausentes"),
])
def test_zip_invalido_explica_o_motivo(arquivos, erro):
    if arquivos.get("a.xlsx", 1) is None:
        arquivos = {"a.xlsx": _xlsx("43", [], 0, aba="Outra aba", cab=["Coluna X"])}
    with pytest.raises(ValueError, match=erro):
        imp.ler_arquivo_conferido(_zip(arquivos), "r.zip")


def test_zip_corrompido_e_limite_de_tamanho(monkeypatch):
    with pytest.raises(ValueError, match="inválido"):
        imp.ler_arquivo_conferido(b"nao e zip", "r.zip")
    monkeypatch.setattr(imp, "MAX_ZIP_DESCOMPACTADO", 10)
    with pytest.raises(ValueError, match="300 MB"):
        imp.ler_arquivo_conferido(_zip({"a.xlsx": _xlsx("43", [], 0)}), "r.zip")
