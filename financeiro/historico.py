"""Histórico de matrículas antigas (homologação 09/12/2026).

Para ligar pagamentos de veteranos (RGM que não está no painel do SIAA) à matrícula. Aceita o histórico que
existir: um mês, seis ou dois anos, sem exigir período completo.

Regras:
- nunca sobrescreve matrícula que já está na base (fonte bwipo_painel_base ou outra carga): só acrescenta RGM novo;
- prévia primeiro (nada gravado); gravar exige confirmação e motivo, e fica na auditoria;
- situação do arquivo é guardada como texto, mas NÃO gera evento acadêmico (o arquivo não diz quando o aluno saiu):
  a permanência desses alunos segue "desconhecida" até haver data;
- depois de gravar, os pagamentos sem matrícula são religados (revincular_pagamentos).
"""
from __future__ import annotations

from collections import Counter

from psycopg2.extras import execute_values

from .normaliza import chave_texto, data_br

FONTE = "historico"
COLUNAS = {
    "rgm": ["RGM", "MATRICULA RGM", "RA"],
    "data_confirmacao": ["DATA MATRICULA", "DATA DA MATRICULA", "DT MATRICULA", "DATA DE MATRICULA", "DATA CONFIRMACAO",
                         "DATA"],
    "instituicao_codigo": ["INSTITUICAO", "COD INSTITUICAO", "CODIGO INSTITUICAO", "IES"],
    "situacao": ["SITUACAO", "STATUS", "SITUACAO MATRICULA"],
    "polo": ["POLO", "NOME POLO"],
    "curso": ["CURSO", "NOME CURSO"],
    "nivel": ["NIVEL", "NIVEL ENSINO", "TIPO CURSO"],
    "modalidade": ["MODALIDADE"],
}
OBRIGATORIAS = ("rgm", "data_confirmacao")


def mapear(cab: list) -> dict:
    norm = [chave_texto(c) for c in cab]
    mapa = {}
    for campo, nomes in COLUNAS.items():
        for n in nomes:
            if n in norm:
                mapa[campo] = norm.index(n)
                break
    return mapa


def _linhas(cab, linhas):
    mapa = mapear(cab)
    faltam = [c for c in OBRIGATORIAS if c not in mapa]
    if faltam:
        raise ValueError(f"Colunas obrigatórias não encontradas: {', '.join(faltam)}. "
                         f"Nomes aceitos: RGM e DATA MATRICULA (ou DATA).")
    ok, erros = [], Counter()
    for l in linhas:
        v = {c: (l[i] if i < len(l) else None) for c, i in mapa.items()}
        rgm = "".join(ch for ch in str(v["rgm"] or "") if ch.isdigit())
        if not rgm:
            erros["rgm ausente"] += 1
            continue
        try:
            d = data_br(v["data_confirmacao"])
        except ValueError:
            d = None
        if not d:
            erros["data de matrícula inválida"] += 1
            continue
        ok.append({"rgm": rgm, "data_confirmacao": d,
                   **{c: (str(v[c]).strip() or None) if v.get(c) is not None else None
                      for c in ("instituicao_codigo", "situacao", "polo", "curso", "nivel", "modalidade")}})
    return mapa, ok, erros


def previa(cur, cab, linhas) -> dict:
    mapa, ok, erros = _linhas(cab, linhas)
    vistos, unicos, dup = set(), [], 0
    for r in ok:
        if r["rgm"] in vistos:
            dup += 1
            continue
        vistos.add(r["rgm"])
        unicos.append(r)
    cur.execute("SELECT rgm FROM fin_matriculas WHERE rgm = ANY(%s)", ([r["rgm"] for r in unicos],))
    ja = {x[0] for x in cur.fetchall()}
    novos = [r for r in unicos if r["rgm"] not in ja]
    cur.execute("""SELECT COUNT(DISTINCT p.id) FROM fin_pagamentos_aluno p WHERE p.matricula_id IS NULL AND p.rgm = ANY(%s)""",
                ([r["rgm"] for r in novos],))
    pag = cur.fetchone()[0]
    meses = Counter(r["data_confirmacao"].strftime("%Y-%m") for r in novos)
    return {"colunas_encontradas": sorted(mapa), "linhas": len(linhas), "validas": len(ok), "invalidas": dict(erros),
            "repetidas_no_arquivo": dup, "ja_na_base": len(ja), "novas": len(novos),
            "pagamentos_sem_matricula_que_ligam": pag, "por_mes": dict(sorted(meses.items())), "_novos": novos}


def gravar(cur, cab, linhas, usuario, motivo) -> dict:
    from . import repositorio as repo
    if not (motivo or "").strip():
        raise ValueError("Informe o motivo.")
    p = previa(cur, cab, linhas)
    novos = p.pop("_novos")
    if novos:
        execute_values(cur, """INSERT INTO fin_matriculas (rgm, data_confirmacao, instituicao_codigo, situacao, polo, curso,
                       nivel, modalidade, fonte) VALUES %s""",
                       [(r["rgm"], r["data_confirmacao"], r["instituicao_codigo"], r["situacao"], r["polo"], r["curso"],
                         r["nivel"], r["modalidade"], FONTE) for r in novos])
    rev = repo.revincular_pagamentos(cur, usuario)
    repo.auditar(cur, usuario, "matriculas", None, "importar_historico", motivo, None,
                 {"novas": len(novos), "ja_na_base": p["ja_na_base"], "invalidas": p["invalidas"]})
    return {**p, "gravadas": len(novos), "revinculo": rev}
