"""Etapa 5 — dados dos dashboards gerenciais.

Só agrega e chama as funções do motor (`metricas.py`); nenhuma fórmula nova aqui nem no
front. Um mês sem cobertura entra como None (desconhecido) e o motor devolve a métrica
como indisponível/parcial com o motivo.

Rateio de custos (documentado, configurável por custo em `rateio_metodo`):
- mídia Google/Meta: vai para as matrículas atribuídas ao canal no mês; mídia "outros" para
  todas as atribuídas a mídia; dentro do canal, proporcional ao número de matrículas;
- demais custos com rateio ≠ 'nenhum': proporcional às matrículas do mês que casam com o
  escopo do custo (canal/polo/modalidade/curso quando informados);
- custo com rateio 'nenhum' só entra na visão total; em segmento fica indisponível.
"""
from __future__ import annotations

import json
import threading
import time
from collections import defaultdict
from datetime import date
from decimal import Decimal

from . import MOTOR_VERSAO
from . import metricas as mt
from .normaliza import chave_texto, mes, meses_entre, rotulo_ciclo, soma_meses

FILTROS = ("polo", "curso", "modalidade", "nivel", "instituicao_codigo", "canal", "campanha")
MIDIA = {"midia_google": "google", "midia_meta": "meta", "midia_outros": None}
CANAIS_MIDIA = ("google", "meta")
SEM_ATRIB = "sem_atribuicao"     # atribuição ainda não gerada (≠ 'nao_atribuido': gerada, sem evidência)
DIMENSOES_GRUPO = {"polo", "curso", "modalidade", "nivel", "instituicao_codigo", "canal", "campanha", "anuncio", "coorte"}


# ── carga ───────────────────────────────────────────────────────────────────
def _rows(cur):
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def carregar(cur, filtros: dict, de: date, ate: date, corte: date) -> dict:
    """Fatos por matrícula da coorte comercial [de, ate] + custos + cobertura."""
    # foto na data de corte: matrícula confirmada depois do corte ainda não existia
    w, p = ["m.valida", "m.data_confirmacao >= %s", "m.data_confirmacao < %s", "m.data_confirmacao <= %s"], [de, soma_meses(ate, 1), corte]
    for f in ("polo", "curso", "modalidade", "nivel", "instituicao_codigo"):
        if filtros.get(f):
            w.append(f"upper(m.{f}) = upper(%s)")
            p.append(filtros[f])
    if filtros.get("canal"):
        w.append(f"COALESCE(a.canal, '{SEM_ATRIB}') = %s")
        p.append(filtros["canal"])
    if filtros.get("campanha"):
        w.append("a.campanha = %s")
        p.append(filtros["campanha"])
    cur.execute(f"""SELECT m.id, date_trunc('month', m.data_confirmacao)::date AS coorte, m.polo, m.curso, m.modalidade,
                           m.nivel, m.instituicao_codigo, m.turma_chave, COALESCE(a.canal, '{SEM_ATRIB}') AS canal,
                           a.campanha, a.tracking->>'anuncio' AS anuncio,
                           t.codigo_turma AS turma, t.primeira_competencia AS turma_cobranca_inicio,
                           t.fim_previsto AS turma_fim, t.periodicidade AS turma_periodicidade
                    FROM fin_matriculas m LEFT JOIN fin_atribuicoes a ON a.matricula_id = m.id AND a.vigente
                    LEFT JOIN fin_turmas_calendario t ON t.chave = m.turma_chave AND t.vigente
                    WHERE {' AND '.join(w)}""", p)
    fatos = {r["id"]: {**r, "eventos": [], "reportada": defaultdict(int), "pendente": defaultdict(int),
                       "caixa": defaultdict(int), "recebido": 0, "pagos": set()}
             for r in _rows(cur)}
    ids = list(fatos)
    if ids:
        cur.execute("SELECT matricula_id, data_vigencia, tipo FROM fin_eventos_academicos WHERE matricula_id = ANY(%s)", (ids,))
        for mid, d, t in cur.fetchall():
            fatos[mid]["eventos"].append((d, t))
        # Três relógios (revisão 10/12/2026): comissão reportada pelo mês do pagamento do aluno; caixa pela data
        # EFETIVA do recebimento do repasse; estimativa = reportada ainda não conciliada (pelo mês do pagamento).
        # Uma baixa conciliada sai da estimativa e entra no caixa só no mês em que o dinheiro chegou: sem duplicar
        # e sem puxar caixa para trás.
        # Conciliação parcial (revisão 10/12/2026): sai da estimativa só o valor já conciliado do pagamento
        # (em qualquer lançamento dele, inclusive versão antiga reprocessada), nunca o pagamento inteiro.
        # conciliado somado uma vez por pagamento (sem subconsulta por linha: o índice de lançamento é só do vigente)
        cur.execute("""WITH conc AS (
                           SELECT l2.pagamento_id, SUM(c.valor_centavos) AS v FROM fin_conciliacoes_repasse c
                           JOIN fin_repasses_recebidos r ON r.id = c.repasse_id AND r.situacao = 'confirmado'
                           JOIN fin_lancamentos_comissao l2 ON l2.id = c.lancamento_id
                           WHERE c.ativo AND r.data_recebimento <= %s GROUP BY 1)
                       SELECT l.matricula_id, date_trunc('month', p.data_pagamento)::date, SUM(l.valor_centavos),
                              SUM(GREATEST(l.valor_centavos - COALESCE(conc.v, 0), 0))
                       FROM fin_lancamentos_comissao l JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id
                       LEFT JOIN conc ON conc.pagamento_id = l.pagamento_id
                       WHERE l.vigente AND l.tipo = 'reportada' AND l.matricula_id = ANY(%s) AND p.data_pagamento <= %s
                       GROUP BY 1, 2""", (corte, ids, corte))
        for mid, m_, v, pend in cur.fetchall():
            fatos[mid]["reportada"][m_] += v
            fatos[mid]["pendente"][m_] += pend or 0
        cur.execute("""SELECT matricula_id, COALESCE(SUM(valor_recebido_centavos), 0) FROM fin_pagamentos_aluno
                       WHERE natureza = 'pagamento' AND matricula_id = ANY(%s) AND data_pagamento <= %s GROUP BY 1""", (ids, corte))
        for mid, v in cur.fetchall():
            fatos[mid]["recebido"] = v
        # mensalidade paga por competência da parcela (sem competência: mês do pagamento); rematrícula entra igual
        cur.execute("""SELECT DISTINCT matricula_id, date_trunc('month', COALESCE(competencia, data_pagamento))::date
                       FROM fin_pagamentos_aluno WHERE natureza = 'pagamento' AND valor_recebido_centavos > 0
                       AND matricula_id = ANY(%s) AND data_pagamento <= %s""", (ids, corte))
        for mid, m_ in cur.fetchall():
            fatos[mid]["pagos"].add(m_)
        cur.execute("""SELECT l.matricula_id, date_trunc('month', r.data_recebimento)::date, SUM(c.valor_centavos)
                       FROM fin_conciliacoes_repasse c
                       JOIN fin_repasses_recebidos r ON r.id = c.repasse_id AND r.situacao = 'confirmado'
                       JOIN fin_lancamentos_comissao l ON l.id = c.lancamento_id
                       WHERE c.ativo AND l.matricula_id = ANY(%s) AND r.data_recebimento <= %s GROUP BY 1, 2""", (ids, corte))
        for mid, m_, v in cur.fetchall():
            fatos[mid]["caixa"][m_] += v
    cur.execute("""SELECT competencia, classe, natureza, canal, campanha, rateio_metodo, escopo, valor_centavos
                   FROM fin_custos WHERE ativo AND competencia >= %s AND competencia <= %s""", (de, mes(corte)))
    custos = _rows(cur)
    cur.execute("SELECT fonte, competencia, status FROM fin_cobertura WHERE escopo_chave = ''")
    cob = {(f, c): s for f, c, s in cur.fetchall()}
    # base de rateio dos recorrentes: matrículas válidas confirmadas até cada mês (todas, sem filtro)
    cur.execute("""SELECT date_trunc('month', data_confirmacao)::date, COUNT(*) FROM fin_matriculas
                   WHERE valida AND data_confirmacao IS NOT NULL AND data_confirmacao <= %s GROUP BY 1""", (corte,))
    por_mes = dict(cur.fetchall())
    # matrículas do mês (todas, sem filtro) por canal/escopo para o rateio de aquisição
    cur.execute(f"""SELECT date_trunc('month', m.data_confirmacao)::date AS mes, COALESCE(a.canal, '{SEM_ATRIB}') AS canal,
                           m.polo, m.modalidade, m.curso, COUNT(*) AS n
                    FROM fin_matriculas m LEFT JOIN fin_atribuicoes a ON a.matricula_id = m.id AND a.vigente
                    WHERE m.valida AND m.data_confirmacao >= %s AND m.data_confirmacao < %s AND m.data_confirmacao <= %s
                    GROUP BY 1, 2, 3, 4, 5""", (de, soma_meses(ate, 1), corte))
    universo = _rows(cur)
    return {"fatos": fatos, "custos": custos, "cob": cob, "por_mes": por_mes, "universo": universo,
            "de": de, "ate": ate, "corte": corte, "filtros": filtros}


# ── rateio de custos ───────────────────────────────────────────────────────
def _casa(custo: dict, linha: dict) -> bool:
    canal_custo = MIDIA.get(custo["classe"], custo.get("canal"))
    if custo["classe"] in MIDIA:
        if canal_custo and linha["canal"] != canal_custo:
            return False
        if not canal_custo and linha["canal"] not in CANAIS_MIDIA:
            return False
    elif custo.get("canal") and linha["canal"] != custo["canal"]:
        return False
    for k, v in (custo.get("escopo") or {}).items():
        if k in ("polo", "modalidade", "curso") and v and chave_texto(linha.get(k)) != chave_texto(v):
            return False
    return True


def custo_do_grupo(d: dict, membros: list[dict], mes_: date, natureza: str, inteiro: bool):
    """Centavos de custo do mês atribuídos ao grupo, ou None (desconhecido / sem rateio).

    inteiro = o grupo tem todas as matrículas do mês (sem filtro): mídia e aquisição entram inteiras.
    Recorrente sempre é rateado (serve também a coortes fora do recorte) e exige rateio configurado.
    """
    fonte = {"midia": "custos_midia", "aquisicao_direto": "custos_aquisicao", "aquisicao_indireto": "custos_aquisicao",
             "recorrente": "custos_recorrentes"}[natureza]
    if natureza == "midia":
        cs = [c for c in d["custos"] if c["competencia"] == mes_ and c["classe"] in MIDIA]
    else:
        cs = [c for c in d["custos"] if c["competencia"] == mes_ and c["natureza"] == natureza and c["classe"] not in MIDIA]
    if not cs:
        return 0 if d["cob"].get((fonte, mes_)) == "completo" else None
    soma = 0
    for c in cs:
        if inteiro and natureza != "recorrente":
            soma += c["valor_centavos"]
            continue
        if c["rateio_metodo"] == "nenhum" and c["classe"] not in MIDIA:
            return None
        if natureza == "recorrente":
            base = sum(n for m_, n in d["por_mes"].items() if m_ <= mes_)
            n_g = sum(1 for f in membros if f["coorte"] <= mes_)
        else:
            elegiveis = [u for u in d["universo"] if u["mes"] == mes_ and _casa(c, u)]
            base = sum(u["n"] for u in elegiveis)
            n_g = sum(1 for f in membros if f["coorte"] == mes_ and _casa(c, f))
        if not base:
            if n_g == 0:
                continue
            return None
        soma += c["valor_centavos"] * n_g // base
    return soma


def _soma_opcional(valores):
    return None if any(v is None for v in valores) else sum(valores)


# ── indicadores de um grupo ─────────────────────────────────────────────────
def _cob_lista(d, fonte, meses_):
    return [d["cob"].get((fonte, m_)) for m_ in meses_]


def _cob_obs(cobs):
    if not any(cobs):
        return "indisponivel"
    return "validado" if all(c == "completo" for c in cobs) else "parcial"


def estimado_mes(d, m_) -> bool:
    """Mês sem caixa conferido, mas com relatório importado: a entrada inclui comissão reportada (estimativa)."""
    return d["cob"].get(("repasses_eduit", m_)) not in ("parcial", "completo") and         d["cob"].get(("relatorio_repasse", m_)) in ("parcial", "completo")


def natureza_mes(d, m_) -> str:
    """realizado (caixa conferido) | estimado (relatório, sem caixa conferido) | indisponivel."""
    if d["cob"].get(("repasses_eduit", m_)) in ("parcial", "completo"):
        return "realizado"
    return "estimado" if estimado_mes(d, m_) else "indisponivel"


def obrigacao(f: dict, m_: date) -> dict | None:
    """Mensalidade esperada da matrícula na competência m_, pelo calendário real da turma (data do 1º pagamento).

    None = sem base (matrícula sem turma, ou turma sem data do 1º pagamento). Concluída no mês não deve mais.
    Cancelada/transferida continua esperada: é exatamente a perda que a permanência financeira mede.
    O fim da turma do Dashboard Comercial é o fim da janela de ENTRADA, não do curso: não encerra a cobrança.
    """
    ini = f.get("turma_cobranca_inicio")
    if not ini:
        return None
    k = meses_entre(ini, m_)
    esperada = k >= 0
    if esperada and f.get("turma_periodicidade") == "semestral":
        esperada = k % 6 == 0
    if esperada and mt.estado_academico(f["eventos"], mt.fim_do_mes(m_)) == "concluido":
        esperada = False
    return {"esperada": esperada, "paga": "total" if m_ in f["pagos"] else None}


def permanencia_turmas(d: dict) -> list[dict]:
    """Permanência financeira por turma real do calendário (Dashboard Comercial), contada desde o 1º pagamento
    da turma: M0 = mês do 1º pagamento. Cada ponto só existe quando o mês já terminou na data de corte."""
    por = defaultdict(list)
    for f in d["fatos"].values():
        if f.get("turma") and f.get("turma_cobranca_inicio"):
            por[(f["turma"], f["turma_cobranca_inicio"])].append(f)
    sem_base = sum(1 for f in d["fatos"].values() if not f.get("turma_cobranca_inicio"))
    out = []
    for (turma, m0), membros in sorted(por.items(), key=lambda x: (x[0][1], x[0][0])):
        serie, esperadas, pagas = [], 0, 0
        for i in range(max(0, meses_entre(m0, mes(d["corte"])) + 1)):
            m_ = soma_meses(m0, i)
            obr = [obrigacao(f, m_) for f in membros]
            pf = mt.permanencia_financeira(obr, m0, i, d["corte"])
            if pf.get("status") == "nao_atingiu":
                break
            esp = [o for o in obr if o and o["esperada"]]
            esperadas += len(esp)
            pagas += sum(1 for o in esp if o["paga"] == "total")
            est = [mt.estado_academico(f["eventos"], mt.fim_do_mes(m_)) for f in membros]
            serie.append({"mes": f"M{i}", "competencia": m_.isoformat(), "permanencia_financeira": pf,
                          "ativos": est.count("ativo"), "saidas": est.count("inativo")})
        out.append({"turma": turma, "primeiro_pagamento": m0.isoformat(), "matriculas": len(membros),
                    "meses_vividos": len(serie), "mensalidades_esperadas": esperadas, "mensalidades_pagas": pagas,
                    "permanencia_financeira_acumulada": mt.razao("permanencia_financeira_acumulada", pagas, esperadas, mt.UN_PCT),
                    "serie": serie})
    return [{**t, "sem_base_de_cobranca": sem_base} for t in out] if out else []


def entradas(d, membros, meses_) -> tuple[list, list, bool]:
    """Entrada da Eduit por mês. Mês com repasse conferido: caixa pela data efetiva do recebimento. Mês só com
    relatório: caixa já recebido nele + comissão reportada ainda não conciliada (estimativa; premissa: a
    instituição paga o que reporta). Sem nenhum dos dois: caixa conciliado que caiu no mês, se houver (parcial),
    senão lacuna (desconhecido, não zero). O histórico de repasses não é obrigatório: sem ele tudo é estimativa."""
    serie, cob, est = [], [], False
    for m_ in meses_:
        cx = sum(f["caixa"].get(m_, 0) for f in membros)
        nat = natureza_mes(d, m_)
        if nat == "realizado":
            serie.append(cx)
            cob.append(d["cob"][("repasses_eduit", m_)])
        elif nat == "estimado":
            serie.append(cx + sum(f["pendente"].get(m_, 0) for f in membros))
            cob.append("parcial")                      # estimativa nunca passa de parcial
            est = True
        elif cx:
            serie.append(cx)
            cob.append("parcial")
        else:
            serie.append(None)
            cob.append(None)
    return serie, cob, est


def _marca(r: dict, estimado: bool) -> dict:
    if not estimado or r.get("valor") is None:      # sem valor não leva selo de estimativa
        return r
    return {**r, "base": "comissao_reportada", "natureza": "estimativa",
            "observacao": "entrada estimada pela comissão reportada (premissa: a instituição paga o que reporta); "
                          "não é caixa conferido"}


def indicadores(d: dict, membros: list[dict], total: bool = False) -> dict:
    """Indicadores de qualquer recorte (polo, canal, total…). Coortes de maturidades diferentes:
    os valores são realizados até a data de corte, não LTV de ciclo de vida."""
    n = len(membros)
    corte, de = d["corte"], d["de"]
    inteiro = total and not d["filtros_ativos"]
    meses_coorte = sorted({f["coorte"] for f in membros}) or [de]
    meses_obs = [soma_meses(de, i) for i in range(max(0, meses_entre(de, mes(corte)) + 1))]
    n_midia = sum(1 for f in membros if f["canal"] in CANAIS_MIDIA)
    midia = _soma_opcional([custo_do_grupo(d, membros, m_, "midia", inteiro) for m_ in meses_coorte])
    diretos = _soma_opcional([custo_do_grupo(d, membros, m_, "aquisicao_direto", inteiro) for m_ in meses_coorte])
    indiretos = _soma_opcional([custo_do_grupo(d, membros, m_, "aquisicao_indireto", inteiro) for m_ in meses_coorte])
    cob_midia = _cob_obs(_cob_lista(d, "custos_midia", meses_coorte)) if midia is not None else "indisponivel"
    cob_aq = mt.confianca(_cob_lista(d, "custos_midia", meses_coorte) + _cob_lista(d, "custos_aquisicao", meses_coorte))
    if midia is not None and cob_aq == "indisponivel" and diretos is not None and indiretos is not None:
        cob_aq = "parcial"
    caixa, cob_rep, estimado = entradas(d, membros, meses_obs)
    rec = [custo_do_grupo(d, membros, m_, "recorrente", False) for m_ in meses_obs]
    cob_rel = _cob_lista(d, "relatorio_repasse", meses_obs)
    reportada = sum(sum(f["reportada"].values()) for f in membros)
    estado = {f["id"]: mt.estado_academico(f["eventos"], corte) for f in membros}
    meses_pagos = {f["id"]: len([v for v in f["reportada"].values() if v > 0]) for f in membros}
    ativos = sum(1 for e in estado.values() if e == "ativo")
    inativos = sum(1 for e in estado.values() if e == "inativo")
    desconhecidos = sum(1 for e in estado.values() if e == "desconhecido")
    cac_c = mt.cac_completo(midia, diretos, indiretos, n, cob_aq)
    ltv_b = _marca(mt.ltv_bruto(caixa, n, mt.confianca(cob_rep)), estimado)
    ltv_c = _marca(mt.ltv_contribuicao(caixa, rec, n, mt.confianca(cob_rep + _cob_lista(d, "custos_recorrentes", meses_obs))),
                   estimado)
    receita_caixa = _soma_opcional(caixa)
    custo_aq = _soma_opcional([midia, diretos, indiretos])
    contrib = None if receita_caixa is None or _soma_opcional(rec) is None else receita_caixa - sum(rec)
    perm = mt.razao("permanencia_academica_atual", ativos, ativos + inativos, mt.UN_PCT,
                    "validado" if not desconhecidos else ("parcial" if desconhecidos < n else "indisponivel"),
                    contagens={"ativo": ativos, "inativo": inativos, "desconhecido": desconhecidos})
    return {
        "matriculas_validas": n, "matriculas_midia": n_midia,
        "custos_centavos": {"midia": midia, "aquisicao_direto": diretos, "aquisicao_indireto": indiretos,
                            "aquisicao_total": custo_aq, "recorrente": _soma_opcional(rec)},
        "indicadores": {
            "cac_midia": mt.cac_midia(midia, n_midia, cob_midia),
            "custo_midia_por_matricula_total": mt.custo_midia_por_matricula(midia, n, cob_midia),
            "cac_completo": cac_c,
            "receita_reconhecida_por_matricula": mt.razao(
                "receita_reconhecida_por_matricula", reportada, n, mt.UN_BRL, _cob_obs(cob_rel),
                observacao="comissão reportada pela instituição (o que a Eduit recebe); não é confirmação de caixa"),
            "ltv_bruto_realizado": ltv_b,
            "ltv_contribuicao_realizado": ltv_c,
            "ltv_cac": mt.ltv_cac(ltv_c, cac_c),
            "margem_contribuicao": _marca(mt.margem_contribuicao(receita_caixa, _soma_opcional(rec), ltv_c["cobertura"]), estimado),
            "resultado_apos_aquisicao": _marca(mt.resultado_apos_aquisicao(contrib, custo_aq, mt.confianca(
                cob_rep + _cob_lista(d, "custos_recorrentes", meses_obs) + [cob_aq])), estimado),
            "retorno_sobre_aquisicao": _marca(mt.razao(
                "retorno_sobre_aquisicao", contrib, custo_aq, mt.UN_RAZAO,
                mt.confianca(cob_rep + _cob_lista(d, "custos_recorrentes", meses_obs) + [cob_aq]),
                observacao="contribuição ÷ custo de aquisição; 1,0 = empatou"), estimado),
            "permanencia_academica_atual": perm,
            **mt.meses_pagos(meses_pagos, estado, [f["id"] for f in membros], _cob_obs(cob_rel)),
        },
        "totais_centavos": {"comissao_reportada": reportada, "recebido_aluno": sum(f["recebido"] for f in membros),
                            "repasse_caixa": None if estimado else receita_caixa,
                            "entradas_estimadas": receita_caixa if estimado else None},
    }


def agrupar(d: dict, dim: str) -> list[dict]:
    if dim not in DIMENSOES_GRUPO:
        raise ValueError("Dimensão inválida.")
    grupos = defaultdict(list)
    for f in d["fatos"].values():
        k = f.get(dim)
        grupos[k.isoformat() if isinstance(k, date) else (k or "não informado")].append(f)
    out = [{"grupo": k, **indicadores(d, v)} for k, v in grupos.items()]
    return sorted(out, key=lambda r: (-r["matriculas_validas"], r["grupo"]))


# ── coorte: série M0..Mn, permanência e payback ────────────────────────────
def coortes(d: dict) -> list[dict]:
    por = defaultdict(list)
    for f in d["fatos"].values():
        por[f["coorte"]].append(f)
    out = []
    for m0, membros in sorted(por.items()):
        k = max(0, meses_entre(m0, mes(d["corte"])) + 1)
        meses_ = [soma_meses(m0, i) for i in range(k)]
        caixa, cob_rep, estimado = entradas(d, membros, meses_)
        rec = [custo_do_grupo(d, membros, m_, "recorrente", False) for m_ in meses_]
        sub = {**d, "de": m0}
        base = indicadores(sub, membros, total=True)   # a coorte tem todas as matrículas do mês
        custo_aq = _soma_opcional([base["custos_centavos"][k_] for k_ in ("midia", "aquisicao_direto", "aquisicao_indireto")])
        cob_rel = _cob_lista(d, "relatorio_repasse", meses_)
        serie, ent_acum, con_acum = [], 0, 0
        for i, m_ in enumerate(meses_):
            ent_acum = None if ent_acum is None or caixa[i] is None else ent_acum + caixa[i]
            con_acum = None if con_acum is None or caixa[i] is None or rec[i] is None else con_acum + caixa[i] - rec[i]
            est = [mt.estado_academico(f["eventos"], mt.fim_do_mes(m_)) for f in membros]
            pagantes = sum(1 for f in membros if f["reportada"].get(m_, 0) > 0)
            serie.append({
                "mes": f"M{i}", "competencia": m_.isoformat(),
                "permanencia_academica": mt.permanencia_academica(est, m0, i, d["corte"]),
                "pagantes_por_mes_de_pagamento": mt.pagantes_observados(
                    pagantes, len(membros), m0, i, d["corte"], cob_rel[i]),
                "permanencia_financeira": mt.permanencia_financeira([obrigacao(f, m_) for f in membros], m0, i, d["corte"]),
                "repasse_caixa_centavos": caixa[i], "entrada_estimada": estimado_mes(d, m_),
                "custo_recorrente_centavos": rec[i],
                "comissao_reportada_centavos": sum(f["reportada"].get(m_, 0) for f in membros),
                "entrada_acumulada_centavos": ent_acum, "contribuicao_acumulada_centavos": con_acum,
                "natureza_entrada": natureza_mes(d, m_), "cobertura_entrada": cob_rep[i],
                "cobertura_relatorio": cob_rel[i],
                "cobertura_custos_recorrentes": d["cob"].get(("custos_recorrentes", m_)),
                "contribuicao_acumulada_por_aluno_centavos": None if con_acum is None or not membros else con_acum // len(membros),
                "entrada_acumulada_por_aluno_centavos": None if ent_acum is None or not membros else ent_acum // len(membros),
            })
        cob_pb = mt.confianca(cob_rep + _cob_lista(d, "custos_recorrentes", meses_))
        out.append({
            "coorte": m0.isoformat(), **base, "custo_aquisicao_centavos": custo_aq,
            "payback_contribuicao_caixa": _marca(mt.payback(caixa, custo_aq, rec, cob_pb), estimado),
            "payback_bruto_caixa": _marca(mt.payback(caixa, custo_aq, None, mt.confianca(cob_rep)), estimado),
            "serie": serie,
        })
    return out


# ── visões ─────────────────────────────────────────────────────────────────
VISOES = ("executiva", "cac", "permanencia", "ltv", "payback", "canal", "rentabilidade", "qualidade")


def _cascata(tot: dict) -> list[dict]:
    """Da entrada ao resultado após aquisição (centavos). Passo desconhecido fica None: a cascata para ali."""
    t, c = tot["totais_centavos"], tot["custos_centavos"]
    entrada = t["repasse_caixa"] if t["repasse_caixa"] is not None else t["entradas_estimadas"]
    rec = c["recorrente"]
    contrib = None if entrada is None or rec is None else entrada - rec
    aq = c["aquisicao_total"]
    res_ = None if contrib is None or aq is None else contrib - aq
    neg = lambda v: None if v is None else -v  # noqa: E731
    passos = [
        {"rotulo": "Entrada" + (" (estimada)" if t["repasse_caixa"] is None and entrada is not None else ""), "valor": entrada, "tipo": "total"},
        {"rotulo": "Custos recorrentes", "valor": neg(rec), "tipo": "delta"},
        {"rotulo": "Contribuição", "valor": contrib, "tipo": "total"},
        {"rotulo": "Mídia", "valor": neg(c["midia"]), "tipo": "delta"},
        {"rotulo": "Aquisição direta", "valor": neg(c["aquisicao_direto"]), "tipo": "delta"},
        {"rotulo": "Aquisição indireta", "valor": neg(c["aquisicao_indireto"]), "tipo": "delta"},
        {"rotulo": "Resultado após aquisição", "valor": res_, "tipo": "total"},
    ]
    # barra flutuante pronta (de → até); depois de um passo desconhecido nada é desenhado
    corrente = 0
    for p in passos:
        if corrente is None or p["valor"] is None:
            corrente, p["de"], p["ate"] = None, None, None
        elif p["tipo"] == "total":
            corrente, p["de"], p["ate"] = p["valor"], 0, p["valor"]
        else:
            p["de"], p["ate"] = corrente, corrente + p["valor"]
            corrente = p["ate"]
    return passos


def _variacao(atual: dict, anterior: dict) -> dict:
    out = {}
    for k, m in atual.items():
        a, b = (m or {}).get("valor"), ((anterior or {}).get(k) or {}).get("valor")
        if a is None or b is None or not isinstance(a, (int, float, Decimal)) or Decimal(b) == 0:
            out[k] = {"anterior": b, "variacao_pct": None}
            continue
        out[k] = {"anterior": b, "variacao_pct": ((Decimal(a) - Decimal(b)) * 100 / abs(Decimal(b))).quantize(Decimal("0.1"))}
    return out


def _v(m):
    return (m or {}).get("valor")


def _evolucao(cs: list[dict]) -> list[dict]:
    """Uma linha por coorte (mês da confirmação). Valores realizados até o corte: coortes novas têm menos meses."""
    out = []
    for c in cs:
        i = c["indicadores"]
        out.append({"coorte": c["coorte"], "matriculas": c["matriculas_validas"], "maturidade_meses": len(c["serie"]),
                    "custo_aquisicao_centavos": c["custos_centavos"]["aquisicao_total"],
                    "cac_midia": _v(i["cac_midia"]), "cac_completo": _v(i["cac_completo"]),
                    "ltv_contribuicao": _v(i["ltv_contribuicao_realizado"]), "ltv_bruto": _v(i["ltv_bruto_realizado"]),
                    "retorno_sobre_aquisicao": _v(i["retorno_sobre_aquisicao"]),
                    "permanencia": _v(i["permanencia_academica_atual"]),
                    "payback_meses": _v(c["payback_contribuicao_caixa"]),
                    "estimado": any(x["natureza_entrada"] == "estimado" for x in c["serie"]),
                    "comissao_reportada_centavos": c["totais_centavos"]["comissao_reportada"],
                    "entrada_centavos": (c["serie"][-1]["entrada_acumulada_centavos"] if c["serie"] else None),
                    "contribuicao_centavos": (c["serie"][-1]["contribuicao_acumulada_centavos"] if c["serie"] else None)})
    return out


def semestre_de(m0: date) -> str:
    """Semestre acadêmico da coorte: jan–jun = AAAA.1, jul–dez = AAAA.2 (captação do semestre)."""
    return f"{m0.year}.{1 if m0.month <= 6 else 2}"


def ciclo_da_coorte(m0: date, ciclos: list[dict]) -> str:
    """Ciclo comercial real (Dashboard Comercial) que contém o mês da coorte; sem ciclo cadastrado, o semestre."""
    k = m0.strftime("%Y-%m")
    for c in ciclos:                      # do mais recente ao mais antigo: em sobreposição vale o mais novo
        if c["inicio"] <= k <= c["fim"]:
            return c["rotulo"]
    return semestre_de(m0)


def semestres(cs: list[dict], ciclos: list[dict] | None = None) -> list[dict]:
    """Coortes somadas pelo ciclo comercial real (revisão 10/12/2026; antes: jan–jun/jul–dez), mês a mês desde a
    matrícula (M0, M1…). Um ponto Mi só existe quando TODAS as coortes do ciclo já chegaram em Mi: assim se compara
    aluno com a mesma maturidade. A chave continua "semestre" (contrato da tela)."""
    ciclos = ciclos or []
    por = defaultdict(list)
    for c in cs:
        por[ciclo_da_coorte(date.fromisoformat(c["coorte"]), ciclos)].append(c)
    out = []
    for sem, grupo in sorted(por.items()):
        n = sum(c["matriculas_validas"] for c in grupo)
        k = min(len(c["serie"]) for c in grupo)
        serie = []
        for i in range(k):
            pts = [c["serie"][i] for c in grupo]
            num = [p["permanencia_academica"].get("numerador") for p in pts]
            den = [p["permanencia_academica"].get("denominador") for p in pts]
            pag = [p["pagantes_por_mes_de_pagamento"] for p in pts]
            con = [p["contribuicao_acumulada_centavos"] for p in pts]
            ent = [p["entrada_acumulada_centavos"] for p in pts]
            perm = mt.razao(f"permanencia_academica_M{i}", None if None in num else sum(num),
                            None if None in den else sum(den), mt.UN_PCT,
                            "validado" if all(p["permanencia_academica"].get("cobertura") == "validado" for p in pts) else "parcial")
            pg_num = None if any(x.get("numerador") is None for x in pag) else sum(x["numerador"] for x in pag)
            pg = mt.razao(f"pagantes_observados_M{i}", pg_num, n, mt.UN_PCT,
                          "validado" if all(x.get("cobertura") == "validado" for x in pag) else "parcial")
            fin = [p["permanencia_financeira"] for p in pts]
            f_num = [x.get("numerador") for x in fin]
            f_den = [x.get("denominador") for x in fin]
            pfin = mt.razao(f"permanencia_financeira_M{i}", None if None in f_num else sum(f_num),
                            None if None in f_den else sum(f_den), mt.UN_PCT,
                            "validado" if all(x.get("cobertura") == "validado" for x in fin) else "parcial")
            serie.append({"mes": f"M{i}", "permanencia_academica": perm, "pagantes_observados": pg,
                          "permanencia_financeira": pfin,
                          "contribuicao_acumulada_por_aluno_centavos": None if None in con or not n else sum(con) // n,
                          "entrada_acumulada_por_aluno_centavos": None if None in ent or not n else sum(ent) // n,
                          "estimado": any(p["natureza_entrada"] == "estimado" for p in pts)})
        out.append({"semestre": sem, "tipo": "ciclo" if any(c["rotulo"] == sem for c in ciclos) else "semestre",
                    "coortes": [c["coorte"] for c in grupo], "matriculas": n, "maturidade_comum": k,
                    "serie": serie})
    return out


def relogios(cur, de: date, corte: date) -> list[dict]:
    """Os três relógios do repasse, por mês e sem misturar: comissão pelo mês do pagamento do aluno, comissão pela
    competência informada no relatório e caixa pela data efetiva do recebimento (conciliado e total recebido).
    Escopo global (todas as matrículas)."""
    cur.execute("""WITH conc AS (
                       SELECT DISTINCT l2.pagamento_id FROM fin_conciliacoes_repasse c
                       JOIN fin_repasses_recebidos r ON r.id = c.repasse_id AND r.situacao = 'confirmado'
                       JOIN fin_lancamentos_comissao l2 ON l2.id = c.lancamento_id
                       WHERE c.ativo AND r.data_recebimento <= %(corte)s),
                   pag AS (SELECT date_trunc('month', p.data_pagamento)::date AS m, SUM(l.valor_centavos) AS v,
                                  SUM(l.valor_centavos) FILTER (WHERE NOT EXISTS (
                                      SELECT 1 FROM conc WHERE conc.pagamento_id = l.pagamento_id)) AS pend
                           FROM fin_lancamentos_comissao l JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id
                           WHERE l.vigente AND l.tipo = 'reportada' AND p.data_pagamento <= %(corte)s GROUP BY 1),
                   comp AS (SELECT date_trunc('month', l.competencia)::date AS m, SUM(l.valor_centavos) AS v
                            FROM fin_lancamentos_comissao l
                            WHERE l.vigente AND l.tipo = 'reportada' AND l.competencia IS NOT NULL GROUP BY 1),
                   cx AS (SELECT date_trunc('month', r.data_recebimento)::date AS m, SUM(c.valor_centavos) AS v
                          FROM fin_conciliacoes_repasse c JOIN fin_repasses_recebidos r ON r.id = c.repasse_id
                          WHERE c.ativo AND r.situacao = 'confirmado' AND r.data_recebimento <= %(corte)s GROUP BY 1),
                   rec AS (SELECT date_trunc('month', data_recebimento)::date AS m, SUM(valor_centavos) AS v
                           FROM fin_repasses_recebidos
                           WHERE situacao = 'confirmado' AND data_recebimento <= %(corte)s GROUP BY 1),
                   meses AS (SELECT m FROM pag UNION SELECT m FROM comp UNION SELECT m FROM cx UNION SELECT m FROM rec)
                   SELECT to_char(meses.m, 'YYYY-MM') AS mes, COALESCE(pag.v, 0), COALESCE(pag.pend, 0), comp.v,
                          COALESCE(cx.v, 0), COALESCE(rec.v, 0)
                   FROM meses LEFT JOIN pag USING (m) LEFT JOIN comp USING (m) LEFT JOIN cx USING (m)
                        LEFT JOIN rec USING (m)
                   WHERE meses.m >= %(de)s AND meses.m <= %(corte)s ORDER BY meses.m""", {"de": de, "corte": corte})
    linhas = [list(r) for r in cur.fetchall()]
    cur.execute("SELECT competencia, status FROM fin_cobertura WHERE escopo_chave = '' AND fonte = 'repasses_eduit'")
    cob = {c.strftime("%Y-%m"): st for c, st in cur.fetchall()}
    return [{"mes": m, "comissao_por_pagamento_centavos": p, "reportada_nao_conciliada_centavos": pend,
             "comissao_por_competencia_centavos": comp, "caixa_por_recebimento_centavos": cx,
             "repasse_recebido_total_centavos": rec, "repasse_nao_conciliado_centavos": rec - cx,
             "cobertura_caixa": cob.get(m)} for m, p, pend, comp, cx, rec in linhas]


def montar(cur, visao: str, filtros: dict, de: date, ate: date, corte: date, dim: str | None = None) -> dict:
    if visao not in VISOES:
        raise ValueError("Visão inválida.")
    ctx = {"visao": visao, "filtros": filtros, "coorte_de": de.isoformat(), "coorte_ate": ate.isoformat(),
           "data_corte": corte.isoformat(), "motor_versao": MOTOR_VERSAO, "relogio": "coorte comercial (mês da confirmação)"}
    if visao == "qualidade":
        return {**ctx, **qualidade(cur, de, corte)}
    d = carregar(cur, filtros, de, ate, corte)
    d["filtros_ativos"] = any(filtros.get(f) for f in FILTROS)
    if visao == "executiva":
        from .repositorio import conciliacao_resumo
        tot = indicadores(d, list(d["fatos"].values()), total=True)
        cs = coortes(d)   # a mais antiga do recorte é a mais madura: referência do payback
        # período anterior do mesmo tamanho, com a mesma maturidade (corte recuado o mesmo número de meses)
        k = meses_entre(de, ate) + 1
        de_a, ate_a = soma_meses(de, -k), soma_meses(de, -1)
        corte_a = min(soma_meses(mes(corte), -k) + (corte - mes(corte)), mt.fim_do_mes(soma_meses(mes(corte), -k)))
        d_a = carregar(cur, filtros, de_a, ate_a, corte_a)
        d_a["filtros_ativos"] = d["filtros_ativos"]
        tot_a = indicadores(d_a, list(d_a["fatos"].values()), total=True) if d_a["fatos"] else None
        return {**ctx, "total": tot, "cascata": _cascata(tot), "evolucao": _evolucao(cs),
                "payback_referencia": ({"coorte": cs[0]["coorte"], "metrica": cs[0]["payback_contribuicao_caixa"],
                                        "metrica_bruta": cs[0]["payback_bruto_caixa"]} if cs else None),
                "comparacao": {"coorte_de": de_a.isoformat(), "coorte_ate": ate_a.isoformat(), "data_corte": corte_a.isoformat(),
                               "matriculas_validas": tot_a["matriculas_validas"] if tot_a else 0,
                               "indicadores": _variacao(tot["indicadores"], tot_a["indicadores"] if tot_a else {})},
                # o resumo por mês de pagamento não aceita filtro de segmento: escopo global, dito na tela
                "escopo_por_mes_pagamento": "global" if d["filtros_ativos"] else "recorte",
                "por_mes_pagamento": conciliacao_resumo(cur, de, corte),
                "relogios": relogios(cur, de, corte),
                "matriculas_por_coorte": [{"coorte": k, "n": v} for k, v in sorted(
                    _contar(d, "coorte").items())],
                "avisos": _avisos(d)}
    if visao in ("cac", "permanencia", "ltv", "payback"):
        cs = coortes(d)
        extra = {"turmas": permanencia_turmas(d)} if visao == "permanencia" else {}
        return {**ctx, "coortes": cs, "semestres": semestres(cs, ciclos_comerciais(cur)), **extra, "avisos": _avisos(d)}
    if visao == "canal":
        dim = dim if dim in ("canal", "campanha", "anuncio") else "canal"
        return {**ctx, "dimensao": dim, "linhas": agrupar(d, dim), "avisos": _avisos(d)}
    dim = dim if dim in ("polo", "curso", "modalidade", "nivel", "instituicao_codigo") else "polo"
    return {**ctx, "dimensao": dim, "linhas": agrupar(d, dim), "avisos": _avisos(d)}


def _contar(d, dim):
    c = defaultdict(int)
    for f in d["fatos"].values():
        k = f.get(dim)
        c[k.isoformat() if isinstance(k, date) else k] += 1
    return c


def _avisos(d) -> list[str]:
    av = ["Valores realizados até a data de corte; LTV aqui não é projeção de ciclo de vida.",
          "CAC por competência do custo é aproximação do período (o gasto pode anteceder a confirmação)."]
    canais = _contar(d, "canal")
    if canais.get(SEM_ATRIB):
        av.append(f"{canais[SEM_ATRIB]} matrículas sem atribuição gerada (rode 'Gerar atribuição').")
    sem_cob = [k for k, v in d["cob"].items() if v != "completo"]
    if not any(f == "repasses_eduit" for f, _ in d["cob"]):
        av.append("LTV, payback e margem usam a comissão reportada como entrada (estimativa): "
                  "a premissa é que a instituição paga o que reporta. Mês sem relatório importado fica sem valor.")
    elif sem_cob:
        av.append("Há fontes/meses com cobertura parcial: veja Qualidade e cobertura.")
    return av


def qualidade(cur, de: date, corte: date) -> dict:
    cur.execute("SELECT fonte, competencia, status, observacao FROM fin_cobertura WHERE escopo_chave = '' ORDER BY competencia")
    cob = [{"fonte": f, "competencia": c.isoformat(), "status": s, "observacao": o} for f, c, s, o in cur.fetchall()]
    cur.execute("SELECT tipo, COUNT(*) FROM fin_pendencias WHERE status = 'aberta' GROUP BY 1 ORDER BY 2 DESC")
    pend = [{"tipo": t, "n": n} for t, n in cur.fetchall()]
    cur.execute("""SELECT COUNT(*), COUNT(*) FILTER (WHERE matricula_id IS NOT NULL),
                          COUNT(*) FILTER (WHERE natureza = 'pagamento'),
                          COUNT(*) FILTER (WHERE natureza = 'pagamento' AND matricula_id IS NOT NULL)
                   FROM fin_pagamentos_aluno""")
    pg_tot, pg_vinc, pag, pag_vinc = cur.fetchone()
    cur.execute("""SELECT COUNT(*), COUNT(a.id), COUNT(*) FILTER (WHERE a.canal IN ('google','meta','outra')),
                          COUNT(m.turma_chave), COUNT(m.curso), COUNT(m.modalidade), COUNT(m.instituicao_codigo)
                   FROM fin_matriculas m LEFT JOIN fin_atribuicoes a ON a.matricula_id = m.id AND a.vigente
                   WHERE m.valida""")
    n, atrib, com_evid, turma, curso, modal, inst = cur.fetchone()
    cur.execute("""SELECT id, arquivo_nome, status, periodo_inicio, periodo_fim, criado_em, totais->'publicacao' AS pub
                   FROM fin_importacoes ORDER BY id DESC LIMIT 10""")
    imps = _rows(cur)
    cur.execute("SELECT chave, revisao, nome, percentual, vigencia_inicio, vigencia_desde_sempre FROM fin_regras_comissao WHERE status = 'publicada'")
    regras = _rows(cur)
    taxas = {
        "pagamentos_vinculados": mt.razao("pagamentos_vinculados", pag_vinc, pag, mt.UN_PCT),
        "linhas_financeiras_vinculadas": mt.razao("linhas_financeiras_vinculadas", pg_vinc, pg_tot, mt.UN_PCT),
        "matriculas_com_atribuicao_gerada": mt.razao("matriculas_com_atribuicao_gerada", atrib, n, mt.UN_PCT),
        "matriculas_com_evidencia_de_origem": mt.razao("matriculas_com_evidencia_de_origem", com_evid, n, mt.UN_PCT),
        "matriculas_com_turma": mt.razao("matriculas_com_turma", turma, n, mt.UN_PCT),
        "matriculas_com_curso": mt.razao("matriculas_com_curso", curso, n, mt.UN_PCT),
        "matriculas_com_modalidade": mt.razao("matriculas_com_modalidade", modal, n, mt.UN_PCT),
        "matriculas_com_instituicao": mt.razao("matriculas_com_instituicao", inst, n, mt.UN_PCT),
    }
    return {"cobertura": cob, "pendencias_abertas": pend, "taxas": taxas, "importacoes": imps, "regras_publicadas": regras,
            "fontes_esperadas": ["relatorio_repasse", "repasses_eduit", "custos_midia", "custos_aquisicao",
                                 "custos_recorrentes", "base_matriculas"]}


# ── central de preparação (revisão 10/12/2026) ────────────────────────────────
FONTES_INFO = {   # fonte → (nome, obrigatória?, o que habilita, ação)
    "base_matriculas": ("Matrículas (SIAA)", True, "matrículas, coortes e permanência", ("admin", "config")),
    "relatorio_repasse": ("Relatório de repasse da instituição", True, "comissão reportada e LTV estimado",
                          ("admin", "importacao")),
    "custos_midia": ("Gasto de mídia (Google, Meta, outros)", True, "CAC de mídia", ("receitas", None)),
    "custos_aquisicao": ("Custos de aquisição (equipe, comissões)", False, "CAC operacional", ("receitas", None)),
    "custos_recorrentes": ("Custos recorrentes por aluno", False, "LTV de contribuição e resultado", ("receitas", None)),
    "repasses_eduit": ("Repasses recebidos (extrato)", False,
                       "caixa realizado; sem ele o módulo usa a comissão reportada como estimativa", ("receitas", None)),
}


def preparacao(cur, corte: date) -> dict:
    """Status das fontes, configurações e pendências, com a ação de cada uma, e os indicadores que os dados de hoje
    habilitam (realizado, estimado ou indisponível). Nada aqui é obrigatório além de matrículas e relatório."""
    ult12 = [soma_meses(mes(corte), -i) for i in range(11, -1, -1)]
    cur.execute("SELECT fonte, competencia, status FROM fin_cobertura WHERE escopo_chave = '' AND competencia >= %s",
                (ult12[0],))
    cob = defaultdict(dict)
    for f, c, st in cur.fetchall():
        cob[f][c] = st
    cur.execute("SELECT COUNT(*) FROM fin_matriculas WHERE valida")
    n_matr = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM fin_lancamentos_comissao WHERE vigente AND tipo = 'reportada'")
    n_rep = cur.fetchone()[0]
    cur.execute("SELECT DISTINCT competencia, classe FROM fin_custos WHERE ativo AND competencia >= %s", (ult12[0],))
    custos = defaultdict(set)
    for c, classe in cur.fetchall():
        custos[c].add(classe)
    cur.execute("SELECT COUNT(*) FROM fin_repasses_recebidos WHERE situacao = 'confirmado'")
    n_repasses = cur.fetchone()[0]
    fontes = []
    for f, (nome, obrig, habilita, acao) in FONTES_INFO.items():
        meses_ok = [m_ for m_ in ult12 if cob[f].get(m_) == "completo"]
        meses_parc = [m_ for m_ in ult12 if cob[f].get(m_) == "parcial"]
        tem_dado = {"base_matriculas": n_matr > 0, "relatorio_repasse": n_rep > 0, "repasses_eduit": n_repasses > 0,
                    "custos_midia": any(cl.startswith("midia_") for cl in sum(map(list, custos.values()), [])),
                    }.get(f, bool(custos))
        status = ("ok" if meses_ok and meses_ok[-1] >= ult12[-2] else "parcial" if (meses_ok or meses_parc or tem_dado)
                  else "ausente")
        fontes.append({"fonte": f, "nome": nome, "obrigatoria": obrig, "habilita": habilita, "status": status,
                       "meses_completos": len(meses_ok), "meses_parciais": len(meses_parc),
                       "ultimo_completo": meses_ok[-1].isoformat() if meses_ok else None, "tem_dado": tem_dado,
                       "acao": {"area": acao[0], "sub": acao[1]}})
    cur.execute("SELECT COUNT(*) FROM fin_regras_comissao WHERE status = 'publicada'")
    regras = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM fin_turmas_calendario WHERE vigente")
    turmas = cur.fetchone()[0]
    cur.execute("""SELECT COUNT(*) FILTER (WHERE turma_chave IS NULL), COUNT(*) FILTER (WHERE a.id IS NULL)
                   FROM fin_matriculas m LEFT JOIN fin_atribuicoes a ON a.matricula_id = m.id AND a.vigente WHERE m.valida""")
    sem_turma, sem_atrib = cur.fetchone()
    cur.execute("""SELECT to_char(MIN(m.data_confirmacao), 'DD/MM/YYYY'), to_char(MAX(m.data_confirmacao), 'DD/MM/YYYY'), COUNT(*)
                   FROM fin_matriculas m
                   WHERE m.valida AND m.turma_chave IS NULL AND m.data_confirmacao IS NOT NULL AND m.nivel ILIKE '%gradua%'""")
    d0, d1, n_fora = cur.fetchone()
    fora_txt = f"{n_fora} matrículas confirmadas entre {d0} e {d1} sem turma no comercial" if n_fora else ""
    config = [
        {"item": "Regras de comissão publicadas", "valor": regras, "ok": regras > 0,
         "dica": "sem regra publicada a comissão apurada não é calculada (a reportada continua valendo)",
         "acao": {"area": "admin", "sub": "config"}},
        {"item": "Calendário acadêmico (turmas)", "valor": turmas, "ok": turmas > 0,
         "dica": "as turmas e ciclos são os do Dashboard Comercial (Atualizar turmas traz o cadastro de lá)",
         "acao": {"area": "admin", "sub": "config"}},
        {"item": "Matrículas sem turma", "valor": sem_turma, "ok": sem_turma == 0,
         "dica": (f"{fora_txt}: cadastre a turma no Dashboard Comercial e clique em Atualizar turmas") if fora_txt
                 else "a turma vem da data de confirmação e das turmas do Dashboard Comercial",
         "acao": {"area": "admin", "sub": "config"}},
        {"item": "Matrículas sem atribuição de canal", "valor": sem_atrib, "ok": sem_atrib == 0,
         "dica": "gere a atribuição para separar Google, Meta e demais origens", "acao": {"area": "admin", "sub": "config"}},
    ]
    cur.execute("SELECT tipo, COUNT(*) FROM fin_pendencias WHERE status = 'aberta' GROUP BY 1 ORDER BY 2 DESC")
    pend = [{"tipo": t, "n": n_} for t, n_ in cur.fetchall()]
    st = {f["fonte"]: f["status"] for f in fontes}
    tem = lambda f: st[f] != "ausente"  # noqa: E731
    ind = [
        ("Matrículas e coortes", "realizado" if tem("base_matriculas") else "indisponivel", ["base_matriculas"]),
        ("Comissão reportada", "reportado" if tem("relatorio_repasse") else "indisponivel", ["relatorio_repasse"]),
        ("CAC de mídia", "realizado" if st["custos_midia"] == "ok" else "parcial" if tem("custos_midia") else "indisponivel",
         ["custos_midia"]),
        ("CAC operacional", "realizado" if st["custos_midia"] == "ok" and st["custos_aquisicao"] == "ok"
         else "parcial" if tem("custos_midia") and tem("custos_aquisicao") else "indisponivel",
         ["custos_midia", "custos_aquisicao"]),
        ("LTV (entrada por aluno)", "realizado" if st["repasses_eduit"] == "ok" else "estimado" if tem("relatorio_repasse")
         else "indisponivel", ["relatorio_repasse", "repasses_eduit"]),
        ("LTV de contribuição e resultado", ("realizado" if st["repasses_eduit"] == "ok" else "estimado")
         if tem("custos_recorrentes") and tem("relatorio_repasse") else "indisponivel",
         ["relatorio_repasse", "custos_recorrentes"]),
        ("Payback de caixa", "realizado" if st["repasses_eduit"] == "ok" and tem("custos_recorrentes") else
         "estimado" if tem("relatorio_repasse") and tem("custos_midia") else "indisponivel",
         ["relatorio_repasse", "custos_midia", "custos_recorrentes", "repasses_eduit"]),
        ("Permanência acadêmica", "realizado" if tem("base_matriculas") else "indisponivel", ["base_matriculas"]),
        ("Permanência financeira", "realizado" if turmas and not sem_turma else "indisponivel", ["calendário acadêmico"]),
    ]
    indicadores = [{"indicador": n_, "situacao": s_, "requer": r_} for n_, s_, r_ in ind]
    prontos = sum(1 for x in indicadores if x["situacao"] != "indisponivel")
    return {"data_corte": corte.isoformat(), "fontes": fontes, "configuracoes": config, "pendencias_abertas": pend,
            "indicadores": indicadores, "habilitados": prontos, "total_indicadores": len(indicadores)}


def sugestao_midia(cur, competencia: date) -> dict:
    """Gasto de mídia que as integrações já trazem para o mês, para conferir antes de lançar (não grava nada).
    Meta: tabela meta_campaigns (webhook de campanhas). Google: a integração atual traz leads, não gasto."""
    out = {"competencia": competencia.isoformat(), "meta": None, "google": None,
           "fontes": {"meta": "meta_campaigns (webhook)", "google": None},
           "observacoes": ["Google: a integração atual (Supabase/gclid) traz leads e matrículas, não o gasto. "
                           "Informe o valor da fatura do Google Ads."]}
    cur.execute("SELECT to_regclass('public.meta_campaigns') IS NOT NULL")
    if not cur.fetchone()[0]:
        out["observacoes"].append("Meta: a tabela de campanhas não existe neste banco (webhook nunca recebeu dados).")
        return out
    cur.execute("""SELECT COALESCE(SUM(spend), 0), COUNT(*), COUNT(DISTINCT date) FROM meta_campaigns
                   WHERE date >= %s AND date < %s""", (competencia, soma_meses(competencia, 1)))
    v, n_, dias = cur.fetchone()
    if not n_:
        out["observacoes"].append("Meta: nenhuma campanha registrada neste mês.")
        return out
    out["meta"] = str(Decimal(v).quantize(Decimal("0.01")))
    out["dias_com_dado_meta"] = dias
    if dias < 28:
        out["observacoes"].append(f"Meta: só {dias} dias do mês têm registro; confira com a fatura antes de lançar.")
    return out


# ── cache (o gunicorn tem 4 threads: nada de recalcular a cada request) ─────
_CACHE: dict = {}
_LOCK = threading.Lock()
_EM_CURSO: set = set()
TTL = 300


# ── resultado do mês do repasse (revisão 10/12/2026) ───────────────────────
CLASSES_CUSTO = {"midia_google": "Mídia Google", "midia_meta": "Mídia Meta", "midia_outros": "Mídia outros",
                 "equipe_comercial": "Equipe comercial", "comissao_captacao": "Comissão interna de captação",
                 "ferramentas": "Ferramentas", "atendimento_pos_venda": "Atendimento pós-venda", "outros": "Outros"}


def ultimo_mes_repasse(cur) -> date | None:
    cur.execute("""SELECT max(date_trunc('month', p.data_pagamento))::date
                   FROM fin_lancamentos_comissao l JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id
                   WHERE l.vigente AND l.tipo = 'reportada' AND p.data_pagamento IS NOT NULL""")
    return cur.fetchone()[0]


def ciclos_comerciais(cur) -> list[dict]:
    """Ciclos do Dashboard Comercial (mesma tabela), do mais recente ao mais antigo."""
    cur.execute("SELECT to_regclass('ciclos_comercial') IS NOT NULL")
    if not cur.fetchone()[0]:
        return []
    cur.execute("""SELECT nome, dt_inicio, dt_fim FROM ciclos_comercial
                   WHERE dt_inicio IS NOT NULL AND dt_fim IS NOT NULL ORDER BY dt_inicio DESC, nome DESC""")
    return [{"nome": n, "rotulo": rotulo_ciclo(n), "inicio": mes(i).strftime("%Y-%m"), "fim": mes(max(i, fi)).strftime("%Y-%m")}
            for n, i, fi in cur.fetchall()]


def _blocos(cur, ini: date, fim: date) -> tuple[dict, dict]:
    """Um bloco por mês em [ini, fim] (1º dia do mês) + despesas por classe de cada mês."""
    ate = soma_meses(fim, 1)
    cur.execute("""SELECT date_trunc('month', p.data_pagamento)::date, SUM(l.valor_centavos),
                          COUNT(DISTINCT COALESCE(p.rgm, 'm' || l.matricula_id::text))
                   FROM fin_lancamentos_comissao l JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id
                   WHERE l.vigente AND l.tipo = 'reportada' AND p.data_pagamento >= %s AND p.data_pagamento < %s
                   GROUP BY 1""", (ini, ate))
    rep = {m: (v, n) for m, v, n in cur.fetchall()}
    # repasse efetivamente recebido: o que já foi conciliado com caixa confirmado, pelo mês do pagamento do aluno
    cur.execute("""SELECT date_trunc('month', p.data_pagamento)::date, SUM(c.valor_centavos)
                   FROM fin_conciliacoes_repasse c
                   JOIN fin_repasses_recebidos r ON r.id = c.repasse_id AND r.situacao = 'confirmado'
                   JOIN fin_lancamentos_comissao l ON l.id = c.lancamento_id
                   JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id
                   WHERE c.ativo AND p.data_pagamento >= %s AND p.data_pagamento < %s GROUP BY 1""", (ini, ate))
    conciliado = dict(cur.fetchall())
    cur.execute("""SELECT date_trunc('month', data_recebimento)::date, SUM(valor_centavos) FROM fin_repasses_recebidos
                   WHERE situacao = 'confirmado' AND data_recebimento >= %s AND data_recebimento < %s GROUP BY 1""", (ini, ate))
    caixa = dict(cur.fetchall())
    fech = fechamentos(cur, ini, fim)
    cur.execute("""SELECT date_trunc('month', data_pagamento)::date, SUM(valor_recebido_centavos) FROM fin_pagamentos_aluno
                   WHERE natureza = 'pagamento' AND data_pagamento >= %s AND data_pagamento < %s GROUP BY 1""", (ini, ate))
    pago = dict(cur.fetchall())
    cur.execute("""SELECT competencia, classe, SUM(valor_centavos) FROM fin_custos
                   WHERE ativo AND competencia >= %s AND competencia < %s GROUP BY 1, 2""", (ini, ate))
    custos = defaultdict(dict)
    for m, cl, v in cur.fetchall():
        custos[m][cl] = v
    cur.execute("""SELECT date_trunc('month', data_confirmacao)::date, COUNT(*) FROM fin_matriculas
                   WHERE valida AND data_confirmacao >= %s AND data_confirmacao < %s GROUP BY 1""", (ini, ate))
    novas = dict(cur.fetchall())
    blocos = {}
    for m in _meses(ini, fim):
        r = rep.get(m)
        desp = sum(custos[m].values()) if custos.get(m) else None
        repasse = r[0] if r else None
        blocos[m] = {
            "mes": m.strftime("%Y-%m"),
            "tem_relatorio": bool(r),
            "repasse_centavos": repasse,
            "alunos_pagantes": r[1] if r else None,
            "repasse_medio_centavos": round(repasse / r[1]) if r and r[1] else None,
            "pago_alunos_centavos": pago.get(m),
            "despesas_centavos": desp,
            "resultado_centavos": repasse - desp if repasse is not None and desp is not None else None,
            "matriculas_novas": novas.get(m, 0),
            # reportada (relatório) × recebida (conciliada com caixa confirmado) × a receber (estimativa)
            "repasse_recebido_centavos": conciliado.get(m, 0) if r else conciliado.get(m),
            "repasse_a_receber_centavos": max(repasse - conciliado.get(m, 0), 0) if repasse is not None else None,
            "caixa_no_mes_centavos": caixa.get(m),
        }
        b = blocos[m]
        b["margem_pct"] = (round(b["resultado_centavos"] * 1000 / repasse) / 10
                           if b["resultado_centavos"] is not None and repasse else None)
        f = fech.get(m)
        if f and f["status"] == "conferido":
            b["fechamento"] = ("conferido" if f["resultado_centavos"] == b["resultado_centavos"]
                               and f["repasse_centavos"] == repasse and f["despesas_centavos"] == desp
                               else "alterado_apos_fechamento")
            b["conferido_por"], b["conferido_em"] = f["conferido_por"], f["conferido_em"]
        else:
            b["fechamento"] = "provisorio"
    return blocos, custos


def _meses(ini: date, fim: date) -> list[date]:
    return [soma_meses(ini, k) for k in range(meses_entre(ini, fim) + 1)]


def _soma(serie: list[dict], k: str):
    vals = [x[k] for x in serie if x[k] is not None]
    return sum(vals) if vals else None


def resultado_mes(cur, mes_: date, ini: date | None = None, fim: date | None = None) -> dict:
    """Mês do repasse = mês do pagamento do aluno (como vem o relatório da instituição).
    Resultado = comissão reportada dos pagamentos do mês − despesas lançadas com competência no mês.
    A série vai de ini a fim (padrão: os 6 meses até o mês escolhido; com ciclo, os meses do ciclo) e traz o total.
    Escopo: empresa toda. Mês sem relatório ou sem despesas lançadas fica desconhecido (nunca zero)."""
    ini = ini or soma_meses(mes_, -5)
    fim = fim or mes_
    anterior_m = soma_meses(mes_, -1)
    blocos, custos = _blocos(cur, min(ini, anterior_m), max(fim, mes_))
    serie = [blocos[m] for m in _meses(ini, fim)]
    atual, anterior = blocos[mes_], blocos[anterior_m]
    avisos = []
    if not atual["tem_relatorio"]:
        avisos.append("O relatório de repasse deste mês ainda não foi importado (Administração → Importação).")
    if atual["despesas_centavos"] is None:
        avisos.append("Nenhuma despesa lançada com competência neste mês: o resultado fica desconhecido (Receitas e despesas).")
    elif not any(c.startswith("midia_") for c in custos[mes_]):
        avisos.append("O gasto de mídia deste mês não foi lançado: as despesas estão incompletas.")
    # total do período: resultado só com os meses que têm repasse e despesa (os outros ficam contados à parte)
    completos = [x for x in serie if x["resultado_centavos"] is not None]
    total = {
        "repasse_centavos": _soma(serie, "repasse_centavos"),
        "despesas_centavos": _soma(serie, "despesas_centavos"),
        "resultado_centavos": _soma(completos, "resultado_centavos"),
        "meses": len(serie),
        "meses_com_relatorio": sum(1 for x in serie if x["tem_relatorio"]),
        "meses_completos": len(completos),
        "matriculas_novas": sum(x["matriculas_novas"] for x in serie),
        "repasse_recebido_centavos": _soma(serie, "repasse_recebido_centavos"),
        "meses_conferidos": sum(1 for x in serie if x["fechamento"] == "conferido"),
    }
    total["margem_pct"] = (round(total["resultado_centavos"] * 1000 / _soma(completos, "repasse_centavos")) / 10
                           if total["resultado_centavos"] is not None and _soma(completos, "repasse_centavos") else None)
    if total["meses_completos"] < total["meses"]:
        avisos.append(f"Total com {total['meses_completos']} de {total['meses']} meses completos (relatório e despesas). "
                      "Os meses incompletos ficam fora do resultado acumulado.")
    return {"mes": mes_.strftime("%Y-%m"), "atual": atual, "anterior": anterior, "serie": serie, "total": total,
            "despesas_por_classe": [{"classe": c, "rotulo": CLASSES_CUSTO.get(c, c), "valor_centavos": v}
                                    for c, v in sorted(custos[mes_].items(), key=lambda x: -x[1])],
            "avisos": avisos, "checklist": checklist_mes(cur, mes_, atual)}


# ── fechamento mensal (revisão 10/12/2026) ──────────────────────────────────
def fechamentos(cur, ini: date, fim: date) -> dict:
    cur.execute("SELECT to_regclass('fin_fechamento_mes') IS NOT NULL")
    if not cur.fetchone()[0]:
        return {}
    cur.execute("""SELECT competencia, status, resultado_centavos, repasse_centavos, despesas_centavos, conferido_por,
                          to_char(conferido_em AT TIME ZONE 'America/Sao_Paulo', 'DD/MM/YYYY HH24:MI') AS conferido_em
                   FROM fin_fechamento_mes WHERE competencia >= %s AND competencia <= %s""", (ini, fim))
    return {r["competencia"]: r for r in _rows(cur)}


def checklist_mes(cur, m: date, bloco: dict) -> list[dict]:
    """O que precisa estar lançado para conferir o mês. Repasse recebido é opcional (o histórico não é obrigatório)."""
    cur.execute("""SELECT classe FROM fin_custos WHERE ativo AND competencia = %s""", (m,))
    classes = {r[0] for r in cur.fetchall()}
    cur.execute("SELECT fonte, status FROM fin_cobertura WHERE competencia = %s AND escopo_chave = ''", (m,))
    cob = dict(cur.fetchall())
    midia = {"midia_google", "midia_meta"} <= classes or cob.get("custos_midia") == "completo"
    return [
        {"item": "relatorio", "rotulo": "Relatório de repasse importado", "ok": bool(bloco["tem_relatorio"]), "obrigatorio": True},
        {"item": "midia", "rotulo": "Gasto de mídia (Google e Meta) lançado", "ok": midia, "obrigatorio": True},
        {"item": "despesas", "rotulo": "Outras despesas do mês lançadas (equipe, ferramentas…)",
         "ok": bool(classes - {"midia_google", "midia_meta", "midia_outros"}), "obrigatorio": True},
        {"item": "repasse_recebido", "rotulo": "Repasse recebido registrado e conciliado (opcional)",
         "ok": bool(bloco.get("repasse_recebido_centavos")), "obrigatorio": False},
    ]


def ciclos_comparados(cur, nomes: list[str]) -> dict:
    """Até três ciclos do Dashboard Comercial lado a lado, alinhados pelo mês do ciclo (Mês 1, Mês 2…).

    Para não tirar conclusão de período incompleto, a comparação justa soma só os primeiros N meses que estão
    completos (relatório e despesas) em TODOS os ciclos escolhidos; o total de cada ciclo vem à parte."""
    ciclos = {c["nome"]: c for c in ciclos_comerciais(cur)}
    nomes = [n for n in dict.fromkeys(nomes) if n][:3]
    falta = [n for n in nomes if n not in ciclos]
    if falta:
        raise ValueError(f"Ciclo não encontrado: {', '.join(falta)}")
    from .normaliza import mes_str
    out = []
    for n in nomes:
        c = ciclos[n]
        ini, fim = mes_str(c["inicio"]), mes_str(c["fim"])
        blocos, _ = _blocos(cur, ini, fim)
        serie, acum, prefixo = [], 0, 0
        for i, m in enumerate(_meses(ini, fim)):
            b = blocos[m]
            acum = None if acum is None or b["resultado_centavos"] is None else acum + b["resultado_centavos"]
            if acum is not None:
                prefixo = i + 1
            serie.append({"mes_ciclo": i + 1, "mes": b["mes"], "repasse_centavos": b["repasse_centavos"],
                          "repasse_recebido_centavos": b["repasse_recebido_centavos"],
                          "despesas_centavos": b["despesas_centavos"], "resultado_centavos": b["resultado_centavos"],
                          "margem_pct": b["margem_pct"], "resultado_acumulado_centavos": acum,
                          "fechamento": b["fechamento"], "completo": b["resultado_centavos"] is not None})
        completos = [x for x in serie if x["completo"]]
        out.append({"nome": n, "rotulo": c["rotulo"], "inicio": c["inicio"], "fim": c["fim"], "meses": len(serie),
                    "meses_completos": len(completos), "meses_completos_seguidos": prefixo,
                    "meses_conferidos": sum(1 for x in serie if x["fechamento"] == "conferido"),
                    "situacao": "completo" if len(completos) == len(serie) else "incompleto",
                    "total": _total_ciclo(completos), "serie": serie})
    n_comum = min((c["meses_completos_seguidos"] for c in out), default=0)
    for c in out:
        c["comparavel"] = _total_ciclo(c["serie"][:n_comum])
    avisos = []
    if len(out) > 1 and n_comum < max(c["meses"] for c in out):
        avisos.append(f"Comparação justa só nos {n_comum} primeiros meses de cada ciclo: depois disso algum ciclo "
                      "ainda não tem relatório ou despesas. Não compare os totais de ciclos incompletos." if n_comum else
                      "Algum ciclo escolhido não tem nem o 1º mês completo (relatório e despesas): sem comparação justa.")
    return {"ciclos": out, "meses_comparaveis": n_comum, "avisos": avisos}


def _total_ciclo(serie: list[dict]) -> dict:
    rep, desp = _soma(serie, "repasse_centavos"), _soma(serie, "despesas_centavos")
    res = _soma(serie, "resultado_centavos")
    return {"meses": len(serie), "repasse_centavos": rep, "despesas_centavos": desp, "resultado_centavos": res,
            "repasse_recebido_centavos": _soma(serie, "repasse_recebido_centavos"),
            "margem_pct": round(res * 1000 / rep) / 10 if res is not None and rep else None}


def chave_cache(*partes) -> str:
    return json.dumps(partes, default=str, sort_keys=True)


def com_cache(chave: str, calcular, forcar: bool = False):
    """Cache de 5 min. Vencido: devolve o anterior e recalcula em segundo plano."""
    agora = time.time()
    with _LOCK:
        hit = _CACHE.get(chave)
    if hit and not forcar:
        if agora - hit[0] > TTL and chave not in _EM_CURSO:
            _EM_CURSO.add(chave)

            def _refaz():
                try:
                    v = calcular()
                    with _LOCK:
                        _CACHE[chave] = (time.time(), v)
                finally:
                    _EM_CURSO.discard(chave)
            threading.Thread(target=_refaz, daemon=True).start()
        return {**hit[1], "cache_gerado_em": time.strftime("%d/%m/%Y %H:%M:%S", time.localtime(hit[0]))}
    v = calcular()
    with _LOCK:
        if len(_CACHE) > 200:
            _CACHE.clear()
        _CACHE[chave] = (time.time(), v)
    return {**v, "cache_gerado_em": time.strftime("%d/%m/%Y %H:%M:%S", time.localtime())}


def limpar_cache():
    with _LOCK:
        _CACHE.clear()


# ── exportação ─────────────────────────────────────────────────────────────
def linhas_exportacao(dados: dict) -> tuple[list[str], list[list]]:
    """Tabela plana da visão: por indicador, valor + status + cobertura + numerador/denominador + motivo."""
    v = dados["visao"]
    if v == "qualidade":
        cab = ["fonte", "competencia", "status", "observacao"]
        return cab, [[c[k] for k in cab] for c in dados["cobertura"]]
    if v == "executiva":
        regs = [{"grupo": "total", **dados["total"]}]
    elif v in ("cac", "permanencia", "ltv", "payback"):
        regs = [{"grupo": c["coorte"], **c, "indicadores": {**c["indicadores"],
                 "payback_contribuicao_caixa": c["payback_contribuicao_caixa"],
                 "payback_bruto_caixa": c["payback_bruto_caixa"]}} for c in dados["coortes"]]
    else:
        regs = dados["linhas"]
    nomes = list(regs[0]["indicadores"]) if regs else []
    cab = ["grupo", "matriculas_validas", "matriculas_midia"]
    for nme in nomes:
        cab += [nme, f"{nme}_unidade", f"{nme}_status", f"{nme}_cobertura", f"{nme}_numerador", f"{nme}_denominador",
                f"{nme}_motivo"]
    out = []
    for r in regs:
        linha = [r["grupo"], r["matriculas_validas"], r["matriculas_midia"]]
        for nme in nomes:
            m_ = r["indicadores"][nme]
            linha += [m_["valor"], m_["unidade"], m_["status"], m_["cobertura"], m_["numerador"], m_["denominador"],
                      m_["motivo"]]
        out.append(linha)
    return cab, out
