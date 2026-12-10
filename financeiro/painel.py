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
from .normaliza import chave_texto, mes, meses_entre, soma_meses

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
                           a.campanha, a.tracking->>'anuncio' AS anuncio
                    FROM fin_matriculas m LEFT JOIN fin_atribuicoes a ON a.matricula_id = m.id AND a.vigente
                    WHERE {' AND '.join(w)}""", p)
    fatos = {r["id"]: {**r, "eventos": [], "reportada": defaultdict(int), "caixa": defaultdict(int), "recebido": 0}
             for r in _rows(cur)}
    ids = list(fatos)
    if ids:
        cur.execute("SELECT matricula_id, data_vigencia, tipo FROM fin_eventos_academicos WHERE matricula_id = ANY(%s)", (ids,))
        for mid, d, t in cur.fetchall():
            fatos[mid]["eventos"].append((d, t))
        cur.execute("""SELECT l.matricula_id, date_trunc('month', p.data_pagamento)::date, SUM(l.valor_centavos)
                       FROM fin_lancamentos_comissao l JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id
                       WHERE l.vigente AND l.tipo = 'reportada' AND l.matricula_id = ANY(%s) AND p.data_pagamento <= %s
                       GROUP BY 1, 2""", (ids, corte))
        for mid, m_, v in cur.fetchall():
            fatos[mid]["reportada"][m_] += v
        cur.execute("""SELECT matricula_id, COALESCE(SUM(valor_recebido_centavos), 0) FROM fin_pagamentos_aluno
                       WHERE natureza = 'pagamento' AND matricula_id = ANY(%s) AND data_pagamento <= %s GROUP BY 1""", (ids, corte))
        for mid, v in cur.fetchall():
            fatos[mid]["recebido"] = v
        # caixa no mês do pagamento do aluno (redesenho 10/12/2026): mesmo relógio da estimativa, então um mês
        # nunca soma caixa e comissão reportada da mesma baixa
        cur.execute("""SELECT l.matricula_id, date_trunc('month', p.data_pagamento)::date, SUM(c.valor_centavos)
                       FROM fin_conciliacoes_repasse c
                       JOIN fin_repasses_recebidos r ON r.id = c.repasse_id AND r.situacao = 'confirmado'
                       JOIN fin_lancamentos_comissao l ON l.id = c.lancamento_id
                       JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id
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
    """Mês sem caixa conferido, mas com relatório importado: a entrada é a comissão reportada."""
    return d["cob"].get(("repasses_eduit", m_)) not in ("parcial", "completo") and         d["cob"].get(("relatorio_repasse", m_)) in ("parcial", "completo")


def entradas(d, membros, meses_) -> tuple[list, list, bool]:
    """Entrada da Eduit por mês (decisão de 09/12/2026): caixa conferido quando o mês tem repasse marcado;
    senão a comissão reportada no relatório da instituição, como ESTIMATIVA de caixa (premissa: ela paga o
    que reporta, pelo mês do pagamento do aluno); sem nenhum dos dois o mês é lacuna (desconhecido, não zero)."""
    serie, cob, est = [], [], False
    for m_ in meses_:
        c_caixa = d["cob"].get(("repasses_eduit", m_))
        if c_caixa in ("parcial", "completo"):
            serie.append(sum(f["caixa"].get(m_, 0) for f in membros))
            cob.append(c_caixa)
        elif estimado_mes(d, m_):
            serie.append(sum(f["reportada"].get(m_, 0) for f in membros))
            cob.append("parcial")                      # estimativa nunca passa de parcial
            est = True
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
                "permanencia_financeira": mt.permanencia_financeira([None], m0, i, d["corte"]),
                "repasse_caixa_centavos": caixa[i], "entrada_estimada": estimado_mes(d, m_),
                "custo_recorrente_centavos": rec[i],
                "comissao_reportada_centavos": sum(f["reportada"].get(m_, 0) for f in membros),
                "entrada_acumulada_centavos": ent_acum, "contribuicao_acumulada_centavos": con_acum,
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


def _evolucao(cs: list[dict]) -> list[dict]:
    return [{"coorte": c["coorte"], "matriculas": c["matriculas_validas"],
             "custo_aquisicao_centavos": c["custos_centavos"]["aquisicao_total"],
             "cac_midia": c["indicadores"]["cac_midia"].get("valor"), "cac_completo": c["indicadores"]["cac_completo"].get("valor"),
             "comissao_reportada_centavos": c["totais_centavos"]["comissao_reportada"],
             "entrada_centavos": (c["serie"][-1]["entrada_acumulada_centavos"] if c["serie"] else None),
             "contribuicao_centavos": (c["serie"][-1]["contribuicao_acumulada_centavos"] if c["serie"] else None)} for c in cs]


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
                "matriculas_por_coorte": [{"coorte": k, "n": v} for k, v in sorted(
                    _contar(d, "coorte").items())],
                "avisos": _avisos(d)}
    if visao in ("cac", "permanencia", "ltv", "payback"):
        return {**ctx, "coortes": coortes(d), "avisos": _avisos(d)}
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


# ── cache (o gunicorn tem 4 threads: nada de recalcular a cada request) ─────
_CACHE: dict = {}
_LOCK = threading.Lock()
_EM_CURSO: set = set()
TTL = 300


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
