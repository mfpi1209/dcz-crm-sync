"""Etapa 6 — planejamento: premissas a partir do histórico, cenários salvos e metas.

- Premissa sugerida pelo histórico vem com a natureza: `realizado` (fonte com cobertura conferida),
  `estimativa` (derivada de dado parcial ou de aproximação documentada) ou `indisponivel` (sem base:
  o campo fica vazio para preencher à mão, nunca zero).
- Nada de fórmula nova de realizado: os números saem de `painel.indicadores` / `painel.coortes`
  (motor das etapas 1–5); as projeções saem de `simulador`.
"""
from __future__ import annotations

from datetime import date
from decimal import ROUND_HALF_UP, Decimal

from psycopg2.extras import Json

from . import MOTOR_VERSAO
from . import metricas as mt
from . import painel
from . import simulador as sim
from .normaliza import meses_entre, soma_meses
from .repositorio import _dumps, _rows, auditar

D100 = Decimal(100)


def _q(v, casas="0.01"):
    return None if v is None else Decimal(v).quantize(Decimal(casas), rounding=ROUND_HALF_UP)


def _natureza(m: dict) -> str:
    if m.get("valor") is None:
        return "indisponivel"
    return "realizado" if m.get("cobertura") == "validado" else "estimativa"


def _sug(valor, natureza, base, motivo=None):
    return {"valor": None if valor is None else str(valor), "natureza": natureza if valor is not None else "indisponivel",
            "base": base, "motivo": motivo if valor is None else None}


# ── premissas a partir do histórico ────────────────────────────────────────
def sugerir_premissas(cur, de: date, ate: date, corte: date, filtros: dict) -> dict:
    d = painel.carregar(cur, filtros, de, ate, corte)
    d["filtros_ativos"] = any(filtros.get(f) for f in painel.FILTROS)
    membros = list(d["fatos"].values())
    tot = painel.indicadores(d, membros, total=True)
    ind, cus = tot["indicadores"], tot["custos_centavos"]
    n, n_meses = len(membros), meses_entre(de, ate) + 1
    base_txt = f"coortes {de.isoformat()[:7]} a {ate.isoformat()[:7]}, corte {corte.isoformat()}"
    s = {}

    cm = ind["cac_midia"]
    s["cac_midia"] = _sug(cm["valor"], _natureza(cm), "CAC de mídia realizado (" + base_txt + ")", cm["motivo"])
    s["investimento_midia_mensal"] = _sug(
        _q(Decimal(cus["midia"]) / n_meses / D100) if cus["midia"] is not None else None, _natureza(cm),
        f"mídia das coortes ÷ {n_meses} meses", "custo de mídia sem cobertura conferida")
    s["matriculas_mes"] = _sug(_q(Decimal(n) / n_meses) if n else None, "realizado",
                               f"{n} matrículas válidas ÷ {n_meses} meses", "nenhuma matrícula no período")
    fixos = (None if cus["aquisicao_direto"] is None or cus["aquisicao_indireto"] is None
             else cus["aquisicao_direto"] + cus["aquisicao_indireto"])
    s["custos_aquisicao_fixos_mensal"] = _sug(
        _q(Decimal(fixos) / n_meses / D100) if fixos is not None else None, _natureza(ind["cac_completo"]),
        f"custos diretos + indiretos de aquisição ÷ {n_meses} meses", ind["cac_completo"]["motivo"] or "custos sem cobertura")

    # mix por modalidade: participação (contagem), mensalidade e comissão efetiva (estimativas)
    grupos: dict = {}
    for f in membros:
        g = grupos.setdefault(f.get("modalidade") or "não informada", {"n": 0, "recebido": 0, "reportada": 0, "meses": 0})
        g["n"] += 1
        g["recebido"] += f["recebido"]
        g["reportada"] += sum(f["reportada"].values())
        g["meses"] += len([v for v in f["reportada"].values() if v > 0])
    segs = []
    for nome, g in sorted(grupos.items(), key=lambda kv: -kv[1]["n"]):
        segs.append({
            "nome": nome,
            "participacao_pct": _sug(_q(Decimal(g["n"]) * D100 / n), "realizado", f"{g['n']} de {n} matrículas"),
            "mensalidade": _sug(_q(Decimal(g["recebido"]) / g["meses"] / D100) if g["meses"] else None, "estimativa",
                                "pago pelo aluno ÷ meses com comissão (aproximação: inclui rubricas não mensais)",
                                "sem pagamento identificado"),
            "comissao_pct": _sug(_q(Decimal(g["reportada"]) * D100 / g["recebido"]) if g["recebido"] else None, "estimativa",
                                 "comissão reportada ÷ pago pelo aluno", "sem pagamento identificado"),
        })
    s["segmentos"] = segs

    # curva de pagantes observados (razão das somas entre as coortes que atingiram cada mês, com cobertura)
    cs = painel.coortes(d)
    curva, parcial = [], False
    for i in range(36):
        num = den = 0
        for c in cs:
            if i >= len(c["serie"]):
                continue
            m_ = c["serie"][i]["pagantes_por_mes_de_pagamento"]
            if m_["valor"] is None:
                continue
            num += m_["numerador"]
            den += m_["denominador"]
            parcial = parcial or m_["cobertura"] != "validado"
        if not den:
            break
        curva.append({"mes": f"M{i}", "valor": str(_q(Decimal(num) * D100 / den)), "coortes_base": den})
    s["curva_pagantes_pct"] = {
        "valor": [c["valor"] for c in curva] or None, "pontos": curva,
        "natureza": ("indisponivel" if not curva else ("estimativa" if parcial else "realizado")),
        "base": "pagantes observados por mês de pagamento (não é retenção definitiva)",
        "motivo": None if curva else "nenhuma coorte com mês atingido e relatório com cobertura"}
    if len(curva) >= 2:
        razoes = [Decimal(curva[i]["valor"]) / Decimal(curva[i - 1]["valor"]) for i in range(1, len(curva))
                  if Decimal(curva[i - 1]["valor"]) > 0]
        ret = _q(sum(razoes) / len(razoes) * D100) if razoes else None
    else:
        ret = None
    s["retencao_mensal_apos_pct"] = _sug(ret, "estimativa", "média da razão mês a mês da curva observada",
                                         "curva observada com menos de 2 meses")

    meses_pagos = sum(len([v for v in f["reportada"].values() if v > 0]) for f in membros)
    s["custo_recorrente_por_aluno_mes"] = _sug(
        _q(Decimal(cus["recorrente"]) / meses_pagos / D100) if cus["recorrente"] is not None and meses_pagos else None,
        "estimativa", "custos recorrentes rateados ÷ meses pagos das coortes",
        "custos recorrentes sem cobertura ou sem meses pagos")
    s["custos_recorrentes_fixos_mes"] = _sug(None, "indisponivel", "", "sem base histórica separada: informe à mão")

    cur.execute("""SELECT SUM(c.valor_centavos * ((EXTRACT(YEAR FROM r.data_recebimento) - EXTRACT(YEAR FROM p.data_pagamento)) * 12
                                                   + EXTRACT(MONTH FROM r.data_recebimento) - EXTRACT(MONTH FROM p.data_pagamento))),
                          SUM(c.valor_centavos)
                   FROM fin_conciliacoes_repasse c
                   JOIN fin_repasses_recebidos r ON r.id = c.repasse_id AND r.situacao = 'confirmado'
                   JOIN fin_lancamentos_comissao l ON l.id = c.lancamento_id
                   JOIN fin_pagamentos_aluno p ON p.id = l.pagamento_id
                   WHERE c.ativo AND r.data_recebimento <= %s""", (corte,))
    num, den = cur.fetchone()
    s["prazo_repasse_meses"] = _sug(int(_q(Decimal(num) / Decimal(den), "1")) if den else None, "estimativa",
                                    "meses entre o pagamento do aluno e o repasse conciliado (média ponderada pelo valor)",
                                    "nenhum repasse conciliado")
    cur.execute("""SELECT AVG((EXTRACT(YEAR FROM fim_previsto) - EXTRACT(YEAR FROM inicio_aulas)) * 12
                              + EXTRACT(MONTH FROM fim_previsto) - EXTRACT(MONTH FROM inicio_aulas) + 1), COUNT(*)
                   FROM fin_turmas_calendario
                   WHERE vigente AND fim_previsto IS NOT NULL AND chave NOT LIKE 'com-%%' AND chave NOT LIKE 'ciclo-%%'""")
    dur, n_t = cur.fetchone()
    s["duracao_meses"] = _sug(int(_q(dur, "1")) if dur is not None else None, "estimativa",
                              f"média de {n_t} turmas do calendário (início das aulas → fim previsto)",
                              "calendário sem fim previsto")
    realizado = {k: ind[k] for k in ("cac_midia", "cac_completo", "ltv_contribuicao_realizado", "ltv_cac",
                                     "margem_contribuicao", "permanencia_academica_atual")}
    return {"periodo": base_txt, "filtros": filtros, "matriculas_validas": n, "sugestoes": s, "realizado": realizado,
            "motor_versao": MOTOR_VERSAO,
            "avisos": ["Premissa 'realizado' vem de fonte com cobertura conferida; 'estimativa' é aproximação "
                       "documentada; 'indisponível' fica vazia para você informar."]}


# ── cenários ───────────────────────────────────────────────────────────────
def _validar_cenario(d: dict) -> tuple[str, dict, dict | None, dict]:
    nome = (d.get("nome") or "").strip()
    if not nome:
        raise ValueError("Dê um nome ao cenário.")
    premissas, dist = d.get("premissas") or {}, d.get("distribuicao") or None
    r = sim.simular(premissas, dist)          # valida as premissas e guarda o resumo projetado
    return nome, premissas, dist, r["resumo"]


def salvar_cenario(cur, d: dict, usuario: str, cid: int | None = None) -> dict:
    nome, premissas, dist, resumo = _validar_cenario(d)
    desc = (d.get("descricao") or "").strip() or None
    if cid is None:
        cur.execute("""INSERT INTO fin_cenarios (nome, descricao, premissas, distribuicao, resumo, simulador_versao,
                                                 motor_versao, criado_por, atualizado_por)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                    (nome, desc, Json(premissas, dumps=_dumps), Json(dist, dumps=_dumps) if dist else None,
                     Json(resumo, dumps=_dumps), sim.SIM_VERSAO, MOTOR_VERSAO, usuario, usuario))
        cid = cur.fetchone()[0]
        auditar(cur, usuario, "cenario", cid, "criar", None, None, {"nome": nome, "premissas": premissas})
    else:
        antes = obter_cenario(cur, cid)
        cur.execute("""UPDATE fin_cenarios SET nome=%s, descricao=%s, premissas=%s, distribuicao=%s, resumo=%s,
                              simulador_versao=%s, motor_versao=%s, revisao = revisao + 1, atualizado_por=%s, atualizado_em=NOW()
                       WHERE id=%s AND NOT arquivado""",
                    (nome, desc, Json(premissas, dumps=_dumps), Json(dist, dumps=_dumps) if dist else None,
                     Json(resumo, dumps=_dumps), sim.SIM_VERSAO, MOTOR_VERSAO, usuario, cid))
        if not cur.rowcount:
            raise ValueError("Cenário arquivado não pode ser alterado.")
        auditar(cur, usuario, "cenario", cid, "alterar", None, {"premissas": antes["premissas"]}, {"premissas": premissas})
    return obter_cenario(cur, cid)


def obter_cenario(cur, cid: int) -> dict:
    cur.execute("SELECT * FROM fin_cenarios WHERE id = %s", (cid,))
    r = _rows(cur)
    if not r:
        raise ValueError("Cenário não encontrado.")
    return r[0]


def listar_cenarios(cur, arquivados=False) -> list[dict]:
    cur.execute("""SELECT id, nome, descricao, resumo, revisao, arquivado, criado_por, criado_em, atualizado_por, atualizado_em,
                          premissas->>'inicio' AS inicio, premissas->>'horizonte_meses' AS horizonte_meses
                   FROM fin_cenarios WHERE arquivado = %s ORDER BY atualizado_em DESC, id DESC LIMIT 200""", (arquivados,))
    return _rows(cur)


def arquivar_cenario(cur, cid: int, usuario: str, motivo: str | None) -> dict:
    cur.execute("UPDATE fin_cenarios SET arquivado = TRUE, atualizado_por = %s, atualizado_em = NOW() WHERE id = %s AND NOT arquivado",
                (usuario, cid))
    if not cur.rowcount:
        raise ValueError("Cenário não encontrado ou já arquivado.")
    auditar(cur, usuario, "cenario", cid, "arquivar", motivo)
    return {"id": cid, "arquivado": True}


COMPARAR = ("matriculas", "investimento_midia", "comissao", "repasse", "margem_contribuicao", "fluxo_acumulado",
            "exposicao_maxima_caixa", "payback_investimento", "ltv_bruto", "ltv_contribuicao", "cac_midia",
            "cac_completo", "ltv_cac", "payback_unitario", "cac_maximo")


def comparar_cenarios(cur, ids: list[int]) -> dict:
    """Recalcula cada cenário com o simulador atual (o resumo gravado pode ser de versão anterior)."""
    if not 2 <= len(ids) <= 4:
        raise ValueError("Escolha de 2 a 4 cenários para comparar.")
    out = []
    for cid in ids:
        c = obter_cenario(cur, cid)
        r = sim.simular(c["premissas"], c["distribuicao"])
        out.append({"id": cid, "nome": c["nome"], "revisao": c["revisao"], "inicio": r["inicio"],
                    "horizonte_meses": r["horizonte_meses"], "resumo": r["resumo"], "faltam": r["faltam"],
                    "fluxo_acumulado_mensal": [{"competencia": m["competencia"], "valor": m["fluxo_acumulado"]}
                                               for m in r["projecao"]["meses"]]})
    return {"indicadores": list(COMPARAR), "cenarios": out, "natureza": sim.NATUREZA}


# ── metas ──────────────────────────────────────────────────────────────────
# indicador → (onde ler no realizado do motor, unidade, chave no resumo projetado do cenário)
INDICADORES_META = {
    "matriculas_validas": ("matriculas_validas", "quantidade", "matriculas"),
    "investimento_midia": ("custos_centavos.midia", "BRL", "investimento_midia"),
    "cac_midia": ("indicadores.cac_midia", "BRL", "cac_midia"),
    "cac_completo": ("indicadores.cac_completo", "BRL", "cac_completo"),
    "ltv_contribuicao_realizado": ("indicadores.ltv_contribuicao_realizado", "BRL", "ltv_contribuicao"),
    "ltv_cac": ("indicadores.ltv_cac", "razao", "ltv_cac"),
    "margem_contribuicao": ("indicadores.margem_contribuicao", "BRL", None),
    "repasse_caixa": ("totais_centavos.repasse_caixa", "BRL", "repasse"),
    "comissao_reportada": ("totais_centavos.comissao_reportada", "BRL", "comissao"),
    "permanencia_academica_atual": ("indicadores.permanencia_academica_atual", "percentual", None),
}


def salvar_meta(cur, d: dict, usuario: str) -> dict:
    from .normaliza import mes_str
    ind = d.get("indicador")
    if ind not in INDICADORES_META:
        raise ValueError("Indicador de meta inválido.")
    if d.get("sentido") not in ("minimo", "maximo"):
        raise ValueError("Sentido deve ser 'minimo' (pelo menos) ou 'maximo' (no máximo).")
    alvo = sim._num(d.get("valor_alvo"), "valor alvo")
    if alvo is None:
        raise ValueError("Informe o valor alvo.")
    ini, fim = mes_str(d.get("periodo_inicio")), mes_str(d.get("periodo_fim"))
    if not ini or not fim or fim < ini:
        raise ValueError("Período inválido (mês inicial e final, AAAA-MM).")
    nome = (d.get("nome") or "").strip() or ind
    escopo = {k: v for k, v in (d.get("escopo") or {}).items() if k in painel.FILTROS and v}
    cid = d.get("cenario_id") or None
    if cid:
        obter_cenario(cur, int(cid))
    cur.execute("""INSERT INTO fin_metas (nome, indicador, sentido, valor_alvo, periodo_inicio, periodo_fim, escopo, cenario_id,
                                          observacao, criado_por)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                (nome, ind, d["sentido"], alvo, ini, fim, Json(escopo), cid, (d.get("observacao") or "").strip() or None, usuario))
    mid = cur.fetchone()[0]
    auditar(cur, usuario, "meta", mid, "criar", None, None, {**d, "valor_alvo": str(alvo)})
    return {"id": mid}


def desativar_meta(cur, mid: int, usuario: str, motivo: str | None) -> dict:
    cur.execute("UPDATE fin_metas SET ativo = FALSE WHERE id = %s AND ativo", (mid,))
    if not cur.rowcount:
        raise ValueError("Meta não encontrada ou já desativada.")
    auditar(cur, usuario, "meta", mid, "desativar", motivo)
    return {"id": mid}


# totais em centavos herdam a cobertura do indicador do motor que usa a mesma fonte
_COBERTURA_DE = {"custos_centavos.midia": "cac_midia", "totais_centavos.repasse_caixa": "ltv_bruto_realizado",
                 "totais_centavos.comissao_reportada": "receita_reconhecida_por_matricula"}


def _ler(tot: dict, caminho: str):
    """Valor realizado em unidade de exibição + a métrica do motor (para status/motivo)."""
    a, *b = caminho.split(".")
    v = tot[a] if not b else tot[a][b[0]]
    if isinstance(v, dict):
        return v["valor"], v
    if a == "matriculas_validas":
        return Decimal(v), mt.res("matriculas_validas", v, "quantidade")
    ref = tot["indicadores"][_COBERTURA_DE[caminho]]
    cob = ref["cobertura"] if ref.get("valor") is not None else "indisponivel"
    if v is None or cob == "indisponivel":
        return None, mt.res(b[0], None, motivo=ref.get("motivo") or "fonte sem cobertura conferida no período")
    return _q(Decimal(v) / D100), mt.res(b[0], _q(Decimal(v) / D100), "BRL", cobertura=cob)


def acompanhar_metas(cur, corte: date) -> list[dict]:
    cur.execute("""SELECT m.*, c.nome AS cenario_nome FROM fin_metas m LEFT JOIN fin_cenarios c ON c.id = m.cenario_id
                   WHERE m.ativo ORDER BY m.periodo_inicio DESC, m.id""")
    metas = _rows(cur)
    out = []
    for m in metas:
        caminho, unidade, chave_proj = INDICADORES_META[m["indicador"]]
        filtros = m["escopo"] or {}
        d = painel.carregar(cur, filtros, m["periodo_inicio"], m["periodo_fim"], corte)
        d["filtros_ativos"] = any(filtros.get(f) for f in painel.FILTROS)
        tot = painel.indicadores(d, list(d["fatos"].values()), total=True)
        valor, met = _ler(tot, caminho)
        alvo = Decimal(m["valor_alvo"])
        if valor is None:
            situacao = "indisponivel"
        else:
            ok = valor >= alvo if m["sentido"] == "minimo" else valor <= alvo
            situacao = "atingida" if ok else "nao_atingida"
        em_andamento = mt.fim_do_mes(m["periodo_fim"]) > corte
        proj = None
        if m["cenario_id"] and chave_proj:
            c = obter_cenario(cur, m["cenario_id"])
            proj = sim.simular(c["premissas"], c["distribuicao"])["resumo"].get(chave_proj)
        out.append({
            "id": m["id"], "nome": m["nome"], "indicador": m["indicador"], "unidade": unidade, "sentido": m["sentido"],
            "valor_alvo": alvo, "periodo_inicio": m["periodo_inicio"], "periodo_fim": m["periodo_fim"], "escopo": filtros,
            "realizado": {**met, "natureza": "realizado" if met.get("valor") is not None and met.get("cobertura") == "validado"
                          else ("estimativa" if met.get("valor") is not None else "indisponivel")},
            "situacao": situacao, "em_andamento": em_andamento,
            "diferenca": None if valor is None else valor - alvo,
            "projecao": {"cenario_id": m["cenario_id"], "cenario_nome": m["cenario_nome"], "valor": proj,
                         "natureza": sim.NATUREZA} if m["cenario_id"] else None,
            "observacao": m["observacao"],
        })
    return out


# ── exportação ─────────────────────────────────────────────────────────────
def linhas_csv_simulacao(r: dict) -> list[list]:
    """Blocos: resumo, projeção mensal, coorte de referência, cenários e distribuição."""
    L = [["# natureza=projecao", f"simulador={r['simulador_versao']}", f"motor={r['motor_versao']}",
          f"inicio={r['inicio']}", f"horizonte={r['horizonte_meses']}"]]
    if r["faltam"]:
        L.append(["# premissas não informadas", ", ".join(r["faltam"])])
    L += [[], ["RESUMO"], ["indicador", "valor"]] + [[k, v] for k, v in r["resumo"].items()]
    cols = ["competencia", "matriculas", "pagantes", "investimento_midia", "aquisicao_fixos", "comissao", "repasse",
            "custos_recorrentes", "margem_contribuicao", "fluxo_caixa", "fluxo_acumulado"]
    L += [[], ["PROJECAO MENSAL"], cols] + [[m[c] for c in cols] for m in r["projecao"]["meses"]]
    cols_u = ["mes", "pagantes_pct", "comissao", "repasse_caixa", "custo_recorrente", "contribuicao_acumulada_caixa"]
    L += [[], [f"COORTE DE REFERENCIA ({sim.BASE} matriculas)"], cols_u] + [[x[c] for c in cols_u] for x in r["unitario"]["curva"]]
    L += [[], ["CENARIOS"], ["indicador", "conservador", "base", "otimista"]]
    for k in COMPARAR:
        L.append([k] + [r["cenarios"][c]["resumo"].get(k) for c in ("conservador", "base", "otimista")])
    if r.get("distribuicao"):
        cols_d = ["tipo", "nome", "segmento", "participacao_pct", "investimento_mensal", "cac_midia", "matriculas_mes",
                  "ltv_contribuicao", "ltv_cac_midia", "payback_meses", "resultado_sobre_midia_mensal", "motivo"]
        L += [[], ["DISTRIBUICAO"], cols_d] + [[x[c] for c in cols_d] for x in r["distribuicao"]["linhas"]]
    return L


def linhas_csv_comparacao(c: dict) -> list[list]:
    L = [["# natureza=projecao", "comparacao de cenarios"], ["indicador"] + [f"{x['nome']} (rev {x['revisao']})" for x in c["cenarios"]]]
    for k in c["indicadores"]:
        L.append([k] + [x["resumo"].get(k) for x in c["cenarios"]])
    return L
