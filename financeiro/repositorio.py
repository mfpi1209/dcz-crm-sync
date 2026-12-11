"""Acesso ao Postgres do módulo financeiro. Todas as funções recebem um cursor
(transação controlada por quem chama) e não fazem commit."""
from __future__ import annotations

import json
import os
from collections import defaultdict
from datetime import date

from psycopg2.extras import Json, execute_values

from . import MOTOR_VERSAO
from . import importador as imp
from . import metricas as mt
from . import regras as rg
from .normaliza import chave_texto, mes, meses_entre, rotulo_ciclo, soma_meses
from .vinculo import checar_alocacao, sugerir_fifo, vincular

_SQL_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql")


def _ler_sql(nome):
    with open(os.path.join(_SQL_DIR, nome), encoding="utf-8") as f:
        return f.read()


def instalar(cur):
    cur.execute(_ler_sql("financeiro_up.sql"))


def desinstalar(cur):
    cur.execute(_ler_sql("financeiro_down.sql"))


def instalado(cur) -> bool:
    cur.execute("SELECT to_regclass('public.fin_regras_comissao') IS NOT NULL")
    return bool(cur.fetchone()[0])


def _rows(cur):
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def auditar(cur, usuario, entidade, entidade_id, acao, motivo=None, antes=None, depois=None):
    cur.execute(
        "INSERT INTO fin_auditoria (usuario, entidade, entidade_id, acao, motivo, antes, depois) VALUES (%s,%s,%s,%s,%s,%s,%s)",
        (usuario, entidade, None if entidade_id is None else str(entidade_id), acao, motivo,
         Json(antes, dumps=_dumps) if antes is not None else None, Json(depois, dumps=_dumps) if depois is not None else None))


def _dumps(o):
    return json.dumps(o, default=str, ensure_ascii=False)


# ── parâmetros ──────────────────────────────────────────────────────────────
PARAMETROS_PADRAO = {
    "atribuicao_janela_dias": None,          # não definida → atribuição marcada como parcial
    "titulo_formato_validado": False,        # '26203/06' = ciclo 2026/2 parcela 3 de 6? (hipótese)
    "repasse_aloca_em": "reportada",         # o que a Eduit recebe é o Valor Comissão do relatório (08/12/2026)
    # Fora da base (08/12/2026): acordos a que a Eduit não tem direito e isenções da própria instituição.
    "categorias_fora_da_base": ["Sem Repasse"],
    # Instituição de que a Eduit não recebe nada, mesmo com comissão no relatório (09/12/2026):
    # 140 = Cruzeiro do Sul - Cursos Livres EAD. O pagamento fica registrado; não gera comissão nem pendência.
    "instituicoes_fora_da_base": ["140"],
    # Rubrica/ciclo com valor ainda a definir: vira pendência, sem comissão apurada (08/12/2026).
    # O ciclo vem do nº do título ('27101/06' → 2027/1).
    "aguardando_definicao": [{"rubrica": "MATRICULA", "ciclo": "2027/1"}],
}


def _fora_da_base(par) -> set:
    return {chave_texto(c) for c in par.get("categorias_fora_da_base") or []}


def _inst_fora(par) -> set:
    return {str(c).strip() for c in par.get("instituicoes_fora_da_base") or []}


def retirar_instituicoes_fora(cur, usuario) -> int:
    """Lotes já publicados: comissão (reportada e apurada) de instituição fora da base deixa de valer
    (vigente = FALSE, nada é apagado) e as pendências abertas desses pagamentos são fechadas."""
    inst = sorted(_inst_fora(parametros(cur)))
    if not inst:
        return 0
    cur.execute("""UPDATE fin_lancamentos_comissao l SET vigente = FALSE FROM fin_pagamentos_aluno p
                   WHERE l.pagamento_id = p.id AND l.vigente AND p.instituicao_codigo = ANY(%s)""", (inst,))
    n = cur.rowcount
    cur.execute("""UPDATE fin_pendencias f SET status = 'resolvida', resolvido_por = %s, resolvido_em = NOW(),
                   resolucao = 'instituição fora da base (Eduit não recebe)'
                   FROM fin_pagamentos_aluno p WHERE f.status = 'aberta' AND f.entidade = 'pagamento'
                     AND f.entidade_id = p.id::text AND p.instituicao_codigo = ANY(%s)""", (usuario, inst))
    if n or cur.rowcount:
        auditar(cur, usuario, "comissoes", None, "instituicao_fora_da_base", None, None,
                {"instituicoes": inst, "lancamentos_retirados": n, "pendencias_fechadas": cur.rowcount})
    return n


def _aguardando(par, rubrica, titulo) -> bool:
    dica = imp.dica_titulo(titulo)
    for a in par.get("aguardando_definicao") or []:
        if chave_texto(a.get("rubrica")) == chave_texto(rubrica) and (
                not a.get("ciclo") or (dica and dica["ciclo"] == a["ciclo"])):
            return True
    return False


def parametros(cur) -> dict:
    cur.execute("SELECT chave, valor FROM fin_parametros")
    out = dict(PARAMETROS_PADRAO)
    out.update({k: v for k, v in cur.fetchall()})
    return out


def salvar_parametro(cur, chave, valor, usuario, motivo):
    if chave not in PARAMETROS_PADRAO:
        raise ValueError("parâmetro desconhecido")
    antes = parametros(cur).get(chave)
    cur.execute("""INSERT INTO fin_parametros (chave, valor, atualizado_por) VALUES (%s, %s, %s)
                   ON CONFLICT (chave) DO UPDATE SET valor = EXCLUDED.valor, atualizado_por = EXCLUDED.atualizado_por,
                   atualizado_em = NOW()""", (chave, Json(valor), usuario))
    auditar(cur, usuario, "parametro", chave, "alterar", motivo, {"valor": antes}, {"valor": valor})


# ── calendário (revisões) ───────────────────────────────────────────────────
def listar_turmas(cur, historico=False):
    cur.execute("SELECT * FROM fin_turmas_calendario " + ("" if historico else "WHERE vigente ")
                + "ORDER BY inicio_aulas DESC, chave, revisao DESC")
    return _rows(cur)


NIVEIS_SQL = "m.nivel ILIKE '%%gradua%%'"     # Graduação e Pós-Graduação
PREFIXO_COMERCIAL = "com-"


def vincular_turmas_comerciais(cur) -> int:
    """Turma da matrícula = turma do Dashboard Comercial (10/12/2026): a de `turmas_comercial` cuja janela
    (início → fim da entrada) contém a data de confirmação, preferindo o mesmo nível; sem turma do nível,
    vale a de outro nível na mesma data (mesma regra de `_resolve_turma` do comercial).
    Só graduação e pós. Vínculo manual (chave que não é 'com-') nunca é tocado."""
    cur.execute(f"""WITH alvo AS (
                        SELECT m.id, (SELECT t.chave FROM fin_turmas_calendario t
                                      WHERE t.vigente AND t.chave LIKE 'com-%%'
                                        AND m.data_confirmacao BETWEEN t.inicio_aulas AND t.fim_previsto
                                      ORDER BY (t.nivel = m.nivel) DESC, t.inicio_aulas, t.chave LIMIT 1) AS chave
                        FROM fin_matriculas m
                        WHERE {NIVEIS_SQL}
                          AND (m.turma_chave IS NULL OR m.turma_chave LIKE 'com-%%' OR m.turma_chave LIKE 'ciclo-%%'))
                    UPDATE fin_matriculas m SET turma_chave = alvo.chave, atualizado_em = NOW()
                    FROM alvo WHERE alvo.id = m.id AND m.turma_chave IS DISTINCT FROM alvo.chave""")
    return cur.rowcount


def sincronizar_turmas_comerciais(cur, usuario) -> dict:
    """Espelha `turmas_comercial` + `ciclos_comercial` (cadastro do Dashboard Comercial) no calendário.
    Mudou nome, nível ou datas: nova revisão (a 1ª competência e a periodicidade informadas no Financeiro
    são mantidas). Turma apagada no comercial deixa de ser vigente. Depois religa as matrículas."""
    cur.execute("SELECT to_regclass('turmas_comercial') IS NOT NULL, to_regclass('ciclos_comercial') IS NOT NULL")
    tem_t, tem_c = cur.fetchone()
    if not tem_t:
        return {"aviso": "turmas_comercial não existe neste banco", "turmas": 0, "matriculas_vinculadas": 0}
    ciclo = "c.nome" if tem_c else "NULL"
    junta = "LEFT JOIN ciclos_comercial c ON c.id = t.ciclo_id" if tem_c else ""
    cur.execute(f"SELECT t.id, t.nome, t.nivel, {ciclo}, t.dt_inicio, t.dt_fim FROM turmas_comercial t {junta}")
    origem = cur.fetchall()
    cur.execute("SELECT * FROM fin_turmas_calendario WHERE vigente AND chave LIKE 'com-%%' FOR UPDATE")
    atuais = {r["chave"]: r for r in _rows(cur)}
    criadas = revisadas = 0
    vistas = set()
    for tid, nome, nivel, ciclo_nome, ini, fim in origem:
        if not ini or not fim:
            continue
        ini, fim = min(ini, fim), max(ini, fim)
        chave = f"{PREFIXO_COMERCIAL}{tid}"
        vistas.add(chave)
        codigo = f"{rotulo_ciclo(ciclo_nome)} · {nome}" if ciclo_nome else nome
        ant = atuais.get(chave)
        if ant and (ant["codigo_turma"], ant["nivel"], ant["inicio_aulas"], ant["fim_previsto"]) == (codigo, nivel, ini, fim):
            continue
        if ant:
            cur.execute("UPDATE fin_turmas_calendario SET vigente = FALSE WHERE id = %s", (ant["id"],))
        cur.execute("""INSERT INTO fin_turmas_calendario (chave, revisao, nivel, modalidade, codigo_turma, inicio_aulas,
                       fim_previsto, primeira_competencia, primeiro_pagamento, periodicidade, criado_por, motivo)
                       VALUES (%s,%s,%s,'todos',%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                    (chave, (ant["revisao"] + 1) if ant else 1, nivel, codigo, ini, fim,
                     ant["primeira_competencia"] if ant else None, ant.get("primeiro_pagamento") if ant else None,
                     ant["periodicidade"] if ant else "mensal",
                     usuario, "turma do Dashboard Comercial"))
        nova = _rows(cur)[0]
        auditar(cur, usuario, "turma", chave, "revisar" if ant else "criar", "turma do Dashboard Comercial", ant, nova)
        if ant:
            revisadas += 1
        else:
            criadas += 1
    removidas = 0
    for chave, ant in atuais.items():
        if chave not in vistas:
            cur.execute("UPDATE fin_turmas_calendario SET vigente = FALSE WHERE id = %s", (ant["id"],))
            auditar(cur, usuario, "turma", chave, "remover", "apagada no Dashboard Comercial", ant, None)
            removidas += 1
    # O cadastro por ciclo (PR #269) foi substituído pelas turmas do comercial no mesmo dia: deixa de valer.
    cur.execute("SELECT * FROM fin_turmas_calendario WHERE vigente AND chave LIKE 'ciclo-%%' FOR UPDATE")
    for ant in _rows(cur):
        cur.execute("UPDATE fin_turmas_calendario SET vigente = FALSE WHERE id = %s", (ant["id"],))
        auditar(cur, usuario, "turma", ant["chave"], "remover", "substituída pelas turmas do Dashboard Comercial", ant, None)
        removidas += 1
    n = vincular_turmas_comerciais(cur)
    return {"turmas": len(vistas), "criadas": criadas, "revisadas": revisadas, "removidas": removidas,
            "matriculas_vinculadas": n}


def salvar_turma(cur, d: dict, usuario, motivo):
    """Nova turma ou nova revisão (a anterior é preservada, não vigente). Retorna (nova, impacto).
    Revisão pode mandar só o que muda (ex.: 1ª competência de uma turma do comercial): o resto vem da vigente."""
    chave = d.get("chave")
    if chave:
        cur.execute("SELECT * FROM fin_turmas_calendario WHERE chave = %s AND vigente", (chave,))
        base = _rows(cur)
        if base:
            d = {**base[0], **{k: v for k, v in d.items() if v not in (None, "")}}
    if d.get("primeiro_pagamento"):
        # a data do 1º pagamento define a 1ª competência (mês da parcela 1)
        d = {**d, "primeira_competencia": mes(d["primeiro_pagamento"])}
    chave = chave or f"{d.get('instituicao_codigo') or 'x'}-{d['nivel']}-{d['modalidade']}-{d['codigo_turma']}".lower()
    cur.execute("SELECT * FROM fin_turmas_calendario WHERE chave = %s AND vigente FOR UPDATE", (chave,))
    ant = _rows(cur)
    ant = ant[0] if ant else None
    if ant and not motivo:
        raise ValueError("Alteração de turma exige motivo.")
    if ant:
        cur.execute("UPDATE fin_turmas_calendario SET vigente = FALSE WHERE id = %s", (ant["id"],))
    cur.execute("""INSERT INTO fin_turmas_calendario (chave, revisao, instituicao_codigo, nivel, modalidade, curso, polo,
                   codigo_turma, inicio_aulas, fim_previsto, primeira_competencia, primeiro_pagamento, periodicidade,
                   criado_por, motivo)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (chave, (ant["revisao"] + 1) if ant else 1, d.get("instituicao_codigo") or None, d["nivel"], d["modalidade"],
                 d.get("curso") or None, d.get("polo") or None, d["codigo_turma"], d["inicio_aulas"], d.get("fim_previsto") or None,
                 mes(d.get("primeira_competencia")) if d.get("primeira_competencia") else None,
                 d.get("primeiro_pagamento") or None, d.get("periodicidade") or "mensal", usuario, motivo))
    nova = _rows(cur)[0]
    cur.execute("SELECT COUNT(*) FROM fin_matriculas WHERE turma_chave = %s", (chave,))
    impacto = {"matriculas_vinculadas": cur.fetchone()[0], "requer_reprocessamento": bool(ant)}
    auditar(cur, usuario, "turma", chave, "revisar" if ant else "criar", motivo, ant, nova)
    return nova, impacto


def vincular_turma(cur, matricula_ids: list[int], turma_chave: str | None, usuario, motivo):
    """Decisão manual: matrículas → turma do calendário."""
    if turma_chave:
        cur.execute("SELECT 1 FROM fin_turmas_calendario WHERE chave = %s AND vigente", (turma_chave,))
        if not cur.fetchone():
            raise ValueError("Turma não encontrada.")
    cur.execute("UPDATE fin_matriculas SET turma_chave = %s, atualizado_em = NOW() WHERE id = ANY(%s)",
                (turma_chave, matricula_ids))
    auditar(cur, usuario, "matricula", ",".join(map(str, matricula_ids))[:500], "vincular_turma", motivo, None,
            {"turma_chave": turma_chave})
    return cur.rowcount


# ── regras de comissão ─────────────────────────────────────────────────────
def listar_regras(cur, historico=False):
    cur.execute("SELECT * FROM fin_regras_comissao " + ("" if historico else "WHERE status <> 'arquivada' ")
                + "ORDER BY chave, revisao DESC")
    return _rows(cur)


def regras_publicadas(cur):
    cur.execute("SELECT * FROM fin_regras_comissao WHERE status = 'publicada'")
    return _rows(cur)


def salvar_regra(cur, d: dict, usuario, motivo):
    """Sempre cria rascunho (nova chave ou nova revisão). Publicar é outro passo."""
    chave = (d.get("chave") or "").strip() or chave_texto(d["nome"]).lower().replace(" ", "-")[:60]
    cur.execute("SELECT COALESCE(MAX(revisao), 0) FROM fin_regras_comissao WHERE chave = %s", (chave,))
    rev = cur.fetchone()[0] + 1
    escopo = {k: v for k, v in (d.get("escopo") or {}).items() if k in rg.DIMENSOES and str(v or "").strip()}
    cur.execute("""INSERT INTO fin_regras_comissao (chave, revisao, nome, escopo, rubricas, base_calculo, percentual,
                   vigencia_inicio, vigencia_fim, prioridade, excecao, criterio_temporal, criado_por, motivo,
                   vigencia_desde_sempre)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (chave, rev, d["nome"], Json(escopo), [str(r).strip().upper() for r in d.get("rubricas") or [] if str(r).strip()],
                 d.get("base_calculo") or "valor_recebido", d["percentual"], d.get("vigencia_inicio") or None,
                 d.get("vigencia_fim") or None, int(d.get("prioridade") or 0), bool(d.get("excecao")),
                 d.get("criterio_temporal") or "pagamento", usuario, motivo,
                 bool(d.get("vigencia_desde_sempre")) and not d.get("vigencia_inicio")))
    nova = _rows(cur)[0]
    auditar(cur, usuario, "regra", chave, "rascunho", motivo, None, nova)
    return nova


def _pagamentos_para_regra(cur, limite=None):
    par = parametros(cur)
    fora = _fora_da_base(par)
    cur.execute("""SELECT p.id, p.valor_recebido_centavos, p.rubrica, p.data_pagamento, p.competencia, p.instituicao_codigo,
                          p.categoria_comissao, c.titulo, m.nivel, m.modalidade, m.curso, m.polo, l.valor_centavos AS apurada_atual
                   FROM fin_pagamentos_aluno p
                   LEFT JOIN fin_cobrancas c ON c.id = p.cobranca_id
                   LEFT JOIN fin_matriculas m ON m.id = p.matricula_id
                   LEFT JOIN fin_lancamentos_comissao l ON l.pagamento_id = p.id AND l.tipo = 'apurada' AND l.vigente
                   WHERE p.natureza = 'pagamento' AND p.substituido_por IS NULL""" + (f" LIMIT {int(limite)}" if limite else ""))
    inst = _inst_fora(par)
    return [r for r in _rows(cur) if chave_texto(r["categoria_comissao"]) not in fora
            and str(r["instituicao_codigo"] or "").strip() not in inst
            and not _aguardando(par, r["rubrica"], r["titulo"])]


def simular_regra(cur, regra_id):
    """Prévia do impacto de publicar a regra (nada é gravado)."""
    cur.execute("SELECT * FROM fin_regras_comissao WHERE id = %s", (regra_id,))
    r = _rows(cur)
    if not r:
        raise ValueError("Regra não encontrada.")
    nova = {**r[0], "status": "publicada"}
    outras = [x for x in regras_publicadas(cur) if x["chave"] != nova["chave"]]
    erros = rg.validar_publicacao(nova, outras)
    antes = depois = 0
    afetados = mudam = pend = 0
    for p in _pagamentos_para_regra(cur):
        ctx = {**p, "data_pagamento": p["data_pagamento"]}
        res = rg.resolver(outras + [nova], ctx)
        v = rg.calcular(p["valor_recebido_centavos"], res.regra["percentual"]) if res.regra else None
        if res.regra and res.regra["id"] == nova["id"]:
            afetados += 1
        if v is None:
            pend += 1
        if v != p["apurada_atual"]:
            mudam += 1
        antes += p["apurada_atual"] or 0
        depois += v or 0
    return {"erros": erros, "pagamentos_afetados": afetados, "lancamentos_que_mudam": mudam,
            "ficam_sem_regra": pend, "apurado_atual_centavos": antes, "apurado_simulado_centavos": depois}


def publicar_regra(cur, regra_id, usuario, motivo):
    cur.execute("SELECT * FROM fin_regras_comissao WHERE id = %s FOR UPDATE", (regra_id,))
    r = _rows(cur)
    if not r:
        raise ValueError("Regra não encontrada.")
    r = r[0]
    if r["status"] != "rascunho":
        raise ValueError("Só rascunho pode ser publicado.")
    erros = rg.validar_publicacao({**r, "status": "publicada"}, [x for x in regras_publicadas(cur) if x["chave"] != r["chave"]])
    if erros:
        raise ValueError(" ".join(erros))
    cur.execute("UPDATE fin_regras_comissao SET status = 'arquivada' WHERE chave = %s AND status = 'publicada'", (r["chave"],))
    cur.execute("""UPDATE fin_regras_comissao SET status = 'publicada', publicado_por = %s, publicado_em = NOW()
                   WHERE id = %s""", (usuario, regra_id))
    auditar(cur, usuario, "regra", r["chave"], "publicar", motivo, None, {"id": regra_id, "revisao": r["revisao"]})


def arquivar_regra(cur, regra_id, usuario, motivo):
    cur.execute("UPDATE fin_regras_comissao SET status = 'arquivada' WHERE id = %s RETURNING chave", (regra_id,))
    row = cur.fetchone()
    if not row:
        raise ValueError("Regra não encontrada.")
    auditar(cur, usuario, "regra", row[0], "arquivar", motivo, None, {"id": regra_id})


def reprocessar_comissoes(cur, usuario, motivo):
    """Recalcula a comissão apurada com as regras publicadas. A versão anterior fica (vigente = FALSE)."""
    retirados = retirar_instituicoes_fora(cur, usuario)
    regras = regras_publicadas(cur)
    novas, pend, mudou, trocar = [], [], 0, []
    for p in _pagamentos_para_regra(cur):
        res = rg.resolver(regras, p)
        v = rg.calcular(p["valor_recebido_centavos"], res.regra["percentual"]) if res.regra else None
        if v == p["apurada_atual"]:
            continue
        mudou += 1
        trocar.append(p["id"])
        if res.regra:
            novas.append((p["id"], "apurada", v, res.regra["percentual"], res.regra["id"], p["competencia"], p["data_pagamento"],
                          "motor", MOTOR_VERSAO))
        else:
            pend.append((res.motivo if res.motivo != "conflito" else "conflito_regra", "pagamento", str(p["id"]), None,
                         Json({"candidatos": res.candidatos})))
    if trocar:
        cur.execute("UPDATE fin_lancamentos_comissao SET vigente = FALSE WHERE pagamento_id = ANY(%s) AND tipo = 'apurada' AND vigente",
                    (trocar,))
    if novas:
        execute_values(cur, """INSERT INTO fin_lancamentos_comissao (pagamento_id, tipo, valor_centavos, percentual, regra_id,
                       competencia, data_referencia, fonte, calculo_versao) VALUES %s""", novas)
        cur.execute("""UPDATE fin_lancamentos_comissao l SET matricula_id = p.matricula_id FROM fin_pagamentos_aluno p
                       WHERE l.pagamento_id = p.id AND l.matricula_id IS NULL AND l.vigente""")
    _pendencias(cur, pend)
    auditar(cur, usuario, "comissoes", None, "reprocessar", motivo, None,
            {"alterados": mudou, "pendencias": len(pend), "retirados_fora_da_base": retirados})
    return {"alterados": mudou, "pendencias": len(pend), "retirados_fora_da_base": retirados}


# ── custos ──────────────────────────────────────────────────────────────────
def listar_custos(cur, competencia=None):
    if competencia:
        cur.execute("SELECT * FROM fin_custos WHERE ativo AND competencia = %s ORDER BY competencia DESC, id DESC", (competencia,))
    else:
        cur.execute("SELECT * FROM fin_custos WHERE ativo ORDER BY competencia DESC, id DESC LIMIT 1000")
    return _rows(cur)


def criar_custo(cur, d, usuario):
    cur.execute("""INSERT INTO fin_custos (data, competencia, classe, natureza, canal, campanha, campanha_id, valor_centavos,
                   fonte, id_externo, rateio_metodo, escopo, descricao, criado_por)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (d.get("data") or None, mes(d["competencia"]), d["classe"], d["natureza"], d.get("canal") or None,
                 d.get("campanha") or None, d.get("campanha_id") or None, int(d["valor_centavos"]), d.get("fonte") or "manual",
                 d.get("id_externo") or None, d.get("rateio_metodo") or "nenhum", Json(d.get("escopo") or {}),
                 d.get("descricao") or None, usuario))
    c = _rows(cur)[0]
    auditar(cur, usuario, "custo", c["id"], "criar", d.get("motivo"), None, c)
    return c


MIDIA_MES = {"google": "midia_google", "meta": "midia_meta", "outros": "midia_outros"}


def lancar_midia_mes(cur, competencia, valores: dict, usuario) -> dict:
    """Gasto de mídia do mês lançado à mão (decisão de 09/12/2026): um valor por plataforma, total do mês.

    Relançar o mesmo mês substitui o lançamento anterior (o antigo fica inativo, nada é apagado).
    Plataforma em branco = não informada (não vira zero). Como o valor é o total do mês, a cobertura
    `custos_midia` do mês é marcada como completa, com o registro de quem lançou.
    """
    informados = {k: v for k, v in valores.items() if k in MIDIA_MES and v is not None}
    if not informados:
        raise ValueError("Informe o gasto de ao menos uma plataforma.")
    if any(v < 0 for v in informados.values()):
        raise ValueError("Valor inválido.")
    comp = mes(competencia)
    cur.execute("""UPDATE fin_custos SET ativo = FALSE WHERE ativo AND fonte = 'midia_mensal' AND competencia = %s
                   AND classe = ANY(%s) RETURNING id""", (comp, [MIDIA_MES[k] for k in informados]))
    substituidos = [r[0] for r in cur.fetchall()]
    criados = []
    for plat, v in informados.items():
        criados.append(criar_custo(cur, {"competencia": comp, "classe": MIDIA_MES[plat], "natureza": "aquisicao_direto",
                                         "canal": None if plat == "outros" else plat, "valor_centavos": v,
                                         "fonte": "midia_mensal", "rateio_metodo": "nenhum",
                                         "descricao": "gasto do mês lançado à mão"}, usuario))
    cur.execute("""SELECT DISTINCT classe FROM fin_custos WHERE ativo AND fonte = 'midia_mensal' AND competencia = %s""", (comp,))
    no_mes = {r[0] for r in cur.fetchall()}
    faltam = [k for k in ("google", "meta") if MIDIA_MES[k] not in no_mes]
    nomes = ", ".join(sorted(informados))
    # homologação 09/12/2026: só Google lançado não pode zerar o Meta. Completo exige as duas plataformas pagas;
    # "outros" em branco = não houve outra mídia no mês.
    marcar_cobertura(cur, "custos_midia", comp, "parcial" if faltam else "completo", usuario,
                     f"gasto do mês lançado à mão ({nomes})" + (f"; falta: {', '.join(faltam)}" if faltam else ""))
    return {"competencia": comp.isoformat(), "criados": len(criados), "substituidos": len(substituidos), "faltam": faltam}


def desativar_custo(cur, custo_id, usuario, motivo):
    cur.execute("UPDATE fin_custos SET ativo = FALSE WHERE id = %s AND ativo RETURNING id", (custo_id,))
    if not cur.fetchone():
        raise ValueError("Custo não encontrado.")
    auditar(cur, usuario, "custo", custo_id, "desativar", motivo)


def editar_custo(cur, custo_id, valor_centavos_, competencia, usuario, motivo):
    """Corrige valor e/ou competência de um custo (decisão de 10/12/2026).

    Nada é sobrescrito: o custo antigo fica inativo e entra um novo com a correção, com auditoria antes/depois.
    Gasto de mídia do mês (fonte midia_mensal) só corrige o valor; o mês dele se troca relançando o mês.
    """
    cur.execute("SELECT * FROM fin_custos WHERE id = %s AND ativo FOR UPDATE", (custo_id,))
    antigo = _rows(cur)
    if not antigo:
        raise ValueError("Custo não encontrado.")
    antigo = antigo[0]
    if valor_centavos_ is None or valor_centavos_ < 0:
        raise ValueError("Valor inválido.")
    comp = mes(competencia) if competencia else antigo["competencia"]
    if antigo["fonte"] == "midia_mensal" and comp != antigo["competencia"]:
        raise ValueError("Gasto de mídia do mês não muda de mês: lance o mês certo no Gasto de mídia do mês.")
    if valor_centavos_ == antigo["valor_centavos"] and comp == antigo["competencia"]:
        raise ValueError("Nada mudou.")
    cur.execute("UPDATE fin_custos SET ativo = FALSE WHERE id = %s", (custo_id,))
    campos = ("data", "classe", "natureza", "canal", "campanha", "campanha_id", "fonte", "rateio_metodo", "descricao")
    cur.execute("""INSERT INTO fin_custos (competencia, valor_centavos, escopo, id_externo, criado_por, """ + ", ".join(campos) + """)
                   VALUES (%s, %s, %s, %s, %s, """ + ", ".join(["%s"] * len(campos)) + """) RETURNING *""",
                (comp, valor_centavos_, Json(antigo["escopo"] or {}), antigo["id_externo"], usuario, *[antigo[c] for c in campos]))
    novo = _rows(cur)[0]
    auditar(cur, usuario, "custo", custo_id, "editar", motivo,
            {"valor_centavos": antigo["valor_centavos"], "competencia": antigo["competencia"]},
            {"novo_id": novo["id"], "valor_centavos": novo["valor_centavos"], "competencia": novo["competencia"]})
    return novo


# ── matrículas e atribuição (reuso das tabelas do painel) ──────────────────
_EVENTO_SITUACAO = """CASE
    WHEN upper(b.situacao) LIKE 'EM CURSO%%' THEN 'ativa'
    WHEN upper(b.situacao) LIKE 'TRANC%%' THEN 'trancada'
    WHEN upper(b.situacao) LIKE 'TRANSF%%' THEN 'transferida'
    WHEN upper(b.situacao) LIKE 'CANCEL%%' OR upper(b.situacao) LIKE 'DESIST%%' THEN 'cancelada'
    WHEN upper(b.situacao) LIKE 'FORMAD%%' OR upper(b.situacao) LIKE 'CONCLU%%' THEN 'concluida'
    ELSE 'outro' END"""


def sincronizar_matriculas(cur, usuario):
    """Matrículas confirmadas = bwipo_painel_base (SIAA). Modalidade vem do upload de recebimentos.

    RGM sumido do relatório (sumiu=TRUE) vira 'transferida' (saída), a mesma regra do painel (decisão de 08/12/2026).
    """
    cur.execute("SELECT to_regclass('public.bwipo_painel_base') IS NOT NULL")
    if not cur.fetchone()[0]:
        return {"inseridas": 0, "atualizadas": 0, "aviso": "bwipo_painel_base não existe neste banco"}
    mod = """(SELECT NULLIF(TRIM(r.modalidade), '') FROM comercial_recebimentos r
              WHERE r.rgm = b.rgm AND COALESCE(TRIM(r.modalidade), '') <> '' ORDER BY r.id DESC LIMIT 1)"""
    cur.execute("SELECT to_regclass('public.comercial_recebimentos') IS NOT NULL")
    if not cur.fetchone()[0]:
        mod = "NULL"
    cur.execute(f"""INSERT INTO fin_matriculas (rgm, data_confirmacao, nivel, polo, ciclo, turma_codigo, situacao, modalidade, fonte)
                    SELECT b.rgm, b.data_matricula, NULLIF(b.nivel, ''), NULLIF(b.polo, ''), NULLIF(b.ciclo, ''),
                           NULLIF(b.turma, ''), NULLIF(b.situacao, ''), {mod}, 'bwipo_painel_base'
                    FROM bwipo_painel_base b
                    WHERE b.rgm ~ '^[0-9]+$' AND NOT EXISTS (SELECT 1 FROM fin_matriculas m WHERE m.rgm = b.rgm)""")
    ins = cur.rowcount
    cur.execute(f"""UPDATE fin_matriculas m SET data_confirmacao = b.data_matricula, nivel = NULLIF(b.nivel, ''),
                    polo = NULLIF(b.polo, ''), ciclo = NULLIF(b.ciclo, ''), turma_codigo = NULLIF(b.turma, ''),
                    situacao = NULLIF(b.situacao, ''), modalidade = COALESCE({mod}, m.modalidade), atualizado_em = NOW()
                    FROM bwipo_painel_base b
                    WHERE m.rgm = b.rgm AND m.fonte = 'bwipo_painel_base'
                      AND (m.data_confirmacao, m.situacao, m.polo, m.nivel) IS DISTINCT FROM
                          (b.data_matricula, NULLIF(b.situacao, ''), NULLIF(b.polo, ''), NULLIF(b.nivel, ''))""")
    upd = cur.rowcount
    # Homologação 09/12/2026: a situação é uma FOTO da data do sync (o SIAA não informa quando o aluno saiu).
    # Data de corte anterior ao primeiro sync = situação desconhecida (indisponível), nunca "ativo": datar o
    # 'ativa' na matrícula faria quem saiu em outubro aparecer ativo em outubro. Cada sync registra a mudança
    # na data em que a detecta, e o histórico se forma a partir daí.
    cur.execute(f"""INSERT INTO fin_eventos_academicos (matricula_id, tipo, data_vigencia, fonte)
                    SELECT m.id, CASE WHEN b.sumiu THEN 'transferida' ELSE {_EVENTO_SITUACAO} END, b.built_at::date, 'bwipo_painel_base'
                    FROM fin_matriculas m JOIN bwipo_painel_base b ON b.rgm = m.rgm
                    WHERE CASE WHEN b.sumiu THEN 'transferida' ELSE {_EVENTO_SITUACAO} END IS DISTINCT FROM (
                        SELECT e.tipo FROM fin_eventos_academicos e WHERE e.matricula_id = m.id AND e.fonte = 'bwipo_painel_base'
                        ORDER BY e.data_vigencia DESC, e.id DESC LIMIT 1)
                    ON CONFLICT DO NOTHING""")
    ev = cur.rowcount
    rev = revincular_pagamentos(cur, usuario)
    cursos = preencher_cursos(cur)
    turmas_com = sincronizar_turmas_comerciais(cur, usuario)
    out = {"inseridas": ins, "atualizadas": upd, "eventos": ev, "pagamentos_religados": rev["religados"],
           "cursos_preenchidos": cursos, "turmas_comerciais": turmas_com}
    auditar(cur, usuario, "matriculas", None, "sincronizar", None, None, out)
    return out


def preencher_cursos(cur) -> int:
    """O painel não traz o curso; o relatório de repasse traz. Só preenche quando está vazio."""
    cur.execute("""UPDATE fin_matriculas m SET curso = x.curso, atualizado_em = NOW()
                   FROM (SELECT DISTINCT ON (p.matricula_id) p.matricula_id, li.normalizado->>'curso' AS curso
                         FROM fin_pagamentos_aluno p JOIN fin_linhas_importadas li ON li.id = p.linha_id
                         WHERE p.matricula_id IS NOT NULL AND COALESCE(li.normalizado->>'curso', '') <> ''
                         ORDER BY p.matricula_id, p.id DESC) x
                   WHERE m.id = x.matricula_id AND m.curso IS NULL""")
    return cur.rowcount


def revincular_pagamentos(cur, usuario) -> dict:
    """Pagamento importado antes da matrícula existir: tenta o vínculo de novo (mesma regra da importação)
    e fecha a pendência 'sem_matricula' de quem passou a ter matrícula única."""
    cur.execute("SELECT id, instituicao_codigo, rgm FROM fin_pagamentos_aluno WHERE matricula_id IS NULL AND rgm IS NOT NULL")
    orfaos = cur.fetchall()
    if not orfaos:
        return {"religados": 0, "ambiguos": 0}
    cur.execute("SELECT id, instituicao_codigo, rgm FROM fin_matriculas WHERE rgm = ANY(%s)", (list({o[2] for o in orfaos}),))
    por_rgm = defaultdict(list)
    for mid, inst, rgm in cur.fetchall():
        por_rgm[rgm].append({"id": mid, "instituicao_codigo": inst})
    ligar, amb = [], []
    for pid, inst, rgm in orfaos:
        mid, vinc, cands = vincular(inst, rgm, por_rgm.get(rgm, []))
        if mid:
            ligar.append((pid, mid, vinc))
        elif vinc == "ambiguo":
            amb.append(("ambiguidade_matricula", "pagamento", str(pid), None, Json({"rgm": rgm, "candidatos": cands})))
    if ligar:
        execute_values(cur, """UPDATE fin_pagamentos_aluno p SET matricula_id = v.mid, vinculo = v.vinc
                       FROM (VALUES %s) AS v(pid, mid, vinc) WHERE p.id = v.pid""", ligar,
                       template="(%s::bigint, %s::bigint, %s)", page_size=2000)
        ids = [x[0] for x in ligar]
        cur.execute("""UPDATE fin_lancamentos_comissao l SET matricula_id = p.matricula_id FROM fin_pagamentos_aluno p
                       WHERE l.pagamento_id = p.id AND l.matricula_id IS NULL AND p.id = ANY(%s)""", (ids,))
        cur.execute("""UPDATE fin_cobrancas c SET matricula_id = p.matricula_id FROM fin_pagamentos_aluno p
                       WHERE p.cobranca_id = c.id AND c.matricula_id IS NULL AND p.id = ANY(%s)""", (ids,))
        cur.execute("""UPDATE fin_pendencias SET status = 'resolvida', resolvido_por = %s, resolvido_em = NOW(),
                       resolucao = 'vínculo automático após sincronizar matrículas'
                       WHERE status = 'aberta' AND tipo = 'sem_matricula' AND entidade = 'pagamento'
                         AND entidade_id = ANY(%s)""", (usuario, [str(i) for i in ids]))
    _pendencias(cur, amb)
    return {"religados": len(ligar), "ambiguos": len(amb)}


def gerar_atribuicoes(cur, usuario, refazer=False):
    """Fotografia de atribuição: último toque do contato no Bwipo (bwipo_contact_ads). Sem evidência = não atribuído."""
    cur.execute("SELECT to_regclass('public.bwipo_deals') IS NOT NULL AND to_regclass('public.bwipo_contact_ads') IS NOT NULL")
    if not cur.fetchone()[0]:
        return {"matriculas": 0, "aviso": "bwipo_deals/bwipo_contact_ads não existem neste banco"}
    from services.bwipo_campanhas import _PRINCIPAL, _SEL_ADS, origem
    janela = parametros(cur).get("atribuicao_janela_dias")
    filtro = "" if refazer else "AND NOT EXISTS (SELECT 1 FROM fin_atribuicoes a2 WHERE a2.matricula_id = m.id AND a2.vigente)"
    cur.execute(f"""SELECT DISTINCT ON (m.id) m.id AS matricula_id, d.id AS deal_id, (a.contact_id IS NOT NULL) AS coletado,
                           a.erro, {_SEL_ADS}
                    FROM fin_matriculas m
                    LEFT JOIN bwipo_deals d ON d.rgm_norm = m.rgm AND NOT d.is_deleted AND {_PRINCIPAL}
                    LEFT JOIN bwipo_contact_ads a ON a.contact_id = d.contact_id
                    WHERE m.valida {filtro}
                    ORDER BY m.id, (a.ctwa_clid IS NOT NULL OR a.utm_source IS NOT NULL) DESC, d.created_at DESC NULLS LAST""")
    linhas = _rows(cur)
    novas = []
    for r in linhas:
        o = origem(r) if r.get("deal_id") else "sem"
        canal = {"meta": "meta", "google": "google", "outra": "outra"}.get(o, "nao_atribuido")
        conf = "indisponivel" if canal == "nao_atribuido" else "parcial"   # último toque do contato, sem prova de data
        track = {k: r.get(k) for k in ("gclid", "fbclid", "ctwa_clid", "utm_source", "utm_medium", "utm_campaign") if r.get(k)}
        anuncio = r.get("ad_name") or r.get("ad_headline") or r.get("utm_content")
        if anuncio:
            track["anuncio"] = anuncio
        if r.get("ad_adset_name"):
            track["conjunto"] = r["ad_adset_name"]
        novas.append((r["matricula_id"], canal, r.get("utm_campaign") or r.get("ad_campaign_name"), Json(track), janela, conf,
                      "bwipo_contact_ads" if r.get("deal_id") else "sem_negocio_bwipo"))
    if refazer and novas:
        cur.execute("UPDATE fin_atribuicoes SET vigente = FALSE WHERE vigente AND matricula_id = ANY(%s)", ([n[0] for n in novas],))
    if novas:
        execute_values(cur, """INSERT INTO fin_atribuicoes (matricula_id, revisao, modelo, modelo_versao, canal, campanha, tracking,
                       janela_dias, confianca, origem)
                       SELECT v.mid, COALESCE((SELECT MAX(revisao) FROM fin_atribuicoes x WHERE x.matricula_id = v.mid), 0) + 1,
                              'ultimo_toque_contato', 'v1', v.canal, v.camp, v.tr::jsonb, v.jan, v.conf, v.orig
                       FROM (VALUES %s) AS v(mid, canal, camp, tr, jan, conf, orig)""", novas,
                       template="(%s::bigint, %s, %s, %s, %s::int, %s, %s)")
    auditar(cur, usuario, "atribuicao", None, "gerar", None, None, {"matriculas": len(novas), "refazer": refazer})
    return {"matriculas": len(novas)}


# ── importação ──────────────────────────────────────────────────────────────
def criar_importacao(cur, fonte, formato, nome, hash_, usuario, escopo=None):
    cur.execute("""SELECT id, status, criado_em FROM fin_importacoes WHERE arquivo_hash = %s AND status = 'publicada'
                   ORDER BY id DESC LIMIT 1""", (hash_,))
    ja = cur.fetchone()
    cur.execute("""INSERT INTO fin_importacoes (fonte, formato, mapeamento_versao, arquivo_nome, arquivo_hash, escopo, criado_por)
                   VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                (fonte, formato, imp.MAPEAMENTO_VERSAO, nome, hash_, Json(escopo or {}), usuario))
    return cur.fetchone()[0], (ja[0] if ja else None)


def chaves_existentes(cur, chaves):
    if not chaves:
        return set()
    cur.execute("SELECT chave_evento FROM fin_pagamentos_aluno WHERE chave_evento = ANY(%s)", (list(chaves),))
    return {r[0] for r in cur.fetchall()}


def preencher_chave_base(cur) -> int:
    """Pagamentos gravados antes da chave_base (10/12/2026): calcula a partir da linha normalizada."""
    cur.execute("""SELECT p.id, l.normalizado FROM fin_pagamentos_aluno p JOIN fin_linhas_importadas l ON l.id = p.linha_id
                   WHERE p.chave_base IS NULL""")
    linhas = [(imp.chave_base(n), pid) for pid, n in cur.fetchall()]
    if linhas:
        execute_values(cur, "UPDATE fin_pagamentos_aluno p SET chave_base = v.b FROM (VALUES %s) v(b, id) WHERE p.id = v.id",
                       linhas, page_size=5000)
    return len(linhas)


def bases_existentes(cur, bases) -> dict:
    """chave_base → comissão reportada vigente (centavos) dos pagamentos já gravados."""
    if not bases:
        return {}
    cur.execute("""SELECT p.chave_base, l.valor_centavos FROM fin_pagamentos_aluno p
                   LEFT JOIN fin_lancamentos_comissao l ON l.pagamento_id = p.id AND l.tipo = 'reportada' AND l.vigente
                   WHERE p.chave_base = ANY(%s)""", (list(bases),))
    return {b: v for b, v in cur.fetchall()}


def gravar_previa(cur, imp_id, previa, ja_publicado_id=None):
    if not previa.get("ok"):
        cur.execute("UPDATE fin_importacoes SET status = 'erro', erros = %s WHERE id = %s",
                    (Json([previa.get("erro")]), imp_id))
        return
    execute_values(cur, """INSERT INTO fin_linhas_importadas (importacao_id, n_linha, chave_evento, status, dados_brutos,
                   normalizado, erro) VALUES %s""",
                   [(imp_id, l["n_linha"], l["chave_evento"], l["status"], Json(l["bruto"], dumps=_dumps),
                     Json(l["normalizado"], dumps=_dumps), l["erro"]) for l in previa["linhas"]], page_size=2000)
    tot = dict(previa["totais"])
    if ja_publicado_id:
        tot["aviso"] = " ".join(filter(None, [f"Arquivo idêntico já publicado no lote {ja_publicado_id}: nenhuma linha nova será somada.",
                                              tot.get("aviso")]))
    per = tot.get("periodo_pagamento") or [None, None]
    cur.execute("""UPDATE fin_importacoes SET status = 'previa', totais = %s, mapeamento = %s, periodo_inicio = %s,
                   periodo_fim = %s WHERE id = %s""",
                (Json(tot, dumps=_dumps), Json(previa["mapeamento"]), per[0], per[1], imp_id))


def _pendencias(cur, itens):
    """itens: (tipo, entidade, entidade_id, importacao_id, detalhes Json). Pendência aberta igual não se repete."""
    if itens:
        execute_values(cur, """INSERT INTO fin_pendencias (tipo, entidade, entidade_id, importacao_id, detalhes) VALUES %s
                       ON CONFLICT (tipo, entidade, entidade_id) WHERE status = 'aberta' DO NOTHING""", itens, page_size=2000)


def _competencia(n, matr, turmas, validado):
    """Competência só por regra determinística: formato do título validado + turma com 1ª competência."""
    dica = n.get("titulo_dica")
    if not (validado and dica and matr and matr.get("turma_chave")):
        return None
    t = turmas.get(matr["turma_chave"])
    if not t or not t.get("primeira_competencia") or t.get("periodicidade") != "mensal":
        return None
    return soma_meses(t["primeira_competencia"], dica["parcela"] - 1)


def publicar_importacao(cur, imp_id, usuario):
    cur.execute("SELECT * FROM fin_importacoes WHERE id = %s FOR UPDATE", (imp_id,))
    imp_ = _rows(cur)
    if not imp_ or imp_[0]["status"] != "previa":
        raise ValueError("Só uma prévia pode ser publicada.")
    imp_ = imp_[0]
    cur.execute("SELECT id, n_linha, chave_evento, status, normalizado, erro FROM fin_linhas_importadas WHERE importacao_id = %s",
                (imp_id,))
    linhas = _rows(cur)
    validas = [l for l in linhas if l["status"] == "valida"]
    existentes = chaves_existentes(cur, [l["chave_evento"] for l in validas])
    validas = [l for l in validas if l["chave_evento"] not in existentes]
    rgms = sorted({l["normalizado"]["rgm"] for l in validas})
    cur.execute("SELECT * FROM fin_matriculas WHERE rgm = ANY(%s)", (rgms,))
    por_rgm = defaultdict(list)
    for mtr in _rows(cur):
        por_rgm[mtr["rgm"]].append(mtr)
    matr_by_id = {m["id"]: m for ms in por_rgm.values() for m in ms}
    cur.execute("SELECT chave, primeira_competencia, periodicidade FROM fin_turmas_calendario WHERE vigente")
    turmas = {r["chave"]: r for r in _rows(cur)}
    par = parametros(cur)
    validado = bool(par.get("titulo_formato_validado"))
    fora = _fora_da_base(par)
    inst_fora = _inst_fora(par)
    regras = regras_publicadas(cur)

    # 1) cobranças (título conhecido, valor devido/vencimento desconhecidos)
    cobs = {}
    for l in validas:
        n = l["normalizado"]
        mid, vinc, cands = vincular(n["instituicao_codigo"], n["rgm"], por_rgm.get(n["rgm"], []))
        l.update(mid=mid, vinc=vinc, cands=cands)
        comp = _competencia(n, matr_by_id.get(mid), turmas, validado)
        l["comp"] = comp
        idf = f"{n['instituicao_codigo']}|{n['rgm']}|{n['titulo']}|{chave_texto(n['rubrica'])}"
        l["idf"] = idf
        d = n.get("titulo_dica") if validado else None
        cobs[idf] = (imp.FONTE_REPASSE, idf, mid, n["titulo"], n["rubrica"], d and d["parcela"], d and d["total"], comp)
    cob_id = {}
    if cobs:
        for r in execute_values(cur, """INSERT INTO fin_cobrancas (fonte, id_fonte, matricula_id, titulo, rubrica, parcela,
                                total_parcelas, competencia) VALUES %s
                                ON CONFLICT (fonte, id_fonte) DO UPDATE SET
                                    matricula_id = COALESCE(fin_cobrancas.matricula_id, EXCLUDED.matricula_id),
                                    competencia = COALESCE(fin_cobrancas.competencia, EXCLUDED.competencia)
                                RETURNING id, id_fonte""", list(cobs.values()), page_size=2000, fetch=True):
            cob_id[r[1]] = r[0]

    # 2) pagamentos (idempotentes pela chave do evento)
    pags = [(l["chave_evento"], imp.chave_base(l["normalizado"]), imp.FONTE_REPASSE, imp_id, l["id"], l["mid"],
             l["vinc"] if l["mid"] else None, cob_id.get(l["idf"]),
             l["normalizado"]["instituicao_codigo"], l["normalizado"]["rgm"], l["normalizado"]["data_pagamento"],
             l["normalizado"]["valor_pago"], l["comp"], l["normalizado"]["rubrica"], l["normalizado"]["tipo_pagamento"],
             l["normalizado"]["natureza"], l["normalizado"]["categoria_comissao"]) for l in validas]
    pag_id = {}
    if pags:
        for r in execute_values(cur, """INSERT INTO fin_pagamentos_aluno (chave_evento, chave_base, fonte, importacao_id, linha_id, matricula_id,
                                vinculo, cobranca_id, instituicao_codigo, rgm, data_pagamento, valor_recebido_centavos, competencia,
                                rubrica, tipo_pagamento, natureza, categoria_comissao) VALUES %s
                                ON CONFLICT (chave_evento) DO NOTHING RETURNING id, chave_evento""", pags, page_size=2000, fetch=True):
            pag_id[r[1]] = r[0]

    # 3) comissão reportada e apurada; pendências
    lancs, pend = [], []
    resumo = defaultdict(int)
    for l in validas:
        pid = pag_id.get(l["chave_evento"])
        if not pid:
            continue
        n = l["normalizado"]
        mtr = matr_by_id.get(l["mid"]) or {}
        if str(n["instituicao_codigo"] or "").strip() in inst_fora:   # a Eduit não recebe: sem comissão nem pendência
            resumo["instituicao_fora_da_base"] += 1
            resumo["valor_fora_da_base"] += n["valor_pago"] or 0
            continue
        if l["vinc"] in ("sem_matricula", "ambiguo"):
            pend.append((l["vinc"] if l["vinc"] == "sem_matricula" else "ambiguidade_matricula", "pagamento", str(pid), imp_id,
                         Json({"rgm": n["rgm"], "instituicao": n["instituicao_codigo"], "candidatos": l["cands"]})))
        rep = None
        if n.get("valor_comissao") is not None:
            rep = n["valor_comissao"]
            lancs.append((pid, l["mid"], "reportada", rep, n.get("percentual_reportado"), None, l["comp"], n["data_pagamento"],
                          imp.FONTE_REPASSE, imp_id, imp.MAPEAMENTO_VERSAO))
            resumo["comissao_reportada"] += rep
        if n["natureza"] != "pagamento":
            resumo[f"eventos_{n['natureza']}"] += 1
            continue
        if chave_texto(n["categoria_comissao"]) in fora:
            resumo["fora_da_base"] += 1
            resumo["valor_fora_da_base"] += n["valor_pago"]
            continue
        if _aguardando(par, n["rubrica"], n["titulo"]):
            pend.append(("valor_a_definir", "pagamento", str(pid), imp_id,
                         Json({"rubrica": n["rubrica"], "titulo": n["titulo"]})))
            resumo["aguardando_definicao"] += 1
            continue
        ctx = {"rubrica": n["rubrica"], "data_pagamento": date.fromisoformat(n["data_pagamento"]), "competencia": l["comp"],
               "instituicao_codigo": n["instituicao_codigo"], "categoria_comissao": n["categoria_comissao"],
               "curso": mtr.get("curso") or n.get("curso"), "nivel": mtr.get("nivel"), "modalidade": mtr.get("modalidade"),
               "polo": mtr.get("polo")}
        r = rg.resolver(regras, ctx)
        resumo["valor_recebido"] += n["valor_pago"]
        if r.regra is None:
            pend.append((r.motivo if r.motivo != "conflito" else "conflito_regra", "pagamento", str(pid), imp_id,
                         Json({"candidatos": r.candidatos, "rubrica": n["rubrica"], "categoria": n["categoria_comissao"]})))
            resumo["sem_regra"] += 1
            continue
        ap = rg.calcular(n["valor_pago"], r.regra["percentual"])
        resumo["comissao_apurada"] += ap
        lancs.append((pid, l["mid"], "apurada", ap, r.regra["percentual"], r.regra["id"], l["comp"], n["data_pagamento"],
                      "motor", imp_id, MOTOR_VERSAO))
        if rep is not None and abs(ap - rep) > 1:
            pend.append(("valor_divergente", "pagamento", str(pid), imp_id, Json({"apurada": ap, "reportada": rep})))
    if lancs:
        execute_values(cur, """INSERT INTO fin_lancamentos_comissao (pagamento_id, matricula_id, tipo, valor_centavos, percentual,
                       regra_id, competencia, data_referencia, fonte, importacao_id, calculo_versao) VALUES %s""", lancs, page_size=2000)
    revisadas = {imp.chave_base(l["normalizado"]): l for l in linhas
                 if l["status"] == "ja_importada" and (l.get("erro") or "").startswith(imp.REVISADA)}
    if revisadas:
        cur.execute("SELECT chave_base, id FROM fin_pagamentos_aluno WHERE chave_base = ANY(%s)", (list(revisadas),))
        for base, pid_ in cur.fetchall():
            l = revisadas[base]
            pend.append(("comissao_revisada", "pagamento", str(pid_), imp_id,
                         Json({"n_linha": l["n_linha"], "nova_comissao_centavos": l["normalizado"].get("valor_comissao"),
                               "detalhe": l["erro"]})))
        resumo["comissao_revisada"] = len(revisadas)
    for l in linhas:
        if l["status"] == "duplicada_arquivo":
            pend.append(("duplicidade_suspeita", "linha_importada", str(l["id"]), imp_id, Json({"n_linha": l["n_linha"]})))
    _pendencias(cur, pend)

    # 4) cobertura: arquivo recebido = parcial (completo só por conferência explícita).
    #    Só os meses que o arquivo de fato traz: mês com poucos pagamentos atrasados não vale como coberto
    #    (a comissão reportada é usada como entrada estimada no LTV; mês falso-coberto o puxaria para baixo).
    for m_ in meses_cobertos(cur, imp_id):
        cur.execute("""INSERT INTO fin_cobertura (fonte, competencia, status, importacao_id, observacao)
                       VALUES (%s, %s, 'parcial', %s, 'arquivo importado; conferir antes de marcar completo')
                       ON CONFLICT (fonte, competencia, escopo_chave) DO UPDATE SET importacao_id = EXCLUDED.importacao_id,
                       atualizado_em = NOW() WHERE fin_cobertura.status <> 'completo'""", (imp.FONTE_REPASSE, m_, imp_id))
    tot = {**(imp_["totais"] or {}), "publicacao": {"pagamentos_novos": len(pag_id), "ja_existentes": len(existentes),
                                                     "pendencias": len(pend), **resumo}}
    cur.execute("""UPDATE fin_importacoes SET status = 'publicada', publicado_por = %s, publicado_em = NOW(), totais = %s
                   WHERE id = %s""", (usuario, Json(tot, dumps=_dumps), imp_id))
    preencher_cursos(cur)
    auditar(cur, usuario, "importacao", imp_id, "publicar", None, None, tot["publicacao"])
    return tot["publicacao"]


def descartar_importacao(cur, imp_id, usuario, motivo):
    cur.execute("UPDATE fin_importacoes SET status = 'descartada' WHERE id = %s AND status IN ('previa','erro') RETURNING id",
                (imp_id,))
    if not cur.fetchone():
        raise ValueError("Só prévia ou erro podem ser descartados.")
    auditar(cur, usuario, "importacao", imp_id, "descartar", motivo)


def listar_importacoes(cur):
    cur.execute("""SELECT id, fonte, formato, mapeamento_versao, arquivo_nome, arquivo_hash, periodo_inicio, periodo_fim, status,
                   totais, erros, mapeamento, criado_por, criado_em, publicado_por, publicado_em
                   FROM fin_importacoes ORDER BY id DESC LIMIT 100""")
    return _rows(cur)


def linhas_importacao(cur, imp_id, status=None, limite=200, com_pii=False):
    cur.execute("""SELECT id, n_linha, chave_evento, status, normalizado, erro""" + (", dados_brutos" if com_pii else "")
                + """ FROM fin_linhas_importadas WHERE importacao_id = %s AND (%s::text IS NULL OR status = %s)
                   ORDER BY n_linha LIMIT %s""", (imp_id, status, status, limite))
    return _rows(cur)


def relatorio_conferencia(cur, imp_id):
    cur.execute("""SELECT p.natureza, to_char(p.data_pagamento, 'YYYY-MM') AS mes, COUNT(*) AS linhas,
                          SUM(p.valor_recebido_centavos) AS valor_recebido,
                          SUM(lr.valor_centavos) AS comissao_reportada, SUM(la.valor_centavos) AS comissao_apurada,
                          COUNT(*) FILTER (WHERE p.matricula_id IS NULL) AS sem_matricula
                   FROM fin_pagamentos_aluno p
                   LEFT JOIN fin_lancamentos_comissao lr ON lr.pagamento_id = p.id AND lr.tipo = 'reportada' AND lr.vigente
                   LEFT JOIN fin_lancamentos_comissao la ON la.pagamento_id = p.id AND la.tipo = 'apurada' AND la.vigente
                   WHERE p.importacao_id = %s GROUP BY 1, 2 ORDER BY 2, 1""", (imp_id,))
    return _rows(cur)


# ── pendências ─────────────────────────────────────────────────────────────
def resumo_pendencias(cur):
    cur.execute("SELECT tipo, status, COUNT(*) AS n FROM fin_pendencias GROUP BY 1, 2 ORDER BY 1, 2")
    return _rows(cur)


def listar_pendencias(cur, tipo=None, status="aberta", limite=200, offset=0):
    cur.execute("""SELECT pe.*, p.rgm, p.instituicao_codigo, p.data_pagamento, p.valor_recebido_centavos, p.rubrica
                   FROM fin_pendencias pe
                   LEFT JOIN fin_pagamentos_aluno p ON pe.entidade = 'pagamento' AND p.id::text = pe.entidade_id
                   WHERE (%s::text IS NULL OR pe.tipo = %s) AND pe.status = %s
                   ORDER BY pe.id LIMIT %s OFFSET %s""", (tipo, tipo, status, limite, offset))
    return _rows(cur)


def resolver_pendencia(cur, pend_id, usuario, resolucao, acao="resolvida", matricula_id=None):
    if not resolucao:
        raise ValueError("Informe o motivo da resolução.")
    cur.execute("SELECT * FROM fin_pendencias WHERE id = %s AND status = 'aberta' FOR UPDATE", (pend_id,))
    p = _rows(cur)
    if not p:
        raise ValueError("Pendência não encontrada ou já resolvida.")
    p = p[0]
    if matricula_id and p["entidade"] == "pagamento":
        cur.execute("SELECT 1 FROM fin_matriculas WHERE id = %s", (matricula_id,))
        if not cur.fetchone():
            raise ValueError("Matrícula não encontrada.")
        cur.execute("UPDATE fin_pagamentos_aluno SET matricula_id = %s, vinculo = 'manual' WHERE id = %s",
                    (matricula_id, int(p["entidade_id"])))
        cur.execute("UPDATE fin_lancamentos_comissao SET matricula_id = %s WHERE pagamento_id = %s",
                    (matricula_id, int(p["entidade_id"])))
    cur.execute("""UPDATE fin_pendencias SET status = %s, resolucao = %s, resolvido_por = %s, resolvido_em = NOW()
                   WHERE id = %s""", ("descartada" if acao == "descartada" else "resolvida", resolucao, usuario, pend_id))
    auditar(cur, usuario, "pendencia", pend_id, acao, resolucao, p, {"matricula_id": matricula_id})


# Mês com menos que esta fração dos pagamentos do arquivo é resto (pagamento atrasado), não cobertura.
MIN_FRACAO_MES_COBERTO = 0.05


def meses_cobertos(cur, imp_id) -> list:
    cur.execute("""SELECT date_trunc('month', data_pagamento)::date, COUNT(*) FROM fin_pagamentos_aluno
                   WHERE importacao_id = %s AND data_pagamento IS NOT NULL GROUP BY 1 ORDER BY 1""", (imp_id,))
    por_mes = cur.fetchall()
    total = sum(n for _, n in por_mes)
    return [m_ for m_, n in por_mes if total and n / total >= MIN_FRACAO_MES_COBERTO]


# ── repasses e conciliação ─────────────────────────────────────────────────
def listar_repasses(cur):
    cur.execute("""SELECT r.*, COALESCE(SUM(c.valor_centavos) FILTER (WHERE c.ativo), 0) AS alocado_centavos
                   FROM fin_repasses_recebidos r LEFT JOIN fin_conciliacoes_repasse c ON c.repasse_id = r.id
                   GROUP BY r.id ORDER BY r.data_recebimento DESC, r.id DESC LIMIT 500""")
    linhas = _rows(cur)
    for r in linhas:   # quanto do repasse ainda não foi ligado a pagamentos (a tela não faz conta)
        r["falta_alocar_centavos"] = 0 if r["situacao"] == "cancelado" else max(int(r["valor_centavos"]) - int(r["alocado_centavos"]), 0)
    return linhas


def criar_repasse(cur, d, usuario):
    cur.execute("""INSERT INTO fin_repasses_recebidos (data_recebimento, periodo_inicio, periodo_fim, documento, valor_centavos,
                   fonte, observacao, criado_por) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                (d["data_recebimento"], d.get("periodo_inicio") or None, d.get("periodo_fim") or None, d.get("documento") or None,
                 int(d["valor_centavos"]), d.get("fonte") or "manual", d.get("observacao") or None, usuario))
    r = _rows(cur)[0]
    auditar(cur, usuario, "repasse", r["id"], "criar", d.get("motivo"), None, r)
    return r


def confirmar_repasse(cur, rep_id, usuario, motivo):
    cur.execute("""UPDATE fin_repasses_recebidos SET situacao = 'confirmado', confirmado_por = %s, confirmado_em = NOW()
                   WHERE id = %s AND situacao = 'informado' RETURNING id""", (usuario, rep_id))
    if not cur.fetchone():
        raise ValueError("Repasse não encontrado ou já confirmado.")
    auditar(cur, usuario, "repasse", rep_id, "confirmar", motivo)


def cancelar_repasse(cur, rep_id, usuario, motivo):
    """Repasse lançado errado sai das contas (situação 'cancelado'); a linha e a auditoria ficam (decisão de 10/12/2026).

    Com alocação ativa não cancela: desfaça a conciliação antes, para não sobrar pagamento quitado por caixa que não existe.
    """
    cur.execute("SELECT situacao FROM fin_repasses_recebidos WHERE id = %s FOR UPDATE", (rep_id,))
    row = cur.fetchone()
    if not row:
        raise ValueError("Repasse não encontrado.")
    if row[0] == "cancelado":
        raise ValueError("Repasse já cancelado.")
    cur.execute("SELECT COUNT(*) FROM fin_conciliacoes_repasse WHERE repasse_id = %s AND ativo", (rep_id,))
    if cur.fetchone()[0]:
        raise ValueError("Este repasse tem alocação ativa. Desfaça a conciliação antes de cancelar.")
    cur.execute("UPDATE fin_repasses_recebidos SET situacao = 'cancelado' WHERE id = %s", (rep_id,))
    auditar(cur, usuario, "repasse", rep_id, "cancelar", motivo, {"situacao": row[0]}, {"situacao": "cancelado"})


def _saldos_lanc(cur, ids):
    cur.execute("""SELECT l.id, l.valor_centavos - COALESCE((SELECT SUM(c.valor_centavos) FROM fin_conciliacoes_repasse c
                   WHERE c.lancamento_id = l.id AND c.ativo), 0) FROM fin_lancamentos_comissao l WHERE l.id = ANY(%s) AND l.vigente""",
                (list(ids),))
    return dict(cur.fetchall())


def _saldo_repasse(cur, rep_id):
    cur.execute("""SELECT r.valor_centavos - COALESCE((SELECT SUM(valor_centavos) FROM fin_conciliacoes_repasse
                   WHERE repasse_id = r.id AND ativo), 0), r.periodo_inicio, r.periodo_fim
                   FROM fin_repasses_recebidos r WHERE r.id = %s FOR UPDATE""", (rep_id,))
    row = cur.fetchone()
    if not row:
        raise ValueError("Repasse não encontrado.")
    return row


def sugerir_alocacao(cur, rep_id, tipo=None):
    saldo, ini, fim = _saldo_repasse(cur, rep_id)
    tipo = tipo or parametros(cur).get("repasse_aloca_em") or "reportada"
    cur.execute("""SELECT l.id, l.valor_centavos - COALESCE((SELECT SUM(c.valor_centavos) FROM fin_conciliacoes_repasse c
                          WHERE c.lancamento_id = l.id AND c.ativo), 0) AS saldo
                   FROM fin_lancamentos_comissao l
                   WHERE l.vigente AND l.tipo = %s AND l.valor_centavos > 0
                     AND (%s::date IS NULL OR l.data_referencia >= %s) AND (%s::date IS NULL OR l.data_referencia <= %s)
                   ORDER BY l.data_referencia, l.id""", (tipo, ini, ini, fim, fim))
    cands = [(i, s) for i, s in cur.fetchall() if s > 0]
    sug = sugerir_fifo(saldo, cands)
    return {"saldo_repasse": saldo, "tipo": tipo, "sugestao": [{"lancamento_id": i, "valor_centavos": v} for i, v in sug],
            "saldo_restante": saldo - sum(v for _, v in sug), "aviso": "Sugestão FIFO por data; não é prova de vínculo."}


def alocar(cur, rep_id, itens, usuario, motivo):
    saldo, _, _ = _saldo_repasse(cur, rep_id)
    tipo_ok = parametros(cur).get("repasse_aloca_em") or "reportada"
    cur.execute("SELECT id FROM fin_lancamentos_comissao WHERE id = ANY(%s) AND (tipo <> %s OR NOT vigente)",
                ([int(i["lancamento_id"]) for i in itens], tipo_ok))
    errados = [r[0] for r in cur.fetchall()]
    if errados:
        raise ValueError(f"Repasse só quita comissão {tipo_ok} vigente (lançamentos {errados[:5]}).")
    saldos = _saldos_lanc(cur, [i["lancamento_id"] for i in itens])
    for it in itens:
        v = int(it["valor_centavos"])
        err = checar_alocacao(v, saldo, saldos.get(it["lancamento_id"], 0))
        if err:
            raise ValueError(f"Lançamento {it['lancamento_id']}: {err}")
        saldo -= v
        saldos[it["lancamento_id"]] -= v
    execute_values(cur, """INSERT INTO fin_conciliacoes_repasse (repasse_id, lancamento_id, valor_centavos, motivo, criado_por)
                   VALUES %s""", [(rep_id, it["lancamento_id"], int(it["valor_centavos"]), motivo, usuario) for it in itens])
    auditar(cur, usuario, "repasse", rep_id, "alocar", motivo, None, {"itens": len(itens)})
    return {"alocados": len(itens), "saldo_restante": saldo}


def desfazer_alocacao(cur, conc_id, usuario, motivo):
    cur.execute("UPDATE fin_conciliacoes_repasse SET ativo = FALSE WHERE id = %s AND ativo RETURNING repasse_id", (conc_id,))
    if not cur.fetchone():
        raise ValueError("Alocação não encontrada.")
    auditar(cur, usuario, "conciliacao", conc_id, "desfazer", motivo)


def conciliacao_resumo(cur, ini=None, fim=None):
    """Recebido do aluno × comissão apurada × reportada × repasse alocado, por mês do pagamento. Sem somar etapas."""
    par = parametros(cur)
    fora, inst = sorted(_fora_da_base(par)), sorted(_inst_fora(par))
    cur.execute("""SELECT to_char(p.data_pagamento, 'YYYY-MM') AS mes,
                          COALESCE(SUM(p.valor_recebido_centavos) FILTER (WHERE p.natureza = 'pagamento'), 0) AS recebido_aluno,
                          SUM(la.valor_centavos) AS comissao_apurada, SUM(lr.valor_centavos) AS comissao_reportada,
                          SUM(COALESCE(ca.v, 0)) AS repasse_alocado,
                          COUNT(*) FILTER (WHERE p.natureza = 'pagamento' AND la.id IS NULL
                                           AND NOT (upper(COALESCE(p.categoria_comissao, '')) = ANY(%s))
                                           AND NOT (COALESCE(p.instituicao_codigo, '') = ANY(%s))) AS sem_apuracao,
                          COALESCE(SUM(p.valor_recebido_centavos) FILTER (WHERE upper(COALESCE(p.categoria_comissao, '')) = ANY(%s)
                                                                            OR COALESCE(p.instituicao_codigo, '') = ANY(%s)), 0)
                              AS recebido_fora_da_base  -- mês com linhas no relatório: ausência = zero
                   FROM fin_pagamentos_aluno p
                   LEFT JOIN fin_lancamentos_comissao la ON la.pagamento_id = p.id AND la.tipo = 'apurada' AND la.vigente
                   LEFT JOIN fin_lancamentos_comissao lr ON lr.pagamento_id = p.id AND lr.tipo = 'reportada' AND lr.vigente
                   -- revisão 10/12/2026: o que foi conciliado em QUALQUER lançamento do pagamento (inclusive versão
                   -- antiga, reprocessada) conta uma vez; antes sumia quando o lançamento deixava de ser vigente
                   LEFT JOIN (SELECT lc.pagamento_id, SUM(c.valor_centavos) v FROM fin_conciliacoes_repasse c
                              JOIN fin_repasses_recebidos r ON r.id = c.repasse_id AND r.situacao = 'confirmado'
                              JOIN fin_lancamentos_comissao lc ON lc.id = c.lancamento_id
                              WHERE c.ativo GROUP BY 1) ca ON ca.pagamento_id = p.id
                   WHERE (%s::date IS NULL OR p.data_pagamento >= %s) AND (%s::date IS NULL OR p.data_pagamento <= %s)
                   GROUP BY 1 ORDER BY 1""", (fora, inst, fora, inst, ini, ini, fim, fim))
    out = _rows(cur)
    for r in out:
        base = r["comissao_reportada"] if r["comissao_reportada"] is not None else r["comissao_apurada"]
        r["saldo_a_repassar_estimado"] = None if base is None else base - (r["repasse_alocado"] or 0)
    return out


# ── fechamento mensal ───────────────────────────────────────────────────────
def fechar_mes(cur, competencia, usuario, motivo):
    """Marca o mês como conferido, com foto dos valores. Exige os itens obrigatórios do checklist.
    Se algo mudar depois, a tela mostra "alterado após o fechamento" (a foto não muda sozinha)."""
    from . import painel
    m = mes(competencia)
    r = painel.resultado_mes(cur, m, m, m)
    faltam = [i["rotulo"] for i in r["checklist"] if i["obrigatorio"] and not i["ok"]]
    if faltam:
        raise ValueError("Falta para conferir o mês: " + "; ".join(faltam) + ".")
    a = r["atual"]
    cur.execute("""INSERT INTO fin_fechamento_mes (competencia, status, checklist, repasse_centavos, despesas_centavos,
                   resultado_centavos, conferido_por, conferido_em, motivo)
                   VALUES (%s, 'conferido', %s, %s, %s, %s, %s, NOW(), %s)
                   ON CONFLICT (competencia) DO UPDATE SET status = 'conferido', checklist = EXCLUDED.checklist,
                       repasse_centavos = EXCLUDED.repasse_centavos, despesas_centavos = EXCLUDED.despesas_centavos,
                       resultado_centavos = EXCLUDED.resultado_centavos, conferido_por = EXCLUDED.conferido_por,
                       conferido_em = NOW(), motivo = EXCLUDED.motivo""",
                (m, Json(r["checklist"]), a["repasse_centavos"], a["despesas_centavos"], a["resultado_centavos"],
                 usuario, motivo))
    auditar(cur, usuario, "fechamento", m.isoformat(), "conferir", motivo, None,
            {"repasse_centavos": a["repasse_centavos"], "despesas_centavos": a["despesas_centavos"],
             "resultado_centavos": a["resultado_centavos"]})
    return {"competencia": m.isoformat(), "status": "conferido"}


def reabrir_mes(cur, competencia, usuario, motivo):
    m = mes(competencia)
    cur.execute("UPDATE fin_fechamento_mes SET status = 'reaberto' WHERE competencia = %s AND status = 'conferido' RETURNING 1", (m,))
    if not cur.fetchone():
        raise ValueError("Mês não está conferido.")
    auditar(cur, usuario, "fechamento", m.isoformat(), "reabrir", motivo)
    return {"competencia": m.isoformat(), "status": "provisorio"}


# ── cobertura ───────────────────────────────────────────────────────────────
FONTES_COBERTURA = ("relatorio_repasse", "repasses_eduit", "custos_midia", "custos_aquisicao", "custos_recorrentes",
                    "base_matriculas")


def listar_cobertura(cur):
    cur.execute("SELECT * FROM fin_cobertura ORDER BY competencia DESC, fonte")
    return _rows(cur)


def marcar_cobertura(cur, fonte, competencia, status, usuario, observacao):
    if fonte not in FONTES_COBERTURA:
        raise ValueError("Fonte desconhecida.")
    if status == "completo" and not observacao:
        raise ValueError("Cobertura completa exige registro da conferência.")
    cur.execute("""INSERT INTO fin_cobertura (fonte, competencia, status, observacao, validado_por, validado_em)
                   VALUES (%s, %s, %s, %s, %s, NOW())
                   ON CONFLICT (fonte, competencia, escopo_chave) DO UPDATE SET status = EXCLUDED.status,
                   observacao = EXCLUDED.observacao, validado_por = EXCLUDED.validado_por, validado_em = NOW(), atualizado_em = NOW()""",
                (fonte, mes(competencia), status, observacao, usuario))
    auditar(cur, usuario, "cobertura", f"{fonte}:{competencia}", "marcar", observacao, None, {"status": status})


def _cobertura(cur, fonte, meses_):
    cur.execute("SELECT competencia, status FROM fin_cobertura WHERE fonte = %s AND escopo_chave = '' AND competencia = ANY(%s)",
                (fonte, list(meses_)))
    d = dict(cur.fetchall())
    return [d.get(m_) for m_ in meses_]


# ── motor: dados de uma coorte comercial ───────────────────────────────────
FILTROS = ("polo", "curso", "modalidade", "nivel", "instituicao_codigo")


def _where_matr(filtros, canal=None):
    w, p = ["m.valida", "m.data_confirmacao >= %s", "m.data_confirmacao < %s"], []
    for f in FILTROS:
        if filtros.get(f):
            w.append(f"upper(m.{f}) = upper(%s)")
            p.append(filtros[f])
    if canal:
        w.append("EXISTS (SELECT 1 FROM fin_atribuicoes a WHERE a.matricula_id = m.id AND a.vigente AND a.canal = %s)")
        p.append(canal)
    return " AND ".join(w), p


def metricas_coorte(cur, coorte: date, data_corte: date, filtros: dict, meses_obs: int = 12):
    """Aba Métricas = a mesma conta dos Dashboards (homologação 09/12/2026): delega a painel.carregar/coortes.

    Antes havia um cálculo próprio aqui, que divergia do painel (CAC sem rateio com filtro, custo recorrente
    sem rateio, corte não aplicado à confirmação, pagantes por competência) e levava ~14 s por uma
    subconsulta correlacionada por cobrança. Só a inadimplência é calculada aqui (o painel não a usa).
    """
    from . import painel
    m0 = mes(coorte)
    d = painel.carregar(cur, filtros, m0, m0, data_corte)
    d["filtros_ativos"] = any(filtros.get(k) for k in painel.FILTROS)
    cs = painel.coortes(d)
    c = cs[0] if cs else None
    ids = list(d["fatos"])
    cobs = []
    if ids:
        cur.execute("""SELECT c.vencimento, c.valor_devido_centavos, COALESCE(pg.v, 0)
                       FROM fin_cobrancas c
                       LEFT JOIN (SELECT cobranca_id, SUM(valor_recebido_centavos) AS v FROM fin_pagamentos_aluno
                                  WHERE cobranca_id IS NOT NULL AND data_pagamento <= %s GROUP BY 1) pg ON pg.cobranca_id = c.id
                       WHERE c.matricula_id = ANY(%s)""", (data_corte, ids))
        cobs = [{"vencimento": v, "valor_devido": dv, "pago": pg} for v, dv, pg in cur.fetchall()]
    por_canal = defaultdict(int)
    for fato in d["fatos"].values():
        por_canal[fato.get("canal") or painel.SEM_ATRIB] += 1
    indicadores = dict(c["indicadores"]) if c else {}
    if c:
        indicadores["payback_contribuicao_caixa"] = c["payback_contribuicao_caixa"]
        indicadores["payback_bruto_caixa"] = c["payback_bruto_caixa"]
    indicadores["inadimplencia"] = mt.inadimplencia(cobs, data_corte)
    serie = [{**x, "repasse_centavos": x.get("repasse_caixa_centavos"),
              "pagantes_observados": x.get("pagantes_por_mes_de_pagamento")} for x in (c["serie"] if c else [])][:meses_obs]
    return {
        "coorte": m0.isoformat(), "relogio": "coorte comercial (mês da confirmação)", "data_corte": data_corte.isoformat(),
        "filtros": filtros, "motor_versao": MOTOR_VERSAO,
        "matriculas_validas": c["matriculas_validas"] if c else 0, "matriculas_por_canal": dict(por_canal),
        "matriculas_midia": c["matriculas_midia"] if c else 0,
        "avisos": painel._avisos(d),
        "indicadores": indicadores,
        "serie": serie,
    }


def gravar_calculo(cur, resultado, filtros, data_corte, usuario):
    cur.execute("SELECT id, chave, revisao FROM fin_regras_comissao WHERE status = 'publicada'")
    regras = [dict(zip(("id", "chave", "revisao"), r)) for r in cur.fetchall()]
    cur.execute("SELECT id FROM fin_importacoes WHERE status = 'publicada' ORDER BY id")
    lotes = [r[0] for r in cur.fetchall()]
    cur.execute("""INSERT INTO fin_calculos_versoes (motor_versao, regras_versao, filtros, data_corte, lotes, resultado, criado_por)
                   VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                (MOTOR_VERSAO, Json(regras), Json(filtros, dumps=_dumps), data_corte, Json(lotes), Json(resultado, dumps=_dumps), usuario))
    return cur.fetchone()[0]
