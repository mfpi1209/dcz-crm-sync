"""Financeiro > Configurações, importação, conciliação, cobertura e métricas (etapas 1–4).

Permissões (independentes, conferidas no servidor): financeiro_consultar, financeiro_importar,
financeiro_conciliar, financeiro_regras (administrar regras/calendário/custos) e
financeiro_reprocessar. Admin passa sempre. Importação e publicação rodam em segundo plano
(o gunicorn tem só 4 threads).
"""
from __future__ import annotations

import logging
import threading
from datetime import date

from flask import Blueprint, jsonify, request, session

from db import get_conn
from financeiro import importador as imp
from financeiro import painel
from financeiro import repositorio as repo
from financeiro.normaliza import mes_str, valor_centavos
from permissoes import exige_pagina, so_admin, tem_alguma_pagina

logger = logging.getLogger(__name__)
financeiro_bp = Blueprint("financeiro", __name__)


@financeiro_bp.before_request
def _so_piloto():
    """Piloto: só os logins de FINANCEIRO_USUARIOS usam o módulo (inclusive as rotas só de admin)."""
    from permissoes import financeiro_liberado
    if not financeiro_liberado():
        return jsonify({"ok": False, "error": SEM_PERMISSAO_PILOTO}), 403
    return None


SEM_PERMISSAO_PILOTO = "Módulo financeiro em piloto: liberado só para os usuários do piloto."

P_CONS, P_IMP, P_CONC, P_REG, P_REP = ("financeiro_consultar", "financeiro_importar", "financeiro_conciliar",
                                       "financeiro_regras", "financeiro_reprocessar")
TODAS = (P_CONS, P_IMP, P_CONC, P_REG, P_REP)
P_DASH = "financeiro_dashboards"     # etapa 5: ver e exportar os dashboards gerenciais (só leitura)
P_SIM = "financeiro_simulador"      # etapa 6: simular, salvar cenários e cadastrar metas
MAX_ARQUIVO = 40 * 1024 * 1024


def _usuario() -> str:
    return str(session.get("username") or session.get("user_id") or "desconhecido")


def _seguro(o):
    """Datas em ISO e Decimal em texto (o padrão do Flask manda data no formato HTTP)."""
    from decimal import Decimal
    if isinstance(o, dict):
        return {k: _seguro(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_seguro(v) for v in o]
    if isinstance(o, date):
        return o.isoformat()
    if isinstance(o, Decimal):
        return str(o)
    return o


def _tx(fn, *args, **kw):
    """Executa fn(cur, ...) numa transação; ValueError → 400; módulo não instalado → 409."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            if not repo.instalado(cur):
                return jsonify({"ok": False, "error": "Módulo financeiro não instalado neste banco."}), 409
            out = fn(cur, *args, **kw)
        conn.commit()
        return jsonify({"ok": True, "data": _seguro(out)})
    except ValueError as e:
        conn.rollback()
        return jsonify({"ok": False, "error": str(e)}), 400
    except Exception as e:  # noqa: BLE001
        conn.rollback()
        logger.exception("financeiro: erro")
        msg = str(e).split("\n")[0]
        return jsonify({"ok": False, "error": msg if msg.startswith("fin:") else "Erro interno."}), 500
    finally:
        conn.close()


def _corpo() -> dict:
    return request.get_json(silent=True) or {}


def _motivo(d, obrigatorio=True):
    m = (d.get("motivo") or "").strip()
    if obrigatorio and not m:
        raise ValueError("Informe o motivo (fica na auditoria).")
    return m or None


def _data(v):
    return date.fromisoformat(v) if v else None


@financeiro_bp.route("/api/financeiro/status")
@exige_pagina(*TODAS, P_DASH, P_SIM)
def fin_status():
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            ok = repo.instalado(cur)
            par = repo.parametros(cur) if ok else {}
    finally:
        conn.close()
    from permissoes import tem_alguma_pagina
    return jsonify({"ok": True, "instalado": ok, "parametros": _seguro(par),
                    "permissoes": {p: tem_alguma_pagina(p) for p in (*TODAS, P_DASH, P_SIM)}})


@financeiro_bp.route("/api/financeiro/instalar", methods=["POST"])
@so_admin
def fin_instalar():
    """Cria as tabelas fin_* (idempotente). Só admin; usar em desenvolvimento/homologação."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            repo.instalar(cur)
            repo.auditar(cur, _usuario(), "modulo", None, "instalar")
        conn.commit()
        return jsonify({"ok": True})
    finally:
        conn.close()


@financeiro_bp.route("/api/financeiro/parametros", methods=["PUT"])
@exige_pagina(P_REG)
def fin_parametros():
    d = _corpo()
    return _tx(lambda cur: repo.salvar_parametro(cur, d.get("chave"), d.get("valor"), _usuario(), _motivo(d)))


# ── calendário ──────────────────────────────────────────────────────────────
@financeiro_bp.route("/api/financeiro/turmas")
@exige_pagina(*TODAS)
def fin_turmas():
    return _tx(repo.listar_turmas, request.args.get("historico") == "1")


@financeiro_bp.route("/api/financeiro/turmas", methods=["POST"])
@exige_pagina(P_REG)
def fin_turma_salvar():
    d = _corpo()

    def f(cur):
        obrig = () if d.get("chave") else ("nivel", "modalidade", "codigo_turma", "inicio_aulas")
        for c in obrig:
            if not d.get(c):
                raise ValueError(f"Campo obrigatório: {c}")
        dd = {**d, "inicio_aulas": _data(d.get("inicio_aulas")), "fim_previsto": _data(d.get("fim_previsto")),
              "primeira_competencia": mes_str(d.get("primeira_competencia")),
              "primeiro_pagamento": _data(d.get("primeiro_pagamento"))}
        nova, impacto = repo.salvar_turma(cur, dd, _usuario(), _motivo(d, obrigatorio=bool(d.get("chave"))))
        return {"turma": nova, "impacto": impacto}
    return _tx(f)


@financeiro_bp.route("/api/financeiro/turmas/comercial", methods=["POST"])
@exige_pagina(P_REG)
def fin_turmas_comercial():
    """Traz as turmas e ciclos do Dashboard Comercial para o calendário e religa as matrículas."""
    return _tx(repo.sincronizar_turmas_comerciais, _usuario())


@financeiro_bp.route("/api/financeiro/matriculas/turma", methods=["POST"])
@exige_pagina(P_REG)
def fin_matr_turma():
    d = _corpo()
    return _tx(lambda cur: repo.vincular_turma(cur, [int(i) for i in d.get("matricula_ids") or []], d.get("turma_chave"),
                                               _usuario(), _motivo(d)))


# ── regras ─────────────────────────────────────────────────────────────────
@financeiro_bp.route("/api/financeiro/regras")
@exige_pagina(*TODAS)
def fin_regras():
    return _tx(repo.listar_regras, request.args.get("historico") == "1")


@financeiro_bp.route("/api/financeiro/regras", methods=["POST"])
@exige_pagina(P_REG)
def fin_regra_salvar():
    d = _corpo()

    def f(cur):
        if not d.get("nome") or d.get("percentual") in (None, ""):
            raise ValueError("Nome e percentual são obrigatórios.")
        dd = {**d, "vigencia_inicio": _data(d.get("vigencia_inicio")), "vigencia_fim": _data(d.get("vigencia_fim"))}
        return repo.salvar_regra(cur, dd, _usuario(), _motivo(d, obrigatorio=False))
    return _tx(f)


@financeiro_bp.route("/api/financeiro/regras/<int:rid>/simular", methods=["POST"])
@exige_pagina(P_REG)
def fin_regra_simular(rid):
    return _tx(repo.simular_regra, rid)


@financeiro_bp.route("/api/financeiro/regras/<int:rid>/publicar", methods=["POST"])
@exige_pagina(P_REG)
def fin_regra_publicar(rid):
    d = _corpo()
    return _tx(lambda cur: repo.publicar_regra(cur, rid, _usuario(), _motivo(d)))


@financeiro_bp.route("/api/financeiro/regras/<int:rid>/arquivar", methods=["POST"])
@exige_pagina(P_REG)
def fin_regra_arquivar(rid):
    d = _corpo()
    return _tx(lambda cur: repo.arquivar_regra(cur, rid, _usuario(), _motivo(d)))


@financeiro_bp.route("/api/financeiro/reprocessar/comissoes", methods=["POST"])
@exige_pagina(P_REP)
def fin_reprocessar_comissoes():
    d = _corpo()
    return _tx(lambda cur: repo.reprocessar_comissoes(cur, _usuario(), _motivo(d)))


# ── custos, matrículas e atribuição ─────────────────────────────────────────
@financeiro_bp.route("/api/financeiro/custos")
@exige_pagina(*TODAS)
def fin_custos():
    return _tx(repo.listar_custos, mes_str(request.args.get("competencia")))


@financeiro_bp.route("/api/financeiro/custos", methods=["POST"])
@exige_pagina(P_REG)
def fin_custo_criar():
    d = _corpo()

    def f(cur):
        v = valor_centavos(d.get("valor"))
        if v is None or v < 0:
            raise ValueError("Valor inválido.")
        return repo.criar_custo(cur, {**d, "valor_centavos": v, "competencia": mes_str(d.get("competencia")),
                                      "data": _data(d.get("data"))}, _usuario())
    return _tx(f)


@financeiro_bp.route("/api/financeiro/custos/midia-mes", methods=["POST"])
@exige_pagina(P_REG)
def fin_custo_midia_mes():
    d = _corpo()

    def f(cur):
        comp = mes_str(d.get("competencia"))
        if not comp:
            raise ValueError("Informe o mês.")
        vals = {k: valor_centavos(d.get(k)) for k in ("google", "meta", "outros")}   # texto inválido → ValueError → 400
        return repo.lancar_midia_mes(cur, comp, vals, _usuario())
    return _tx(f)


@financeiro_bp.route("/api/financeiro/custos/<int:cid>/desativar", methods=["POST"])
@exige_pagina(P_REG)
def fin_custo_desativar(cid):
    d = _corpo()
    return _tx(lambda cur: repo.desativar_custo(cur, cid, _usuario(), _motivo(d)))


@financeiro_bp.route("/api/financeiro/custos/<int:cid>/editar", methods=["POST"])
@exige_pagina(P_REG)
def fin_custo_editar(cid):
    d = _corpo()

    def f(cur):
        motivo = _motivo(d)
        return repo.editar_custo(cur, cid, valor_centavos(d.get("valor")), mes_str(d.get("competencia")), _usuario(), motivo)
    return _tx(f)


@financeiro_bp.route("/api/financeiro/matriculas/sincronizar", methods=["POST"])
@exige_pagina(P_REP)
def fin_sync_matriculas():
    return _tx(lambda cur: repo.sincronizar_matriculas(cur, _usuario()))


@financeiro_bp.route("/api/financeiro/matriculas/historico", methods=["POST"])
@exige_pagina(P_IMP)
def fin_matriculas_historico():
    """Histórico de matrículas antigas: confirmar=0 só confere (prévia); confirmar=1 grava as novas (nunca sobrescreve)."""
    from financeiro import historico
    f = request.files.get("arquivo")
    if not f:
        return jsonify({"ok": False, "error": "Envie o arquivo."}), 400
    conteudo = f.read(MAX_ARQUIVO + 1)
    if len(conteudo) > MAX_ARQUIVO:
        return jsonify({"ok": False, "error": "Arquivo acima de 40 MB."}), 400
    try:
        cab, linhas = imp.ler_arquivo(conteudo, f.filename or "")
    except Exception as e:  # noqa: BLE001 — arquivo ilegível vira 400 com a mensagem
        return jsonify({"ok": False, "error": f"Não consegui ler o arquivo: {e}"}), 400
    if request.form.get("confirmar") == "1":
        return _tx(lambda cur: historico.gravar(cur, cab, linhas, _usuario(), request.form.get("motivo")))

    def ver(cur):
        p = historico.previa(cur, cab, linhas)
        p.pop("_novos")
        return p
    return _tx(ver)


@financeiro_bp.route("/api/financeiro/atribuicao/gerar", methods=["POST"])
@exige_pagina(P_REP)
def fin_atribuicao():
    d = _corpo()
    return _tx(lambda cur: repo.gerar_atribuicoes(cur, _usuario(), bool(d.get("refazer"))))


# ── importação (segundo plano) ─────────────────────────────────────────────
def _rodar(fn, imp_id):
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            fn(cur)
        conn.commit()
    except Exception as e:  # noqa: BLE001
        conn.rollback()
        logger.exception("financeiro: importação %s falhou", imp_id)
        with conn.cursor() as cur:
            cur.execute("UPDATE fin_importacoes SET status = 'erro', erros = erros || %s::jsonb WHERE id = %s",
                        (f'["{type(e).__name__}"]', imp_id))
        conn.commit()
    finally:
        conn.close()


@financeiro_bp.route("/api/financeiro/importacoes")
@exige_pagina(P_IMP, P_CONC, P_CONS)
def fin_importacoes():
    return _tx(repo.listar_importacoes)


@financeiro_bp.route("/api/financeiro/importacoes/previa", methods=["POST"])
@exige_pagina(P_IMP)
def fin_importacao_previa():
    f = request.files.get("arquivo")
    if not f:
        return jsonify({"ok": False, "error": "Envie o arquivo."}), 400
    conteudo = f.read(MAX_ARQUIVO + 1)
    if len(conteudo) > MAX_ARQUIVO:
        return jsonify({"ok": False, "error": "Arquivo acima de 40 MB."}), 400
    nome, usuario = f.filename, _usuario()
    escopo = {"declarado": (request.form.get("escopo") or "").strip() or None}
    hash_ = imp.hash_arquivo(conteudo)

    def criar(cur):
        return repo.criar_importacao(cur, imp.FONTE_REPASSE, imp.FORMATO_REPASSE, nome, hash_, usuario, escopo)
    resp = _tx(criar)
    if resp.__class__ is tuple:
        return resp
    imp_id, ja = resp.get_json()["data"]

    def processar(cur):
        cab, linhas, conferencia = imp.ler_arquivo_conferido(conteudo, nome)
        chaves = set()
        prev = imp.preparar(cab, linhas, set())
        if prev.get("ok"):
            chaves = repo.chaves_existentes(cur, [l["chave_evento"] for l in prev["linhas"] if l["chave_evento"]])
            repo.preencher_chave_base(cur)
            bases = repo.bases_existentes(cur, [imp.chave_base(l["normalizado"]) for l in prev["linhas"]
                                                if l["chave_evento"] and l["chave_evento"] not in chaves])
            if chaves or bases:
                prev = imp.preparar(cab, linhas, chaves, bases)
        imp.anexar_conferencia(prev, conferencia)
        repo.gravar_previa(cur, imp_id, prev, ja)
    threading.Thread(target=_rodar, args=(processar, imp_id), daemon=True).start()
    return jsonify({"ok": True, "importacao_id": imp_id, "arquivo_ja_publicado": ja}), 202


@financeiro_bp.route("/api/financeiro/importacoes/<int:iid>/linhas")
@exige_pagina(P_IMP)
def fin_importacao_linhas(iid):
    lim = request.args.get("limite", "200")
    if not lim.isdigit():
        return jsonify({"ok": False, "error": "limite inválido"}), 400
    return _tx(repo.linhas_importacao, iid, request.args.get("status") or None, min(int(lim), 1000))


@financeiro_bp.route("/api/financeiro/importacoes/<int:iid>/conferencia")
@exige_pagina(P_IMP, P_CONC, P_CONS)
def fin_importacao_conferencia(iid):
    return _tx(repo.relatorio_conferencia, iid)


@financeiro_bp.route("/api/financeiro/importacoes/<int:iid>/publicar", methods=["POST"])
@exige_pagina(P_IMP)
def fin_importacao_publicar(iid):
    usuario = _usuario()

    def marcar(cur):
        cur.execute("UPDATE fin_importacoes SET status = 'publicando' WHERE id = %s AND status = 'previa' RETURNING id", (iid,))
        if not cur.fetchone():
            raise ValueError("Só uma prévia pode ser publicada.")
    r = _tx(marcar)
    if r.__class__ is tuple:
        return r

    def publicar(cur):
        cur.execute("UPDATE fin_importacoes SET status = 'previa' WHERE id = %s", (iid,))
        repo.publicar_importacao(cur, iid, usuario)
    threading.Thread(target=_rodar, args=(publicar, iid), daemon=True).start()
    return jsonify({"ok": True, "importacao_id": iid}), 202


@financeiro_bp.route("/api/financeiro/importacoes/<int:iid>/descartar", methods=["POST"])
@exige_pagina(P_IMP)
def fin_importacao_descartar(iid):
    d = _corpo()
    return _tx(lambda cur: repo.descartar_importacao(cur, iid, _usuario(), _motivo(d)))


# ── pendências ─────────────────────────────────────────────────────────────
@financeiro_bp.route("/api/financeiro/pendencias")
@exige_pagina(P_CONC, P_IMP, P_CONS)
def fin_pendencias():
    a = request.args

    def f(cur):
        return {"resumo": repo.resumo_pendencias(cur),
                "itens": repo.listar_pendencias(cur, a.get("tipo") or None, a.get("status") or "aberta",
                                                min(int(a.get("limite", 200)), 1000), int(a.get("offset", 0)))}
    return _tx(f)


@financeiro_bp.route("/api/financeiro/pendencias/<int:pid>/resolver", methods=["POST"])
@exige_pagina(P_CONC)
def fin_pendencia_resolver(pid):
    d = _corpo()
    return _tx(lambda cur: repo.resolver_pendencia(cur, pid, _usuario(), (d.get("resolucao") or "").strip(),
                                                   d.get("acao") or "resolvida", d.get("matricula_id")))


# ── repasses e conciliação ─────────────────────────────────────────────────
@financeiro_bp.route("/api/financeiro/repasses")
@exige_pagina(P_CONC, P_CONS)
def fin_repasses():
    return _tx(repo.listar_repasses)


@financeiro_bp.route("/api/financeiro/repasses", methods=["POST"])
@exige_pagina(P_CONC)
def fin_repasse_criar():
    d = _corpo()

    def f(cur):
        v = valor_centavos(d.get("valor"))
        if not v or v <= 0 or not d.get("data_recebimento"):
            raise ValueError("Data do recebimento e valor positivo são obrigatórios.")
        return repo.criar_repasse(cur, {**d, "valor_centavos": v, "data_recebimento": _data(d["data_recebimento"]),
                                        "periodo_inicio": _data(d.get("periodo_inicio")),
                                        "periodo_fim": _data(d.get("periodo_fim"))}, _usuario())
    return _tx(f)


@financeiro_bp.route("/api/financeiro/repasses/<int:rid>/confirmar", methods=["POST"])
@exige_pagina(P_CONC)
def fin_repasse_confirmar(rid):
    d = _corpo()
    return _tx(lambda cur: repo.confirmar_repasse(cur, rid, _usuario(), _motivo(d)))


@financeiro_bp.route("/api/financeiro/repasses/<int:rid>/cancelar", methods=["POST"])
@exige_pagina(P_CONC)
def fin_repasse_cancelar(rid):
    d = _corpo()
    return _tx(lambda cur: repo.cancelar_repasse(cur, rid, _usuario(), _motivo(d)))


@financeiro_bp.route("/api/financeiro/repasses/<int:rid>/sugestao")
@exige_pagina(P_CONC)
def fin_repasse_sugestao(rid):
    return _tx(repo.sugerir_alocacao, rid, request.args.get("tipo") or None)


@financeiro_bp.route("/api/financeiro/repasses/<int:rid>/alocar", methods=["POST"])
@exige_pagina(P_CONC)
def fin_repasse_alocar(rid):
    d = _corpo()
    return _tx(lambda cur: repo.alocar(cur, rid, d.get("itens") or [], _usuario(), _motivo(d)))


@financeiro_bp.route("/api/financeiro/conciliacoes/<int:cid>/desfazer", methods=["POST"])
@exige_pagina(P_CONC)
def fin_conciliacao_desfazer(cid):
    d = _corpo()
    return _tx(lambda cur: repo.desfazer_alocacao(cur, cid, _usuario(), _motivo(d)))


@financeiro_bp.route("/api/financeiro/conciliacao")
@exige_pagina(P_CONC, P_CONS)
def fin_conciliacao():
    return _tx(repo.conciliacao_resumo, _data(request.args.get("de")), _data(request.args.get("ate")))


# ── cobertura e métricas ───────────────────────────────────────────────────
@financeiro_bp.route("/api/financeiro/cobertura")
@exige_pagina(*TODAS)
def fin_cobertura():
    return _tx(repo.listar_cobertura)


@financeiro_bp.route("/api/financeiro/cobertura", methods=["POST"])
@exige_pagina(P_CONC, P_REG)
def fin_cobertura_marcar():
    d = _corpo()
    if str(d.get("fonte") or "").startswith("custos_") and not tem_alguma_pagina(P_REG):
        return jsonify({"ok": False, "error": "Cobertura de custos exige a permissão de regras e custos."}), 403
    return _tx(lambda cur: repo.marcar_cobertura(cur, d.get("fonte"), mes_str(d.get("competencia")), d.get("status"),
                                                 _usuario(), (d.get("observacao") or "").strip() or None))


def _filtros():
    a = request.args
    return {k: a.get(k) for k in (*repo.FILTROS, "canal") if a.get(k)}


@financeiro_bp.route("/api/financeiro/metricas")
@exige_pagina(*TODAS)
def fin_metricas():
    a = request.args

    def f(cur):
        coorte = mes_str(a.get("coorte"))
        if not coorte:
            raise ValueError("Informe a coorte (AAAA-MM).")
        corte = _data(a.get("data_corte")) or date.today()
        return repo.metricas_coorte(cur, coorte, corte, _filtros(), min(int(a.get("meses", 12)), 36))
    return _tx(f)


@financeiro_bp.route("/api/financeiro/metricas/reprocessar", methods=["POST"])
@exige_pagina(P_REP)
def fin_metricas_reprocessar():
    """Calcula e grava a fotografia (fin_calculos_versoes) com versão de regras, lotes e data de corte."""
    d = _corpo()

    def f(cur):
        coorte = mes_str(d.get("coorte"))
        corte = _data(d.get("data_corte")) or date.today()
        filtros = {k: d.get(k) for k in (*repo.FILTROS, "canal") if d.get(k)}
        r = repo.metricas_coorte(cur, coorte, corte, filtros, min(int(d.get("meses", 12)), 36))
        r["calculo_id"] = repo.gravar_calculo(cur, r, filtros, corte, _usuario())
        repo.auditar(cur, _usuario(), "calculo", r["calculo_id"], "reprocessar", _motivo(d, obrigatorio=False))
        return r
    return _tx(f)


# ── etapa 5: dashboards gerenciais (só leitura; fórmulas no motor) ─────────
def _dash_params():
    from financeiro.normaliza import soma_meses
    a = request.args
    hoje = date.today()
    ate = mes_str(a.get("ate")) or hoje.replace(day=1)
    de = mes_str(a.get("de")) or soma_meses(ate, -5)
    if de > ate:
        raise ValueError("Coorte inicial depois da final.")
    if (ate.year - de.year) * 12 + ate.month - de.month > 35:
        raise ValueError("Período máximo de 36 coortes.")
    corte = _data(a.get("data_corte")) or hoje
    filtros = {k: a.get(k) for k in painel.FILTROS if a.get(k)}
    return de, ate, corte, filtros, a.get("dim") or None


def _dash_dados(visao):
    de, ate, corte, filtros, dim = _dash_params()
    chave = painel.chave_cache(visao, de, ate, corte, filtros, dim)

    def calcular():
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                if not repo.instalado(cur):
                    raise ValueError("Módulo financeiro não instalado neste banco.")
                return painel.montar(cur, visao, filtros, de, ate, corte, dim)
        finally:
            conn.close()
    return painel.com_cache(chave, calcular, forcar=request.args.get("fresh") == "1")


@financeiro_bp.route("/api/financeiro/opcoes")
@exige_pagina(P_DASH, P_CONS, P_SIM)
def fin_opcoes():
    """Valores existentes para os filtros (polo, curso, modalidade, nível, instituição, campanha)."""
    def f(cur):
        out = {}
        for col in ("polo", "curso", "modalidade", "nivel", "instituicao_codigo"):
            cur.execute(f"""SELECT DISTINCT {col} FROM fin_matriculas WHERE valida AND COALESCE({col}, '') <> ''
                            ORDER BY 1 LIMIT 2000""")
            out[col] = [r[0] for r in cur.fetchall()]
        cur.execute("""SELECT DISTINCT campanha FROM fin_atribuicoes WHERE vigente AND COALESCE(campanha, '') <> ''
                       ORDER BY 1 LIMIT 2000""")
        out["campanha"] = [r[0] for r in cur.fetchall()]
        return out
    return _tx(f)


@financeiro_bp.route("/api/financeiro/preparacao")
@exige_pagina(*TODAS, P_DASH, P_SIM)
def fin_preparacao():
    """Central de preparação: fontes, configurações, pendências e indicadores habilitados (só leitura)."""
    try:
        corte = date.fromisoformat(request.args.get("data_corte") or date.today().isoformat())
    except ValueError:
        return jsonify({"ok": False, "error": "Data de corte inválida."}), 400
    return _tx(lambda cur: painel.preparacao(cur, corte))


@financeiro_bp.route("/api/financeiro/custos/midia-sugestao")
@exige_pagina(P_REG)
def fin_midia_sugestao():
    """Gasto de mídia que as integrações já trazem no mês (Meta), para conferir antes de lançar. Não grava."""
    def f(cur):
        comp = mes_str(request.args.get("competencia"))
        if not comp:
            raise ValueError("Informe o mês.")
        return painel.sugestao_midia(cur, comp)
    return _tx(f)


@financeiro_bp.route("/api/financeiro/simulador/rapida", methods=["POST"])
@exige_pagina(P_SIM)
def fin_sim_rapida():
    """Hipótese simplificada (orçamento, CAC, LTV); sem banco e sem gravar nada."""
    from financeiro import simulador as sim_
    d = _corpo()
    try:
        return jsonify({"ok": True, "data": _seguro(sim_.rapida(d.get("orcamento"), d.get("cac"), d.get("ltv"), d.get("horizonte_meses"), d.get("meta_ltv_cac")))})
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@financeiro_bp.route("/api/financeiro/mes")
@exige_pagina(P_DASH, P_CONS)
def fin_resultado_mes():
    """Resultado do mês do repasse (mês do pagamento do aluno): repasse − despesas do mês.
    Sem ciclo: os 6 meses até o mês. Com ciclo (do Dashboard Comercial): os meses do ciclo e o total dele."""
    def f(cur):
        ultimo = painel.ultimo_mes_repasse(cur)
        ciclos = painel.ciclos_comerciais(cur)
        nome = (request.args.get("ciclo") or "").strip()
        ciclo = next((c for c in ciclos if c["nome"] == nome), None)
        if nome and not ciclo:
            raise ValueError(f"Ciclo não encontrado: {nome}")
        m = mes_str(request.args.get("mes"))
        ini = fim = None
        if ciclo:
            ini, fim = mes_str(ciclo["inicio"]), mes_str(ciclo["fim"])
            if not m or not (ini <= m <= fim):   # sem mês (ou fora do ciclo): o último do ciclo com relatório
                m = max(ini, min(fim, ultimo)) if ultimo else fim
        m = m or ultimo or date.today().replace(day=1)
        chave = painel.chave_cache("mes", m, ini, fim)
        r = painel.com_cache(chave, lambda: _calc_mes(m, ini, fim), forcar=request.args.get("fresh") == "1")
        return {**r, "ultimo_mes_com_repasse": ultimo.strftime("%Y-%m") if ultimo else None,
                "ciclos": ciclos, "ciclo": ciclo}
    return _tx(f)


@financeiro_bp.route("/api/financeiro/ciclos/comparar")
@exige_pagina(P_DASH, P_CONS)
def fin_ciclos_comparar():
    """Até três ciclos do Dashboard Comercial lado a lado (?ciclos=26.2,26.1)."""
    nomes = [n.strip() for n in (request.args.get("ciclos") or "").split(",") if n.strip()]

    def f(cur):
        if not nomes:
            raise ValueError("Escolha ao menos um ciclo.")
        chave = painel.chave_cache("ciclos", nomes[:3])
        return painel.com_cache(chave, lambda: _calc_ciclos(nomes), forcar=request.args.get("fresh") == "1")
    return _tx(f)


def _calc_ciclos(nomes):
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            return painel.ciclos_comparados(cur, nomes)
    finally:
        conn.close()


@financeiro_bp.route("/api/financeiro/fechamento/<acao>", methods=["POST"])
@exige_pagina(P_REG)
def fin_fechamento(acao):
    """Conferir (fechar) ou reabrir o mês do repasse. Motivo obrigatório; fica na auditoria."""
    d = _corpo()

    def f(cur):
        m = mes_str(d.get("mes"))
        if not m:
            raise ValueError("Informe o mês.")
        if acao == "fechar":
            r = repo.fechar_mes(cur, m, _usuario(), _motivo(d))
        elif acao == "reabrir":
            r = repo.reabrir_mes(cur, m, _usuario(), _motivo(d))
        else:
            raise ValueError("Ação inválida.")
        painel.limpar_cache()
        return r
    return _tx(f)


def _calc_mes(m, ini=None, fim=None):
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            return painel.resultado_mes(cur, m, ini, fim)
    finally:
        conn.close()


@financeiro_bp.route("/api/financeiro/dash/<visao>")
@exige_pagina(P_DASH, P_CONS)
def fin_dash(visao):
    try:
        return jsonify({"ok": True, "data": _seguro(_dash_dados(visao))})
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    except Exception:  # noqa: BLE001
        logger.exception("financeiro: dashboard %s", visao)
        return jsonify({"ok": False, "error": "Erro interno."}), 500


@financeiro_bp.route("/api/financeiro/dash/<visao>/exportar")
@exige_pagina(P_DASH, P_CONS)
def fin_dash_exportar(visao):
    """CSV (;) da visão com valor, status, cobertura, numerador, denominador e motivo de cada indicador."""
    import csv
    import io
    from flask import Response
    try:
        dados = _dash_dados(visao)
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    cab, linhas = painel.linhas_exportacao(_seguro(dados))
    linhas = [[_celula_segura(v) for v in l] for l in linhas]
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";")
    w.writerow([f"# visão={visao}", f"coortes={dados['coorte_de']}..{dados['coorte_ate']}", f"corte={dados['data_corte']}",
                f"filtros={dados['filtros']}", f"motor={dados['motor_versao']}"])
    w.writerow(cab)
    for l in linhas:
        w.writerow(["" if v is None else (str(v).replace(".", ",") if isinstance(v, (int, float)) or
                    (isinstance(v, str) and v.replace(".", "", 1).replace("-", "", 1).isdigit()) else v) for v in l])
    repo_log = f"financeiro_{visao}_{dados['coorte_de'][:7]}_{dados['coorte_ate'][:7]}.csv"
    return Response("\ufeff" + buf.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename={repo_log}"})


def _celula_segura(v):
    """Texto vindo de fora (UTM, anúncio, polo) que começa com = + - @ é executado pelo Excel: prefixa com '."""
    if isinstance(v, str) and v[:1] in ("=", "+", "-", "@", "\t", "\r"):
        if not v.replace(".", "", 1).replace(",", "", 1).lstrip("-").isdigit():
            return "'" + v
    return v


# ── etapa 6: planejamento e simulação (projeções; fórmulas no motor/simulador) ──
def _csv(linhas, nome):
    import csv
    import io
    from flask import Response
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";")
    for l in _seguro(linhas):
        l = [_celula_segura(v) for v in l]
        w.writerow(["" if v is None else (str(v).replace(".", ",") if isinstance(v, (int, float)) or
                    (isinstance(v, str) and v.replace(".", "", 1).replace("-", "", 1).isdigit()) else v) for v in l])
    return Response("﻿" + buf.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename={nome}"})


def _json_ou_400(fn):
    try:
        return jsonify({"ok": True, "data": _seguro(fn())})
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    except Exception:  # noqa: BLE001
        logger.exception("financeiro: simulador")
        return jsonify({"ok": False, "error": "Erro interno."}), 500


@financeiro_bp.route("/api/financeiro/simulador/historico")
@exige_pagina(P_SIM, P_CONS)
def fin_sim_historico():
    """Premissas sugeridas pelo histórico (realizado / estimativa / indisponível). Cache de 5 min."""
    from financeiro import planejamento as plan

    def f():
        de, ate, corte, filtros, _ = _dash_params()

        def calcular():
            conn = get_conn()
            try:
                with conn.cursor() as cur:
                    if not repo.instalado(cur):
                        raise ValueError("Módulo financeiro não instalado neste banco.")
                    return plan.sugerir_premissas(cur, de, ate, corte, filtros)
            finally:
                conn.close()
        return painel.com_cache(painel.chave_cache("sim_hist", de, ate, corte, filtros), calcular,
                                forcar=request.args.get("fresh") == "1")
    return _json_ou_400(f)


@financeiro_bp.route("/api/financeiro/simulador/simular", methods=["POST"])
@exige_pagina(P_SIM, P_CONS)
def fin_sim_simular():
    """Cálculo puro e leve (sem banco): projeção, coorte de referência, CAC máximo, cenários e distribuição."""
    from financeiro import simulador as sim
    d = _corpo()
    return _json_ou_400(lambda: sim.simular(d.get("premissas") or {}, d.get("distribuicao")))


@financeiro_bp.route("/api/financeiro/simulador/exportar", methods=["POST"])
@exige_pagina(P_SIM, P_CONS)
def fin_sim_exportar():
    from financeiro import planejamento as plan
    from financeiro import simulador as sim
    d = _corpo()
    try:
        r = sim.simular(d.get("premissas") or {}, d.get("distribuicao"))
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    return _csv(plan.linhas_csv_simulacao(r), f"simulacao_{r['inicio']}_{r['horizonte_meses']}m.csv")


@financeiro_bp.route("/api/financeiro/simulador/cenarios")
@exige_pagina(P_SIM, P_CONS)
def fin_sim_cenarios():
    from financeiro import planejamento as plan
    return _tx(plan.listar_cenarios, request.args.get("arquivados") == "1")


@financeiro_bp.route("/api/financeiro/simulador/cenarios/<int:cid>")
@exige_pagina(P_SIM, P_CONS)
def fin_sim_cenario(cid):
    from financeiro import planejamento as plan
    return _tx(plan.obter_cenario, cid)


@financeiro_bp.route("/api/financeiro/simulador/cenarios", methods=["POST"])
@exige_pagina(P_SIM)
def fin_sim_cenario_criar():
    from financeiro import planejamento as plan
    d = _corpo()
    return _tx(lambda cur: plan.salvar_cenario(cur, d, _usuario()))


@financeiro_bp.route("/api/financeiro/simulador/cenarios/<int:cid>", methods=["PUT"])
@exige_pagina(P_SIM)
def fin_sim_cenario_alterar(cid):
    from financeiro import planejamento as plan
    d = _corpo()
    return _tx(lambda cur: plan.salvar_cenario(cur, d, _usuario(), cid))


@financeiro_bp.route("/api/financeiro/simulador/cenarios/<int:cid>/arquivar", methods=["POST"])
@exige_pagina(P_SIM)
def fin_sim_cenario_arquivar(cid):
    from financeiro import planejamento as plan
    d = _corpo()
    return _tx(lambda cur: plan.arquivar_cenario(cur, cid, _usuario(), _motivo(d, obrigatorio=False)))


def _ids():
    try:
        return [int(x) for x in (request.args.get("ids") or "").split(",") if x.strip()]
    except ValueError as e:
        raise ValueError("Lista de cenários inválida.") from e


@financeiro_bp.route("/api/financeiro/simulador/cenarios/comparar")
@exige_pagina(P_SIM, P_CONS)
def fin_sim_comparar():
    from financeiro import planejamento as plan
    try:
        ids = _ids()
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    return _tx(plan.comparar_cenarios, ids)


@financeiro_bp.route("/api/financeiro/simulador/cenarios/comparar/exportar")
@exige_pagina(P_SIM, P_CONS)
def fin_sim_comparar_exportar():
    from financeiro import planejamento as plan
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            c = plan.comparar_cenarios(cur, _ids())
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    finally:
        conn.close()
    return _csv(plan.linhas_csv_comparacao(c), "comparacao_cenarios.csv")


@financeiro_bp.route("/api/financeiro/simulador/cenarios/<int:cid>/exportar")
@exige_pagina(P_SIM, P_CONS)
def fin_sim_cenario_exportar(cid):
    from financeiro import planejamento as plan
    from financeiro import simulador as sim
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            c = plan.obter_cenario(cur, cid)
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    finally:
        conn.close()
    try:
        r = sim.simular(c["premissas"], c["distribuicao"])
    except ValueError as e:
        return jsonify({"ok": False, "error": str(e)}), 400
    linhas = [[f"# cenario={c['nome']}", f"revisao={c['revisao']}", f"atualizado_por={c['atualizado_por']}"]]
    return _csv(linhas + plan.linhas_csv_simulacao(r), f"cenario_{cid}_rev{c['revisao']}.csv")


def _versao_metas():
    """Muda quando uma meta ou um cenário muda: o cache não serve acompanhamento velho."""
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            if not repo.instalado(cur):
                return None
            cur.execute("""SELECT COUNT(*), COALESCE(MAX(id), 0), COUNT(*) FILTER (WHERE ativo),
                                  (SELECT COALESCE(MAX(atualizado_em)::text, '') FROM fin_cenarios) FROM fin_metas""")
            return cur.fetchone()
    finally:
        conn.close()


@financeiro_bp.route("/api/financeiro/metas/acompanhamento")
@exige_pagina(P_SIM, P_CONS, P_DASH)
def fin_metas_acompanhamento():
    """Realizado (motor) × meta × projeção do cenário vinculado. Cache de 5 min."""
    from financeiro import planejamento as plan

    def f():
        corte = _data(request.args.get("data_corte")) or date.today()

        def calcular():
            conn = get_conn()
            try:
                with conn.cursor() as cur:
                    if not repo.instalado(cur):
                        raise ValueError("Módulo financeiro não instalado neste banco.")
                    return {"metas": plan.acompanhar_metas(cur, corte), "data_corte": corte.isoformat(),
                            "indicadores": {k: v[1] for k, v in plan.INDICADORES_META.items()}}
            finally:
                conn.close()
        return painel.com_cache(painel.chave_cache("metas", corte, _versao_metas()), calcular,
                                forcar=request.args.get("fresh") == "1")
    return _json_ou_400(f)


@financeiro_bp.route("/api/financeiro/metas", methods=["POST"])
@exige_pagina(P_SIM)
def fin_meta_criar():
    from financeiro import planejamento as plan
    d = _corpo()
    return _tx(lambda cur: plan.salvar_meta(cur, d, _usuario()))


@financeiro_bp.route("/api/financeiro/metas/<int:mid>/desativar", methods=["POST"])
@exige_pagina(P_SIM)
def fin_meta_desativar(mid):
    from financeiro import planejamento as plan
    d = _corpo()
    return _tx(lambda cur: plan.desativar_meta(cur, mid, _usuario(), _motivo(d, obrigatorio=False)))
