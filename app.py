"""
eduit. — Gestão Acadêmica (Flask).

Uso:
    python app.py
    Acesse http://localhost:5001
"""

import sys, os, io, logging, warnings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stderr,
)

warnings.filterwarnings("ignore", message=".*collation.*")

if sys.platform == "win32":
    for _s in ("stdout", "stderr"):
        _orig = getattr(sys, _s)
        if hasattr(_orig, "buffer"):
            try:
                setattr(sys, _s, io.TextIOWrapper(_orig.buffer, encoding="utf-8", errors="replace", line_buffering=True))
            except Exception:
                pass

import time
from pathlib import Path
from dotenv import load_dotenv
from flask import Flask, session, request

from entrega_web import configurar_entrega, versao_estaticos
from seguranca import chave_da_sessao, configurar_cookies

load_dotenv(Path(__file__).parent / ".env")

app = Flask(__name__)
# Sem SECRET_KEY: chave aleatória por processo (nunca a chave pública antiga). Ver seguranca.py.
app.secret_key = chave_da_sessao()
configurar_cookies(app)


def _static_cache_bust() -> str:
    """Versão dos assets estáticos (?v=): hash do conteúdo de static/ (muda só quando um arquivo muda)."""
    try:
        return versao_estaticos(Path(__file__).parent / "static")
    except OSError:
        return str(int(time.time()))


app.config["CACHE_BUST"] = _static_cache_bust()

# Compressão (HTML/JSON/JS/CSS) e estáticos fora das threads do Flask, com cache por versão.
# Ver entrega_web.py e a decisão de 25/11/2026 no AGENTS.md.
configurar_entrega(app, Path(__file__).parent / "static", app.config["CACHE_BUST"])


def kommo_web_base_url() -> str:
    """URL base do Kommo no navegador (sem /api/v4), ex.: https://subdominio.kommo.com"""
    w = os.getenv("KOMMO_WEB_URL", "").strip().rstrip("/")
    if w:
        return w
    b = os.getenv("KOMMO_BASE_URL", "https://admamoeduitcombr.kommo.com").strip().rstrip("/")
    if "/api" in b:
        b = b.split("/api", 1)[0].rstrip("/")
    return b or "https://admamoeduitcombr.kommo.com"


@app.context_processor
def inject_kommo_web_base():
    return {"kommo_web_base": kommo_web_base_url()}


from routes.disparador_whatsapp import whatsapp_tool_base_url, url_disparador_do_usuario


@app.context_processor
def inject_whatsapp_tool_base():
    return {"whatsapp_tool_base": whatsapp_tool_base_url()}


@app.context_processor
def inject_disparador_whatsapp_url():
    """Chamável no Jinja: a mesma função que a API /api/disparador-whatsapp/url usa."""
    return {"disparador_whatsapp_url": url_disparador_do_usuario}


@app.context_processor
def inject_consultores_academicos_admin():
    """Lista de consultores acadêmicos (app_users) para admin e Supervisor Acadêmico."""
    try:
        role, _, categoria = _nav_load_user_data()
        from helpers import list_consultores_academicos, user_has_disparador_full_access
        if not user_has_disparador_full_access(role, categoria):
            return {"consultores_academicos_admin": []}
        return {"consultores_academicos_admin": list_consultores_academicos()}
    except Exception:
        return {"consultores_academicos_admin": []}


@app.context_processor
def inject_abas_disparador_permitidas():
    """Lista de slugs curtos das abas do Disparador WhatsApp que o usuario
    logado pode ver. None = sem filtro (admin ou compat de quem nao tem
    sub-permissoes setadas). Consumida pelo _disparador_whatsapp.html pra
    anexar ?abas_permitidas= na URL do iframe."""
    try:
        from helpers import compute_abas_disparador_permitidas
        role, pages, _ = _nav_load_user_data()
        return {
            "abas_disparador_permitidas": compute_abas_disparador_permitidas(role, pages),
        }
    except Exception:
        return {"abas_disparador_permitidas": None}


@app.context_processor
def inject_static_version():
    return {"_v": app.config.get("CACHE_BUST", "1")}


# ── Permissões de navegação injetadas no template (sem flash de UI) ───────
# A regra mora em navegacao.py (Fase 4, etapa 1): o /api/me devolve o mesmo resultado.
import navegacao as _navegacao
import telas_aposentadas as _telas_aposentadas
from db import get_conn as _nav_get_conn

_NAV_ALWAYS = _navegacao.SEMPRE
_NAV_ADMIN_ONLY = _navegacao.SO_ADMIN
_NAV_KNOWN_PAGES = _navegacao.CONHECIDAS
_nav_load_user_data = _navegacao.carregar_usuario


@app.context_processor
def inject_nav_perms():
    menu = _navegacao.menu_do_usuario()
    _aposentadas = _telas_aposentadas.paginas_aposentadas()
    return {
        "nav_role": menu.role,
        "nav_pages": sorted(menu.pages),
        "nav_categoria": menu.categoria,
        "nav_is_admin": menu.is_admin,
        "nav_is_comercial": menu.is_comercial,
        "nav_is_suporte_comercial": menu.is_suporte_comercial,
        "nav_can": menu.pode,
        "nav_aposentada": _aposentadas.__contains__,
        "nav_initial_page": menu.pagina_inicial,
        "nav_allowed_pages": menu.paginas_permitidas(),
        "nav_secoes": menu.secoes(),
        "nav_telas_front_novo": sorted(_navegacao.TELAS_FRONT_NOVO),
    }


from collections import deque

_sync_running = False
_sync_proc = None
_sync_logs = deque(maxlen=500)
_update_running = False
_update_logs = deque(maxlen=500)

def _add_sync_log(msg):
    import datetime
    _sync_logs.append(f"[{datetime.datetime.now().strftime('%H:%M:%S')}] {msg}")

def _add_update_log(msg):
    import datetime
    _update_logs.append(f"[{datetime.datetime.now().strftime('%H:%M:%S')}] {msg}")

# ── Registrar Blueprints ──────────────────────────────────────────────────

from routes.auth import auth_bp
from routes.dashboard import dashboard_bp, warm_academic_sumidos_cache
from routes.crm import crm_bp
from routes.upload import upload_bp
from routes.engagement import engagement_bp, register_engagement_job
from routes.config import config_bp, init_scheduler, _load_schedules_from_db, register_delta_interval, register_aceite_reconcile, register_responsible_history_job
from routes.logs import logs_bp
from routes.kommo_sync import kommo_bp, register_funnel_cache_job
from routes.bwipo_sync import bwipo_bp, register_bwipo_sync_job
from routes.match_merge import match_merge_bp
from routes.financeiro import financeiro_bp
from routes.comercial_rgm import comercial_rgm_bp
from routes.ativacoes import ativacoes_bp
from routes.avisos import avisos_bp
from routes.kommo_dispatcher import kommo_dispatcher_bp
from routes.leads_parados import leads_parados_bp
from routes.campanhas_midia import campanhas_midia_bp
from routes.minha_performance import minha_performance_bp
from routes.repasse import repasse_bp
from routes.supervisor_dashboard import supervisor_dashboard_bp
from routes.meus_atendimentos import meus_atendimentos_bp
from routes.premiacoes_internas import premiacoes_internas_bp
from routes.inadimplencia import inadimplencia_bp
from routes.inad_historico import inad_historico_bp
from routes.disparador_whatsapp import disparador_whatsapp_bp
from routes.page_views import page_views_bp
from routes.solicitacoes_ti import solicitacoes_ti_bp
from routes.captacao import captacao_bp
from routes.siaa import siaa_bp
from routes.match_inadimplentes import match_inadimplentes_bp
from routes.materias_alunos import materias_alunos_bp
from routes.academico_interacoes import academico_interacoes_bp
from routes.blog_posts import blog_posts_bp, register_blog_schedule_job
from routes.inscricao import inscricao_bp
from routes.vocacional import vocacional_bp
from routes.inscricao_auto import inscricao_auto_bp
from routes.tracker_tarefas import tracker_tarefas_bp
from routes.conexao_siaa import conexao_siaa_bp
from routes.assistente_ia import assistente_ia_bp
from routes.telas_aposentadas import telas_aposentadas_bp
from routes.dist_comercial_schedule import (
    dist_comercial_schedule_bp,
    register_dist_comercial_schedule_job,
)

app.register_blueprint(auth_bp)
app.register_blueprint(dashboard_bp)
app.register_blueprint(crm_bp)
app.register_blueprint(upload_bp)
app.register_blueprint(engagement_bp)
app.register_blueprint(config_bp)
app.register_blueprint(logs_bp)
app.register_blueprint(kommo_bp)
app.register_blueprint(bwipo_bp)
app.register_blueprint(match_merge_bp)
app.register_blueprint(financeiro_bp)
app.register_blueprint(comercial_rgm_bp)
app.register_blueprint(ativacoes_bp)
app.register_blueprint(avisos_bp)
app.register_blueprint(kommo_dispatcher_bp)
app.register_blueprint(leads_parados_bp)
app.register_blueprint(campanhas_midia_bp)
app.register_blueprint(minha_performance_bp)
app.register_blueprint(repasse_bp)
app.register_blueprint(supervisor_dashboard_bp)
app.register_blueprint(meus_atendimentos_bp)
app.register_blueprint(premiacoes_internas_bp)
app.register_blueprint(inadimplencia_bp)
app.register_blueprint(inad_historico_bp)
app.register_blueprint(disparador_whatsapp_bp)
from routes.simulador import simulador_bp
app.register_blueprint(simulador_bp)
app.register_blueprint(page_views_bp)
app.register_blueprint(assistente_ia_bp)
# MCP externo (08/12/2026): login do OAuth, sessão da gestão e gateway do mcp_service/. Ver routes/mcp_externo.py.
from routes.mcp_externo import mcp_externo_bp
app.register_blueprint(mcp_externo_bp)
app.register_blueprint(telas_aposentadas_bp)
app.register_blueprint(solicitacoes_ti_bp)
app.register_blueprint(captacao_bp)
app.register_blueprint(siaa_bp)
app.register_blueprint(match_inadimplentes_bp)
app.register_blueprint(materias_alunos_bp)
app.register_blueprint(academico_interacoes_bp)
app.register_blueprint(blog_posts_bp)
app.register_blueprint(inscricao_bp)
app.register_blueprint(vocacional_bp)
app.register_blueprint(inscricao_auto_bp)
app.register_blueprint(tracker_tarefas_bp)
app.register_blueprint(conexao_siaa_bp)
app.register_blueprint(dist_comercial_schedule_bp)
from routes.bwipo_precos import bwipo_precos_bp
app.register_blueprint(bwipo_precos_bp)
from routes.motor_ativacoes import motor_ativacoes_bp
from routes.motor_reprise import motor_reprise_bp
from routes.motor_resultados import motor_resultados_bp
app.register_blueprint(motor_ativacoes_bp)
app.register_blueprint(motor_reprise_bp)
app.register_blueprint(motor_resultados_bp)
# Simulador comercial (Treinamento Bwipo): roda no próprio serviço do EasyPanel; a aba só mostra.
app.config["SIMULADOR_URL"] = os.getenv("SIMULADOR_URL", "https://banco-treinmento.6tqx2r.easypanel.host").rstrip("/")
# Avaliação Acadêmica (08/12): serviço próprio (repo treinamento_acad); sem padrão até ser publicado.
app.config["SIMULADOR_ACADEMICO_URL"] = os.getenv("SIMULADOR_ACADEMICO_URL", "").rstrip("/")

# Front novo (React + TS) em /app/ — Fase 4, etapa 2. Ver routes/front_novo.py.
from routes.front_novo import front_novo_bp
app.register_blueprint(front_novo_bp)

# Telas fixadas por usuário (Fase 4, etapa 3). Rota do próprio usuário.
from routes.fixadas import fixadas_bp
app.register_blueprint(fixadas_bp)

# ── Atualizar Preço — rotas do webapp standalone integrado ────────────────
try:
    from routes.atualizar_preco_app import app as _preco_app
    from permissoes import exige_pagina as _exige_pagina
    # Estas rotas publicam preço nos sites, na IA e no CRM: só quem tem uma das telas de preço.
    _so_precos = _exige_pagina("atualizar_preco", "precos_bwipo")
    for _rule in list(_preco_app.url_map.iter_rules()):
        _ep = _rule.endpoint
        if _rule.rule.startswith('/api/') and _ep in _preco_app.view_functions:
            _methods = [m for m in _rule.methods if m not in ('HEAD', 'OPTIONS')]
            if _methods:
                try:
                    app.add_url_rule(
                        _rule.rule,
                        endpoint='preco_' + _ep,
                        view_func=_so_precos(_preco_app.view_functions[_ep]),
                        methods=_methods,
                    )
                except (AssertionError, ValueError):
                    pass
except Exception as _e:
    import logging as _logging
    _logging.getLogger(__name__).warning(f"Atualizar Preco routes not loaded: {_e}")

# ── Permissão por página nas rotas que não checavam (26/11) ───────────────
# Depois de registrar todas as rotas: embrulha cada endpoint de
# permissoes.PAGINAS_POR_ENDPOINT com exige_pagina (403 sem a página).
from permissoes import aplicar_mapa as _aplicar_mapa_permissoes
_endpoints_faltando = _aplicar_mapa_permissoes(app)
if _endpoints_faltando:
    import logging as _logging
    _logging.getLogger(__name__).warning(
        "Permissão: endpoints do mapa não registrados: %s", ", ".join(_endpoints_faltando)
    )

# ── Inicialização do banco ────────────────────────────────────────────────

from db import (
    _ensure_schedules_table,
    _ensure_turmas_table,
    _ensure_ciclos_table,
    _ensure_ciclos_comercial_table,
    _ensure_turmas_comercial_table,
    _ensure_ciclo_atual_comercial_table,
    _ensure_users_table,
    _ensure_academico_interacoes_page,
    _ensure_suporte_comercial_users,
    _ensure_xl_snapshots_table,
    _ensure_inad_hist_tables,
    _ensure_engagement_tables,
    _ensure_avisos_tables,
    _ensure_siaa_incidentes_table,
    _ensure_inscricao_alerta_table,
    _ensure_page_views_table,
    _ensure_nav_fixadas_table,
    _ensure_funnel_log_table,
    _ensure_premiacao_tables,
    _ensure_premiacao_interna_tables,
    _ensure_app_users_delete_fks,
    _ensure_ti_chamado_tables,
    _ensure_chamados_ti_page,
    _ensure_materias_alunos_tables,
    _ensure_pix_nivel_tables,
    _ensure_pix_faixa_tables,
    _ensure_suporte_tables,
    _ensure_dist_comercial_schedule_tables,
    _ensure_bwipo_sync_tables,
    _ensure_financeiro_tables,
    _ensure_bwipo_sync_page,
    _ensure_bwipo_comercial_page,
    _ensure_precos_bwipo_page,
    _ensure_campanhas_midia_page,
)

_ensure_schedules_table()
_ensure_turmas_table()
_ensure_ciclos_table()
_ensure_ciclos_comercial_table()
_ensure_turmas_comercial_table()
_ensure_ciclo_atual_comercial_table()
_ensure_users_table()
import troca_senha  # noqa: E402
troca_senha.garantir_coluna(_nav_get_conn)  # app_users.precisa_trocar_senha (26/11)
_ensure_academico_interacoes_page()
_ensure_suporte_comercial_users()
_ensure_xl_snapshots_table()
_ensure_inad_hist_tables()
_ensure_engagement_tables()
_ensure_avisos_tables()
_ensure_siaa_incidentes_table()
_ensure_inscricao_alerta_table()
_ensure_page_views_table()
_ensure_nav_fixadas_table()
_ensure_funnel_log_table()
_ensure_premiacao_tables()
_ensure_premiacao_interna_tables()
_ensure_app_users_delete_fks()
_ensure_ti_chamado_tables()
_ensure_chamados_ti_page()
_ensure_materias_alunos_tables()
_ensure_pix_nivel_tables()
_ensure_pix_faixa_tables()
_ensure_suporte_tables()
_ensure_dist_comercial_schedule_tables()
_ensure_bwipo_sync_tables()
_ensure_financeiro_tables()
_ensure_bwipo_sync_page()
_ensure_bwipo_comercial_page()
_ensure_precos_bwipo_page()
_ensure_campanhas_midia_page()

try:
    from routes.academico_interacoes import _ensure_claim_table
    _ensure_claim_table()
except Exception as _e:
    import logging as _logging
    _logging.getLogger(__name__).warning("academico_atendimento_claim: %s", _e)

try:
    from routes.blog_posts import _ensure_blog_agendados_table
    _ensure_blog_agendados_table()
except Exception as _e:
    import logging as _logging
    _logging.getLogger(__name__).warning("blog_posts_agendados: %s", _e)

try:
    _telas_aposentadas._ensure_telas_aposentadas_table()
except Exception as _e:
    import logging as _logging
    _logging.getLogger(__name__).warning("telas_aposentadas: %s", _e)

# ── APScheduler ───────────────────────────────────────────────────────────

# Fase 3 (27/11): o papel do processo (AGENDADOR=tudo|site|worker) decide quais jobs
# rodam aqui, e todo job ganha a trava no Postgres (agendador.py, trava_jobs.py).
from agendador import Agendador

scheduler = Agendador(timezone="America/Sao_Paulo")
init_scheduler(scheduler)
scheduler.start()
_load_schedules_from_db()
register_engagement_job(scheduler)
register_delta_interval(scheduler)
register_aceite_reconcile(scheduler)
register_responsible_history_job(scheduler)
register_funnel_cache_job(scheduler)
register_bwipo_sync_job(scheduler)
from services.bwipo_campanhas import register_bwipo_contact_ads_job
register_bwipo_contact_ads_job(scheduler)
from services.leads_midia import register_leads_midia_job
register_leads_midia_job(scheduler)
from services.entradas_site import register_entradas_site_job
register_entradas_site_job(scheduler)
from services.meta_ads import register_meta_ads_job
register_meta_ads_job(scheduler)
from services.kommo_leads_dia import register_job as register_kommo_leads_dia_job
register_kommo_leads_dia_job(scheduler)
from services.leads_rgm import register_job as register_leads_rgm_job
register_leads_rgm_job(scheduler)
from services.assistente_referencias import register_job as register_assistente_referencias_job
register_assistente_referencias_job(scheduler)
register_dist_comercial_schedule_job(scheduler)
from routes.minha_performance import register_bwipo_periodo_warm
register_bwipo_periodo_warm(scheduler)
register_blog_schedule_job(scheduler)
from routes.conversao_backfill import register_conversao_backfill_job
register_conversao_backfill_job(scheduler)
# Incidentes SIAA -> Avisos (so age com SIAA_AVISOS_INCIDENTES=1; ver siaa_avisos.py)
from siaa_avisos import register_siaa_avisos_job
register_siaa_avisos_job(scheduler)
# Inscrição - Automática desligada/religada -> Avisos (INSCRICAO_AVISOS=0 desliga; ver inscricao_avisos.py)
from inscricao_avisos import register_inscricao_avisos_job
register_inscricao_avisos_job(scheduler)
# Cache da rota de alunos da home (~30 s sem cache): aquece por processo do site.
from routes.dashboard import register_alunos_warm_job
register_alunos_warm_job(scheduler, app)
if scheduler.papel in ("tudo", "site"):
    # Cache em memória das rotas do dashboard: só faz sentido no processo do site.
    warm_academic_sumidos_cache()

# ── Entrypoint ────────────────────────────────────────────────────────────

if __name__ == "__main__":
    app.run(debug=True, host="0.0.0.0", port=5001, threaded=True, use_reloader=False)
