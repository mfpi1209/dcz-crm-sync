"""Inscrição - Automática desligada/religada -> Avisos do painel (mesma tabela, visibilidade e popup).

É o mesmo alerta que o serviço manda aos gestores por WhatsApp (``alertas.js``), agora também no
sino de Avisos. Não depende da trava ``ALERTA_GESTORES`` do serviço nem do CRM Bwipo.

Fonte: ``GET {INSCRICAO_API_URL}/api/orq/eventos`` (só leitura do registro de eventos do serviço,
com ``X-Painel-Token``). Um job do APScheduler do painel (worker) chama ``executar_job`` a cada
``INTERVALO_S``. Ligado por padrão; ``INSCRICAO_AVISOS=0`` desliga.

Regras:
- Um aviso por desligamento (evento ``automacao_desligada``), chave ``em#id`` do evento: polling,
  reinício ou dois processos não duplicam (trava ``pg_advisory_xact_lock`` + chave primária).
- O corpo junta o que veio depois do mesmo desligamento: o resultado da regra no CRM Bwipo (evento
  ``crm1`` com "regra") e do WhatsApp aos gestores (evento ``alerta``). Quando um deles chega num
  ciclo seguinte, o mesmo aviso é reescrito (a leitura de cada um é mantida).
- Religada (``automacao_ligada`` posterior): o mesmo aviso vira "religada", prioridade normal,
  expira em ``EXPIRA_RELIGADA``.
- Só desligamentos das últimas ``JANELA`` viram aviso novo (o primeiro ciclo não despeja histórico).
- Destinatários exclusivos (``destinatarios()``), resolvidos em ``app_users.username``; lista vazia
  nunca vira aviso para todos.
- Serviço fora do ar, token recusado ou resposta inesperada: nada é criado nem alterado.
- Textos escapados (o corpo do aviso é HTML); sem token, cookie ou dado de aluno: só motivo, códigos
  de erro, quem e quando.
"""
from __future__ import annotations

import hashlib
import html
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

JOB_ID = "inscricao_avisos"
DESTINATARIOS_PADRAO = ("fabio@eduit.com.br", "marcelo@eduit.com.br")
INTERVALO_S = 60
JANELA = timedelta(hours=24)
EXPIRA_RELIGADA = timedelta(days=7)
TRAVA = 7_310_455_002  # pg_advisory_xact_lock (siaa_avisos usa ...001)
FUSO = ZoneInfo("America/Sao_Paulo")
TIPOS = {"automacao_desligada", "automacao_ligada", "crm1", "alerta"}
_TOKENISH = re.compile(r"JSESSIONID|ViewState|Bearer|curl\s|cookie|eduit_[0-9a-f]|[A-Za-z0-9+/_=-]{40,}", re.I)
_CODIGO = re.compile(r"^[\w.-]{1,40}$")
_POR = re.compile(r"^[\w .@'-]{1,80}$")
_LINK = ('<a href="#inscricao_automatica" onclick="var o=document.getElementById(\'avisos-popup-overlay\');'
         'if(o)o.remove();" class="underline font-semibold">Abrir Inscrição - Automática</a>')

DDL = """
CREATE TABLE IF NOT EXISTS inscricao_alerta_aviso (
    chave          TEXT PRIMARY KEY,         -- "<em>#<id>" do evento automacao_desligada
    aviso_id       INTEGER REFERENCES avisos(id) ON DELETE SET NULL,
    estado         TEXT NOT NULL,            -- desligada | religada
    assinatura     TEXT NOT NULL,            -- hash do título+corpo gravados
    desligada_em   TIMESTAMPTZ NOT NULL,
    religada_em    TIMESTAMPTZ,
    criado_em      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    atualizado_em  TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
"""


def ativo() -> bool:
    return (os.environ.get("INSCRICAO_AVISOS") or "1").strip() != "0"


def destinatarios() -> tuple[str, ...]:
    """E-mails (``app_users.username``) que recebem o aviso. ``INSCRICAO_AVISOS_DESTINATARIOS``
    (separados por vírgula) substitui o padrão."""
    bruto = (os.environ.get("INSCRICAO_AVISOS_DESTINATARIOS") or "").strip()
    if not bruto:
        return DESTINATARIOS_PADRAO
    lista = tuple(dict.fromkeys(x.strip().lower() for x in bruto.split(",") if x.strip()))
    return lista or DESTINATARIOS_PADRAO


# ---------------------------------------------------------------------------
# Validação da resposta do serviço (lista branca)
# ---------------------------------------------------------------------------

def _texto(v, n=300) -> str:
    if not isinstance(v, str):
        return ""
    v = " ".join(v.split())[:n]
    return "" if _TOKENISH.search(v) else v


def _quando(v) -> datetime | None:
    if not isinstance(v, str):
        return None
    try:
        dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt if dt.tzinfo else None


def _evento(d) -> dict | None:
    if not isinstance(d, dict) or d.get("tipo") not in TIPOS:
        return None
    eid, em = d.get("id"), _quando(d.get("em"))
    if not isinstance(eid, int) or isinstance(eid, bool) or eid < 1 or em is None:
        return None
    dados = d.get("dados") if isinstance(d.get("dados"), dict) else {}
    por = dados.get("por") if isinstance(dados.get("por"), str) and _POR.match(dados["por"]) else ""
    erros = []
    for e in dados.get("ultimosErros") or []:
        if isinstance(e, dict) and isinstance(e.get("code"), str) and _CODIGO.match(e["code"]):
            motor = e.get("engine") if isinstance(e.get("engine"), str) and _CODIGO.match(e["engine"]) else ""
            erros.append(f"{e['code']} ({motor})" if motor else e["code"])
    return {"id": eid, "em": em, "tipo": d["tipo"], "nivel": d.get("nivel") if d.get("nivel") in ("info", "aviso", "erro") else "info",
            "mensagem": _texto(d.get("mensagem")), "por": por, "erros": erros[-5:]}


def validar(dados) -> list[dict] | None:
    """Eventos saneados em ordem cronológica, ou None (resposta não confiável: nada muda)."""
    if not isinstance(dados, dict) or dados.get("ok") is not True or not isinstance(dados.get("eventos"), list):
        return None
    evs = [e for e in (_evento(d) for d in dados["eventos"]) if e]
    return sorted(evs, key=lambda e: (e["em"], e["id"]))


# ---------------------------------------------------------------------------
# Desligamentos (pareamento puro dos eventos)
# ---------------------------------------------------------------------------

PREFIXO_DESLIGADA = "Automação DESLIGADA: "


def situacao_whatsapp(msg: str) -> str:
    """Resumo do evento ``alerta`` do serviço (``alertas.js``), sem repetir título e motivo."""
    if "gestores avisados por WhatsApp" in msg:
        return "enviado."
    if "trava ALERTA_GESTORES" in msg:
        return "não enviado (trava ALERTA_GESTORES ligada no serviço)."
    if "alerta desativado no painel" in msg:
        return "não enviado (aviso aos gestores desativado na configuração)."
    m = re.search(r"falha ao avisar gestores \((.*)\)\s*$", msg)
    if m:
        return f"falhou ({m.group(1)})."
    return "sem confirmação."


def incidentes(eventos: list[dict]) -> list[dict]:
    """Um item por ``automacao_desligada``, com o que aconteceu depois dele até o próximo
    desligamento: regra do CRM Bwipo, WhatsApp aos gestores e a religada."""
    out = []
    desl = [i for i, e in enumerate(eventos) if e["tipo"] == "automacao_desligada"]
    for n, i in enumerate(desl):
        d = eventos[i]
        fim = desl[n + 1] if n + 1 < len(desl) else len(eventos)
        depois = eventos[i + 1:fim]
        lig = next((e for e in depois if e["tipo"] == "automacao_ligada"), None)
        antes_de_ligar = depois[:depois.index(lig)] if lig else depois
        apos_ligar = depois[depois.index(lig) + 1:] if lig else []
        eh_regra = lambda e: e["tipo"] == "crm1" and "regra" in e["mensagem"].lower()  # noqa: E731
        regra = next((e for e in antes_de_ligar if eh_regra(e)), None)
        regra_lig = next((e for e in apos_ligar if eh_regra(e)), None)
        zap = next((e for e in antes_de_ligar if e["tipo"] == "alerta" and "DESLIGADA" in e["mensagem"]), None)
        msg = d["mensagem"]
        out.append({
            "chave": f"{d['em'].isoformat()}#{d['id']}",
            "desligada_em": d["em"],
            "motivo": msg[len(PREFIXO_DESLIGADA):] if msg.startswith(PREFIXO_DESLIGADA) else msg,
            "por": d["por"],
            "erros": d["erros"],
            "regra": regra and {"ok": regra["nivel"] == "info", "texto": regra["mensagem"]},
            "whatsapp": zap and {"ok": zap["nivel"] == "info", "texto": situacao_whatsapp(zap["mensagem"])},
            "religada_em": lig["em"] if lig else None,
            "religada_por": (lig["por"] if lig else "") or "",
            "regra_religada": regra_lig and {"ok": regra_lig["nivel"] == "info", "texto": regra_lig["mensagem"]},
        })
    return out


# ---------------------------------------------------------------------------
# Texto dos avisos
# ---------------------------------------------------------------------------

def hora_brt(dt: datetime | None) -> str:
    return dt.astimezone(FUSO).strftime("%d/%m/%Y %H:%M") if dt else "—"


def _quem(por: str) -> str:
    if not por or por == "automatico":
        return "desligamento automático (falhas da inscrição)"
    return f"desligada por {por}"


def aviso(inc: dict) -> tuple[str, str, str]:
    """(título, corpo HTML, prioridade) do estado atual do desligamento."""
    e = html.escape
    linhas = []
    if inc["religada_em"]:
        quem = f" por {e(inc['religada_por'])}" if inc["religada_por"] else ""
        titulo = "Inscrição automática religada"
        linhas.append(f"<b>Situação:</b> religada{quem} em {hora_brt(inc['religada_em'])} (horário de Brasília).")
        linhas.append(f"<b>Estava desligada desde:</b> {hora_brt(inc['desligada_em'])}.")
        linhas.append(f"<b>Motivo do desligamento:</b> {e(inc['motivo'] or 'sem detalhe')}")
        if inc.get("regra_religada"):
            linhas.append(f"<b>Regra no CRM Bwipo:</b> {e(inc['regra_religada']['texto'])}")
        prioridade = "normal"
    else:
        titulo = "Inscrição automática DESLIGADA"
        linhas.append(f"<b>Motivo:</b> {e(inc['motivo'] or 'sem detalhe')}")
        linhas.append(f"<b>Quem:</b> {e(_quem(inc['por']))}")
        linhas.append(f"<b>Desde:</b> {hora_brt(inc['desligada_em'])} (horário de Brasília)")
        if inc["erros"]:
            linhas.append(f"<b>Últimos erros:</b> {e(', '.join(inc['erros']))}")
        linhas.append("<b>O que fazer:</b> os candidatos novos vão para inscrição manual até alguém religar no painel.")
        if inc["regra"]:
            linhas.append(f"<b>Regra no CRM Bwipo:</b> {e(inc['regra']['texto'])}")
        if inc["whatsapp"]:
            linhas.append(f"<b>WhatsApp aos gestores:</b> {e(inc['whatsapp']['texto'])}")
        prioridade = "urgente"
    linhas.append(_LINK)
    return titulo, "\n".join(linhas), prioridade


def assinatura(titulo: str, corpo: str, prioridade: str) -> str:
    return hashlib.sha256(f"{prioridade}\n{titulo}\n{corpo}".encode()).hexdigest()[:32]


# ---------------------------------------------------------------------------
# Banco
# ---------------------------------------------------------------------------

def garantir_tabela(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()


def resolver_destinatarios(cur) -> tuple[list[int], list[str]]:
    nomes = destinatarios()
    cur.execute("SELECT id, lower(username) FROM app_users WHERE lower(username) = ANY(%s)", (list(nomes),))
    achados = {nome: uid for uid, nome in cur.fetchall()}
    return sorted({achados[n] for n in nomes if n in achados}), [n for n in nomes if n not in achados]


def _vinculo(cur, chave):
    cur.execute("SELECT aviso_id, estado, assinatura FROM inscricao_alerta_aviso WHERE chave = %s", (chave,))
    r = cur.fetchone()
    return dict(zip(("aviso_id", "estado", "assinatura"), r)) if r else None


def _criar_aviso(cur, ids, titulo, corpo, prioridade, expira):
    from helpers import criar_aviso_para_usuarios
    return criar_aviso_para_usuarios(ids, titulo, corpo, prioridade=prioridade, expires_at=expira, cur=cur)


def _inserir_vinculo(cur, inc, aviso_id, assin):
    cur.execute("""INSERT INTO inscricao_alerta_aviso (chave, aviso_id, estado, assinatura, desligada_em, religada_em)
                   VALUES (%s, %s, %s, %s, %s, %s)""",
                (inc["chave"], aviso_id, "religada" if inc["religada_em"] else "desligada", assin,
                 inc["desligada_em"], inc["religada_em"]))


def _reescrever(cur, inc, v, titulo, corpo, prioridade, expira, assin):
    if v["aviso_id"]:
        cur.execute("UPDATE avisos SET titulo = %s, corpo = %s, prioridade = %s, expires_at = %s WHERE id = %s",
                    (titulo, corpo, prioridade, expira, v["aviso_id"]))
    cur.execute("""UPDATE inscricao_alerta_aviso SET estado = %s, assinatura = %s, religada_em = %s,
                          atualizado_em = NOW() WHERE chave = %s""",
                ("religada" if inc["religada_em"] else "desligada", assin, inc["religada_em"], inc["chave"]))


# Erro de destinatário: no log quando muda ou a cada hora (o job roda a cada 60 s).
_LOG_ERRO: dict = {}


def _log_erro(chave: str, msg: str, agora: datetime, *args) -> None:
    ultimo = _LOG_ERRO.get(chave)
    if ultimo is None or agora - ultimo >= timedelta(hours=1):
        _LOG_ERRO[chave] = agora
        logger.error(msg, *args)


def sincronizar(conn, eventos: list[dict], agora: datetime | None = None) -> dict:
    """Aplica os desligamentos (``incidentes(validar(...))``) aos avisos. Uma transação; idempotente."""
    agora = agora or datetime.now(timezone.utc)
    res = {"criados": 0, "atualizados": 0, "ignorados_antigos": 0, "destinatarios": 0, "ausentes": [], "erro": None}
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (TRAVA,))
            ids, ausentes = resolver_destinatarios(cur)
            res["destinatarios"], res["ausentes"] = len(ids), ausentes
            if ausentes:
                _log_erro("ausentes:" + ",".join(ausentes),
                          "inscricao_avisos: destinatário não encontrado em app_users: %s", agora, ", ".join(ausentes))
            for inc in incidentes(eventos):
                titulo, corpo, prioridade = aviso(inc)
                expira = inc["religada_em"] + EXPIRA_RELIGADA if inc["religada_em"] else None
                assin = assinatura(titulo, corpo, prioridade)
                v = _vinculo(cur, inc["chave"])
                if v is not None:
                    if v["assinatura"] != assin:
                        _reescrever(cur, inc, v, titulo, corpo, prioridade, expira, assin)
                        res["atualizados"] += 1
                    continue
                if agora - inc["desligada_em"] > JANELA:
                    res["ignorados_antigos"] += 1
                    continue
                if not ids:
                    res["erro"] = "sem_destinatarios"
                    _log_erro("sem_destinatarios", "inscricao_avisos: nenhum destinatário encontrado; aviso não criado", agora)
                    continue  # tenta de novo no próximo ciclo; nunca cria aviso para todos
                aviso_id = _criar_aviso(cur, ids, titulo, corpo, prioridade, expira)
                _inserir_vinculo(cur, inc, aviso_id, assin)
                res["criados"] += 1
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return res


# ---------------------------------------------------------------------------
# Job (APScheduler)
# ---------------------------------------------------------------------------

_ULTIMO: dict = {"em": None, "resultado": None, "erro": None}


def _chamar_eventos():
    """(eventos_validos|None, mensagem_de_erro|None) a partir de ``GET /api/orq/eventos`` do serviço."""
    import requests
    base = (os.getenv("INSCRICAO_API_URL") or "http://banco-inscricao:8788").strip().rstrip("/")
    token = (os.getenv("INSCRICAO_API_TOKEN") or "").strip()
    headers = {"Accept": "application/json", "X-Usuario": "painel (avisos)", "X-Inscricao-Papel": "operar"}
    if token:
        headers["X-Painel-Token"] = token
    try:
        resp = requests.get(f"{base}/api/orq/eventos", params={"limite": 300}, headers=headers, timeout=(3, 10))
        status = resp.status_code
        try:
            dados = resp.json()
        except Exception:
            dados = None
    except Exception as exc:  # sem URL/token no log
        logger.warning("inscricao_avisos: falha de rede (%s)", type(exc).__name__)
        return None, "Não foi possível falar com o serviço de inscrição."
    if status in (401, 403):
        return None, "O serviço de inscrição recusou o token do painel."
    if status != 200:
        return None, f"O serviço de inscrição respondeu HTTP {status}."
    evs = validar(dados)
    if evs is None:
        return None, "O serviço de inscrição respondeu de forma inesperada."
    return evs, None


def executar_job() -> None:
    if not ativo():
        return
    agora = datetime.now(timezone.utc)
    eventos, erro = _chamar_eventos()
    _ULTIMO.update(em=agora, erro=erro, resultado=None)
    if eventos is None:
        logger.warning("inscricao_avisos: sem eventos do serviço (%s); nada alterado", erro)
        _gravar_status()
        return
    from db import get_conn
    conn = get_conn()
    try:
        res = sincronizar(conn, eventos, agora)
        _ULTIMO["resultado"] = res
        if res["criados"] or res["atualizados"]:
            logger.info("inscricao_avisos: %s aviso(s) criado(s), %s atualizado(s)", res["criados"], res["atualizados"])
    except Exception as exc:
        _ULTIMO["erro"] = "Falha ao gravar os avisos no banco."
        logger.error("inscricao_avisos: falha ao sincronizar (%s)", type(exc).__name__)
    finally:
        conn.close()
        _gravar_status()


def _gravar_status() -> None:
    from trava_jobs import gravar_status
    gravar_status(JOB_ID, _ULTIMO.get("em"), _ULTIMO.get("erro"))


def register_inscricao_avisos_job(scheduler) -> None:
    scheduler.add_job(executar_job, "interval", seconds=INTERVALO_S, id="inscricao_avisos",
                      max_instances=1, coalesce=True, replace_existing=True)
