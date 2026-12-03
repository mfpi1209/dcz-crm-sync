"""Auditoria do assistente (tabela `ai_audit_logs`). Falha de gravação nunca derruba a operação,
mas fica no log. Detalhes passam pela redação de segredos antes de gravar."""
from __future__ import annotations

import contextvars
import json
import logging

from . import db
from .security.redact import redigir

log = logging.getLogger("ai.audit")
# Admin que está "Entrando como" o usuário (vem do token do painel); vale para o pedido e para
# as tarefas que ele cria (asyncio copia o contexto).
impersonado_por: contextvars.ContextVar[int | None] = contextvars.ContextVar("impersonado_por", default=None)

# Ações registradas (lista fechada ajuda os filtros da tela).
ACOES = {
    "consulta", "acesso_negado", "acao_proposta", "acao_confirmada", "acao_executada", "acao_falhou",
    "acao_cancelada", "config_alterada", "permissao_alterada", "integracao_alterada",
    "ferramenta_alterada", "catalogo_atualizado", "conhecimento_alterado", "supervisao_visualizacao",
    "conversa_excluida", "limite_alterado", "preco_alterado", "lacuna_alterada", "limite_atingido",
    "ferramenta_bloqueada", "anexo_enviado", "anexo_baixado", "anexo_apagado",
    "planilha_consulta",
}


def _limpar(detalhes: dict) -> dict:
    try:
        return json.loads(redigir(json.dumps(detalhes, ensure_ascii=False, default=str), 20000))
    except Exception:  # noqa: BLE001
        return {"texto": redigir(detalhes, 2000)}


async def registrar(acao: str, *, ator_id: int | None, ator_nome: str = "", alvo_tipo: str | None = None,
                    alvo_id: object = None, detalhes: dict | None = None, ip: str | None = None) -> None:
    if acao not in ACOES:
        log.warning("ação de auditoria desconhecida: %s", acao)
    adm = impersonado_por.get()
    if adm is not None:
        detalhes = {**(detalhes or {}), "entrar_como_admin_id": adm}
    try:
        async with db.pool().acquire() as conn:
            await conn.execute(
                """INSERT INTO ai_audit_logs (actor_id, actor_name, action, target_type, target_id, details, ip)
                   VALUES ($1, $2, $3, $4, $5, $6, $7)""",
                ator_id, ator_nome or "", acao, alvo_tipo, None if alvo_id is None else str(alvo_id),
                _limpar(detalhes or {}), ip,
            )
    except Exception:  # noqa: BLE001
        log.exception("falha ao gravar auditoria %s", acao)
