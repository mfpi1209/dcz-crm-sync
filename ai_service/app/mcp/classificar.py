"""Classificação das ferramentas MCP e bloqueio de comunicação direta com clientes.

Regra absoluta: ferramenta que pode enviar mensagem, e-mail, WhatsApp, SMS, disparo,
campanha, webhook ou acionar automação de comunicação fica BLOQUEADA, mesmo que o MCP a
ofereça e mesmo que o administrador tente liberar. A classificação automática é
conservadora: na dúvida entre leitura e escrita, é escrita; na dúvida sobre comunicação,
é comunicação.
"""
from __future__ import annotations

import re
import unicodedata

_COMUNICACAO = re.compile(
    r"(send|sending|sms|whats ?app|wa_|e-?mail|mail(?!ing_address)|notif|broadcast|dispatch|campaign|"
    r"template|webhook|reply|respond|chat|message|msg|push|outbound|call_contact|dial|"
    r"enviar|envia|envio|mensag|disparo|disparar|dispara|notific|campanha|responder|resposta_ao|"
    r"automac|automat|trigger|gatilho|sequenc|cadenc|zap|telegram|instagram_dm|direct_message)",
    re.I,
)
_ESCRITA = re.compile(
    r"(create|update|delete|remove|set|move|assign|add|edit|patch|put|post|write|archive|close|"
    r"merge|change|upsert|insert|mark|apply|execute|run|import|transfer|"
    r"criar|cria|atualiz|alter|apag|exclu|remov|mover|move|atribu|adicion|edit|arquiv|fechar|"
    r"mescl|mudar|marcar|aplicar|executar|importar|transferir|ganhar|perder)",
    re.I,
)
_LEITURA = re.compile(r"^(get|list|search|find|read|fetch|query|count|describe|show|lookup|"
                      r"buscar|listar|consultar|obter|ler|pesquisar|contar|ver)[_\-a-z0-9]*$", re.I)

# Nomes de argumento que indicam conteúdo de mensagem para alguém.
ARGS_COMUNICACAO = re.compile(r"^(message|mensagem|text_message|body|html|sms|whatsapp|email_body|"
                              r"subject|assunto|template|recipient|destinatario|to_phone|to_email)$", re.I)


def _norm(s: str) -> str:
    return unicodedata.normalize("NFD", s or "").encode("ascii", "ignore").decode("ascii")


def classificar(nome: str, descricao: str, anotacoes: dict | None, schema: dict | None) -> str:
    texto = _norm(f"{nome} {descricao}")
    props = list(((schema or {}).get("properties") or {}).keys())
    if _COMUNICACAO.search(_norm(nome)) or any(ARGS_COMUNICACAO.match(p) for p in props):
        return "comunicacao_externa"
    an = anotacoes or {}
    so_leitura = an.get("readOnlyHint") is True
    if _COMUNICACAO.search(texto) and not so_leitura:
        return "comunicacao_externa"
    if so_leitura and not _ESCRITA.search(_norm(nome).split("_")[0]):
        return "leitura"
    if _LEITURA.match(_norm(nome)) and not _ESCRITA.search(_norm(nome)) and an.get("destructiveHint") is not True:
        return "leitura"
    return "escrita"


def bloqueio(classificacao_auto: str, classificacao: str, escrita_sem_comunicacao: bool) -> str | None:
    """Motivo do bloqueio absoluto, ou None. Vale na tela, na lista ao modelo e na execução."""
    if classificacao_auto == "comunicacao_externa" or classificacao == "comunicacao_externa":
        return "Comunicação direta com clientes é proibida no assistente."
    if classificacao == "escrita" and not escrita_sem_comunicacao:
        return ("Escrita bloqueada até o administrador confirmar que ela não dispara comunicação "
                "com clientes (automação, mensagem, e-mail).")
    return None


def args_parecem_comunicacao(args: dict) -> bool:
    return any(ARGS_COMUNICACAO.match(str(k)) for k in (args or {}))
