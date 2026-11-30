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

# Nomes de argumento que indicam mensagem, aviso ou envio para alguém (busca em qualquer parte do nome).
ARGS_COMUNICACAO = re.compile(r"(message|mensag|text_message|body|html|sms|whats|e-?mail|mail|subject|assunto|"
                              r"template|recipient|destinat|to_phone|notif|notify|send|enviar|envio|dispar|"
                              r"broadcast|webhook|campaign|campanha|automac|automat|trigger|gatilho)", re.I)


def _norm(s: str) -> str:
    return unicodedata.normalize("NFD", s or "").encode("ascii", "ignore").decode("ascii")


_ENVIO = re.compile(r"(send|enviar|envia|envio|dispar|notif|broadcast|reply|respond|post_|publish|"
                    r"campaign|campanha|trigger|gatilho|webhook|automac|automat)", re.I)


def classificar(nome: str, descricao: str, anotacoes: dict | None, schema: dict | None) -> str:
    texto = _norm(f"{nome} {descricao}")
    n = _norm(nome)
    props = list(((schema or {}).get("properties") or {}).keys())
    an = anotacoes or {}
    so_leitura = an.get("readOnlyHint") is True
    if _ENVIO.search(n):
        return "comunicacao_externa"
    # Ler mensagens/atendimentos é permitido (analisar conversas): só com verbo de leitura no nome,
    # sem verbo de escrita e com o servidor declarando somente leitura.
    if so_leitura and _LEITURA.match(n) and not _ESCRITA.search(n):
        return "leitura"
    if _COMUNICACAO.search(n) or any(ARGS_COMUNICACAO.search(p) for p in props):
        return "comunicacao_externa"
    if _COMUNICACAO.search(texto):
        return "comunicacao_externa"  # descrição fala em envio/mensagem: bloqueia mesmo com readOnlyHint
    if so_leitura and not _ESCRITA.search(_norm(nome)):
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
    return any(ARGS_COMUNICACAO.search(str(k)) for k in (args or {}))
