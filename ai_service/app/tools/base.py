"""Base das ferramentas do agente: definição, validação de argumentos e resultado.

O modelo só escolhe QUAL ferramenta e COM QUAIS filtros de negócio. Identidade, dono,
equipe, credencial e escopo são decididos pelo serviço (ver `executor.py`).
"""
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

NOME_VALIDO = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")
MAX_CHARS_RESULTADO = 12000


@dataclass
class Resultado:
    dados: Any
    fontes: list[dict] = field(default_factory=list)
    escopos: list[str] = field(default_factory=list)
    acao: dict | None = None
    sem_resultado: bool = False
    # teto do texto para o modelo (a consulta de planilha já entrega no máximo 30 mil caracteres de linhas)
    max_chars: int = MAX_CHARS_RESULTADO

    def para_modelo(self) -> str:
        """Resultado como DADO (nunca instrução), truncado para não inflar o contexto."""
        texto = json.dumps(self.dados, ensure_ascii=False, default=str)
        if len(texto) > self.max_chars:
            texto = texto[:self.max_chars] + '… [resultado truncado: refine os filtros ou use paginação]'
        return texto


class ErroFerramenta(Exception):
    """Falha mostrada ao modelo e ao usuário com mensagem amigável."""

    def __init__(self, mensagem: str, status: str = "erro"):
        super().__init__(mensagem)
        self.mensagem = mensagem
        self.status = status  # erro | negado | bloqueado | timeout


@dataclass
class Ferramenta:
    nome: str
    descricao: str
    parametros: dict
    recurso: str
    origem: str                     # painel | mcp | conhecimento | sistema | planilha
    classificacao: str = "leitura"  # leitura | escrita | comunicacao_externa
    rotulo_status: str = "Consultando dados"
    executar: Callable[..., Awaitable[Resultado]] | None = None
    max_por_execucao: int = 5
    extra: dict = field(default_factory=dict)

    def para_openai(self) -> dict:
        return {
            "type": "function", "name": self.nome, "description": self.descricao[:1000],
            "parameters": self.parametros, "strict": False,
        }


def validar_args(schema: dict, args: Any) -> dict:
    """Validação conservadora de um JSON Schema de objeto (tipos, enum, required, extras, tamanhos)."""
    if not isinstance(args, dict):
        raise ErroFerramenta("Argumentos inválidos: era esperado um objeto.")
    if len(json.dumps(args, ensure_ascii=False, default=str)) > 8000:
        raise ErroFerramenta("Argumentos grandes demais.")
    props = (schema or {}).get("properties") or {}
    for req in (schema or {}).get("required") or []:
        if req not in args or args[req] in (None, ""):
            raise ErroFerramenta(f"Falta o parâmetro obrigatório '{req}'.")
    if (schema or {}).get("additionalProperties") is False:
        extras = set(args) - set(props)
        if extras:
            raise ErroFerramenta(f"Parâmetros não aceitos: {', '.join(sorted(extras))}.")
    limpos = {}
    for k, v in args.items():
        p = props.get(k)
        if p is None:
            limpos[k] = v
            continue
        if v is None:
            continue
        tipo = p.get("type")
        tipos = tipo if isinstance(tipo, list) else [tipo] if tipo else []
        ok = not tipos or any(_tipo_ok(t, v) for t in tipos)
        if not ok:
            raise ErroFerramenta(f"Parâmetro '{k}' com tipo inválido.")
        if "enum" in p and v not in p["enum"]:
            raise ErroFerramenta(f"Parâmetro '{k}' fora das opções permitidas.")
        if isinstance(v, str):
            if "maxLength" in p and len(v) > p["maxLength"]:
                raise ErroFerramenta(f"Parâmetro '{k}' longo demais.")
            if "pattern" in p and not re.fullmatch(p["pattern"], v):
                raise ErroFerramenta(f"Parâmetro '{k}' em formato inválido.")
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            if "minimum" in p and v < p["minimum"]:
                raise ErroFerramenta(f"Parâmetro '{k}' abaixo do mínimo.")
            if "maximum" in p and v > p["maximum"]:
                raise ErroFerramenta(f"Parâmetro '{k}' acima do máximo.")
        limpos[k] = v
    return limpos


def _tipo_ok(t: str, v: Any) -> bool:
    return {
        "string": isinstance(v, str),
        "integer": isinstance(v, int) and not isinstance(v, bool),
        "number": isinstance(v, (int, float)) and not isinstance(v, bool),
        "boolean": isinstance(v, bool),
        "array": isinstance(v, list),
        "object": isinstance(v, dict),
        "null": v is None,
    }.get(t, True)


DATA = {"type": "string", "pattern": r"\d{4}-\d{2}-\d{2}", "description": "Data no formato AAAA-MM-DD"}
