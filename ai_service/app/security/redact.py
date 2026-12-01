"""Redação de segredos em logs e em mensagens de erro guardadas no banco."""
from __future__ import annotations

import logging
import re

_PADROES = [
    (re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}"), r"\1[REDACTED]"),
    (re.compile(r"sk-[A-Za-z0-9_-]{10,}"), "[REDACTED]"),
    (re.compile(r"eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"), "[REDACTED]"),
    (re.compile(r"(?i)((?:api[_-]?key|token|secret|senha|password|authorization)[\"']?\s*[:=]\s*[\"']?)[^\s\"',}]{4,}"),
     r"\1[REDACTED]"),
    (re.compile(r"(?i)(postgres(?:ql)?://[^:/\s]+:)[^@\s]+@"), r"\1[REDACTED]@"),
    (re.compile(r"(?i)(redis://[^:/\s]*:)[^@\s]+@"), r"\1[REDACTED]@"),
]


def redigir(texto: object, limite: int = 2000) -> str:
    s = str(texto if texto is not None else "")
    for padrao, troca in _PADROES:
        s = padrao.sub(troca, s)
    return s[:limite]


class FiltroSegredos(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:  # noqa: A003
        try:
            record.msg = redigir(record.getMessage(), 8000)
            record.args = ()
        except Exception:  # noqa: BLE001
            pass
        return True


def instalar_filtro() -> None:
    raiz = logging.getLogger()
    if not any(isinstance(f, FiltroSegredos) for f in raiz.filters):
        raiz.addFilter(FiltroSegredos())
    for h in raiz.handlers:
        if not any(isinstance(f, FiltroSegredos) for f in h.filters):
            h.addFilter(FiltroSegredos())
