"""Divisão do texto em trechos (por parágrafo, ~1.200 caracteres com sobreposição) e deduplicação."""
from __future__ import annotations

import hashlib
import re


def dividir(texto: str, tamanho: int = 1200, sobra: int = 150) -> list[str]:
    paragrafos = [p.strip() for p in re.split(r"\n\s*\n", texto) if p.strip()]
    trechos: list[str] = []
    atual = ""
    for p in paragrafos:
        while len(p) > tamanho:
            corte = p.rfind(" ", 0, tamanho)
            corte = corte if corte > tamanho // 2 else tamanho
            pedaco, p = p[:corte], p[max(corte - sobra, 0):]
            if atual:
                trechos.append(atual)
                atual = ""
            trechos.append(pedaco.strip())
            p = p.strip()
        if len(atual) + len(p) + 2 <= tamanho:
            atual = f"{atual}\n\n{p}" if atual else p
        else:
            if atual:
                trechos.append(atual)
            atual = (atual[-sobra:] + "\n\n" + p) if atual and sobra else p
    if atual:
        trechos.append(atual)
    vistos = set()
    unicos = []
    for t in trechos:
        h = hash_texto(t)
        if h not in vistos:
            vistos.add(h)
            unicos.append(t)
    return unicos


def hash_texto(t: str) -> str:
    return hashlib.sha256(re.sub(r"\s+", " ", t.strip().lower()).encode()).hexdigest()
