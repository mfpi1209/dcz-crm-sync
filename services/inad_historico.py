"""Histórico de inadimplência (recuperação das mensalidades antigas): regras puras, sem banco.

Uma rodada é a foto de uma competência num dia de upload. Cada aluno (RGM) é comparado com a
rodada anterior da mesma competência e com o relatório de Matriculados do momento:
- devendo: estava e continua na lista;
- pagou: saiu da lista e está EM CURSO;
- saiu: saiu da lista e o Matriculados traz outra situação (cancelado, trancado...);
- sem_matricula: saiu da lista e o RGM não aparece no Matriculados;
- entrou: não estava (ou já tinha saído) e apareceu nesta rodada.
Quem já saiu continua listado nas rodadas seguintes com a mesma situação (mudou=False), para o
% recuperado ser acumulado. A base é a primeira rodada da competência; o % de valor usa o valor
dessa primeira rodada, porque o valor da planilha cresce com juros a cada mês.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

SITUACOES = ("devendo", "pagou", "saiu", "sem_matricula", "entrou")
_NA_LISTA = ("devendo", "entrou")
EM_CURSO = "EM CURSO"


@dataclass(frozen=True)
class AlunoAberto:
    rgm: str
    nome: str
    polo: str
    curso: str
    valor: float
    qtd_titulos: int


@dataclass(frozen=True)
class AlunoRodada:
    rgm: str
    nome: str
    polo: str
    curso: str
    valor_aberto: float
    qtd_titulos: int
    valor_anterior: float | None
    valor_base: float | None
    em_base: bool
    mudou: bool
    situacao: str
    situacao_matriculado: str | None


def _valor(texto) -> float:
    try:
        return float(str(texto).replace(",", ".")) if str(texto).strip() else 0.0
    except ValueError:
        return 0.0


def agregar_por_aluno(entries: list[dict]) -> dict[str, AlunoAberto]:
    """Um aluno por RGM, somando os títulos. Linha sem RGM ou sem vencimento (total) fica fora."""
    out: dict[str, AlunoAberto] = {}
    for e in entries:
        rgm = (e.get("rgm_digits") or "").strip()
        if not rgm or not (e.get("vencimento") or "").strip():
            continue
        valor = _valor(e.get("valor"))
        atual = out.get(rgm)
        if atual is None:
            out[rgm] = AlunoAberto(rgm, (e.get("aluno") or "").strip(), (e.get("polo") or "").strip(),
                                   (e.get("curso") or "").strip(), round(valor, 2), 1)
        else:
            out[rgm] = AlunoAberto(rgm, atual.nome, atual.polo, atual.curso,
                                   round(atual.valor + valor, 2), atual.qtd_titulos + 1)
    return out


def situacao_por_rgm(linhas: Iterable[tuple[str, str]]) -> dict[str, str]:
    """Situação de cada RGM no Matriculados: EM CURSO vence (multi-curso); senão a primeira não vazia."""
    out: dict[str, str] = {}
    for rgm, situacao in linhas:
        rgm = (rgm or "").strip()
        sit = (situacao or "").strip().upper()
        if not rgm or not sit:
            continue
        if sit == EM_CURSO or rgm not in out:
            out[rgm] = sit
    return out


def _saida(situacao_matriculado: str | None) -> str:
    if situacao_matriculado is None:
        return "sem_matricula"
    return "pagou" if situacao_matriculado == EM_CURSO else "saiu"


def classificar(anterior: list[AlunoRodada] | None, atual: dict[str, AlunoAberto],
                matriculados: dict[str, str]) -> list[AlunoRodada]:
    if anterior is None:
        return [AlunoRodada(a.rgm, a.nome, a.polo, a.curso, a.valor, a.qtd_titulos, None, a.valor,
                            True, False, "devendo", None) for a in atual.values()]
    ant = {a.rgm: a for a in anterior}
    out: list[AlunoRodada] = []
    for rgm, a in atual.items():
        p = ant.get(rgm)
        if p is None:
            out.append(AlunoRodada(rgm, a.nome, a.polo, a.curso, a.valor, a.qtd_titulos, None, None,
                                   False, True, "entrou", None))
        elif p.situacao in _NA_LISTA:
            out.append(AlunoRodada(rgm, a.nome, a.polo, a.curso, a.valor, a.qtd_titulos, p.valor_aberto,
                                   p.valor_base, p.em_base, False, "devendo", None))
        else:
            out.append(AlunoRodada(rgm, a.nome, a.polo, a.curso, a.valor, a.qtd_titulos, p.valor_anterior,
                                   p.valor_base, p.em_base, True, "entrou", None))
    for rgm, p in ant.items():
        if rgm in atual:
            continue
        if p.situacao in _NA_LISTA:
            sit_m = matriculados.get(rgm)
            out.append(AlunoRodada(rgm, p.nome, p.polo, p.curso, 0.0, p.qtd_titulos, p.valor_aberto,
                                   p.valor_base, p.em_base, True, _saida(sit_m), sit_m))
        else:
            out.append(AlunoRodada(rgm, p.nome, p.polo, p.curso, 0.0, p.qtd_titulos, p.valor_anterior,
                                   p.valor_base, p.em_base, False, p.situacao, p.situacao_matriculado))
    return out


def _pct(parte: float, total: float) -> float:
    return round(100 * parte / total, 2) if total else 0.0


def resumir(alunos: list[AlunoRodada]) -> dict[str, float | int]:
    na_lista = [a for a in alunos if a.situacao in _NA_LISTA]
    agora = [a for a in alunos if a.mudou]
    base = [a for a in alunos if a.em_base]
    rec_base = [a for a in base if a.situacao == "pagou"]
    valor_aberto = round(sum(a.valor_aberto for a in na_lista), 2)
    base_valor = round(sum(a.valor_base or 0 for a in base), 2)

    def conta(lista, sit):
        return sum(1 for a in lista if a.situacao == sit)

    return {
        "alunos_devendo": len(na_lista),
        "valor_aberto": valor_aberto,
        "media_por_aluno": round(valor_aberto / len(na_lista), 2) if na_lista else 0.0,
        "pagaram_rodada": conta(agora, "pagou"),
        "valor_pago_rodada": round(sum(a.valor_anterior or 0 for a in agora if a.situacao == "pagou"), 2),
        "sairam_rodada": conta(agora, "saiu"),
        "sem_matricula_rodada": conta(agora, "sem_matricula"),
        "entraram_rodada": conta(agora, "entrou"),
        "pagaram_total": conta(alunos, "pagou"),
        "sairam_total": conta(alunos, "saiu"),
        "sem_matricula_total": conta(alunos, "sem_matricula"),
        "valor_recuperado": round(sum(a.valor_anterior or 0 for a in alunos if a.situacao == "pagou"), 2),
        "base_alunos": len(base),
        "base_valor": base_valor,
        "pct_recuperado_alunos": _pct(len(rec_base), len(base)),
        "pct_recuperado_valor": _pct(sum(a.valor_base or 0 for a in rec_base), base_valor),
    }
