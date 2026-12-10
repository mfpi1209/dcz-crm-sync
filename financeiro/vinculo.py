"""Vínculo de linha financeira com matrícula e alocação de repasse (sem banco)."""
from __future__ import annotations

from .normaliza import chave_texto, so_digitos


def vincular(inst: str | None, rgm: str | None, candidatos: list[dict]) -> tuple[int | None, str, list]:
    """candidatos: matrículas com o mesmo RGM ({id, instituicao_codigo}).

    1) instituição + RGM exatos → 'exato';
    2) senão, RGM com instituição ainda não comprovada e candidato ÚNICO → 'rgm_escopo';
    3) mais de um → 'ambiguo' (fila manual); nenhum → 'sem_matricula'.
    """
    rgm = so_digitos(rgm)
    if not rgm:
        return None, "sem_matricula", []
    exatos = [c for c in candidatos if inst and c.get("instituicao_codigo") == inst]
    if len(exatos) == 1:
        return exatos[0]["id"], "exato", []
    soltos = [c for c in candidatos if c.get("instituicao_codigo") in (None, "")]
    if not exatos and len(soltos) == 1:
        return soltos[0]["id"], "rgm_escopo", []
    if exatos or soltos:
        return None, "ambiguo", [c["id"] for c in (exatos or soltos)]
    return None, "sem_matricula", []


def vincular_por_cpf(cpf: str, curso: str | None, polo: str | None, candidatos: list[dict]) -> tuple[int | None, str]:
    """CPF exato + curso + polo, só com candidato único. Nome/telefone/e-mail nunca bastam."""
    d = so_digitos(cpf)
    if len(d) != 11 or not curso or not polo:
        return None, "criterio_insuficiente"
    hits = [c for c in candidatos if so_digitos(c.get("cpf")) == d
            and chave_texto(c.get("curso")) == chave_texto(curso) and chave_texto(c.get("polo")) == chave_texto(polo)]
    if len(hits) == 1:
        return hits[0]["id"], "cpf_curso_polo"
    return None, ("ambiguo" if hits else "sem_matricula")


def checar_alocacao(valor: int, saldo_repasse: int, saldo_lancamento: int) -> str | None:
    if not isinstance(valor, int) or valor <= 0:
        return "Valor da alocação deve ser positivo."
    if valor > saldo_repasse:
        return "Alocação acima do saldo do repasse."
    if valor > saldo_lancamento:
        return "Alocação acima do saldo do lançamento."
    return None


def sugerir_fifo(saldo_repasse: int, lancamentos: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Sugestão (não grava): consome lançamentos (id, saldo) em ordem até o saldo do repasse."""
    out = []
    for lid, saldo in lancamentos:
        if saldo_repasse <= 0:
            break
        v = min(saldo, saldo_repasse)
        if v > 0:
            out.append((lid, v))
            saldo_repasse -= v
    return out


def estado_lancamento(valor: int, alocado: int) -> str:
    if alocado <= 0:
        return "sem_repasse"
    return "quitado" if alocado >= valor else "parcial"
