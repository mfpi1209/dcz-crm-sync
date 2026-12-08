"""Preço da graduação no banco do site www.eduit.com.br (banco site_anhanguera).

O site lê `cursos.preco`; a oferta (`curso_ofertas.valor`) guarda o mesmo valor.
Os dois mudam juntos, numa transação. Casa pela `curso_ofertas.chave`, que tem o
mesmo formato da `chave1` do Wix do Eduit New (ex.: "MarketingEADTecnólogo").

Pós (02/12): `cursos.tipo = 'pos'`, uma oferta por duração ("Curso - 6 Meses").
Casa por nome do curso + meses da oferta (`planejar_pos`), com o mesmo índice de
preço dos sites Wix de Pós. Desde 08/12 as ofertas de cada curso ficam com as
mesmas durações da planilha (a que não existe vira uma que falta, o resto é
criado), e o curso mostra e abre na duração de menor mensalidade.

Desde 18/11 a duração também vai: a DURAÇÃO da planilha (em semestres) vira
"N semestres" em `curso_ofertas.duracao` e `cursos.duracao`. Chave com mais de
uma duração na planilha (ex.: cursos "2.0") não muda e volta em `duracao_ambigua`.

Conexão pelas variáveis SITE_EDUIT_DB_HOST/PORT/NAME/USER/PASS (sem URL: a
senha pode ter caracteres que quebram o parse de uma URL).
"""

from __future__ import annotations

import os
import re
from decimal import Decimal
from typing import Callable, NamedTuple

_PREFIXO_CST = "Cst Em "


class SiteEduitNaoConfigurado(RuntimeError):
    """Faltam as variáveis SITE_EDUIT_DB_*."""


class Oferta(NamedTuple):
    oferta_id: int
    curso_id: int
    slug: str
    chave: str | None
    valor: Decimal | None
    preco_curso: Decimal | None = None  # cursos.preco, o que o site mostra
    duracao: str | None = None          # curso_ofertas.duracao
    duracao_curso: str | None = None    # cursos.duracao, o que o site mostra


class OfertaPos(NamedTuple):
    oferta_id: int
    curso_id: int
    titulo: str
    chave: str | None
    duracao: str | None          # curso_ofertas.duracao ("12 Meses")
    valor: Decimal | None
    preco_curso: Decimal | None  # cursos.preco, o que o site mostra
    duracao_curso: str | None    # cursos.duracao, a duração que o site mostra
    parcelas: int | None = None
    modalidade: str | None = None
    formacao: str | None = None


# Durações de Pós procuradas na planilha para cada curso.
DURACOES_POS = (6, 9, 12, 18, 24)


def _meses(txt) -> int | None:
    m = re.search(r"(\d+)\s*mes", str(txt or ""), re.IGNORECASE)
    return int(m.group(1)) if m else None


def meses_oferta(of: OfertaPos) -> int | None:
    """Meses pela `duracao` da oferta; se ela vier suja ("R$ 170"), pelo fim da chave."""
    meses = _meses(of.duracao)
    if meses is None:
        m = re.search(r"-\s*(\d+)\s*mes", str(of.chave or ""), re.IGNORECASE)
        meses = int(m.group(1)) if m else None
    return meses


def duracao_exibida(precos: dict[int, int]) -> int:
    """A duração que o curso mostra: menor mensalidade; empate fica com a maior duração."""
    return min(precos, key=lambda d: (precos[d], -d))


def _rotulo(of: OfertaPos) -> str:
    return (of.chave or "").strip() or of.titulo


def _nome_base(lista: list[OfertaPos]) -> str:
    """Nome usado na chave das ofertas ("<nome> - 9 Meses"), tirado de uma chave existente."""
    for of in lista:
        chave = (of.chave or "").strip()
        base = re.sub(r"\s*-\s*\d+\s*mes(es)?\s*$", "", chave, flags=re.IGNORECASE).strip()
        if chave and base and base != chave:
            return base
    return lista[0].titulo


def _conteudo(of: OfertaPos, valor) -> dict:
    return {"chave": _rotulo(of), "duracao": of.duracao, "parcelas": of.parcelas,
            "modalidade": of.modalidade, "formacao": of.formacao, "valor": valor}


def planejar_pos(ofertas: list[OfertaPos], preco_de: Callable[[str, int], int | None],
                 parcelas_de: Callable[[str, int], int | None] | None = None) -> dict:
    """Deixa as ofertas de cada curso com as durações da planilha (08/12/2026).

    `preco_de(titulo, meses)` → preço da planilha ou None; `parcelas_de(titulo, meses)`
    → parcelas da planilha, usadas só em oferta nova ou que muda de duração.

    - Oferta com duração que a planilha não tem (ou ilegível) vira uma duração que
      falta; o que ainda faltar é criado. Nada é apagado: se o curso tem mais ofertas
      que durações na planilha, só o preço das que casam muda e o resto vai para
      `sem_preco`.
    - O curso mostra a duração de menor mensalidade (`duracao_exibida`), e essa
      oferta fica com o menor id, porque o site abre na primeira oferta.
    """
    grupos: dict[int, list[OfertaPos]] = {}
    for of in ofertas:
        grupos.setdefault(of.curso_id, []).append(of)
    trocas, regravar, criar, cursos = [], [], [], []
    iguais, sem_preco, sem_duracao = 0, [], []
    for cid, lista in grupos.items():
        lista = sorted(lista, key=lambda o: o.oferta_id)
        titulo = lista[0].titulo
        alvo = {}
        for d in DURACOES_POS:
            p = preco_de(titulo, d)
            if p is not None:
                alvo[d] = p
        if not alvo:
            for of in lista:
                (sem_duracao if meses_oferta(of) is None else sem_preco).append(_rotulo(of))
            continue
        validas: dict[int, OfertaPos] = {}
        for of in lista:
            m = _meses(of.duracao)
            if m in alvo and m not in validas:
                validas[m] = of
        exib = duracao_exibida(alvo)

        def troca_ou_igual(of: OfertaPos, para: int) -> None:
            nonlocal iguais
            de = _int_ou_none(of.valor)
            if de == para:
                iguais += 1
            else:
                trocas.append({"oferta_id": of.oferta_id, "curso_id": cid, "chave": _rotulo(of),
                               "de": de, "para": para, "preco_curso": False})

        if len(lista) > len(alvo):
            for of in lista:
                m = _meses(of.duracao)
                if validas.get(m) is of:
                    troca_ou_igual(of, alvo[m])
                else:
                    sem_preco.append(_rotulo(of))
        else:
            base, modelo = _nome_base(lista), lista[0]
            ordem = [exib] + sorted(d for d in alvo if d != exib)
            for i, d in enumerate(ordem):
                if d in validas:
                    novo = _conteudo(validas[d], alvo[d])
                else:
                    novo = {"chave": f"{base} - {d} Meses", "duracao": f"{d} Meses",
                            "parcelas": parcelas_de(titulo, d) if parcelas_de else None,
                            "modalidade": modelo.modalidade, "formacao": modelo.formacao, "valor": alvo[d]}
                if i >= len(lista):
                    criar.append({"curso_id": cid, **novo})
                    continue
                of = lista[i]
                atual = _conteudo(of, _int_ou_none(of.valor))
                if {k: v for k, v in atual.items() if k != "valor"} == {k: v for k, v in novo.items() if k != "valor"}:
                    troca_ou_igual(of, novo["valor"])
                else:
                    regravar.append({"oferta_id": of.oferta_id, "curso_id": cid, "de": _rotulo(of),
                                     **novo, "valor_de": _int_ou_none(of.valor)})
        dur_txt = f"{exib} Meses"
        if (lista[0].duracao_curso or "").strip() != dur_txt or _int_ou_none(lista[0].preco_curso) != alvo[exib]:
            cursos.append({"curso_id": cid, "titulo": titulo, "duracao": dur_txt, "preco": alvo[exib]})
    return {"trocas": trocas, "regravar": regravar, "criar": criar, "cursos": cursos,
            "iguais": iguais, "sem_preco": sem_preco, "sem_duracao": sem_duracao}


def aplicar_pos(conn, plano: dict) -> dict:
    """Grava o plano da Pós numa transação. Qualquer erro desfaz tudo e é relançado."""
    linhas, ajustes = [], []
    try:
        with conn.cursor() as cur:
            for r in plano["regravar"]:
                cur.execute(
                    "UPDATE curso_ofertas SET chave = %s, duracao = %s, parcelas = %s, modalidade = %s, "
                    "formacao = %s, valor = %s WHERE id = %s",
                    (r["chave"], r["duracao"], r["parcelas"], r["modalidade"], r["formacao"], r["valor"],
                     r["oferta_id"]),
                )
                if r["valor"] != r["valor_de"]:
                    linhas.append({"chave": r["chave"], "de": r["valor_de"], "para": r["valor"], "ok": True})
                if r["chave"] != r["de"]:
                    ajustes.append(f"{r['de']} → {r['chave']}")
            for t in plano["trocas"]:
                cur.execute("UPDATE curso_ofertas SET valor = %s WHERE id = %s", (t["para"], t["oferta_id"]))
                linhas.append({"chave": t["chave"], "de": t["de"], "para": t["para"], "ok": True})
            for c in plano["criar"]:
                cur.execute(
                    "INSERT INTO curso_ofertas (curso_id, chave, duracao, parcelas, modalidade, formacao, valor) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s)",
                    (c["curso_id"], c["chave"], c["duracao"], c["parcelas"], c["modalidade"], c["formacao"],
                     c["valor"]),
                )
                linhas.append({"chave": c["chave"], "de": None, "para": c["valor"], "ok": True})
                ajustes.append(f"Criada: {c['chave']}")
            for c in plano["cursos"]:
                cur.execute("UPDATE cursos SET duracao = %s, preco = %s WHERE id = %s",
                            (c["duracao"], c["preco"], c["curso_id"]))
                ajustes.append(f"{c['titulo']} abre em {c['duracao']} (R$ {c['preco']})")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "atualizados": len(plano["regravar"]) + len(plano["trocas"]) + len(plano["criar"]),
        "iguais": plano["iguais"],
        "erros": 0,
        "ultimo_erro": "",
        "linhas": linhas,
        "ajustes": ajustes,
        "sem_chave": [],
        "sem_preco": list(plano.get("sem_preco") or []),
        "duracao_ambigua": [],
        "sem_duracao": list(plano.get("sem_duracao") or []),
    }


def carregar_ofertas_pos(cur) -> list[OfertaPos]:
    cur.execute(
        """
        SELECT o.id, o.curso_id, c.titulo, o.chave, o.duracao, o.valor, c.preco, c.duracao,
               o.parcelas, o.modalidade, o.formacao
          FROM curso_ofertas o
          JOIN cursos c ON c.id = o.curso_id
         WHERE c.tipo = 'pos'
         ORDER BY o.id
        """
    )
    return [OfertaPos(*row) for row in cur.fetchall()]


def _alias(chave: str) -> str:
    return chave[len(_PREFIXO_CST):] if chave.startswith(_PREFIXO_CST) else _PREFIXO_CST + chave


def _preco_da_chave(chave: str, price_idx: dict[str, int]) -> int | None:
    if chave in price_idx:
        return price_idx[chave]
    return price_idx.get(_alias(chave))


def _semestres(valor) -> str | None:
    try:
        n = int(round(float(str(valor).strip().replace(",", "."))))
    except (TypeError, ValueError):
        return None
    if n <= 0:
        return None
    return f"{n} semestre" if n == 1 else f"{n} semestres"


def indice_duracao(pares) -> tuple[dict[str, str], set[str]]:
    """(chave, DURAÇÃO da planilha) -> {chave: "N semestres"}. Chave com durações
    diferentes fica fora do índice e volta no conjunto de ambíguas."""
    vistos: dict[str, set[str]] = {}
    for chave, valor in pares:
        txt = _semestres(valor)
        if chave and txt:
            vistos.setdefault(chave, set()).add(txt)
    idx = {k: next(iter(v)) for k, v in vistos.items() if len(v) == 1}
    return idx, {k for k, v in vistos.items() if len(v) > 1}


def _int_ou_none(valor) -> int | None:
    if valor is None:
        return None
    try:
        return int(round(float(valor)))
    except (TypeError, ValueError):
        return None


def planejar(ofertas: list[Oferta], price_idx: dict[str, int],
             dur_idx: dict[str, str] | None = None, dur_ambiguas=()) -> dict:
    """O que muda: trocas (de -> para), quantos já estão iguais e o que não casou."""
    dur_idx = dur_idx or {}
    trocas, iguais, sem_chave, sem_preco, ambigua = [], 0, [], [], []
    for of in ofertas:
        chave = (of.chave or "").strip()
        if not chave:
            sem_chave.append(of.slug)
            continue
        para = _preco_da_chave(chave, price_idx)
        if para is None:
            sem_preco.append(chave)
            continue
        de = _int_ou_none(of.valor)
        curso_ok = of.preco_curso is None or _int_ou_none(of.preco_curso) == para
        dur_para = dur_idx.get(chave) or dur_idx.get(_alias(chave))
        if chave in dur_ambiguas or _alias(chave) in dur_ambiguas:
            ambigua.append(chave)
        dur_muda = bool(dur_para) and ((of.duracao or "").strip() != dur_para
                                       or (of.duracao_curso or "").strip() != dur_para)
        if de == para and curso_ok and not dur_muda:
            iguais += 1
            continue
        t = {"oferta_id": of.oferta_id, "curso_id": of.curso_id,
             "chave": chave, "de": de, "para": para}
        if dur_muda:
            t["dur_de"] = of.duracao_curso or of.duracao
            t["dur_para"] = dur_para
        trocas.append(t)
    return {"trocas": trocas, "iguais": iguais, "sem_chave": sem_chave, "sem_preco": sem_preco,
            "duracao_ambigua": ambigua}


def carregar_ofertas(cur) -> list[Oferta]:
    cur.execute(
        """
        SELECT o.id, o.curso_id, c.slug, o.chave, o.valor, c.preco, o.duracao, c.duracao
          FROM curso_ofertas o
          JOIN cursos c ON c.id = o.curso_id
         WHERE c.tipo = 'graduacao'
         ORDER BY o.id
        """
    )
    return [Oferta(*row) for row in cur.fetchall()]


def aplicar(conn, plano: dict) -> dict:
    """Grava as trocas numa transação. Qualquer erro desfaz tudo e é relançado."""
    linhas = []
    try:
        with conn.cursor() as cur:
            for t in plano["trocas"]:
                cur.execute("UPDATE curso_ofertas SET valor = %s WHERE id = %s", (t["para"], t["oferta_id"]))
                if t.get("preco_curso", True):
                    cur.execute("UPDATE cursos SET preco = %s WHERE id = %s", (t["para"], t["curso_id"]))
                linha = {"chave": t["chave"], "de": t["de"], "para": t["para"], "ok": True}
                if t.get("dur_para"):
                    cur.execute("UPDATE curso_ofertas SET duracao = %s WHERE id = %s", (t["dur_para"], t["oferta_id"]))
                    cur.execute("UPDATE cursos SET duracao = %s WHERE id = %s", (t["dur_para"], t["curso_id"]))
                    linha.update(dur_de=t.get("dur_de"), dur_para=t["dur_para"])
                linhas.append(linha)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "atualizados": len(linhas),
        "iguais": plano["iguais"],
        "erros": 0,
        "ultimo_erro": "",
        "linhas": linhas,
        "sem_chave": list(plano.get("sem_chave") or []),
        "sem_preco": list(plano.get("sem_preco") or []),
        "duracao_ambigua": list(plano.get("duracao_ambigua") or []),
        "sem_duracao": list(plano.get("sem_duracao") or []),
    }


def conectar():
    host = (os.getenv("SITE_EDUIT_DB_HOST") or "").strip()
    user = (os.getenv("SITE_EDUIT_DB_USER") or "").strip()
    password = os.getenv("SITE_EDUIT_DB_PASS") or ""
    if not (host and user and password):
        raise SiteEduitNaoConfigurado("Site eduit.com.br não configurado (SITE_EDUIT_DB_*).")
    import psycopg2

    # Nada pode prender uma das 4 threads do gunicorn: lock/statement com prazo
    # e keepalive para conexão TCP meio aberta.
    return psycopg2.connect(
        host=host,
        port=int(os.getenv("SITE_EDUIT_DB_PORT") or 5432),
        dbname=os.getenv("SITE_EDUIT_DB_NAME") or "site_anhanguera",
        user=user,
        password=password,
        connect_timeout=10,
        options="-c statement_timeout=15000 -c lock_timeout=5000",
        keepalives=1,
        keepalives_idle=30,
    )


def atualizar_site_eduit(price_idx: dict[str, int], duracoes=()) -> dict:
    """`duracoes`: pares (chave, DURAÇÃO da planilha), no formato de chave do price_idx."""
    dur_idx, ambiguas = indice_duracao(duracoes)
    conn = conectar()
    try:
        with conn.cursor() as cur:
            ofertas = carregar_ofertas(cur)
        return aplicar(conn, planejar(ofertas, price_idx, dur_idx, ambiguas))
    finally:
        conn.close()


def atualizar_site_eduit_pos(preco_de: Callable[[str, int], int | None],
                             parcelas_de: Callable[[str, int], int | None] | None = None) -> dict:
    """Pós: `preco_de`/`parcelas_de(titulo, meses)` vêm da planilha de Pós."""
    conn = conectar()
    try:
        with conn.cursor() as cur:
            ofertas = carregar_ofertas_pos(cur)
        return aplicar_pos(conn, planejar_pos(ofertas, preco_de, parcelas_de))
    finally:
        conn.close()
