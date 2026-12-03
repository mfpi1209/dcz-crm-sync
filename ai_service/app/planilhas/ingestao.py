"""Prepara uma planilha grande para análise: lê XLSX/CSV, acha o cabeçalho, escolhe o tipo de cada coluna,
grava um Parquet por aba (DuckDB) e devolve o perfil das colunas (com exemplos mascarados).

Nada é executado: XLSX só com valores (`data_only`), com a mesma checagem de zip bomb do texto extraído.
CPF, RGM, telefone e e-mail ficam como texto (não perdem zero à esquerda); para CPF, telefone e e-mail acrescenta
`<coluna>_hash` (HMAC igual ao do painel), que é o que cruza com as referências sem expor o dado pessoal.
O trabalho roda no worker, em uma thread: três passadas por arquivos temporários, sem carregar tudo na memória.
"""
from __future__ import annotations

import asyncio
import csv
import io
import logging
import os
import re
import shutil
import tempfile
import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta
from pathlib import Path

from .. import db
from ..config import get_config
from ..knowledge.extract import ConteudoInvalido, _texto, _zip_seguro
from . import normalizar as nz

log = logging.getLogger("ai.planilhas")

MAX_COLUNAS = 200
MAX_EXEMPLOS = 5
_SENSIVEIS_TEXTO = {"cpf", "telefone", "email", "rg"}
_COM_HASH = {"cpf", "telefone", "email"}
_DICAS_DATA = {"data", "date", "dt", "nascimento", "vencimento", "emissao", "criacao", "matricula_data"}
_DDMMAAAA = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})(?:[\sT].*)?$")
_ISO = re.compile(r"^(\d{4})-(\d{2})-(\d{2})(?:[\sT].*)?$")
_NUM_SIMPLES = re.compile(r"^-?\d+(?:[.,]\d+)?$")
_NUM_BR = re.compile(r"^-?\d{1,3}(?:\.\d{3})+(?:,\d+)?$")
_EXCEL_ZERO = date(1899, 12, 30)


# ── onde fica o cache ──────────────────────────────────────────────────────
def dir_anexo(anexo_id: str) -> Path:
    return Path(get_config().planilhas_dir) / "anexos" / str(anexo_id)


def _tem_parquet(d: Path) -> bool:
    return d.is_dir() and any(d.glob("*.parquet"))


# ── leitura ────────────────────────────────────────────────────────────────
def _fontes(nome: str, dados: bytes) -> Iterator[tuple[str, Iterator[tuple]]]:
    """Cada aba como (título, linhas). XLSX com openpyxl `read_only`; senão CSV (delimitador pelo cabeçalho)."""
    if dados.startswith(b"PK"):
        _zip_seguro(dados)
        import openpyxl

        try:
            wb = openpyxl.load_workbook(io.BytesIO(dados), read_only=True, data_only=True)
        except Exception as e:  # noqa: BLE001
            raise ConteudoInvalido("Não foi possível ler a planilha (arquivo corrompido?).") from e
        try:
            for ws in wb.worksheets[:20]:
                with_dim = getattr(ws, "reset_dimensions", None)
                if with_dim:
                    with_dim()
                yield ws.title, ws.iter_rows(values_only=True)
        finally:
            wb.close()
        return
    if b"\x00" in dados[:4096]:
        raise ConteudoInvalido("Não foi possível ler a planilha (arquivo corrompido?).")
    texto = _texto(dados)
    primeira = next((ln for ln in texto.splitlines() if ln.strip()), "")
    delim = max(";,\t|", key=primeira.count) if primeira else ","
    base = nome.rsplit(".", 1)[0] if "." in nome else nome
    yield (base or "dados"), (tuple(r) for r in csv.reader(io.StringIO(texto), delimiter=delim))


# ── células ────────────────────────────────────────────────────────────────
def _num(s: str) -> float | None:
    s = s.strip()
    if len(s) > 1 and s.lstrip("-")[:1] == "0" and s.lstrip("-")[1:2].isdigit():
        return None  # 00123 é código, não número
    if _NUM_BR.match(s):
        s = s.replace(".", "").replace(",", ".")
    elif _NUM_SIMPLES.match(s):
        s = s.replace(",", ".")
    else:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _serial_ok(f: float) -> bool:
    return float(f).is_integer() and 20000 <= f <= 60000


def _celula(v) -> tuple[str, str]:
    """(texto para o CSV de trabalho, classe): vazio | texto | num | serial | data."""
    if v is None:
        return "", "vazio"
    if isinstance(v, bool):
        return ("true" if v else "false"), "texto"
    if isinstance(v, datetime):
        return v.date().isoformat(), "data"
    if isinstance(v, date):
        return v.isoformat(), "data"
    if isinstance(v, time):
        return v.isoformat(), "texto"
    if isinstance(v, int):
        return str(v), ("serial" if _serial_ok(v) else "num")
    if isinstance(v, float):
        if v.is_integer():
            return str(int(v)), ("serial" if _serial_ok(v) else "num")
        return repr(v), "num"
    s = str(v).strip()
    if not s:
        return "", "vazio"
    if _DDMMAAAA.match(s) or _ISO.match(s):
        return s, "data"
    f = _num(s)
    if f is not None:
        return s, ("serial" if _serial_ok(f) and re.fullmatch(r"\d+", s) else "num")
    return s, "texto"


def _para_data(s: str) -> str:
    m = _ISO.match(s)
    try:
        if m:
            return date(int(m[1]), int(m[2]), int(m[3])).isoformat()
        m = _DDMMAAAA.match(s)
        if m:
            return date(int(m[3]), int(m[2]), int(m[1])).isoformat()
        if re.fullmatch(r"\d+", s) and _serial_ok(int(s)):
            return (_EXCEL_ZERO + timedelta(days=int(s))).isoformat()
    except ValueError:
        pass
    return ""


def _decidir_tipo(nome: str, sens: str | None, st: dict) -> str:
    partes = set(nome.split("_"))
    if sens in _SENSIVEIS_TEXTO or "rgm" in partes:
        return "texto"
    ne = st["ne"]
    if ne == 0:
        return "texto"
    dica = bool(partes & _DICAS_DATA) or "matricula_data" in nome
    if (st["data"] + st["serial"] >= 0.9 * ne) and (st["data"] > 0 or dica):
        return "data"
    if st["num"] + st["serial"] >= 0.9 * ne:
        return "numero"
    return "texto"


def _slug(titulo: str, usados: set[str], posicao: int) -> str:
    base = re.sub(r"[^a-z0-9]+", "_", nz._sem_acento(titulo).lower()).strip("_") or f"aba_{posicao}"
    if base[0].isdigit():
        base = "aba_" + base
    slug, n = base, 2
    while slug in usados:
        slug = f"{base}_{n}"
        n += 1
    usados.add(slug)
    return slug


def _sql_path(p: Path) -> str:
    return str(p).replace("\\", "/").replace("'", "''")


# ── uma aba ────────────────────────────────────────────────────────────────
def _preparar_aba(titulo, linhas, slug, tmp: Path, destino: Path, chave: bytes, restante: int) -> dict | None:
    import duckdb

    it = iter(linhas)
    cab = None
    for row in it:
        if sum(1 for c in row if c is not None and str(c).strip() != "") >= 2:
            cab = list(row)
            break
    if cab is None:
        return None
    while cab and (cab[-1] is None or str(cab[-1]).strip() == ""):
        cab.pop()
    cab = cab[:MAX_COLUNAS]
    n = len(cab)
    usados: set[str] = set()
    nomes = [nz.nome_coluna("" if c is None else str(c), usados) for c in cab]
    stats = [{"ne": 0, "num": 0, "serial": 0, "data": 0} for _ in range(n)]

    bruto = tmp / f"{slug}.bruto.csv"
    linhas_n = 0
    with open(bruto, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        for row in it:
            cel = [_celula(row[i] if i < len(row) else None) for i in range(n)]
            if all(c[1] == "vazio" for c in cel):
                continue
            linhas_n += 1
            if linhas_n > restante:
                raise ConteudoInvalido(
                    f"Planilha grande demais para análise (máx. {get_config().planilhas_max_linhas:,} linhas)."
                    .replace(",", "."))
            for st, (_, cl) in zip(stats, cel):
                if cl != "vazio":
                    st["ne"] += 1
                    if cl in st:
                        st[cl] += 1
            w.writerow([c[0] for c in cel])
    if linhas_n == 0:
        return None

    sens = [nz.coluna_sensivel(nm) for nm in nomes]
    tipos = [_decidir_tipo(nm, s, st) for nm, s, st in zip(nomes, sens, stats)]
    hash_de = [i for i, s in enumerate(sens) if s in _COM_HASH] if chave else []
    nomes_hash = {}
    for i in hash_de:
        nomes_hash[i] = nz.nome_coluna(f"{nomes[i]}_hash", usados)

    # segunda passada: converte pelo tipo, calcula hashes e junta exemplos
    limpo = tmp / f"{slug}.limpo.csv"
    exemplos: list[list] = [[] for _ in range(n)]
    vistos: list[set] = [set() for _ in range(n)]
    with open(bruto, newline="", encoding="utf-8") as fin, open(limpo, "w", newline="", encoding="utf-8") as fout:
        w = csv.writer(fout)
        for row in csv.reader(fin):
            saida = []
            for i in range(n):
                s = row[i] if i < len(row) else ""
                if tipos[i] == "numero":
                    f = _num(s) if s else None
                    s = ("" if f is None else (str(int(f)) if f.is_integer() else repr(f)))
                elif tipos[i] == "data":
                    s = _para_data(s) if s else ""
                elif sens[i] == "cpf" and s:
                    d = re.sub(r"\D", "", s)
                    s = d.zfill(11) if 0 < len(d) <= 11 else s
                saida.append(s)
                if s and len(exemplos[i]) < MAX_EXEMPLOS and s not in vistos[i]:
                    vistos[i].add(s)
                    exemplos[i].append(s)
            for i in hash_de:
                saida.append(nz.hash_pii(sens[i], saida[i], chave) or "")
            w.writerow(saida)

    colunas_sql = {nm: ("DOUBLE" if t == "numero" else "DATE" if t == "data" else "VARCHAR")
                   for nm, t in zip(nomes, tipos)}
    for i in hash_de:
        colunas_sql[nomes_hash[i]] = "VARCHAR"
    cols_sql = "{" + ", ".join(f"'{k}': '{v}'" for k, v in colunas_sql.items()) + "}"
    parquet = destino / f"{slug}.parquet"
    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit='{int(get_config().planilhas_memoria_mb)}MB'")
        con.execute("SET threads=2")
        con.execute(
            f"COPY (SELECT * FROM read_csv('{_sql_path(limpo)}', header=false, columns={cols_sql}, "
            f"nullstr='', quote='\"', escape='\"', delim=',')) TO '{_sql_path(parquet)}' (FORMAT PARQUET)")
        total = con.execute(f"SELECT count(*) FROM read_parquet('{_sql_path(parquet)}')").fetchone()[0]
    finally:
        con.close()
    for p in (bruto, limpo):
        p.unlink(missing_ok=True)

    colunas = []
    for i in range(n):
        ex = exemplos[i]
        if tipos[i] == "numero":
            ex = [float(x) if "." in x or "e" in x.lower() else int(x) for x in ex]
        ex = [nz.mascarar(x, sens[i]) for x in ex]
        colunas.append({"nome": nomes[i], "original": "" if cab[i] is None else str(cab[i]), "tipo": tipos[i],
                        "sensivel": sens[i], "exemplos": ex})
    for i in hash_de:
        colunas.append({"nome": nomes_hash[i], "original": "", "tipo": "texto", "sensivel": None, "exemplos": []})
    return {"aba": str(titulo), "slug": slug, "linhas": int(total), "colunas": colunas}


def preparar_planilha(nome: str, dados: bytes, destino: Path, chave_hash: bytes) -> dict:
    """Grava `destino/<aba_slug>.parquet` (uma por aba) e devolve o perfil. Síncrona (roda em thread)."""
    cfg = get_config()
    destino = Path(destino)
    destino.mkdir(parents=True, exist_ok=True)
    abas: list[dict] = []
    total = 0
    slugs: set[str] = set()
    try:
        with tempfile.TemporaryDirectory(dir=destino, prefix=".tmp-") as t:
            for titulo, linhas in _fontes(nome, dados):
                aba = _preparar_aba(titulo, linhas, _slug(titulo, slugs, len(abas) + 1), Path(t), destino,
                                    chave_hash, cfg.planilhas_max_linhas - total)
                if aba:
                    abas.append(aba)
                    total += aba["linhas"]
    except ConteudoInvalido:
        raise
    except Exception as e:  # noqa: BLE001
        log.exception("falha ao preparar a planilha")
        raise ConteudoInvalido("Não foi possível ler a planilha (arquivo corrompido ou fora do padrão).") from e
    if not abas:
        raise ConteudoInvalido("A planilha não tem dados (nenhuma linha de cabeçalho com dados abaixo).")
    # impressão da chave usada nos `_hash`: se a chave mudar, a planilha é preparada de novo no próximo uso
    return {"abas": abas, "linhas": total, "hash_chave": nz.impressao_chave(chave_hash)}


# ── cache do anexo ─────────────────────────────────────────────────────────
# Uma tranca por anexo, de thread (o preparo e a leitura do DuckDB rodam em threads): a troca do diretório
# (`preparar_em_cache`) espera a leitura em andamento terminar, e a leitura nunca pega o diretório no meio da troca.
_disco_guarda = threading.Lock()
_disco: dict[str, list] = {}   # id -> [tranca, quantos usam]


@contextmanager
def tranca_disco(anexo_id: str, espera_s: float | None = None):
    """Tranca exclusiva do diretório do anexo. Com `espera_s`, levanta `TimeoutError` se não conseguir a tempo."""
    anexo_id = str(anexo_id)
    with _disco_guarda:
        item = _disco.setdefault(anexo_id, [threading.Lock(), 0])
        item[1] += 1
    try:
        if not item[0].acquire(timeout=-1 if espera_s is None else max(0.0, espera_s)):
            raise TimeoutError(anexo_id)
        try:
            yield
        finally:
            item[0].release()
    finally:
        with _disco_guarda:
            item[1] -= 1
            if item[1] <= 0:
                _disco.pop(anexo_id, None)


def preparar_em_cache(anexo_id: str, nome: str, dados: bytes) -> dict:
    """Prepara em um diretório temporário e troca pelo definitivo (quem consulta nunca vê pela metade).
    A troca acontece com a tranca do anexo (`tranca_disco`), a mesma que a consulta segura enquanto lê."""
    destino = dir_anexo(anexo_id)
    destino.parent.mkdir(parents=True, exist_ok=True)
    tmp = destino.with_name(f"{destino.name}.novo-{uuid.uuid4().hex[:8]}")
    chave = get_config().ref_hash_key
    if not chave:
        log.warning("ASSISTENTE_IA_REF_HASH_KEY vazia: a planilha %s fica sem colunas _hash (não cruza CPF, "
                    "telefone e e-mail com as referências)", anexo_id)
    try:
        perfil = preparar_planilha(nome, dados, tmp, chave)
        with tranca_disco(anexo_id):
            if destino.exists():
                shutil.rmtree(destino, ignore_errors=True)
            os.replace(tmp, destino)
    except BaseException:
        shutil.rmtree(tmp, ignore_errors=True)
        raise
    return perfil


def apagar_cache(anexo_id: str) -> None:
    shutil.rmtree(dir_anexo(anexo_id), ignore_errors=True)


_trancas: dict[str, asyncio.Lock] = {}


def tem_parquet(anexo_id: str) -> bool:
    return _tem_parquet(dir_anexo(anexo_id))


async def garantir_parquet(anexo_id: str) -> Path:
    """Diretório com os Parquet do anexo; refaz a partir do original se o cache sumiu (um refazer por vez por
    anexo; a troca do diretório usa a `tranca_disco`)."""
    anexo_id = str(anexo_id)
    d = dir_anexo(anexo_id)
    if _tem_parquet(d):
        return d
    tranca = _trancas.setdefault(anexo_id, asyncio.Lock())
    try:
        async with tranca:
            if _tem_parquet(d):
                return d
            async with db.pool().acquire() as conn:
                r = await conn.fetchrow(
                    """SELECT a.nome, b.original FROM ai_attachments a
                       JOIN ai_attachment_blobs b ON b.attachment_id = a.id WHERE a.id = $1::uuid""", anexo_id)
            if r is None:
                raise ConteudoInvalido("Anexo expirado ou apagado.")
            await asyncio.to_thread(preparar_em_cache, anexo_id, r["nome"], bytes(r["original"]))
            return d
    finally:
        if not tranca.locked():
            _trancas.pop(anexo_id, None)
