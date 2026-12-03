"""Consulta isolada em DuckDB: o SQL escrito pelo modelo roda aqui, sobre a planilha e as referências do usuário.

Camadas, da mais fraca para a mais forte:
1. `validar_sql`: uma única instrução SELECT; a árvore do próprio parser do DuckDB (`json_serialize_sql`) é
   percorrida e só aceita as tabelas montadas, CTEs no seu escopo e as funções de tabela inofensivas
   (`range`, `generate_series`, `unnest`); funções de arquivo/rede são recusadas em qualquer ponto (CTE, subconsulta).
   Uma busca por palavras proibidas fora de strings e comentários é a segunda checagem.
2. A conexão: nova e em memória a cada consulta, só com as tabelas já carregadas; depois da carga,
   `enable_external_access=false` e `lock_configuration=true`. Mesmo um SQL que passasse pela validação
   não lê nem grava arquivo, não instala extensão e não destrava a configuração.
3. Tempo (`interrupt()` por um Timer), memória e threads limitados.

O resultado para o modelo passa pela máscara (CPF, telefone e e-mail em qualquer valor; colunas sensíveis da
planilha inteiras). A máscara protege contra exposição acidental, não contra um SQL feito para escondê-la
(ex.: `substr(cpf, 1, 5)`). Módulo puro: sem banco, Redis ou HTTP (o worker chama em uma thread).
"""
from __future__ import annotations

import io
import json
import logging
import math
import re
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime
from datetime import time as dtime
from decimal import Decimal
from pathlib import Path
from typing import Literal

import duckdb
import openpyxl
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

from . import normalizar as nz

log = logging.getLogger("ai.planilhas")

_NOME_TABELA = re.compile(r"^[a-z][a-z0-9_]{0,62}$")
_RESULTADO = "__resultado_consulta"
_LOTE = 5000
_MAX_CELULA_MODELO = 1000
_MAX_CELULA_XLSX = 32767
_HASH_HEX = re.compile(r"[0-9a-f]{64}")

# Funções de tabela permitidas no FROM (não tocam arquivo nem rede). Qualquer outra é recusada.
_TABELA_FUNCOES_OK = {"range", "generate_series", "unnest"}
# Funções escalares recusadas (arquivo, rede, SQL dinâmico, catálogo/configuração).
_FUNCOES_PROIBIDAS = {"glob", "getenv", "query", "query_table", "sniff_csv", "httpfs"}
_FUNCOES_PROIBIDAS_PREFIXO = ("read_", "parquet_", "pragma_", "duckdb_", "json_execute")
_REFS_OK = {"BASE_TABLE", "JOIN", "SUBQUERY", "EMPTY", "EXPRESSION_LIST", "SHOW_REF", "TABLE_FUNCTION"}

# Segunda checagem, sobre o texto sem strings, identificadores entre aspas e comentários.
_PALAVRAS_PROIBIDAS = re.compile(
    r"\b(COPY|ATTACH|DETACH|INSTALL|LOAD|PRAGMA|EXPORT|IMPORT|SET|CALL|CREATE|INSERT|UPDATE|DELETE|DROP|ALTER)\b",
    re.IGNORECASE)
_FUNCOES_TEXTO = re.compile(
    r"\b(read_\w+|parquet_\w+|glob|sniff_csv|httpfs|getenv|query|query_table|json_execute\w*)\s*\(", re.IGNORECASE)
_LITERAIS = re.compile(r"""--[^\n]*|/\*.*?\*/|'(?:[^']|'')*'|"(?:[^"]|"")*"|\$(\w*)\$.*?\$\1\$""", re.DOTALL)


class ErroConsulta(Exception):
    """Consulta recusada ou que falhou; a mensagem (em português) pode ir para o modelo."""


@dataclass
class TabelaFonte:
    caminho: Path
    formato: Literal["parquet", "csv_gz"]
    filtro_sql: str | None = None  # escopo já montado pelo chamador (confiável), ex.: dono_bwipo_id IN ('a','b')


@dataclass
class ResultadoConsulta:
    colunas: list[str]
    linhas: list[list]
    total: int
    truncado: bool
    ms: int
    xlsx: bytes | None


# ── validação ──────────────────────────────────────────────────────────────
def _arvore(con, sql: str) -> dict:
    """Árvore do parser do DuckDB (só parse, sem executar nada); só serializa SELECT."""
    try:
        bruto = con.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0]
    except duckdb.Error as e:
        raise ErroConsulta(f"SQL inválido: {_resumo_erro(e)}") from None
    arvore = json.loads(bruto)
    if arvore.get("error") or len(arvore.get("statements") or []) != 1:
        raise ErroConsulta("Só é permitida uma consulta SELECT (ou WITH … SELECT).")
    return arvore["statements"][0]


def _checar_funcao(no: dict) -> None:
    nome = str(no.get("function_name") or "").lower()
    if nome in _FUNCOES_PROIBIDAS or nome.startswith(_FUNCOES_PROIBIDAS_PREFIXO):
        raise ErroConsulta(f"A função {nome} não é permitida: só as tabelas da análise podem ser lidas.")
    if no.get("catalog") or str(no.get("schema") or "") not in ("", "main"):
        raise ErroConsulta("Funções com esquema ou catálogo não são permitidas.")


def _checar_ref(no: dict, ctes: frozenset[str], tabelas: set[str]) -> None:
    tipo = no.get("type")
    if tipo not in _REFS_OK:
        raise ErroConsulta(f"Construção não permitida na consulta ({str(tipo).lower()}).")
    if tipo == "TABLE_FUNCTION":
        nome = str((no.get("function") or {}).get("function_name") or "").lower()
        if nome not in _TABELA_FUNCOES_OK:
            raise ErroConsulta(f"A função de tabela {nome or '?'} não é permitida: "
                               "consulte só as tabelas da análise.")
    elif tipo == "SHOW_REF":
        if no.get("table_name") or no.get("schema_name") or no.get("catalog_name"):
            raise ErroConsulta("Só é possível descrever as tabelas da análise.")
    elif tipo == "BASE_TABLE":
        nome = str(no.get("table_name") or "").lower()
        esquema = str(no.get("schema_name") or "").lower()
        catalogo = str(no.get("catalog_name") or "").lower()
        if not no.get("at_clause") and not catalogo and esquema in ("", "main"):
            if nome in tabelas or (not esquema and nome in ctes):
                return
        citada = ".".join(p for p in (catalogo, esquema, nome) if p)
        raise ErroConsulta(f"A tabela {citada} não existe nesta análise. Tabelas: {', '.join(sorted(tabelas))}.")


def _andar(no, ctes: frozenset[str], tabelas: set[str]) -> None:
    if isinstance(no, list):
        for x in no:
            _andar(x, ctes, tabelas)
        return
    if not isinstance(no, dict):
        return
    cte_map = no.get("cte_map")
    if isinstance(cte_map, dict):  # o nome da CTE vale só dentro do nó que a define
        ctes = ctes | {str(item.get("key") or "").lower() for item in cte_map.get("map") or []}
    tipo = no.get("type")
    if "class" not in no and "sample" in no and isinstance(tipo, str) and not tipo.endswith("_NODE"):
        _checar_ref(no, ctes, tabelas)
    if no.get("class") == "FUNCTION":
        _checar_funcao(no)
    for v in no.values():
        _andar(v, ctes, tabelas)


def _sem_literais(sql: str) -> str:
    return _LITERAIS.sub(" ", sql)


def validar_sql(sql: str, tabelas: set[str]) -> None:
    """Levanta `ErroConsulta` se o SQL não for uma única consulta somente leitura sobre `tabelas`."""
    if not sql or not sql.strip():
        raise ErroConsulta("A consulta está vazia.")
    # Conexão própria e vazia: a conexão padrão do módulo não é segura entre threads do worker.
    con = duckdb.connect(":memory:")
    try:
        try:
            instrucoes = con.extract_statements(sql)
        except duckdb.Error as e:
            raise ErroConsulta(f"SQL inválido: {_resumo_erro(e)}") from None
        if len(instrucoes) != 1:
            raise ErroConsulta("Envie uma única consulta (sem ';' separando várias).")
        if instrucoes[0].type != duckdb.StatementType.SELECT:
            raise ErroConsulta("Só é permitida uma consulta SELECT (ou WITH … SELECT).")
        texto = _sem_literais(sql)
        if m := _PALAVRAS_PROIBIDAS.search(texto):
            raise ErroConsulta(f"O comando {m.group(1).upper()} não é permitido: só consultas de leitura.")
        if m := _FUNCOES_TEXTO.search(texto):
            raise ErroConsulta(f"A função {m.group(1).lower()} não é permitida: "
                               "só as tabelas da análise podem ser lidas.")
        _andar(_arvore(con, sql), frozenset(), {t.lower() for t in tabelas})
    finally:
        con.close()


# ── valores ────────────────────────────────────────────────────────────────
def _resumo_erro(e: Exception) -> str:
    """Mensagem curta do DuckDB, com dado pessoal mascarado (o erro pode citar um valor da planilha)."""
    msg = " ".join(str(e).split())[:400]
    return nz.mascarar(msg)


def _decimal(v):
    if isinstance(v, Decimal) and v.is_finite():
        return int(v) if v == v.to_integral_value() else float(v)
    return v


def _primitivo(v):
    """Valor serializável em JSON para o modelo."""
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if math.isfinite(v) else None
    if isinstance(v, Decimal):
        d = _decimal(v)
        return d if not isinstance(d, Decimal) else None
    if isinstance(v, (datetime, date, dtime)):
        return v.isoformat()
    if isinstance(v, (list, tuple)):
        return [_primitivo(x) for x in v]
    if isinstance(v, dict):
        return {str(k): _primitivo(x) for k, x in v.items()}
    if isinstance(v, (bytes, bytearray, memoryview)):
        return f"<binário, {len(bytes(v))} bytes>"
    return str(v)


def _mascarar(v, tipo: str | None = None):
    """`mascarar` em profundidade (listas e structs). Um hash hex de 64 caracteres (`*_hash`) passa intacto:
    não é dado pessoal e a regra de 10–11 dígitos o estragaria."""
    if isinstance(v, (list, tuple)):
        return [_mascarar(x, tipo) for x in v]
    if isinstance(v, dict):
        return {k: _mascarar(x, tipo) for k, x in v.items()}
    if tipo is None and isinstance(v, str) and _HASH_HEX.fullmatch(v):
        return v
    return nz.mascarar(_decimal(v), tipo)


def _cortar(v):
    if isinstance(v, str) and len(v) > _MAX_CELULA_MODELO:
        return v[:_MAX_CELULA_MODELO] + "…"
    if isinstance(v, list):
        return [_cortar(x) for x in v]
    if isinstance(v, dict):
        return {k: _cortar(x) for k, x in v.items()}
    return v


def _celula(ws, v, mascarar: bool):
    v = _decimal(v)
    if mascarar:
        v = _mascarar(v)
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, (datetime, dtime)) and v.tzinfo is not None:
        v = v.replace(tzinfo=None)
    if isinstance(v, (list, tuple, dict)):
        v = json.dumps(_primitivo(v), ensure_ascii=False)
    elif not (v is None or isinstance(v, (bool, int, float, str, datetime, date, dtime, Decimal))):
        v = str(_primitivo(v))
    if isinstance(v, str):
        v = ILLEGAL_CHARACTERS_RE.sub("", v)[:_MAX_CELULA_XLSX]
        if v.startswith("="):  # texto, nunca fórmula
            c = WriteOnlyCell(ws, value=v)
            c.data_type = "s"
            return c
    return v


# ── execução ───────────────────────────────────────────────────────────────
def _sql_caminho(p: Path) -> str:
    return Path(p).as_posix().replace("'", "''")


def _carregar(con, nome: str, fonte: TabelaFonte) -> None:
    caminho = _sql_caminho(fonte.caminho)
    if fonte.formato == "parquet":
        origem = f"read_parquet('{caminho}')"
    elif fonte.formato == "csv_gz":
        origem = f"read_csv('{caminho}', header=true, compression='gzip', sample_size=-1)"
    else:
        raise ValueError(f"formato desconhecido: {fonte.formato}")
    onde = f" WHERE ({fonte.filtro_sql})" if fonte.filtro_sql else ""
    con.execute(f'CREATE TABLE "{nome}" AS SELECT * FROM {origem}{onde}')


def _colunas(con, nome: str) -> list[str]:
    return [d[0] for d in con.execute(f'SELECT * FROM "{nome}" LIMIT 0').description]


def executar(sql: str, tabelas: dict[str, TabelaFonte], *, timeout_s: int, memoria_mb: int, limite: int = 200,
             max_chars: int = 30000, exportar: bool = False, export_max: int = 100000,
             sensiveis_planilha: set[str] = frozenset()) -> ResultadoConsulta:
    """Roda `sql` em uma conexão DuckDB nova, só com `tabelas`, e devolve o resultado mascarado para o modelo
    (até `limite` linhas e `max_chars` caracteres) e, com `exportar`, o XLSX de até `export_max` linhas."""
    for nome in tabelas:
        if not _NOME_TABELA.match(nome):
            raise ValueError(f"nome de tabela inválido: {nome!r}")
    validar_sql(sql, set(tabelas))

    inicio = time.monotonic()
    temp = tempfile.mkdtemp(prefix="dczai-consulta-")
    con = duckdb.connect(":memory:")
    estourou = threading.Event()

    def _parar() -> None:
        estourou.set()
        con.interrupt()

    timer = threading.Timer(timeout_s, _parar)
    timer.daemon = True
    try:
        timer.start()
        con.execute(f"SET memory_limit='{int(memoria_mb)}MB'")
        con.execute("SET threads=2")
        con.execute(f"SET temp_directory='{_sql_caminho(Path(temp))}'")
        con.execute("SET autoinstall_known_extensions=false")
        con.execute("SET autoload_known_extensions=false")
        da_planilha: set[str] = set()
        for nome, fonte in tabelas.items():
            try:
                _carregar(con, nome, fonte)
            except duckdb.InterruptException:
                raise
            except duckdb.Error as e:
                log.warning("planilhas: falha ao carregar %s: %s", nome, e)
                raise ErroConsulta(f"Não foi possível carregar a tabela {nome}.") from None
            if fonte.formato == "parquet":
                da_planilha.update(_colunas(con, nome))
        # Daqui em diante nada sai da conexão: sem arquivo, rede, extensão ou mudança de configuração.
        con.execute("SET enable_external_access=false")
        con.execute("SET lock_configuration=true")

        # Materializa o resultado uma vez (ordem preservada; colunas repetidas ganham _1, _2…).
        con.sql(sql).to_table(_RESULTADO)
        colunas = _colunas(con, _RESULTADO)
        total = con.execute(f'SELECT count(*) FROM "{_RESULTADO}"').fetchone()[0]

        tipos = [(nz.coluna_sensivel(c) or "outro") if c in sensiveis_planilha else None for c in colunas]
        linhas: list[list] = []
        usado = 2  # "[]"
        truncado = total > limite
        for bruta in con.execute(f'SELECT * FROM "{_RESULTADO}" LIMIT {max(0, int(limite))}').fetchall():
            linha = [_cortar(_mascarar(_primitivo(v), t)) for v, t in zip(bruta, tipos)]
            extra = len(json.dumps(linha, ensure_ascii=False)) + (2 if linhas else 0)
            if usado + extra > max_chars:
                truncado = True
                break
            linhas.append(linha)
            usado += extra

        xlsx = None
        if exportar:
            xlsx = _exportar(con, colunas, da_planilha, export_max)
        return ResultadoConsulta(colunas=colunas, linhas=linhas, total=int(total), truncado=truncado,
                                 ms=int((time.monotonic() - inicio) * 1000), xlsx=xlsx)
    except ErroConsulta:
        raise
    except duckdb.Error as e:
        if estourou.is_set() or isinstance(e, duckdb.InterruptException):
            raise ErroConsulta(f"A consulta passou do tempo limite de {timeout_s} s. "
                               "Filtre ou agregue antes de listar.") from None
        if isinstance(e, duckdb.OutOfMemoryException):
            raise ErroConsulta(f"A consulta precisou de mais memória que o limite ({int(memoria_mb)} MB). "
                               "Filtre ou agregue antes de listar.") from None
        raise ErroConsulta(f"Erro ao executar a consulta: {_resumo_erro(e)}") from None
    finally:
        timer.cancel()
        timer.join()
        con.close()
        shutil.rmtree(temp, ignore_errors=True)


def _exportar(con, colunas: list[str], da_planilha: set[str], export_max: int) -> bytes:
    """XLSX (write_only) em lotes. Colunas da planilha saem sem máscara (o dado é do usuário); as demais,
    mascaradas. "Da planilha" é decidido pelo NOME da coluna do resultado: um alias que coincide com um nome
    da planilha sai sem máscara, e uma coluna da planilha renomeada sai mascarada."""
    wb = openpyxl.Workbook(write_only=True)
    ws = wb.create_sheet("resultado")
    ws.append(colunas)
    mascarar = [c not in da_planilha for c in colunas]
    cur = con.execute(f'SELECT * FROM "{_RESULTADO}" LIMIT {max(0, int(export_max))}')
    while lote := cur.fetchmany(_LOTE):
        for bruta in lote:
            ws.append([_celula(ws, v, m) for v, m in zip(bruta, mascarar)])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()
