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

import csv
import gzip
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
# Corte com máscara (`_cortar_mascarar`), por invariante e sem heurística de "token partido":
#   1. o texto CRU é cortado em `_FATOR_CORTE × limite` (no DuckDB, `_projecao`; custo limitado);
#   2. a máscara roda sobre esse texto inteiro;
#   3. o texto MASCARADO é cortado em `limite`.
# Por que nada cru sobra: a máscara não encolhe CPF (14 → 14, 11 dígitos → 14) nem telefone (≥ 10 → 14/15; o pior é
# "+55-(11)-98765-4321", 19 → 15). Só o e-mail encolhe: parte local ≤ 64 vira "x***", e o pior caso é 64 + "@" +
# domínio de 3 ("b.c") = 68 → "z***@b.c" = 8 (≈ 11,8%). Um casamento da máscara tem no máximo 640 caracteres
# (64 + 1 + 63 + 8 × 64), então o corte do passo 1 só muda a máscara nos últimos 640 caracteres crus. Antes deles
# há pelo menos (10L − 640) × 8/68 caracteres já mascarados, que é > L para L ≥ 427: L = 1.000 → ≥ 1.101;
# L = 32.766 → ≥ 38.473. O pedaço cru do corte cai sempre depois do corte final.
_FATOR_CORTE = 10
_MAX_ITENS_MODELO = 100      # itens de uma lista (LIST) por célula
_MAX_ITENS_XLSX = 1000
_EXPORT_MAX_S = 60           # padrão do prazo próprio da exportação (`export_s`), contado ao terminar a consulta
_TEMP_MAX_MB = 1024          # padrão do teto do disco temporário (`temp_mb`; no worker `AI_PLANILHAS_TEMP_MB`)
MSG_GRANDE_DEMAIS = "A consulta ficou grande demais; filtre ou agregue antes de cruzar."
MSG_HASH_BLOQUEADO = (
    "As colunas *_hash não podem ser usadas com {refs}: a chave de hash do assistente é diferente da do painel "
    "(ou está vazia), então CPF, telefone e e-mail não casariam e o resultado diria \"não encontrado\" por engano. "
    "Avise o administrador (ASSISTENTE_IA_REF_HASH_KEY); enquanto isso, cruze por RGM.")
_HASH_HEX = re.compile(r"[0-9a-f]{64}")
# Valores citados em mensagens de erro do DuckDB: literal entre aspas simples sempre some; entre aspas duplas,
# só fica se for nome conhecido (tabela, coluna ou palavra do próprio SQL). `|'.*` pega literal sem fechamento.
_ERRO_ASPAS_SIMPLES = re.compile(r"'(?:[^']|'')*'|'.*")
_ERRO_ASPAS_DUPLAS = re.compile(r'"([^"]*)"|".*')
_PALAVRA = re.compile(r"\w+")
_IDENT_ASPAS = re.compile(r'"((?:[^"]|"")*)"')

# Funções de tabela permitidas no FROM (não tocam arquivo nem rede). Qualquer outra é recusada.
_TABELA_FUNCOES_OK = {"range", "generate_series", "unnest"}
# Funções escalares recusadas (arquivo, rede, SQL dinâmico, catálogo/configuração).
# `error(x)` devolve x na mensagem de erro: seria um canal para valores da planilha.
_FUNCOES_PROIBIDAS = {"glob", "getenv", "query", "query_table", "sniff_csv", "httpfs", "error"}
_FUNCOES_PROIBIDAS_PREFIXO = ("read_", "parquet_", "pragma_", "duckdb_", "json_execute")
_REFS_OK = {"BASE_TABLE", "JOIN", "SUBQUERY", "EMPTY", "EXPRESSION_LIST", "SHOW_REF", "TABLE_FUNCTION"}

# Carga das referências (CSV gzip): colunas que são identificadores viram texto; tipos aceitos na declaração.
_IDENTIFICADORES = {"rgm", "numero", "envio_id", "dono_key", "dono_bwipo_id", "responsavel_bwipo_id", "nivel"}
_TIPOS_OK = {"VARCHAR", "BIGINT", "DOUBLE", "DATE", "TIMESTAMP", "BOOLEAN"}
FUSO = "America/Sao_Paulo"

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
    # csv_gz: tipo de cada coluna (nome → tipo SQL), quando o chamador sabe. Coluna ausente no arquivo é ignorada;
    # as não declaradas seguem `_tipo_por_nome` e, por fim, a detecção do DuckDB.
    tipos: dict[str, str] | None = None
    # A chave do HMAC difere da do painel (ou está vazia): as colunas `*_hash` ficam fora da tabela e um SQL que
    # cite qualquer coluna `*_hash` é recusado (cruzaria hashes de chaves diferentes e diria "não encontrado").
    hash_bloqueado: bool = False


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
        raise ErroConsulta(f"SQL inválido: {_resumo_erro(e, _palavras(sql))}") from None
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


def _andar(no, ctes: frozenset[str], tabelas: set[str] | None, citadas: set[str]) -> None:
    """Percorre a árvore do parser. Junta em `citadas` as tabelas (fora das CTEs) e, com `tabelas`, valida."""
    if isinstance(no, list):
        for x in no:
            _andar(x, ctes, tabelas, citadas)
        return
    if not isinstance(no, dict):
        return
    cte_map = no.get("cte_map")
    if isinstance(cte_map, dict):
        # Escopo igual ao do DuckDB: o corpo de uma CTE só enxerga as CTEs ANTERIORES; o próprio nome (e os
        # seguintes) ali é a tabela real (`WITH ref_a AS (SELECT * FROM ref_a)` lê a ref_a de verdade).
        # O resto do nó (a consulta principal) enxerga todas.
        nomes: list[str] = []
        for item in cte_map.get("map") or []:
            _andar(item.get("value"), ctes | frozenset(nomes), tabelas, citadas)
            nomes.append(str(item.get("key") or "").lower())
        ctes = ctes | frozenset(nomes)
    tipo = no.get("type")
    if "class" not in no and "sample" in no and isinstance(tipo, str) and not tipo.endswith("_NODE"):
        if tipo == "BASE_TABLE":
            nome = str(no.get("table_name") or "").lower()
            if no.get("schema_name") or nome not in ctes:
                citadas.add(nome)
        if tabelas is not None:
            _checar_ref(no, ctes, tabelas)
    if tabelas is not None and no.get("class") == "FUNCTION":
        _checar_funcao(no)
    # WITH RECURSIVE: o próprio nome só vale no lado recursivo ("right"); a âncora ("left") lê a tabela real.
    proprio = str(no.get("cte_name") or "").lower() if tipo == "RECURSIVE_CTE_NODE" else ""
    for k, v in no.items():
        if k == "cte_map":
            continue
        _andar(v, ctes | {proprio} if proprio and k == "right" else ctes, tabelas, citadas)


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
            raise ErroConsulta(f"SQL inválido: {_resumo_erro(e, _palavras(sql))}") from None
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
        _andar(_arvore(con, sql), frozenset(), {t.lower() for t in tabelas}, set())
    finally:
        con.close()


def _colunas_citadas(no, out: set[str]) -> set[str]:
    """Nomes de coluna (último pedaço, em minúsculas) citados na árvore do parser, inclusive em JOIN … USING."""
    if isinstance(no, list):
        for x in no:
            _colunas_citadas(x, out)
    elif isinstance(no, dict):
        if no.get("class") == "COLUMN_REF" and no.get("column_names"):
            out.add(str(no["column_names"][-1]).lower())
        for c in no.get("using_columns") or []:
            out.add(str(c).lower())
        for v in no.values():
            _colunas_citadas(v, out)
    return out


def _checar_hash(sql: str, tabelas: dict[str, "TabelaFonte"]) -> None:
    bloqueadas = sorted(n for n, f in tabelas.items() if f.hash_bloqueado)
    if not bloqueadas:
        return
    con = duckdb.connect(":memory:")
    try:
        citadas = _colunas_citadas(_arvore(con, sql), set())
    finally:
        con.close()
    if any(c.endswith("_hash") for c in citadas):
        raise ErroConsulta(MSG_HASH_BLOQUEADO.format(refs=", ".join(bloqueadas)))


def tabelas_citadas(sql: str) -> set[str]:
    """Tabelas que o SQL cita (em minúsculas, sem as CTEs), pela mesma árvore do parser de `validar_sql`.
    Serve para o worker carregar só as referências usadas; não valida nada (a validação é `validar_sql`)."""
    con = duckdb.connect(":memory:")
    try:
        citadas: set[str] = set()
        _andar(_arvore(con, sql), frozenset(), None, citadas)
        return citadas
    finally:
        con.close()


# ── valores ────────────────────────────────────────────────────────────────
def _palavras(sql: str) -> set[str]:
    """Palavras e identificadores entre aspas duplas do próprio SQL: o modelo já os conhece."""
    return {p.lower() for p in _PALAVRA.findall(sql)} | {
        m.replace('""', '"').lower() for m in _IDENT_ASPAS.findall(sql)}


_ERROS_ESTRUTURA = (duckdb.ParserException, duckdb.BinderException, duckdb.CatalogException)
_ERROS_DADOS = (
    (duckdb.ConversionException,
     "Erro ao converter um valor (valor omitido). Use TRY_CAST ou confira o tipo da coluna."),
    (duckdb.OutOfRangeException,
     "Um valor ficou fora da faixa do tipo (valor omitido). Use um tipo maior (BIGINT, DOUBLE) ou TRY_CAST."),
    (duckdb.InvalidInputException,
     "Entrada inválida para uma função (valor omitido). Confira os argumentos e o formato dos valores."),
)


def _mensagem_execucao(e: Exception, conhecidos: set[str]) -> str:
    """Erro do DuckDB ao rodar a consulta, sem valores da planilha.
    Só erros de estrutura (parser, binder, catálogo), que citam o SQL e não os dados, trazem detalhe. Os demais
    (conversão, entrada inválida, faixa, estouro…) acontecem sobre os dados e repetem o valor de vários jeitos
    (com ou sem aspas, `strptime` repete a linha): recebem só uma mensagem fixa pela classe do erro."""
    if isinstance(e, _ERROS_ESTRUTURA):
        return f"Erro no SQL: {_resumo_erro(e, conhecidos)}"
    for classe, texto in _ERROS_DADOS:
        if isinstance(e, classe):
            return texto
    return f"Erro ao executar a consulta ({type(e).__name__}; detalhes omitidos)."


def _resumo_erro(e: Exception, conhecidos: set[str] = frozenset()) -> str:
    """Detalhe de um erro de ESTRUTURA (parser, binder, catálogo), que cita o SQL e não os dados: literais entre
    aspas simples viram '?'; entre aspas duplas, só ficam nomes conhecidos; depois, máscara de CPF/telefone/e-mail."""
    msg = " ".join(str(e)[:4000].split())
    msg = _ERRO_ASPAS_SIMPLES.sub("'?'", msg)

    def _dupla(m: re.Match) -> str:
        nome = m.group(1)
        if nome is not None and nome and all(p in conhecidos for p in nome.lower().split(".")):
            return m.group(0)
        return '"?"'

    msg = _ERRO_ASPAS_DUPLAS.sub(_dupla, msg)
    return nz.mascarar(msg[:400])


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


def _cortar(v, max_texto: int, max_itens: int):
    """Corte simples (sem máscara) de textos, também dentro de listas e structs, e de listas longas."""
    if isinstance(v, str):
        return v[:max_texto]
    if isinstance(v, (list, tuple)):
        return [_cortar(x, max_texto, max_itens) for x in v[:max_itens]]
    if isinstance(v, dict):
        return {k: _cortar(x, max_texto, max_itens) for k, x in v.items()}
    return v


def _cortar_mascarar(v, tipo: str | None, limite: int, max_itens: int):
    """Valor já primitivo → mascarado e com no máximo `limite` caracteres por texto (+ "…" quando cortou).
    Ordem (ver `_FATOR_CORTE`): cortar o cru em `_FATOR_CORTE × limite` → mascarar → cortar no limite. O DuckDB já
    entrega textos cortados em `_FATOR_CORTE × limite` (ver `_projecao`); o corte aqui cobre itens de listas e
    structs. "…" quando o valor original passava do limite (o corte do DuckDB fica bem acima dele, então o tamanho
    recebido basta) ou quando o texto mascarado passou. Listas com mais de `max_itens` ganham um item "…"."""
    if isinstance(v, str):
        cortado = len(v) > limite
        v = _mascarar(v[:_FATOR_CORTE * limite], tipo)
        if len(v) > limite:
            v, cortado = v[:limite], True
        return v + "…" if cortado else v
    if isinstance(v, (list, tuple)):
        r = [_cortar_mascarar(x, tipo, limite, max_itens) for x in v[:max_itens]]
        return r + ["…"] if len(v) > max_itens else r
    if isinstance(v, dict):
        return {k: _cortar_mascarar(x, tipo, limite, max_itens) for k, x in v.items()}
    return _mascarar(v, tipo)


def _para_modelo(v, tipo: str | None):
    return _cortar_mascarar(_primitivo(v), tipo, _MAX_CELULA_MODELO, _MAX_ITENS_MODELO)


def _celula(ws, v, mascarar: bool):
    if v is None or isinstance(v, bool):
        return v
    v = _decimal(v)
    if isinstance(v, (list, tuple, dict)):
        v = _primitivo(v)
        v = (_cortar_mascarar(v, None, _MAX_CELULA_XLSX - 1, _MAX_ITENS_XLSX) if mascarar
             else _cortar(v, _MAX_CELULA_XLSX, _MAX_ITENS_XLSX))
        v = json.dumps(v, ensure_ascii=False)
    elif isinstance(v, str):
        # coluna mascarada: mesmo corte do modelo (cru em 10×, máscara, corte final; "…" no fim)
        v = _cortar_mascarar(v, None, _MAX_CELULA_XLSX - 1, 0) if mascarar else v[:_MAX_CELULA_XLSX]
    elif isinstance(v, float) and not math.isfinite(v):
        return None
    else:
        if isinstance(v, (datetime, dtime)) and v.tzinfo is not None:
            v = v.replace(tzinfo=None)
        elif not isinstance(v, (int, float, datetime, date, dtime, Decimal)):
            v = str(_primitivo(v))[:_MAX_CELULA_XLSX]
        if mascarar:
            v = _mascarar(v)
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


def _ident(nome: str) -> str:
    return '"' + nome.replace('"', '""') + '"'


def _tipo_por_nome(coluna: str) -> str | None:
    """Identificadores das referências são sempre texto, como na planilha (rgm `50574191` detectado como BIGINT
    não compara com o rgm VARCHAR da planilha e perde zero à esquerda)."""
    c = coluna.lower()
    if c in _IDENTIFICADORES or c.endswith(("_hash", "_id")):
        return "VARCHAR"
    return None


def _cabecalho_csv_gz(caminho: Path) -> list[str]:
    with gzip.open(caminho, "rt", encoding="utf-8", newline="") as f:
        return next(csv.reader(f), [])


def _literal(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _carregar(con, nome: str, fonte: TabelaFonte) -> None:
    caminho = _sql_caminho(fonte.caminho)
    cabecalho: list[str] = []
    if fonte.formato == "parquet":
        origem = f"read_parquet('{caminho}')"
    elif fonte.formato == "csv_gz":
        tipos = {}
        cabecalho = _cabecalho_csv_gz(fonte.caminho)
        for col in cabecalho:
            tipo = (fonte.tipos or {}).get(col) or _tipo_por_nome(col)
            if tipo:
                if tipo not in _TIPOS_OK:
                    raise ValueError(f"tipo de coluna inválido: {tipo!r}")
                # data e hora: lida com fuso (aceita offset) e convertida para Brasília logo abaixo
                tipos[col] = "TIMESTAMPTZ" if tipo == "TIMESTAMP" else tipo
        declarados = ", ".join(f"{_literal(c)}: {_literal(t)}" for c, t in tipos.items())
        origem = (f"read_csv('{caminho}', header=true, compression='gzip', sample_size=-1"
                  + (f", types={{{declarados}}}" if declarados else "") + ")")
    else:
        raise ValueError(f"formato desconhecido: {fonte.formato}")
    onde = f" WHERE ({fonte.filtro_sql})" if fonte.filtro_sql else ""
    fora = [c for c in cabecalho if c.lower().endswith("_hash")] if fonte.hash_bloqueado else []
    sel = "*" + (f" EXCLUDE ({', '.join(_ident(c) for c in fora)})" if fora else "")
    con.execute(f'CREATE TABLE "{nome}" AS SELECT {sel} FROM {origem}{onde}')
    # TIMESTAMP WITH TIME ZONE precisa de pytz para chegar ao Python: vira TIMESTAMP na hora de Brasília
    # (a conexão está em America/Sao_Paulo).
    for col, tipo in con.execute(f'SELECT column_name, data_type FROM information_schema.columns '
                                 f'WHERE table_name = {_literal(nome)}').fetchall():
        if tipo == "TIMESTAMP WITH TIME ZONE":
            con.execute(f'ALTER TABLE "{nome}" ALTER {_ident(col)} TYPE TIMESTAMP')


def _colunas(con, nome: str) -> list[str]:
    return [d[0] for d in con.execute(f'SELECT * FROM "{nome}" LIMIT 0').description]


def _projecao(colunas: list[str], tipos: list[str], max_textos: list[int], max_itens: int) -> str:
    """SELECT do resultado já cortado no DuckDB (texto com `left`, lista com fatia): nada enorme chega ao Python.
    `max_textos[i]`: caracteres entregues da coluna i (`_FATOR_CORTE × limite` nas mascaradas; ver `_FATOR_CORTE`).
    Listas vêm com UM item a mais, para o Python saber se houve corte."""
    partes = []
    for c, t, n in zip(colunas, tipos, max_textos):
        if t == "VARCHAR":
            partes.append(f"left({_ident(c)}, {int(n)}) AS {_ident(c)}")
        elif t == "VARCHAR[]":
            partes.append(f"list_transform({_ident(c)}[1:{max_itens + 1}], lambda x: left(x, {int(n)})) "
                          f"AS {_ident(c)}")
        elif t.endswith("[]"):
            partes.append(f"{_ident(c)}[1:{max_itens + 1}] AS {_ident(c)}")
        elif t == "TIMESTAMP WITH TIME ZONE":   # ex.: now(); o Python só o recebe com pytz → hora de Brasília
            partes.append(f"CAST({_ident(c)} AS TIMESTAMP) AS {_ident(c)}")
        else:
            partes.append(_ident(c))
    return ", ".join(partes)


def _erro_tempo(timeout_s: int) -> ErroConsulta:
    return ErroConsulta(f"A consulta passou do tempo limite de {timeout_s} s. Filtre ou agregue antes de listar.")


def executar(sql: str, tabelas: dict[str, TabelaFonte], *, timeout_s: int, memoria_mb: int, limite: int = 200,
             max_chars: int = 30000, exportar: bool = False, export_max: int = 100000,
             sensiveis_planilha: set[str] = frozenset(), export_s: float = _EXPORT_MAX_S,
             temp_mb: int = _TEMP_MAX_MB) -> ResultadoConsulta:
    """Roda `sql` em uma conexão DuckDB nova, só com `tabelas`, e devolve o resultado mascarado para o modelo
    (até `limite` linhas e `max_chars` caracteres) e, com `exportar`, o XLSX de até `export_max` linhas.
    O que não cabe em `memoria_mb` vai para o disco temporário, até `temp_mb` (o padrão do DuckDB é 90% do disco).

    Prazos: `timeout_s` vale para a carga, a consulta e o preparo do resultado do modelo (DuckDB interrompido
    pelo Timer; o laço em Python confere o prazo a cada linha). A exportação tem prazo próprio (`export_s`, no
    worker `AI_PLANILHAS_EXPORT_S`), porque 100 mil linhas no openpyxl levam mais que os 20 s da consulta."""
    for nome in tabelas:
        if not _NOME_TABELA.match(nome):
            raise ValueError(f"nome de tabela inválido: {nome!r}")
    validar_sql(sql, set(tabelas))
    _checar_hash(sql, tabelas)

    inicio = time.monotonic()
    prazo = inicio + timeout_s
    temp = tempfile.mkdtemp(prefix="dczai-consulta-")
    con = duckdb.connect(":memory:")
    estourou = threading.Event()
    conhecidos = _palavras(sql) | {t.lower() for t in tabelas}

    def _parar() -> None:
        estourou.set()
        con.interrupt()

    timer = threading.Timer(timeout_s, _parar)
    timer.daemon = True
    try:
        timer.start()
        con.execute(f"SET memory_limit='{int(memoria_mb)}MB'")
        con.execute("SET threads=2")
        # "hoje", now() e a conversão das datas das referências na hora de Brasília (o container roda em UTC)
        con.execute(f"SET TimeZone='{FUSO}'")
        con.execute(f"SET temp_directory='{_sql_caminho(Path(temp))}'")
        con.execute(f"SET max_temp_directory_size='{max(1, int(temp_mb))}MB'")
        con.execute("SET autoinstall_known_extensions=false")
        con.execute("SET autoload_known_extensions=false")
        da_planilha: set[str] = set()
        for nome, fonte in tabelas.items():
            try:
                _carregar(con, nome, fonte)
            except duckdb.InterruptException:
                raise
            except (duckdb.Error, OSError, EOFError, UnicodeDecodeError) as e:
                log.warning("planilhas: falha ao carregar %s: %s", nome, e)
                raise ErroConsulta(f"Não foi possível carregar a tabela {nome}.") from None
            cols = _colunas(con, nome)
            conhecidos.update(c.lower() for c in cols)
            if fonte.formato == "parquet":
                da_planilha.update(cols)
        # Daqui em diante nada sai da conexão: sem arquivo, rede, extensão ou mudança de configuração.
        con.execute("SET enable_external_access=false")
        con.execute("SET lock_configuration=true")

        # Materializa o resultado uma vez (ordem preservada; colunas repetidas ganham _1, _2…).
        con.sql(sql).to_table(_RESULTADO)
        descricao = con.execute(f'DESCRIBE "{_RESULTADO}"').fetchall()
        colunas = [d[0] for d in descricao]
        tipos_sql = [str(d[1]) for d in descricao]
        total = con.execute(f'SELECT count(*) FROM "{_RESULTADO}"').fetchone()[0]

        tipos = [(nz.coluna_sensivel(c) or "outro") if c in sensiveis_planilha else None for c in colunas]
        proj = _projecao(colunas, tipos_sql, [_FATOR_CORTE * _MAX_CELULA_MODELO] * len(colunas), _MAX_ITENS_MODELO)
        linhas: list[list] = []
        usado = 2  # "[]"
        truncado = total > limite
        for bruta in con.execute(f'SELECT {proj} FROM "{_RESULTADO}" LIMIT {max(0, int(limite))}').fetchall():
            if time.monotonic() > prazo:
                raise _erro_tempo(timeout_s)
            linha = [_para_modelo(v, t) for v, t in zip(bruta, tipos)]
            extra = len(json.dumps(linha, ensure_ascii=False)) + (2 if linhas else 0)
            if usado + extra > max_chars:
                truncado = True
                break
            linhas.append(linha)
            usado += extra

        xlsx = None
        if exportar:
            timer.cancel()  # a exportação tem prazo próprio
            proj = _projecao(colunas, tipos_sql,
                             [_MAX_CELULA_XLSX if c in da_planilha else _FATOR_CORTE * (_MAX_CELULA_XLSX - 1)
                              for c in colunas], _MAX_ITENS_XLSX)
            xlsx = _exportar(con, proj, colunas, da_planilha, export_max, export_s)
        return ResultadoConsulta(colunas=colunas, linhas=linhas, total=int(total), truncado=truncado,
                                 ms=int((time.monotonic() - inicio) * 1000), xlsx=xlsx)
    except ErroConsulta:
        raise
    except duckdb.Error as e:
        if estourou.is_set() or isinstance(e, duckdb.InterruptException):
            raise _erro_tempo(timeout_s) from None
        if isinstance(e, duckdb.OutOfMemoryException) and "max_temp_directory_size" in str(e):
            raise ErroConsulta(MSG_GRANDE_DEMAIS) from None
        if isinstance(e, duckdb.OutOfMemoryException):
            raise ErroConsulta(f"A consulta precisou de mais memória que o limite ({int(memoria_mb)} MB). "
                               "Filtre ou agregue antes de listar.") from None
        raise ErroConsulta(_mensagem_execucao(e, conhecidos)) from None
    finally:
        timer.cancel()
        timer.join()
        con.close()
        shutil.rmtree(temp, ignore_errors=True)


def _exportar(con, proj: str, colunas: list[str], da_planilha: set[str], export_max: int,
              export_s: float = _EXPORT_MAX_S) -> bytes:
    """XLSX (write_only) em lotes. Colunas da planilha saem sem máscara (o dado é do usuário); as demais,
    mascaradas. "Da planilha" é decidido pelo NOME da coluna do resultado: um alias que coincide com um nome
    da planilha sai sem máscara, e uma coluna da planilha renomeada sai mascarada."""
    prazo = time.monotonic() + export_s
    wb = openpyxl.Workbook(write_only=True)
    ws = wb.create_sheet("resultado")
    ws.append(colunas)
    mascarar = [c not in da_planilha for c in colunas]
    cur = con.execute(f'SELECT {proj} FROM "{_RESULTADO}" LIMIT {max(0, int(export_max))}')
    while lote := cur.fetchmany(_LOTE):
        for bruta in lote:
            if time.monotonic() > prazo:
                raise ErroConsulta(f"A exportação passou do tempo limite de {int(export_s)} s. "
                                   "Exporte menos linhas ou menos colunas.")
            ws.append([_celula(ws, v, m) for v, m in zip(bruta, mascarar)])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()
