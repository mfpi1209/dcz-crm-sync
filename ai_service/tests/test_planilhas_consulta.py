"""Consulta isolada em DuckDB: validação do SQL, trava da conexão, máscara, limites, tempo e exportação."""
from __future__ import annotations

import csv
import gzip
import io
import json
import re
import threading
import time
from datetime import datetime, timedelta, timezone

import duckdb
import openpyxl
import pytest

from app.planilhas import consulta as cq
from app.planilhas import normalizar as nz
from app.planilhas.consulta import ErroConsulta, TabelaFonte

CHAVE = b"chave-de-teste"
SEGREDO = "SEGREDO-SENTINELA-123"
_CPF_RE = re.compile(r"\d{3}\.?\d{3}\.?\d{3}-?\d{2}")
_DIGITOS_RE = re.compile(r"\d{10,11}")


def _cpf(n: int) -> str:
    """CPF válido (com dígitos verificadores) a partir de um número de 9 dígitos."""
    base = f"{n:09d}"
    for k in (9, 10):
        soma = sum(int(base[i]) * (k + 1 - i) for i in range(k))
        base += str((soma * 10 % 11) % 10)
    return base


POLOS = ["Centro", "Norte", "Sul"]


@pytest.fixture
def fontes(tmp_path):
    """p1: 500 alunos (Parquet); ref_x: 3 pessoas da referência do painel (CSV gzip, só hash)."""
    linhas = []
    for i in range(500):
        cpf = _cpf(123456000 + i)
        linhas.append((i, f"Aluno {i}", cpf, nz.hash_pii("cpf", cpf, CHAVE), POLOS[i % 3],
                       f"b{10 + i % 4}", 1234567890, "1990-01-0" + str(1 + i % 9)))
    linhas[7] = (7, "=1+1", *linhas[7][2:])  # fórmula na planilha: exporta como texto
    p1 = tmp_path / "p1.parquet"
    origem = tmp_path / "p1.csv"  # parâmetros em lote no DuckDB são lentos: CSV → Parquet
    with open(origem, "w", encoding="utf-8", newline="") as f:
        csv.writer(f).writerows(linhas)
    con = duckdb.connect()
    con.execute(f"COPY (SELECT * FROM read_csv('{origem.as_posix()}', header=false, columns={{'id': 'INTEGER', "
                "'nome': 'VARCHAR', 'cpf': 'VARCHAR', 'cpf_hash': 'VARCHAR', 'polo': 'VARCHAR', "
                "'dono_bwipo_id': 'VARCHAR', 'numero': 'BIGINT', 'nascimento': 'VARCHAR'})) "
                f"TO '{p1.as_posix()}' (FORMAT PARQUET)")
    con.close()
    origem.unlink()

    ref = tmp_path / "ref_x.csv.gz"
    with gzip.open(ref, "wt", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["cpf_hash", "nome_ref", "dono_bwipo_id"])
        for i in (3, 42, 499):
            w.writerow([nz.hash_pii("cpf", _cpf(123456000 + i), CHAVE), f"Pessoa {i}", f"b{10 + i % 4}"])

    sentinela = tmp_path / "sentinela.csv"
    sentinela.write_text(f"segredo\n{SEGREDO}\n", encoding="utf-8")
    return {
        "tabelas": {
            "p1": TabelaFonte(caminho=p1, formato="parquet", filtro_sql=None),
            "ref_x": TabelaFonte(caminho=ref, formato="csv_gz", filtro_sql=None),
        },
        "linhas": linhas,
        "sentinela": sentinela,
        "dir": tmp_path,
    }


def _rodar(fontes, sql, **kw):
    kw.setdefault("timeout_s", 10)
    kw.setdefault("memoria_mb", 256)
    return cq.executar(sql, fontes["tabelas"], **kw)


# ---------------------------------------------------------------- resultado básico
def test_select_simples_e_total(fontes):
    r = _rodar(fontes, "SELECT polo, COUNT(*) n FROM p1 GROUP BY 1 ORDER BY 1")
    assert r.colunas == ["polo", "n"]
    assert r.total == 3 and not r.truncado and r.xlsx is None
    assert r.linhas == [["Centro", 167], ["Norte", 167], ["Sul", 166]]
    assert isinstance(r.ms, int) and r.ms >= 0

    r = _rodar(fontes, "SELECT id, polo FROM p1 ORDER BY id DESC", limite=200)
    assert r.total == 500 and r.truncado and len(r.linhas) == 200
    assert r.linhas[0] == [499, "Norte"] and r.linhas[199][0] == 300  # ordem preservada


def test_limite_de_caracteres(fontes):
    r = _rodar(fontes, "SELECT id, nome, polo FROM p1 ORDER BY id", limite=500, max_chars=1000)
    assert r.total == 500 and r.truncado
    assert 0 < len(r.linhas) < 500
    assert len(json.dumps(r.linhas, ensure_ascii=False)) <= 1000


def test_colunas_repetidas_e_tipos(fontes):
    r = _rodar(fontes, "SELECT id, id, DATE '2026-10-01' d, 2.5::DECIMAL(4,1) v FROM p1 WHERE id = 1")
    assert r.colunas == ["id", "id_1", "d", "v"]
    assert r.linhas == [[1, 1, "2026-10-01", 2.5]]
    json.dumps(r.linhas)  # serializável para o modelo


# ---------------------------------------------------------------- bloqueios
def _bloqueios(sentinela) -> list[str]:
    s = sentinela.as_posix()
    return [
        "SELECT * FROM read_csv('/etc/passwd')",
        f"SELECT * FROM read_csv('{s}')",
        f"SELECT * FROM read_csv_auto('{s}')",
        f"SELECT * FROM '{s}'",
        f"WITH c AS (SELECT * FROM read_text('{s}')) SELECT * FROM c",
        f"SELECT * FROM p1 WHERE nome IN (SELECT segredo FROM read_csv('{s}'))",
        f"SELECT (SELECT max(content) FROM read_text('{s}')) x",
        "COPY p1 TO 'x.csv'",
        "ATTACH 'x.db'",
        "PRAGMA version",
        "INSTALL httpfs",
        "LOAD httpfs",
        "SET threads=8",
        "SELECT 1; DROP TABLE p1",
        "SELECT 1 /* ; */ ; SELECT 2",
        "SELECT * FROM outra",
        "SELECT * FROM read_parquet('*.parquet')",
        "SELECT * FROM glob('*')",
        f"SELECT * FROM sniff_csv('{s}')",
        "SELECT * FROM query_table('p1')",
        "SELECT * FROM query('SELECT 1')",
        "SELECT * FROM duckdb_settings()",
        "SELECT * FROM sqlite_master",
        "SELECT * FROM information_schema.tables",
        "SELECT * FROM memory.main.p1",
        "SELECT * FROM (WITH outra AS (SELECT 1) SELECT * FROM outra) a, outra",
        "WITH outra AS (SELECT * FROM outra) SELECT * FROM outra",
        "WITH a AS (SELECT * FROM outra), outra AS (SELECT 1) SELECT * FROM a",
        "WITH RECURSIVE sqlite_master AS (SELECT * FROM sqlite_master UNION ALL "
        "SELECT * FROM sqlite_master WHERE false) SELECT * FROM sqlite_master",
        "SELECT error(nome) FROM p1",
        "CREATE TABLE z AS SELECT 1",
        "DROP TABLE p1",
        "EXPLAIN SELECT 1",
        "PIVOT p1 ON polo USING count(*)",
        "SELECT FROM",
    ]


def test_bloqueios(fontes):
    tabelas = set(fontes["tabelas"])
    for sql in _bloqueios(fontes["sentinela"]):
        with pytest.raises(ErroConsulta) as e1:
            cq.validar_sql(sql, tabelas)
        with pytest.raises(ErroConsulta) as e2:
            _rodar(fontes, sql)
        for e in (e1, e2):
            assert SEGREDO not in str(e.value), sql
    assert not (fontes["dir"] / "x.csv").exists()


def test_bloqueios_so_pelo_parser(fontes, monkeypatch):
    """Sem a checagem por texto, a árvore do parser do DuckDB sozinha já recusa tudo."""
    nunca = re.compile(r"(?!x)x")
    monkeypatch.setattr(cq, "_PALAVRAS_PROIBIDAS", nunca)
    monkeypatch.setattr(cq, "_FUNCOES_TEXTO", nunca)
    for sql in _bloqueios(fontes["sentinela"]):
        with pytest.raises(ErroConsulta):
            cq.validar_sql(sql, set(fontes["tabelas"]))


@pytest.mark.parametrize("sql", [
    "SELECT * FROM p1",
    "FROM p1 SELECT polo",
    "WITH c AS (SELECT * FROM p1) SELECT count(*) FROM c",
    "SELECT * FROM main.p1 a JOIN ref_x b USING (cpf_hash)",
    "SELECT sum(range) FROM range(10)",
    "SELECT 'COPY p1 TO x; DROP TABLE p1' AS texto",
    'SELECT polo AS "set" FROM p1',
    "SELECT 1 -- DELETE no comentário",
    "SELECT count(*) FROM p1;",
    "DESCRIBE p1",
])
def test_permitidos(fontes, sql):
    cq.validar_sql(sql, set(fontes["tabelas"]))
    _rodar(fontes, sql)


def test_trava_vale_mesmo_sem_validacao(fontes, monkeypatch):
    """A conexão travada é a barreira final: mesmo se a validação deixasse passar, nada sai do DuckDB."""
    monkeypatch.setattr(cq, "validar_sql", lambda sql, tabelas: None)
    s = fontes["sentinela"].as_posix()
    destino = (fontes["dir"] / "vazou.csv").as_posix()
    for sql in [f"SELECT * FROM read_csv('{s}')", f"SELECT * FROM read_text('{s}')",
                f"COPY p1 TO '{destino}'", "SET enable_external_access=true", "INSTALL httpfs",
                f"ATTACH '{(fontes['dir'] / 'x.db').as_posix()}'"]:
        with pytest.raises(ErroConsulta) as e:
            _rodar(fontes, sql)
        assert SEGREDO not in str(e.value), sql
    assert not (fontes["dir"] / "vazou.csv").exists()
    assert not (fontes["dir"] / "x.db").exists()


# ---------------------------------------------------------------- máscara
def test_mascara(fontes):
    r = _rodar(fontes, "SELECT cpf AS x, nome || ' ' || cpf AS y, numero, cpf::BIGINT AS z, "
                       "cpf::DECIMAL(11,0) AS w, [cpf, '11987654321'] AS l, 'fale em a@b.com.br' AS e "
                       "FROM p1 ORDER BY id LIMIT 50")
    assert r.total == 50
    for linha in r.linhas:
        texto = json.dumps(linha, ensure_ascii=False)
        assert not _CPF_RE.search(texto), texto
        assert not _DIGITOS_RE.search(texto), texto
        assert "a@b.com.br" not in texto


def test_hash_nao_e_mascarado(fontes):
    r = _rodar(fontes, "SELECT cpf_hash, cpf_hash AS h FROM p1 WHERE id = 3")
    esperado = nz.hash_pii("cpf", _cpf(123456003), CHAVE)
    assert r.linhas == [[esperado, esperado]]


def test_coluna_de_email_com_varios_enderecos(tmp_path):
    pq = tmp_path / "e.parquet"
    con = duckdb.connect()
    con.execute("COPY (SELECT 'ana@x.com; beatriz.silva@gmail.com' AS email, "
                f"'ana@x.com / joao.souza@hotmail.com' AS obs) TO '{pq.as_posix()}' (FORMAT PARQUET)")
    con.close()
    r = cq.executar("SELECT email, email AS e2, obs FROM p1", {"p1": TabelaFonte(pq, "parquet")}, timeout_s=10,
                    memoria_mb=128, sensiveis_planilha={"email"})
    assert r.linhas == [["a***@x.com; b***@gmail.com", "a***@x.com; b***@gmail.com",
                         "a***@x.com / j***@hotmail.com"]]


def test_coluna_sensivel_da_planilha(fontes):
    r = _rodar(fontes, "SELECT nascimento, polo FROM p1 WHERE id = 3", sensiveis_planilha={"nascimento", "cpf"})
    assert r.linhas == [["****", "Centro"]]


# ---------------------------------------------------------------- tempo, escopo, junção
def test_timeout(fontes):
    antes = threading.active_count()
    t0 = time.monotonic()
    with pytest.raises(ErroConsulta) as e:
        _rodar(fontes, "SELECT sum(range) FROM range(10000000000)", timeout_s=1)
    assert time.monotonic() - t0 <= 3
    assert "tempo" in str(e.value)
    assert threading.active_count() == antes  # o Timer não fica pendurado


def test_filtro_de_escopo(fontes):
    tabelas = dict(fontes["tabelas"])
    tabelas["p1"] = TabelaFonte(caminho=tabelas["p1"].caminho, formato="parquet",
                                filtro_sql="dono_bwipo_id IN ('b10')")
    r = cq.executar("SELECT DISTINCT dono_bwipo_id FROM p1", tabelas, timeout_s=10, memoria_mb=256)
    assert r.linhas == [["b10"]]
    r = cq.executar("SELECT count(*) FROM p1", tabelas, timeout_s=10, memoria_mb=256)
    assert r.linhas == [[125]]
    tabelas["ref_x"] = TabelaFonte(caminho=tabelas["ref_x"].caminho, formato="csv_gz",
                                   filtro_sql="dono_bwipo_id IN ('b13')")
    r = cq.executar("SELECT nome_ref FROM ref_x ORDER BY 1", tabelas, timeout_s=10, memoria_mb=256)
    assert r.linhas == [["Pessoa 3"], ["Pessoa 499"]]


def test_join_por_hash(fontes):
    r = _rodar(fontes, "SELECT p1.id, p1.nome, ref_x.nome_ref FROM p1 JOIN ref_x ON p1.cpf_hash = ref_x.cpf_hash "
                       "ORDER BY p1.id")
    assert r.linhas == [[3, "Aluno 3", "Pessoa 3"], [42, "Aluno 42", "Pessoa 42"], [499, "Aluno 499", "Pessoa 499"]]


# ---------------------------------------------------------------- exportação
def test_exportar(fontes):
    r = _rodar(fontes, "SELECT id, nome, cpf, 'ligar 11987654321' AS contato FROM p1 ORDER BY id",
               exportar=True, limite=10)
    assert r.total == 500 and len(r.linhas) == 10 and r.truncado
    wb = openpyxl.load_workbook(io.BytesIO(r.xlsx))
    linhas = list(wb.active.iter_rows(values_only=True))
    assert linhas[0] == ("id", "nome", "cpf", "contato")
    assert len(linhas) == 1 + r.total
    assert linhas[1][2] == _cpf(123456000)               # CPF da planilha sem máscara
    assert "11987654321" not in linhas[1][3]             # coluna que não é da planilha: mascarada
    celula = wb.active.cell(row=9, column=2)             # id 7: "=1+1" na planilha
    assert celula.value == "=1+1" and celula.data_type == "s"
    # modelo continua recebendo tudo mascarado
    assert not _CPF_RE.search(json.dumps(r.linhas))


def test_exportar_respeita_maximo(fontes):
    r = _rodar(fontes, "SELECT id FROM p1", exportar=True, export_max=120)
    linhas = list(openpyxl.load_workbook(io.BytesIO(r.xlsx)).active.iter_rows(values_only=True))
    assert r.total == 500 and len(linhas) == 1 + 120


# ---------------------------------------------------------------- custo limitado (revisão)
def test_mascara_de_email_linear():
    t0 = time.monotonic()
    assert nz.mascarar("a." * 50000) == "a." * 50000  # sem @: nada a mascarar
    assert nz.mascarar("x" * 100000 + " fale com joao@exemplo.com.br").endswith("j***@exemplo.com.br")
    assert nz.mascarar("b" * 100000 + "@" + "c" * 100000) == "b" * 100000 + "@" + "c" * 100000
    assert time.monotonic() - t0 < 1


def test_celula_enorme_nao_estoura_tempo(fontes):
    t0 = time.monotonic()
    r = _rodar(fontes, "SELECT repeat('a', 200000) AS x", timeout_s=1)
    assert time.monotonic() - t0 <= 3
    assert len(r.linhas[0][0]) == 1001 and r.linhas[0][0].endswith("…")

    t0 = time.monotonic()
    r = _rodar(fontes, "SELECT repeat('a.', 20000) AS x, [repeat('b', 40000)] AS l FROM range(10)", timeout_s=1)
    assert time.monotonic() - t0 <= 3
    assert r.total == 10 and r.linhas
    assert all(len(linha[0]) <= 1001 for linha in r.linhas)

    t0 = time.monotonic()
    r = _rodar(fontes, "SELECT repeat('a', 100000) AS x FROM range(3)", timeout_s=1, exportar=True)
    assert time.monotonic() - t0 <= 3
    celulas = [c for (c,) in openpyxl.load_workbook(io.BytesIO(r.xlsx)).active.iter_rows(min_row=2, values_only=True)]
    assert len(celulas) == 3 and all(len(c) == 32767 and c.endswith("…") for c in celulas)


def test_erro_nao_mostra_valor_sensivel(fontes):
    with pytest.raises(ErroConsulta) as e:
        _rodar(fontes, "SELECT nascimento::INT FROM p1", sensiveis_planilha={"nascimento"})
    assert "1990" not in str(e.value)
    with pytest.raises(ErroConsulta) as e:
        _rodar(fontes, "SELECT strptime(nascimento || 'x', '%Y-%m-%d') FROM p1")
    assert "1990" not in str(e.value)
    with pytest.raises(ErroConsulta) as e:  # identificadores conhecidos continuam visíveis
        _rodar(fontes, "SELECT p1.naoexiste FROM p1")
    assert "naoexiste" in str(e.value)
    with pytest.raises(ErroConsulta) as e:
        _rodar(fontes, 'SELECT "Nome Errado" FROM p1')
    assert '"Nome Errado"' in str(e.value) and '"nome"' in str(e.value)


# ---------------------------------------------------------------- tabelas citadas (para o worker)
def test_tabelas_citadas():
    assert cq.tabelas_citadas("WITH c AS (SELECT * FROM p1) SELECT * FROM c") == {"p1"}
    assert cq.tabelas_citadas(
        "SELECT * FROM planilha WHERE cpf_hash IN (SELECT cpf_hash FROM ref_vendas) "
        "AND id IN (SELECT id FROM p1_aba)") == {"planilha", "ref_vendas", "p1_aba"}
    assert cq.tabelas_citadas("SELECT * FROM main.P2 JOIN ref_x USING (k)") == {"p2", "ref_x"}
    with pytest.raises(ErroConsulta):
        cq.tabelas_citadas("SELECT FROM")


def test_escopo_de_cte_igual_ao_duckdb():
    """O corpo de uma CTE lê a tabela real com o mesmo nome; só as CTEs anteriores valem lá dentro."""
    sombra = "WITH ref_a AS (SELECT x + 1 AS x FROM ref_a) SELECT * FROM ref_a"
    assert cq.tabelas_citadas(sombra) == {"ref_a"}
    cq.validar_sql(sombra, {"ref_a"})
    with pytest.raises(ErroConsulta):
        cq.validar_sql(sombra, {"p1"})

    depois = "WITH a AS (SELECT * FROM b), b AS (SELECT 1 AS y) SELECT * FROM a"
    assert cq.tabelas_citadas(depois) == {"b"}
    with pytest.raises(ErroConsulta):
        cq.validar_sql(depois, {"p1"})

    antes = "WITH a AS (SELECT * FROM p1), b AS (SELECT * FROM a) SELECT * FROM b"
    assert cq.tabelas_citadas(antes) == {"p1"}
    cq.validar_sql(antes, {"p1"})

    recursiva = "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t"
    assert cq.tabelas_citadas(recursiva) == set()
    cq.validar_sql(recursiva, {"p1"})
    ancora = "WITH RECURSIVE t(n) AS (SELECT id FROM ref_b UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT * FROM t"
    assert cq.tabelas_citadas(ancora) == {"ref_b"}
    with pytest.raises(ErroConsulta):
        cq.validar_sql(ancora, {"p1"})


def test_sombra_de_cte_le_a_tabela_real(fontes):
    r = _rodar(fontes, "WITH p1 AS (SELECT id + 1000 AS id FROM p1) SELECT min(id) FROM p1")
    assert r.linhas == [[1000]]


# ---------------------------------------------------------------- corte sem pedaço cru (revisão 2)
_EMAILS = ("SELECT string_agg('aluno.nome.sobrenome' || lpad(range::VARCHAR, 5, '0') || '@gmail.com', ', ' "
           "ORDER BY range) AS e FROM range(2000)")
_MASCARADO = re.compile(r"^\w\*\*\*@gmail\.com$")


def _sem_email_cru(v: str) -> None:
    assert v.endswith("…"), v[-80:]
    assert "aluno.nome" not in v and "sobrenome" not in v, v[-200:]
    *tokens, ultimo = (t.strip() for t in v[:-1].split(","))
    for token in tokens:
        assert not token or _MASCARADO.match(token), repr(token)
    # o corte final (sobre o texto já mascarado) pode partir a última máscara: "a***@gma…"
    assert not ultimo or "***@gmail.com".startswith(ultimo[1:]), repr(ultimo)


def test_corte_nao_deixa_email_partido(fontes):
    r = _rodar(fontes, _EMAILS, exportar=True)
    _sem_email_cru(r.linhas[0][0])
    assert len(r.linhas[0][0]) <= 1001
    (celula,) = list(openpyxl.load_workbook(io.BytesIO(r.xlsx)).active.iter_rows(min_row=2, values_only=True))[0]
    assert len(celula) <= 32767
    _sem_email_cru(celula)


def test_corte_nao_deixa_telefone_partido(fontes):
    r = _rodar(fontes, "SELECT string_agg('(11) 98765-' || lpad(range::VARCHAR, 4, '0'), ', ' ORDER BY range) "
                       "FROM range(2000)")
    v = r.linhas[0][0]
    assert v.endswith("…") and "98765" not in v and "(11)" not in v, v[-80:]  # só "(**) *****-0001" etc.


_CORTE = 1000 + 200  # onde ficava o corte antes da máscara até a revisão 3; segue como caso de regressão


def _texto_com_corte(prefixo: str, fone: str, k: int) -> str:
    """`prefixo` + enchimento + `fone`, com o corte caindo logo depois de `fone[:k]`."""
    base = prefixo + ", "
    return base + "w" * (_CORTE - k - len(base) - 2) + ", " + fone + ", " + "y" * 400


@pytest.mark.parametrize("fone", ["11 98765 4321", "(11) 98765 4321", "+55 11 98765 4321"])
def test_corte_dentro_de_telefone_com_espacos(fontes, fone):
    emails = ", ".join(f"aluno.nome.sobrenome{i:05d}@gmail.com" for i in range(28))
    for k in range(1, len(fone)):
        texto = _texto_com_corte(emails, fone, k)
        assert texto[_CORTE - k:_CORTE] == fone[:k]
        v = _rodar(fontes, f"SELECT '{texto}' AS t").linhas[0][0]
        assert v.endswith("…"), (k, v[-60:])
        assert len(re.sub(r"\D", "", v)) < 5, (k, v[-60:])  # e-mails mascarados não têm dígito


def test_corte_sem_separador_nao_parte_email(fontes):
    """E-mails unidos por `_` (nenhum separador na margem): o corte não deixa parte local crua."""
    for desloca in range(0, 40):
        sql = ("SELECT repeat('q', " + str(desloca) + ") || string_agg('aluno.nome.sobrenome' || "
               "lpad(range::VARCHAR, 5, '0') || '@gmail.com', '_' ORDER BY range) AS e FROM range(200)")
        v = _rodar(fontes, sql).linhas[0][0]
        assert v.endswith("…") and "aluno" not in v and "sobrenome" not in v, (desloca, v[-80:])


def test_lista_longa_marcada(fontes):
    r = _rodar(fontes, "SELECT list(id ORDER BY id) AS l FROM p1")
    assert len(r.linhas[0][0]) == 101 and r.linhas[0][0][-1] == "…"


# ---------------------------------------------------------------- corte pelo invariante 10× (revisão 4)
_MASCARA_CPF = re.compile(r"\*\*\*\.\d{3}\.\d{3}-\*\*")
_MASCARA_TEL = re.compile(r"\(\*\*\) \*{4,5}-\d{4}")
# máscara partida pelo corte final (só sobra o que a máscara já mostra)
_MASCARA_PARTIDA = re.compile(r"(\*\*\*\.\d{0,3}(\.\d{0,3}(-\**)?)?|\(\*{0,2}\)? ?\**-?\d{0,4})…$")


def _digitos_crus(v: str) -> list[str]:
    """Sequências com 5+ dígitos (aceitando separadores de CPF/telefone) fora das máscaras completas."""
    resto = _MASCARA_PARTIDA.sub("…", _MASCARA_TEL.sub("#", _MASCARA_CPF.sub("#", v)))
    return [m.group() for m in re.finditer(r"\d[\d\s().+\-]*", resto) if len(re.sub(r"\D", "", m.group())) >= 5]


@pytest.mark.parametrize("token", ["123.456.789-09", "(11) 98765-4321"])
@pytest.mark.parametrize("juntor", [" ", "\t", "  ", "-", "+"])
def test_corte_de_lista_formatada_sem_digitos_crus(fontes, token, juntor):
    """CPFs/telefones formatados unidos por espaço, tab, `-`, `+`: em 300 deslocamentos o corte cru (10 × 1.000) e o
    corte final (1.000) passam por todas as posições de um token, e nenhum pedaço cru sobra."""
    n = 11000 // (len(token) + len(juntor)) + 1  # > 2.000 e > 10.000 caracteres: os dois cortes acontecem
    sql = (f"SELECT repeat('#', range::INT) || '{token}' || repeat('{juntor}' || '{token}', {n}) AS t "
           "FROM range(300) ORDER BY range")
    r = _rodar(fontes, sql, limite=300, max_chars=10**6)
    assert len(r.linhas) == 300
    for desloca, (v,) in enumerate(r.linhas):
        assert v.endswith("…") and len(v) == 1001, (desloca, v[-60:])
        assert not _digitos_crus(v), (desloca, _digitos_crus(v)[:3], v[-60:])


def test_corte_de_lista_formatada_xlsx(fontes):
    """Célula mascarada do XLSX: o mesmo invariante com limite 32.766 (+ "…" = 32.767)."""
    for desloca in (0, 5, 11):
        r = _rodar(fontes, f"SELECT repeat('#', {desloca}) || repeat(' 123.456.789-09', 25000) AS x", exportar=True)
        (celula,) = list(openpyxl.load_workbook(io.BytesIO(r.xlsx)).active.iter_rows(min_row=2, values_only=True))[0]
        assert len(celula) == 32767 and celula.endswith("…")
        assert not _digitos_crus(celula), (desloca, celula[-60:])


@pytest.mark.parametrize("email,juntor", [
    ("aluno.nome.sobrenome{i:04d}@gmail.com", ", "),
    ("z" + "q" * 63 + "@b.co", ", "),   # pior caso: parte local de 64 e domínio curto
    ("z" + "q" * 63 + "@b.co", " "),
    ("z" + "q" * 63 + "@b.c", ", "),
])
def test_corte_so_de_emails_sem_parte_local_crua(fontes, email, juntor):
    for qtd in (200, 400):
        texto = juntor.join(email.format(i=i) for i in range(qtd))
        sql = f"SELECT repeat('#', range::INT) || '{texto}' AS t FROM range(70) ORDER BY range"
        r = _rodar(fontes, sql, limite=70, max_chars=10**6)
        for desloca, (v,) in enumerate(r.linhas):
            assert v.endswith("…"), (qtd, desloca, v[-60:])
            assert "aluno" not in v and "sobrenome" not in v and "qq" not in v, (qtd, desloca, v[-80:])


def test_mascara_do_corte_e_rapida():
    """Uma máscara sobre o texto cortado em 10 × 1.000 caracteres custa menos de 50 ms, em formatos adversos."""
    formas = {
        "dígitos": "1" * 10000,
        "cpfs": ("123.456.789-09 " * 700)[:10000],
        "telefones": ("(11) 98765-4321 " * 700)[:10000],
        "e-mails": ("aluno.nome@gmail.com, " * 500)[:10000],
        "locais sem domínio": ("a" * 150 + "@") * 66,
        "pontos e dígitos": "1." * 5000,
    }
    for nome, s in formas.items():
        t0 = time.perf_counter()
        cq._cortar_mascarar(s + "x" * 5000, None, 1000, 100)
        assert time.perf_counter() - t0 < 0.05, nome


# ---------------------------------------------------------------- erros de dados: mensagem fixa (revisão 2)
@pytest.mark.parametrize("sql", [
    "SELECT (id + 19900104)::TINYINT FROM p1",
    "SELECT make_date((id + 19900104)::BIGINT, 1, 1) FROM p1",
    "SELECT nascimento::INT FROM p1",
    "SELECT strptime(nascimento || 'x', '%Y-%m-%d') FROM p1",
    "SELECT regexp_matches('x', nome || '(') FROM p1",
    "SELECT printf(nome || ' %d') FROM p1",
])
def test_erro_de_dados_sem_valor(fontes, sql):
    with pytest.raises(ErroConsulta) as e:
        _rodar(fontes, sql)
    msg = str(e.value)
    assert "199001" not in msg and "1990-01" not in msg and "Aluno" not in msg, msg
    assert "valor omitido" in msg or "detalhes omitidos" in msg, msg


def test_funcao_error_recusada(fontes):
    with pytest.raises(ErroConsulta) as e:
        _rodar(fontes, "SELECT error(nome) FROM p1")
    assert "Aluno" not in str(e.value) and "error" in str(e.value)


# ---------------------------------------------------------------- revisão final: disco temporário limitado
def test_cruzamento_enorme_para_no_limite_de_disco(tmp_path):
    pq = tmp_path / "g.parquet"
    con = duckdb.connect()
    con.execute(f"COPY (SELECT i, repeat('x', 200) || i::VARCHAR AS t FROM range(30000) r(i)) "
                f"TO '{pq.as_posix()}' (FORMAT PARQUET)")
    con.close()
    t0 = time.monotonic()
    with pytest.raises(ErroConsulta) as e:
        cq.executar("SELECT a.t, b.t AS t2 FROM p1 a, p1 b", {"p1": TabelaFonte(pq, "parquet")}, timeout_s=20,
                    memoria_mb=64, temp_mb=8)
    assert str(e.value) == "A consulta ficou grande demais; filtre ou agregue antes de cruzar."
    assert time.monotonic() - t0 < 10


# ---------------------------------------------------------------- revisão final: chave de hash diferente do painel
def test_hash_bloqueado(fontes):
    tabelas = dict(fontes["tabelas"])
    tabelas["ref_x"] = TabelaFonte(caminho=tabelas["ref_x"].caminho, formato="csv_gz", hash_bloqueado=True)
    for sql in ("SELECT p1.id FROM p1 JOIN ref_x ON p1.cpf_hash = ref_x.cpf_hash",
                "SELECT count(*) FROM p1 WHERE cpf_hash IN (SELECT cpf_hash FROM ref_x)",
                'SELECT "CPF_HASH" FROM ref_x',
                "SELECT count(*) FROM p1 JOIN ref_x USING (cpf_hash)"):
        with pytest.raises(ErroConsulta) as e:
            cq.executar(sql, tabelas, timeout_s=10, memoria_mb=256)
        assert str(e.value) == cq.MSG_HASH_BLOQUEADO.format(refs="ref_x") and "cruze por RGM" in str(e.value)
    r = cq.executar("SELECT * FROM ref_x ORDER BY nome_ref", tabelas, timeout_s=10, memoria_mb=256)
    assert r.colunas == ["nome_ref", "dono_bwipo_id"] and len(r.linhas) == 3   # *_hash fora da tabela
    # sem bloqueio, o mesmo cruzamento funciona
    assert len(_rodar(fontes, "SELECT p1.id FROM p1 JOIN ref_x ON p1.cpf_hash = ref_x.cpf_hash").linhas) == 3


# ---------------------------------------------------------------- revisão final: datas e tipos das referências
def _ref_envios(tmp_path, linhas) -> TabelaFonte:
    ref = tmp_path / "ref_envios.csv.gz"
    with gzip.open(ref, "wt", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["envio_id", "rgm", "cpf_hash", "enviado_em", "dono_key"])
        w.writerows(linhas)
    return TabelaFonte(caminho=ref, formato="csv_gz")


def test_referencia_com_data_e_offset(tmp_path):
    """Data com offset (cópia antiga do painel) vira TIMESTAMP de Brasília: nada de TIMESTAMPTZ (pede pytz)."""
    t = {"ref_envios": _ref_envios(tmp_path, [
        [1, "50574191", "ab" * 32, "2026-12-03T13:00:00.123456+00:00", "123"],
        [1, "50574663", "cd" * 32, "2026-12-03T10:00:00-03:00", "bw:Fulano"]])}
    for exportar in (False, True):
        r = cq.executar("SELECT * FROM ref_envios ORDER BY rgm", t, timeout_s=10, memoria_mb=256, exportar=exportar)
        assert r.linhas[0][3] == "2026-12-03T10:00:00.123456" and r.linhas[1][3] == "2026-12-03T10:00:00"
    r = cq.executar("SELECT max(enviado_em) AS m, current_date AS hoje, current_setting('TimeZone') AS tz "
                    "FROM ref_envios", t, timeout_s=10, memoria_mb=256)
    hoje = datetime.now(timezone(timedelta(hours=-3))).date().isoformat()   # Brasília: UTC-3 o ano todo
    assert r.linhas == [["2026-12-03T10:00:00.123456", hoje, "America/Sao_Paulo"]]
    for exportar in (False, True):   # now() é TIMESTAMPTZ: sai como hora de Brasília, sem pytz
        r = cq.executar("SELECT now() AS agora, now()::DATE AS d FROM ref_envios LIMIT 1", t, timeout_s=10,
                        memoria_mb=256, exportar=exportar)
        assert r.linhas[0][0].startswith(hoje) and r.linhas[0][1] == hoje


def test_referencia_le_identificadores_como_texto(tmp_path):
    """rgm de 8 dígitos na referência é texto como na planilha: IN, NOT IN, JOIN e EXCEPT funcionam."""
    t = {"ref_envios": _ref_envios(tmp_path, [[1, "50574191", "ab" * 32, "2026-12-03T10:00:00", "123"],
                                             [2, "00123", "", "2026-12-03T10:00:00", "456"]])}
    pq = tmp_path / "s.parquet"
    con = duckdb.connect()
    con.execute(f"COPY (SELECT * FROM (VALUES ('50574191'), ('1'), ('00123')) v(rgm)) TO '{pq.as_posix()}' "
                "(FORMAT PARQUET)")
    con.close()
    t["planilha"] = TabelaFonte(caminho=pq, formato="parquet")
    def um(sql):
        return cq.executar(sql, t, timeout_s=10, memoria_mb=256).linhas

    assert um("SELECT typeof(rgm), typeof(envio_id), typeof(dono_key), typeof(cpf_hash), typeof(enviado_em) "
              "FROM ref_envios LIMIT 1") == [["VARCHAR", "VARCHAR", "VARCHAR", "VARCHAR", "TIMESTAMP"]]
    assert um("SELECT count(*) FROM planilha WHERE rgm IN (SELECT rgm FROM ref_envios)") == [[2]]
    assert um("SELECT count(*) FROM planilha WHERE rgm NOT IN (SELECT rgm FROM ref_envios)") == [[1]]
    assert um("SELECT count(*) FROM planilha JOIN ref_envios USING (rgm)") == [[2]]
    assert um("SELECT rgm FROM planilha EXCEPT SELECT rgm FROM ref_envios") == [["1"]]
    assert um("SELECT rgm FROM ref_envios WHERE rgm LIKE '00%'") == [["00123"]]   # zero à esquerda preservado
    # tipos declarados pelo chamador valem mais que o nome
    t["ref_envios"].tipos = {"envio_id": "BIGINT", "enviado_em": "TIMESTAMP", "nao_existe": "DATE"}
    assert um("SELECT typeof(envio_id), typeof(enviado_em), typeof(rgm) FROM ref_envios LIMIT 1") == [
        ["BIGINT", "TIMESTAMP", "VARCHAR"]]
