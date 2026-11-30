"""Rematrícula de Pós série 1 com card Ganho no Bwipo conta como venda (26/11/2026).

A regra entra como fragmento SQL em todos os filtros de venda sobre xl_rows.
"""
import re

from routes import comercial_rgm as crgm
from routes import minha_performance as mp


def test_fragmento_mantem_tipos_antigos():
    sql = crgm._tipo_venda_sql("r")
    assert "ARRAY['NOVA MATRICULA','RECOMPRA','RETORNO']" in sql


def test_fragmento_aceita_rematricula_pos_serie_1_com_ganho_bwipo():
    sql = crgm._tipo_venda_sql("r")
    assert "= 'REMATRICULA'" in sql
    assert "r.data->>'serie'" in sql and "= '1'" in sql
    # Pós vem do negócio ou do nível do relatório; graduação fica de fora
    assert "r.data->>'negocio'" in sql and "p[oó]s" in sql
    # só com card Ganho no Pipeline Principal do Bwipo (subconsulta não correlacionada)
    assert "bwipo_deals" in sql and "is_won" in sql and "principal" in sql
    assert "NOT d.is_deleted" in sql


def test_fragmento_respeita_alias():
    sql = crgm._tipo_venda_sql("x")
    assert "x.data->>'tipo_matricula'" in sql
    assert "r.data" not in sql


def test_fragmento_sem_porcentagem_nem_chaves():
    # entra em SQL com parâmetros %s e em f-strings
    sql = crgm._tipo_venda_sql("r")
    assert "%" not in sql
    assert "{" not in sql and "}" not in sql


def _src(mod):
    import inspect
    return inspect.getsource(mod)


def test_filtros_de_venda_sobre_xl_rows_usam_o_fragmento():
    for mod in (crgm, mp):
        src = _src(mod)
        # nenhum filtro de venda sobre r.data com a lista fixa sobrou
        fixos = re.findall(
            r"r\.data->>'tipo_matricula',''\)\)\)\s*=\s*ANY\(ARRAY\['NOVA MATRICULA'", src)
        assert not fixos, f"{mod.__name__} ainda tem filtro fixo: {len(fixos)}"
    assert _src(crgm).count("_tipo_venda_sql(") >= 4  # definição + 3 usos
    assert "_tipo_venda_sql(" in _src(mp)
