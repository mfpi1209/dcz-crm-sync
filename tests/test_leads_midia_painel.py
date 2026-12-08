"""Leitura das telas Hoje, Funil e Mídia sobre google_ads.leads_midia."""

from datetime import date, datetime, timedelta, timezone

from services import leads_midia_painel as lp

BRT = timezone(timedelta(hours=-3))


class _Cur:
    """Cursor falso: devolve as linhas da primeira chave que aparecer na SQL e guarda as SQLs."""

    def __init__(self, respostas):
        self.respostas = respostas
        self.sqls = []
        self._rows = []

    def execute(self, sql, params=None):
        self.sqls.append(sql)
        for chave, rows in self.respostas:
            if chave in sql:
                self._rows = rows
                return
        self._rows = []

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


# ---------------------------------------------------------------- Hoje


def test_acumular_por_hora():
    r = lp.acumular_por_hora({0: 2, 3: 1})
    assert len(r) == 24
    assert r[:3] == [2, 2, 2]
    assert r[3:] == [3] * 21


def test_acumular_por_hora_corta_na_hora_atual():
    assert lp.acumular_por_hora({0: 1, 5: 2}, ate_hora=2) == [1, 1, 1]


def test_mediana():
    assert lp.mediana([]) is None
    assert lp.mediana([1, 3]) == 2.0
    assert lp.mediana([5, 1, 3]) == 3


def test_hoje_23h50_brt_conta_no_dia_e_hora_certos():
    agora = datetime(2026, 12, 8, 23, 55, tzinfo=BRT)
    hoje = date(2026, 12, 8)
    cur = _Cur([("GROUP BY dia, hora", [(hoje, 23, "google", "Administração", 1)])])
    r = lp.hoje(cur, agora)
    assert len(r["por_hora"]["hoje"]) == 24
    assert r["por_hora"]["hoje"][22] == 0
    assert r["por_hora"]["hoje"][23] == 1
    assert r["por_origem"]["google"]["hoje"][23] == 1
    assert r["por_curso"]["Administração"]["hoje"][23] == 1
    assert all("America/Sao_Paulo" in s for s in cur.sqls if "::date" in s)  # todo agrupamento por dia usa BRT
    assert all("NOT cancelado" in s for s in cur.sqls if "leads_midia" in s)


def test_hoje_compara_com_mesmo_dia_da_semana_nas_duas_semanas_anteriores():
    agora = datetime(2026, 12, 8, 10, 30, tzinfo=BRT)
    rows = [
        (date(2026, 12, 8), 9, "meta", "X", 2),
        (date(2026, 12, 1), 9, "meta", "X", 3),
        (date(2026, 11, 24), 8, "meta", "X", 4),
        (date(2026, 11, 24), 11, "meta", "X", 9),  # depois da hora atual: fora
    ]
    r = lp.hoje(_Cur([("GROUP BY dia, hora", rows)]), agora)
    assert len(r["por_hora"]["hoje"]) == 11
    assert r["por_hora"]["hoje"][-1] == 2
    assert r["por_hora"]["semana_-1"][-1] == 3
    assert r["por_hora"]["semana_-2"][-1] == 4


def test_hoje_sem_primeiro_contato_indisponivel():
    agora = datetime(2026, 12, 8, 10, 0, tzinfo=BRT)
    cur = _Cur([("count(primeiro_contato_em)", [(0,)])])
    r = lp.hoje(cur, agora)
    assert r["fila"]["disponivel"] is False
    assert r["mediana_primeiro_contato"]["disponivel"] is False
    assert all(a["tocados"] is None for a in r["recebidos_por_atendente"])


def test_hoje_recebidos_por_atendente():
    agora = datetime(2026, 12, 8, 10, 0, tzinfo=BRT)
    cur = _Cur([("GROUP BY atendente_nome", [("Ana", 5, 0), ("Bia", 2, 0)])])
    r = lp.hoje(cur, agora)
    assert [(a["atendente"], a["recebidos"]) for a in r["recebidos_por_atendente"]] == [("Ana", 5), ("Bia", 2)]


def test_hoje_com_primeiro_contato_mostra_fila_mediana_e_tocados():
    agora = datetime(2026, 12, 8, 10, 0, tzinfo=BRT)
    cur = _Cur([
        ("count(primeiro_contato_em)", [(7,)]),
        ("AS espera", [("Ana", 2, 340.0)]),
        ("percentile_cont", [(date(2026, 12, 8), 600.0), (date(2026, 12, 1), 900.0)]),
        ("AS recebidos", [("Ana", 5, 3)]),
    ])
    r = lp.hoje(cur, agora)
    assert r["fila"] == {"disponivel": True, "itens": [{"atendente": "Ana", "leads": 2, "espera_max_s": 340.0}]}
    assert r["mediana_primeiro_contato"]["disponivel"] is True
    assert r["mediana_primeiro_contato"]["hoje_s"] == 600.0
    assert r["mediana_primeiro_contato"]["semanas_anteriores_s"] == {"semana_-1": 900.0}
    assert r["recebidos_por_atendente"] == [{"atendente": "Ana", "recebidos": 5, "tocados": 3}]
