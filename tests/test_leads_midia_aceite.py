"""Consultas de aceite do painel Campanhas (uma por item, com o resultado do dia)."""

from datetime import date

from services import leads_midia_aceite as ac


class _Cur:
    def __init__(self, respostas):
        self.respostas = respostas
        self.sqls = []
        self._rows = []

    def execute(self, sql, params=None):
        self.sqls.append(sql)
        self._rows = []
        for chave, rows in self.respostas:
            if chave in sql:
                self._rows = rows
                return

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchall(self):
        return self._rows


DIA = date(2026, 12, 8)


def test_diferenca_e_limite():
    assert ac.diferenca_pct(110, 100) == 10.0
    assert ac.dentro_do_limite(110, 100, 10) is True
    assert ac.dentro_do_limite(116, 100, 15) is False
    assert ac.diferenca_pct(5, 0) is None
    assert ac.dentro_do_limite(5, 0, 10) is None


def test_item_matriculas_limite_de_95_por_cento():
    assert ac.item_matriculas(100, 94)["ok"] is False
    assert ac.item_matriculas(100, 95)["ok"] is True
    assert ac.item_matriculas(0, 0)["ok"] is None


def test_calcular_google_dentro_de_10_por_cento():
    cur = _Cur([("origem_lead = 'google'", [(105,)])])
    r = ac.calcular(cur, DIA, ref_google=100, ref_meta=None)
    g = r["itens"][0]
    assert (g["valor_painel"], g["valor_referencia"], g["limite_pct"], g["ok"]) == (105, 100, 10, True)
    assert "leads_midia" in g["sql"]


def test_calcular_sem_referencia_nao_passa_nem_falha():
    r = ac.calcular(_Cur([("origem_lead = 'meta'", [(40,)])]), DIA, ref_google=None, ref_meta=None)
    m = r["itens"][1]
    assert m["valor_painel"] == 40
    assert m["ok"] is None
    assert m["motivo"]


def test_calcular_ref_sem_coluna_ref_em_whatsapp_clique_fica_sem_veredito():
    cur = _Cur([("information_schema", [("id",), ("created_at",)])])
    r = ac.calcular(cur, DIA, ref_google=1, ref_meta=1)
    assert r["itens"][3]["ok"] is None
    assert "ref" in r["itens"][3]["motivo"]


def test_calcular_toda_conversa_com_ref_tem_clique():
    cur = _Cur([
        ("information_schema", [("id",), ("ref",)]),
        ("whatsapp_clique", [(12, 12)]),
    ])
    r = ac.calcular(cur, DIA, ref_google=1, ref_meta=1)
    assert r["itens"][3]["ok"] is True
    cur2 = _Cur([("information_schema", [("ref",)]), ("whatsapp_clique", [(12, 11)])])
    assert ac.calcular(cur2, DIA, ref_google=1, ref_meta=1)["itens"][3]["ok"] is False
