"""Aba Rastreio: entradas no site + negócios do CRM, matrícula pelo último toque."""

from datetime import date, datetime, timedelta, timezone

from services import rastreio_painel as rp

BRT = timezone(timedelta(hours=-3))


def _t(d, h=10, m=0):
    return datetime(2026, 11, d, h, m, tzinfo=BRT)


def test_periodo():
    hoje = date(2026, 12, 10)
    assert rp.periodo(hoje, 7) == (date(2026, 12, 4), hoje)
    assert rp.periodo(hoje, 0) == (date(2026, 10, 1), hoje)
    assert rp.periodo(hoje, 90) == (date(2026, 10, 1), hoje)  # não antes de 01/10
    assert rp.periodo(hoje, 13) == (date(2026, 11, 11), hoje)  # inválido vira 30


def test_negocio_criado_pela_entrada_nao_conta_duas_vezes():
    ts = rp.toques_da_pessoa(
        [(_t(1), "google", "pm_grad", "Cruzeiro EAD", False)],
        [(_t(1, 10, 3), "organico", None)],
    )
    assert [t["canal"] for t in ts] == ["google"]


def test_negocio_pendente_sai_e_whatsapp_entra():
    ts = rp.toques_da_pessoa(
        [(_t(1), "organico", None, "Cruzeiro EAD", False)],
        [(_t(2), "pendente", None), (_t(5), "meta", "camp_meta")],
    )
    assert [(t["canal"], t["fonte"]) for t in ts] == [("organico", "site"), ("meta", "crm")]
    assert ts[1]["campanha"] == "camp_meta"


def test_atribui_ao_ultimo_toque_antes_da_matricula():
    ent = {"11": [(_t(1), "organico", None, "Cruzeiro EAD", False),
                  (_t(10), "google", "pm_grad,pm_grad", "Eduit", True),
                  (_t(25), "google", "depois", "Eduit", True)]}  # depois da matrícula: fora
    neg = {"11": [(_t(5), "meta", "camp_meta")]}
    r = rp.atribuir([("R1", "11", date(2026, 11, 12))], ent, neg)
    assert r["total"] == 1
    assert r["por_canal"][0] == {"canal": "google", "ultimo": 1, "participacao": 1.0, "primeiro": 0}
    assert {"canal": "organico", "ultimo": 0, "participacao": 0.0, "primeiro": 1} in r["por_canal"]
    assert r["toques"] == {"1": 0, "2": 0, "3+": 1, "sem_rastro": 0}
    assert r["caminhos"] == [{"caminho": ["organico", "meta", "google"], "matriculas": 1}]
    assert r["por_campanha"] == {"pm_grad": 1}
    assert r["por_site"] == {"Eduit": 1}
    assert r["passou_site"] == 1 and r["recadastrou"] == 1


def test_matricula_no_mesmo_dia_da_entrada_conta():
    ent = {"11": [(_t(12, 22), "google", "pm", "Eduit", False)]}
    r = rp.atribuir([("R1", "11", date(2026, 11, 12))], ent, {})
    assert r["por_canal"][0]["canal"] == "google"


def test_sem_rastro():
    r = rp.atribuir([("R1", "99", date(2026, 11, 12))], {}, {})
    assert r["toques"]["sem_rastro"] == 1
    assert r["por_canal"] == [{"canal": "sem_rastro", "ultimo": 1, "participacao": 1.0, "primeiro": 0}]


class _Cur:
    def __init__(self, respostas):
        self.respostas = respostas
        self.sqls = []
        self._rows = []

    def execute(self, sql, params=None):
        self.sqls.append((sql, params))
        for chave, rows in self.respostas:
            if chave in sql:
                self._rows = rows
                return
        self._rows = []

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


def test_rastreio_monta_resposta():
    hoje = date(2026, 12, 10)
    cur = _Cur([
        ("count(*) FILTER (WHERE e.utm_duplicada)", [(10, 8, 3, 7, 6, 1, 6, 2, 1, 0, 4)]),
        ("GROUP BY 1, 2 ORDER BY 1", [(date(2026, 12, 9), "google", 6, 2), (date(2026, 12, 9), "organico", 3, 1),
                                      (date(2026, 12, 10), "meta", 1, 0)]),
        ("GROUP BY 1 ORDER BY 2 DESC", [("Cruzeiro EAD", 10, 8, 3, 6, 1, 0, 3)]),
        ("mode() WITHIN GROUP", [("pm_grad", "google", "Cruzeiro EAD", 6, 5, 2)]),
        ("SELECT DISTINCT ON (rgm)", [("R1", "11", date(2026, 12, 9))]),
        ("FROM entradas_site WHERE telefone_norm = ANY", [("11", datetime(2026, 12, 8, 10, tzinfo=BRT), "google", "pm_grad", "Cruzeiro EAD", False)]),
        ("FROM leads_midia WHERE telefone_norm = ANY", [("11", datetime(2026, 12, 9, 9, tzinfo=BRT), "meta", "camp_meta")]),
        ("SELECT max(criado_em)", [(datetime(2026, 12, 10, 9, tzinfo=BRT), datetime(2026, 12, 10, 9, 5, tzinfo=BRT), datetime(2026, 12, 8, tzinfo=BRT))]),
    ])
    r = rp.rastreio(cur, hoje, 7)
    assert r["periodo"] == {"ini": "2026-12-04", "fim": "2026-12-10", "dias": 7}
    assert r["kpis"]["entradas"] == 10 and r["kpis"]["novos"] == 7
    assert r["kpis"]["pct_rastreadas"] == 0.7
    assert r["kpis"]["pct_no_crm"] == 0.75
    assert r["por_dia"][0] == {"dia": "2026-12-09", "google": 6, "meta": 0, "outras": 0, "organico": 3, "recadastros": 3}
    assert r["por_site"][0]["pct_rastreadas"] == 0.7
    assert r["por_site"][0]["matriculas"] == 1
    # matrícula foi pelo Meta (último toque); a campanha Meta entra na tabela mesmo sem entrada no site
    assert r["atribuicao"]["por_canal"][0]["canal"] == "meta"
    # blocos "Por campanha" e "Qualidade" saíram da tela (10/12/2026)
    assert "por_campanha" not in r and "qualidade" not in r and r["tipo"] == "todos"
    # período em BRT
    _, params = cur.sqls[0]
    assert params[0] == datetime(2026, 12, 4, tzinfo=BRT)
    assert params[1] == datetime(2026, 12, 11, tzinfo=BRT)


# ---------------------------------------------------------------- Cliques no WhatsApp

def test_canal_clique():
    assert rp.canal_clique("google_cruzeiroead", "s_grad", True, False) == "google"
    assert rp.canal_clique(None, None, True, False) == "google"  # só gbraid/gclid
    assert rp.canal_clique(None, None, False, True) == "meta"    # só fbc/fbclid
    assert rp.canal_clique(None, None, False, False) == "organico"
    assert rp.canal_clique(None, None, False, False, True) == "outras"  # só utm_medium/content/term


class _CurCliques(_Cur):
    def __init__(self, respostas, cols_clique, cols_falou):
        super().__init__(respostas)
        self.cols = {"whatsapp_clique": cols_clique, "ref-falou": cols_falou}

    def execute(self, sql, params=None):
        if "information_schema.columns" in sql:
            self.sqls.append((sql, params))
            self._rows = [(c,) for c in self.cols.get(params[0], [])]
            return
        super().execute(sql, params)


_A = datetime(2026, 12, 4, tzinfo=BRT)
_B = datetime(2026, 12, 11, tzinfo=BRT)


def test_cliques_sem_tabela_fica_indisponivel():
    r = rp.cliques(_CurCliques([], [], []), _A, _B)
    assert r["disponivel"] is False and "whatsapp_clique" in r["motivo"]


def test_cliques_conta_canal_pagina_campanha_e_conversa():
    cols = list(rp._COLS_CLIQUE)
    cur = _CurCliques([
        ("GROUP BY 1, 2, 3, 4, 5, 6, 7, 8", [
            (date(2026, 12, 9), "google_cruzeiroead", "s_grad,s_grad", True, False, False, "/grad-precos", True, 3),
            (date(2026, 12, 9), "google_cruzeiroead", "s_grad", True, False, False, "/grad-precos", False, 2),
            (date(2026, 12, 10), None, None, False, False, False, "/", False, 5),
        ]),
        ("SELECT min(criado_em) FROM whatsapp_clique", [(datetime(2026, 12, 7, 12, tzinfo=BRT),)]),
    ], cols, ["id", "ref"])
    r = rp.cliques(cur, _A, _B)
    assert r["total"] == 10 and r["conversaram"] == 3 and r["pct_conversaram"] == 0.3
    assert r["por_canal"] == {"google": 5, "meta": 0, "outras": 0, "organico": 5}
    assert r["pct_com_campanha"] == 0.5
    assert r["por_campanha"] == [{"campanha": "s_grad", "canal": "google", "cliques": 5, "conversaram": 3}]
    assert {"pagina": "/grad-precos", "cliques": 5, "conversaram": 3} in r["por_pagina"]
    assert {"site": "Cruzeiro EAD", "cliques": 5, "conversaram": 3} in r["por_site"]
    assert r["ligado_a_matricula"] is False
    assert r["por_dia"][1] == {"dia": "2026-12-10", "google": 0, "meta": 0, "outras": 0, "organico": 5}
    # o EXISTS em "ref-falou" só entra quando a tabela existe
    assert any('"ref-falou"' in s for s, _ in cur.sqls)


def test_cliques_sem_ref_falou_nao_inventa_conversa():
    cur = _CurCliques([("GROUP BY 1, 2, 3, 4, 5, 6, 7, 8", [(date(2026, 12, 9), None, None, False, False, False, "/", False, 2)])],
                      ["ref", "criado_em"], [])
    r = rp.cliques(cur, _A, _B)
    assert r["conversaram"] is None and r["pct_conversaram"] is None
    assert r["por_pagina"][0]["conversaram"] is None
    assert not any('"ref-falou"' in s for s, _ in cur.sqls if "information_schema" not in s)


def test_clique_so_liga_a_pessoa_com_contact_id_no_ref_falou():
    cols = list(rp._COLS_CLIQUE)
    assert rp.cliques_das_pessoas(_CurCliques([], cols, ["id", "ref"]), ["11"]) == {}
    cur = _CurCliques([("JOIN \"ref-falou\" r", [("11", "R1", _t(10), "google_eduit", "pm", True, False, False)])],
                      cols, ["id", "ref", "contact_id"])
    r = rp.cliques_das_pessoas(cur, ["11"])
    assert r["11"] == [(_t(10), "google", "pm", "Eduit", False, "whatsapp")]


def test_clique_no_whatsapp_vira_toque_e_negocio_logo_depois_e_o_mesmo():
    ent = {"11": [(_t(10), "meta", "camp_ig", None, False, "whatsapp")]}
    neg = {"11": [(_t(10, 10, 5), "organico", None)]}
    r = rp.atribuir([("R1", "11", date(2026, 11, 12))], ent, neg)
    assert r["por_canal"][0]["canal"] == "meta"
    assert r["toques"]["1"] == 1
    assert r["clicou_whatsapp"] == 1 and r["passou_site"] == 0  # passou_site = formulário


def test_periodo_com_datas_escolhidas():
    hoje = date(2026, 12, 10)
    assert rp.periodo(hoje, 30, date(2026, 11, 1), date(2026, 11, 15)) == (date(2026, 11, 1), date(2026, 11, 15))
    assert rp.periodo(hoje, 30, date(2026, 9, 1), date(2027, 1, 1)) == (date(2026, 10, 1), hoje)
    assert rp.periodo(hoje, 30, date(2026, 12, 1), None) == (date(2026, 12, 1), hoje)


def test_rastreio_filtra_campanha_ou_organico():
    for tipo, trecho in (("campanha", "e.canal <> 'organico'"), ("organico", "e.canal = 'organico'")):
        cur = _CurCliques([], ["ref", "criado_em"], [])
        try:
            rp.rastreio(cur, date(2026, 12, 10), 7, tipo=tipo)
        except Exception:
            pass  # o cursor falso não devolve linhas; só a SQL interessa
        assert any(trecho in s for s, _ in cur.sqls if "FROM entradas_site e WHERE" in s)


def test_cliques_filtram_pelo_tipo():
    linhas = [(date(2026, 12, 9), "google_cruzeiroead", "s", True, False, False, "/", True, 3),
              (date(2026, 12, 9), None, None, False, False, False, "/", False, 5)]
    cols = list(rp._COLS_CLIQUE)
    camp = rp.cliques(_CurCliques([("GROUP BY 1, 2, 3, 4, 5, 6, 7, 8", linhas)], cols, ["id", "ref"]), _A, _B, "campanha")
    org = rp.cliques(_CurCliques([("GROUP BY 1, 2, 3, 4, 5, 6, 7, 8", linhas)], cols, ["id", "ref"]), _A, _B, "organico")
    assert (camp["total"], org["total"]) == (3, 5)
