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
    cur = _Cur([("GROUP BY 1, 2, 3, 4", [(hoje, 23, "google", "Administração", 1)])])
    r = lp.hoje(cur, agora)
    assert len(r["por_hora"]["hoje"]) == 24
    assert r["por_hora"]["hoje"][22] == 0
    assert r["por_hora"]["hoje"][23] == 1
    assert r["por_origem"]["google"]["hoje"][23] == 1
    assert r["por_curso"]["Administração"]["hoje"][23] == 1
    assert all("America/Sao_Paulo" in s for s in cur.sqls if "::date" in s)  # todo agrupamento por dia usa BRT
    assert all("NOT cancelado" in s for s in cur.sqls if "leads_midia" in s)


def test_hoje_compara_com_ontem_e_mantem_ha_7_dias_de_contexto():
    agora = datetime(2026, 12, 8, 10, 30, tzinfo=BRT)
    rows = [
        (date(2026, 12, 8), 9, "meta", "X", 2),
        (date(2026, 12, 7), 8, "meta", "X", 4),
        (date(2026, 12, 7), 11, "meta", "X", 9),  # depois da hora atual: fora
        (date(2026, 12, 1), 9, "meta", "X", 3),
    ]
    r = lp.hoje(_Cur([("GROUP BY 1, 2, 3, 4", rows)]), agora)
    assert len(r["por_hora"]["hoje"]) == 11
    assert r["por_hora"]["hoje"][-1] == 2
    assert r["por_hora"]["ontem"][-1] == 4
    assert r["por_hora"]["semana_-1"][-1] == 3
    assert "semana_-2" not in r["por_hora"]


def test_hoje_leads_por_dia_nos_ultimos_30_dias_com_dias_vazios():
    agora = datetime(2026, 12, 8, 10, 30, tzinfo=BRT)
    cur = _Cur([("GROUP BY 1, 2\n", [(date(2026, 12, 8), "google", 5), (date(2026, 12, 8), "meta", 2),
                                     (date(2026, 12, 6), "organico", 1)])])
    r = lp.hoje(cur, agora)
    assert len(r["por_dia"]) == 30
    assert r["por_dia"][0]["dia"] == "2026-11-09"
    assert r["por_dia"][-1] == {"dia": "2026-12-08", "total": 7, "por_origem": {"google": 5, "meta": 2}}
    assert r["por_dia"][-2] == {"dia": "2026-12-07", "total": 0, "por_origem": {}}
    sql, = [q for q in cur.sqls if "GROUP BY 1, 2\n" in q]
    assert "America/Sao_Paulo" in sql and "NOT cancelado" in sql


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
        ("percentile_cont", [(date(2026, 12, 8), 600.0), (date(2026, 12, 7), 900.0)]),
        ("AS recebidos", [("Ana", 5, 3)]),
    ])
    r = lp.hoje(cur, agora)
    assert r["fila"] == {"disponivel": True, "itens": [{"atendente": "Ana", "leads": 2, "espera_max_s": 340.0}]}
    assert r["mediana_primeiro_contato"]["disponivel"] is True
    assert r["mediana_primeiro_contato"]["hoje_s"] == 600.0
    assert r["mediana_primeiro_contato"]["semanas_anteriores_s"] == {"ontem": 900.0}
    assert r["recebidos_por_atendente"] == [{"atendente": "Ana", "recebidos": 5, "tocados": 3}]


# ---------------------------------------------------------------- Funil


def test_semana_madura_limite():
    inicio = date(2026, 11, 23)  # semana 23/11 a 29/11
    assert lp.semana_madura(inicio, date(2026, 12, 9)) is True   # 10 dias depois do último dia
    assert lp.semana_madura(inicio, date(2026, 12, 8)) is False  # 9 dias


def test_funil_conta_perdidos():
    # etapas: (total_criado, total_primeiro_contato, total_atendimento, total_matricula)
    cur = _Cur([("AS criados", [(10, 0, 0, 3)])])
    r = lp.funil(cur, date(2026, 12, 8))
    assert r["etapas"][0] == {"etapa": "criado", "total": 10, "taxa_desde_anterior": None, "disponivel": True}
    assert "NOT cancelado" in cur.sqls[0]
    assert "status" not in cur.sqls[0].split("WHERE", 1)[1]  # sem filtro de status: perdidos entram


def test_funil_etapas_sem_dado_ficam_indisponiveis():
    r = lp.funil(_Cur([("AS criados", [(10, 0, 0, 3)])]), date(2026, 12, 8))
    por = {e["etapa"]: e for e in r["etapas"]}
    assert por["primeiro_contato"]["disponivel"] is False
    assert por["primeiro_contato"]["taxa_desde_anterior"] is None
    assert por["atendimento"]["disponivel"] is False
    assert por["matricula"]["disponivel"] is True
    assert por["matricula"]["taxa_desde_anterior"] == 0.3  # 3 de 10: anterior disponível é "criado"


def test_funil_semana_sem_leads_taxa_none_e_separa_maturando():
    semanas = [(date(2026, 11, 16), 0, 0), (date(2026, 11, 23), 20, 2), (date(2026, 12, 7), 5, 1)]
    r = lp.funil(_Cur([("AS criados", [(25, 0, 0, 3)]), ("GROUP BY semana", semanas)]), date(2026, 12, 9))
    assert [s["semana"] for s in r["semanas"]["maduras"]] == ["2026-11-16", "2026-11-23"]
    assert r["semanas"]["maduras"][0]["taxa"] is None
    assert r["semanas"]["maduras"][1]["taxa"] == 0.1
    assert [s["semana"] for s in r["semanas"]["maturando"]] == ["2026-12-07"]


def test_funil_motivos_de_perda_por_etapa_e_origem():
    rows = [("Novo", "google", "Sem interesse", 4), ("Contato", "meta", None, 2)]
    r = lp.funil(_Cur([("AS motivos", rows)]), date(2026, 12, 8))
    assert r["motivos_perda"] == [
        {"etapa": "Novo", "origem": "google", "motivo": "Sem interesse", "total": 4},
        {"etapa": "Contato", "origem": "meta", "motivo": "(sem motivo)", "total": 2},
    ]


def test_funil_mediana_dias_entre_etapas_so_com_dados():
    rows = [(None, None, 6.5)]  # criado->primeiro_contato, primeiro_contato->atendimento, criado->matricula
    r = lp.funil(_Cur([("AS medianas", rows)]), date(2026, 12, 8))
    assert r["mediana_dias_entre_etapas"] == {"criado_para_matricula": 6.5}


# ---------------------------------------------------------------- Mídia

HOJE_M = date(2026, 12, 9)
SEM_MADURA = date(2026, 11, 16)   # fechou há 17 dias
SEM_NOVA = date(2026, 12, 7)      # ainda maturando


def _meta_rows():
    # (semana, ad_id, ad_nome, conjunto, campanha, curso, modalidade, site, leads, matriculas)
    return [
        (SEM_MADURA, "ad1", "A1", "S1", "C1", "Adm", "grad", "(sem site)", 10, 1),
        (SEM_MADURA, "ad2", "A2", "S1", "C1", "Adm", "grad", "cruzeirodosul.edu.br", 5, 0),
        (SEM_MADURA, "ad3", "A3", "S2", "C1", "Dir", None, "(sem site)", 3, 1),
    ]


def test_midia_meta_soma_por_conjunto_e_campanha():
    r = lp.midia(_Cur([("origem_lead = 'meta'", _meta_rows())]), HOJE_M)["meta"]
    assert len(r["por_anuncio"]) == 3
    conj = {i["chave"]: i["maduras"] for i in r["por_conjunto"]}
    assert (conj["S1"]["leads"], conj["S1"]["matriculas"]) == (15, 1)
    assert (conj["S2"]["leads"], conj["S2"]["matriculas"]) == (3, 1)
    camp = {i["chave"]: i["maduras"] for i in r["por_campanha"]}
    assert (camp["C1"]["leads"], camp["C1"]["matriculas"]) == (18, 2)
    assert sum(i["maduras"]["leads"] for i in r["por_anuncio"]) == camp["C1"]["leads"]
    assert {i["chave"] for i in r["por_modalidade"]} == {"grad", "(sem modalidade)"}


def test_midia_google_semana_nova_nao_entra_na_taxa_madura():
    rows = [(SEM_NOVA, "camp-x", "Adm", "grad", "(sem site)", 8, 2)]
    r = lp.midia(_Cur([("origem_lead = 'google'", rows)]), HOJE_M)["google"]["por_campanha"][0]
    assert r["maduras"] == {"leads": 0, "matriculas": 0, "taxa": None}
    assert r["maturando"] == {"leads": 8, "matriculas": 2, "taxa": 0.25}


def test_midia_whatsapp_so_conta_lead_com_ref_e_diz_a_fonte():
    cur = _Cur([("ref IS NOT NULL", [(SEM_MADURA, "site-home", "Adm", "grad", 4, 1)])])
    r = lp.midia(cur, HOJE_M)["whatsapp_site"]
    assert r["fonte"] == "leads_midia.ref"
    assert r["conversas_com_ref"] == 4
    assert r["por_ref"][0]["chave"] == "site-home"
    assert any("ref IS NOT NULL" in s for s in cur.sqls)


def test_midia_blocos_vazios_nao_quebram():
    r = lp.midia(_Cur([]), HOJE_M)
    assert r["google"]["por_campanha"] == []
    assert r["meta"]["por_anuncio"] == []
    assert r["whatsapp_site"]["conversas_com_ref"] == 0


# ---------------------------------------------------------------- Correções da revisão final


def test_hoje_group_by_cobre_as_quatro_colunas_nao_agregadas():
    # a SQL tem 4 colunas fora do count(*): dia, hora, origem, curso. O PostgreSQL recusa se faltar uma.
    cur = _Cur([])
    lp.hoje(cur, datetime(2026, 12, 8, 10, 0, tzinfo=BRT))
    sql = next(s for s in cur.sqls if "AS hora" in s)
    assert "GROUP BY 1, 2, 3, 4" in sql


def test_matriculas_contam_por_rgm_e_nao_por_negocio():
    cur = _Cur([])
    lp.funil(cur, date(2026, 12, 8))
    lp.midia(cur, date(2026, 12, 9))
    com_matricula = [s for s in cur.sqls if "matricula_em" in s and "count(" in s]
    assert com_matricula
    for s in com_matricula:
        assert "count(matricula_em)" not in s
        assert "count(DISTINCT rgm) FILTER (WHERE matricula_em IS NOT NULL)" in s


# ---------------------------------------------------------------- Mídia: site e período (10/12/2026)


def test_midia_agrupa_por_site_no_google_e_no_meta():
    g = [
        (SEM_MADURA, "camp-a", "Adm", "grad", "cruzeirodosul.edu.br", 10, 2),
        (SEM_MADURA, "camp-b", "Adm", "grad", "cruzeirodosul.edu.br", 5, 1),
        (SEM_MADURA, "camp-c", "Adm", "grad", "(sem site)", 4, 0),
    ]
    cur = _Cur([("origem_lead = 'google'", g), ("origem_lead = 'meta'", _meta_rows())])
    r = lp.midia(cur, HOJE_M)
    site_g = {i["chave"]: i["maduras"]["leads"] for i in r["google"]["por_site"]}
    assert site_g == {"cruzeirodosul.edu.br": 15, "(sem site)": 4}
    site_m = {i["chave"]: i["maduras"]["leads"] for i in r["meta"]["por_site"]}
    assert site_m == {"(sem site)": 13, "cruzeirodosul.edu.br": 5}
    assert all("referrer" in s for s in cur.sqls if "origem_lead = 'google'" in s or "origem_lead = 'meta'" in s)


def test_site_tira_esquema_e_www_e_exige_dominio():
    assert "referrer" in lp._SITE and "www" in lp._SITE and "(sem site)" in lp._SITE


def test_site_usa_primeiro_a_origem_do_formulario():
    # o n8n grava a origem do formulário (form-cruzeiro, form-eduit...) em contact.source; referrer não é enviado
    assert lp._SITE.index("contact_source") < lp._SITE.index("utm_source") < lp._SITE.index("referrer")


def test_site_tem_nome_amigavel_e_eadeduit_antes_de_eduit():
    s = lp._site_por("contact_source")
    assert "'Cruzeiro EAD'" in s and "'Eduit'" in s and "'ead.eduit'" in s and "'soead'" in s
    assert s.index("'ead.eduit'") < s.index("'Eduit'")  # "eadeduit" também contém "eduit"
    assert "%%" in s  # vai em SQL com parâmetros


def test_midia_conversao_por_canal():
    c = [(SEM_MADURA, "google", 100, 3), (SEM_MADURA, "meta", 40, 4), (SEM_MADURA, "organico", 10, 2)]
    cur = _Cur([("COALESCE(origem_lead, 'pendente')", c)])
    r = lp.midia(cur, HOJE_M)
    canais = {i["chave"]: i["maduras"] for i in r["por_canal"]}
    assert canais["google"] == {"leads": 100, "matriculas": 3, "taxa": 0.03}
    assert canais["meta"]["taxa"] == 0.1
    assert canais["organico"]["taxa"] == 0.2


def test_periodo_da_midia_hoje_10_12():
    p = lp.periodo(date(2026, 12, 10))
    assert p == {
        "ini": "2026-10-01", "fim": "2026-12-10", "escolhido": False,
        "maduras_ini": "2026-10-01", "maduras_fim": "2026-11-29",
        "maturando_ini": "2026-11-30", "maturando_fim": "2026-12-10",
        "dias_maturacao": 10,
    }


def test_periodo_segue_a_regra_da_semana_madura():
    for d in range(1, 29):
        hoje = date(2026, 12, d)
        fim = date.fromisoformat(lp.periodo(hoje)["maduras_fim"])
        assert fim.weekday() == 6
        assert lp.semana_madura(fim - timedelta(days=6), hoje)
        assert not lp.semana_madura(fim + timedelta(days=1), hoje)


def test_periodo_comeca_na_janela_quando_ela_passa_do_corte():
    p = lp.periodo(date(2027, 3, 3))
    assert p["maduras_ini"] == "2026-12-14"  # segunda-feira da 1ª das 12 semanas


def test_periodo_com_datas_escolhidas():
    hoje = date(2026, 12, 10)
    # só semanas maduras: nada maturando
    p = lp.periodo(hoje, ini_dia=date(2026, 10, 6), fim_dia=date(2026, 10, 31))
    assert (p["ini"], p["fim"], p["escolhido"]) == ("2026-10-06", "2026-10-31", True)
    assert (p["maduras_ini"], p["maduras_fim"]) == ("2026-10-06", "2026-10-31")
    assert p["maturando_ini"] is None and p["maturando_fim"] is None
    # só a parte recente: nada maduro
    p = lp.periodo(hoje, ini_dia=date(2026, 12, 1), fim_dia=date(2026, 12, 8))
    assert p["maduras_ini"] is None
    assert (p["maturando_ini"], p["maturando_fim"]) == ("2026-12-01", "2026-12-08")
    # atravessa o corte
    p = lp.periodo(hoje, ini_dia=date(2026, 11, 20), fim_dia=date(2026, 12, 5))
    assert (p["maduras_fim"], p["maturando_ini"], p["maturando_fim"]) == ("2026-11-29", "2026-11-30", "2026-12-05")


def test_janela_vai_ate_o_fim_do_dia_escolhido_e_nunca_passa_de_hoje():
    hoje = date(2026, 12, 10)
    a, b = lp.janela(hoje, ini=date(2026, 11, 1), fim=date(2026, 11, 15))
    assert (a.date(), b.date()) == (date(2026, 11, 1), date(2026, 11, 16))
    _, b = lp.janela(hoje, fim=date(2027, 1, 1))
    assert b.date() == date(2026, 12, 11)


def test_midia_e_funil_filtram_pelo_fim_escolhido():
    cur = _Cur([])
    lp.midia(cur, HOJE_M, ini_dia=date(2026, 10, 1), fim_dia=date(2026, 10, 31))
    assert any("criado_em < %s" in sql for sql in cur.sqls)
    cur = _Cur([])
    lp.funil(cur, HOJE_M, ini_dia=date(2026, 10, 1), fim_dia=date(2026, 10, 31))
    assert all("criado_em < %s" in sql for sql in cur.sqls if "criado_em >= %s" in sql)


def test_hoje_de_um_dia_passado_usa_o_dia_inteiro():
    cur = _Cur([])
    r = lp.hoje(cur, datetime(2026, 12, 10, 9, 30, tzinfo=lp.BRT), date(2026, 12, 3))
    assert (r["dia"], r["e_hoje"]) == ("2026-12-03", False)
    assert len(r["por_hora"]["hoje"]) == 24
    assert r["por_dia"][-1]["dia"] == "2026-12-03"


def test_midia_devolve_o_periodo():
    assert lp.midia(_Cur([]), HOJE_M)["periodo"] == lp.periodo(HOJE_M)


# ---------------------------------------------------------------- Atribuição por último toque (10/12/2026)


def test_jornada_junta_negocios_e_toques_sem_repetir_em_sequencia():
    assert lp.jornada(["organico", "google", "pendente"], "google>meta") == ["organico", "google", "meta"]
    assert lp.jornada([], None) == []
    assert lp.jornada(["meta"], "meta") == ["meta"]


def test_atribuicao_credita_o_ultimo_canal():
    # (rgm, ultima, canais_vistos, jornada dos negócios do contato)
    rows = [
        ("1", "meta", "google>meta", ["organico", "google"]),  # site -> google -> meta: Meta converteu
        ("2", "google", "google", ["google"]),
        ("3", "google", "google", ["google"]),
        ("4", "pendente", None, ["pendente"]),
    ]
    r = lp.atribuicao(_Cur([("AS jornada", rows)]), date(2026, 10, 1))
    por = {i["origem"]: i for i in r["por_origem"]}
    assert por["google"]["matriculas"] == 2 and por["meta"]["matriculas"] == 1
    assert por["google"]["participacao"] == 0.5
    assert por["organico"]["primeiro_toque"] == 1 and por["organico"]["matriculas"] == 0
    assert r["total"] == 4
    assert r["canais"] == {"1": 2, "2": 0, "3+": 1, "sem_origem": 1}
    assert r["caminhos"][0] == {"caminho": ["organico", "google", "meta"], "matriculas": 1}


def test_funil_traz_a_atribuicao():
    r = lp.funil(_Cur([]), date(2026, 12, 8))
    assert r["atribuicao"]["total"] == 0


def test_funil_diz_desde_quando_conta():
    assert lp.funil(_Cur([]), date(2026, 12, 8))["desde"] == "2026-10-01"
    assert lp.funil(_Cur([]), date(2027, 3, 3))["desde"] == "2026-12-14"


def test_indicacao_de_consultor_nao_e_site():
    assert "LIKE 'comercial%%' THEN 'Indicação de consultor'" in lp._site_por("contact_source")


def test_hoje_traz_mes_anterior():
    cur = _Cur([])
    r = lp.hoje(cur, datetime(2026, 10, 10, 9, 30, tzinfo=lp.BRT))
    assert r["mes_anterior"]["disponivel"] is False and r["mes_anterior"]["dia"] == "2026-09-10"
    assert "matriculas_por_origem" not in r
    cur = _Cur([(") <= %s", [(42,)])])
    r = lp.hoje(cur, datetime(2026, 12, 10, 9, 30, tzinfo=lp.BRT))
    assert r["mes_anterior"] == {"disponivel": True, "dia": "2026-11-10", "total": 42}
    r = lp.hoje(_Cur([]), datetime(2027, 3, 31, 9, 30, tzinfo=lp.BRT))
    assert r["mes_anterior"]["dia"] == "2027-02-28"
    r = lp.hoje(_Cur([]), datetime(2027, 1, 15, 9, 30, tzinfo=lp.BRT))
    assert r["mes_anterior"]["dia"] == "2026-12-15"


def test_indicacao_so_sem_campanha():
    """Comercial com campanha (Google, Meta, Outras) não é indicação: o site sai do utm_source/referrer."""
    assert "origem_lead IN ('google', 'meta', 'outras')" in lp._SITE
    com = lp._SITE.split(" ELSE ")[0]
    assert "NULLIF(trim(contact_source)" not in com and "form-cruzeiro" not in com.split("THEN", 1)[0]
    assert "Indicação de consultor" in lp._SITE.split(" ELSE ")[1]


def test_hoje_traz_evolucao_diaria_desde_o_inicio():
    cur = _Cur([("SELECT matricula_em, count(DISTINCT rgm)", [(date(2026, 10, 2), 3)])])
    r = lp.hoje(cur, datetime(2026, 10, 3, 9, 30, tzinfo=lp.BRT))
    assert [e["dia"] for e in r["evolucao"]] == ["2026-10-01", "2026-10-02", "2026-10-03"]
    assert r["evolucao"][1]["matriculas"] == 3 and all(e["leads"] == 0 for e in r["evolucao"])


def test_funil_traz_leads_por_origem():
    cur = _Cur([("SELECT COALESCE(origem_lead, 'pendente'), count(*) FROM leads_midia", [("google", 900), ("meta", 40)])])
    r = lp.funil(cur, HOJE_M)
    assert r["leads_por_origem"] == {"google": 900, "meta": 40}


class _CurDetalhe(_Cur):
    """Responde à consulta de detalhe conforme a origem passada como parâmetro."""

    def __init__(self, por_origem):
        super().__init__([])
        self.por_origem = por_origem

    def execute(self, sql, params=None):
        super().execute(sql, params)
        if "origem_lead = %s" in sql:
            self._rows = self.por_origem.get(params[0], [])


def test_funil_abre_outras_pela_fonte_real_e_google_pelo_site():
    cur = _CurDetalhe({"outras": [("chatgpt.com", "Cruzeiro EAD", 40, 5), ("utm_medium: cpc", "(sem site)", 6, 0)], "google": [("Cruzeiro EAD", 900, 30)],
                       "organico": [("Indicação de consultor", 300, 40), ("(sem informação)", 90, 2)]})
    r = lp.funil(cur, HOJE_M)
    assert r["outras_detalhe"] == [{"fonte": "chatgpt.com", "site": "Cruzeiro EAD", "leads": 40, "matriculas": 5},
                                  {"fonte": "utm_medium: cpc", "site": "(sem site)", "leads": 6, "matriculas": 0}]
    assert r["google_detalhe"] == [{"fonte": "Cruzeiro EAD", "leads": 900, "matriculas": 30}]
    assert r["organico_detalhe"][0] == {"fonte": "Indicação de consultor", "leads": 300, "matriculas": 40}
    sqls = [q for q in cur.sqls if "origem_lead = %s" in q]
    assert any("lower(trim(utm_source))" in q and "(sem detalhe)" in q and "GROUP BY 1, 2 ORDER BY 3 DESC" in q for q in sqls)
    assert any(lp._SITE in q for q in sqls)
    assert any(lp._ENTRADA_ORGANICO in q for q in sqls)


def test_entrada_do_organico_segue_a_ordem():
    e = lp._ENTRADA_ORGANICO
    pos = [e.index(x) for x in ("Indicação de consultor", "'Cruzeiro EAD'", "WhatsApp do site (sem campanha)", "'página: '", "'CRM: '", "(sem informação)")]
    assert pos == sorted(pos)


def test_campanha_traz_o_site_principal():
    rows = [(date(2026, 11, 2), "camp", "c", "m", "Cruzeiro EAD", 10, 1), (date(2026, 11, 2), "camp", "c", "m", "Eduit", 3, 0)]
    itens = lp._com_site(lp._agregar(rows, 1, HOJE_M), rows, 1, 4)
    assert (itens[0]["site"], itens[0]["sites"]) == ("Cruzeiro EAD", 2)


# ---------------------------------------------------------------- Investimento da Meta

_INV_ROWS = [
    # ad_id, ad_nome, conjunto, campanha, gasto, gasto_maduras, impressoes, cliques, conversas, leads_meta, sinc
    ("ad1", "Vídeo ADM", "S1", "C1", 300.0, 200.0, 10000, 200, 40, 5, datetime(2026, 12, 9, 10, tzinfo=BRT)),
    ("ad9", "Sem lead", "Conj Z", "Camp Z", 50.0, 50.0, 2000, 10, 0, 0, datetime(2026, 12, 9, 11, tzinfo=BRT)),
]


def test_midia_sem_tabela_da_meta_diz_que_nao_ha_investimento():
    inv = lp.midia(_Cur([]), HOJE_M)["meta"]["investimento"]
    assert inv["disponivel"] is False and "META_ADS_TOKEN" in inv["motivo"]


def test_midia_liga_o_gasto_ao_anuncio_conjunto_e_campanha():
    cur = _Cur([("to_regclass('meta_ads_insights')", [(True,)]), ("FROM meta_ads_insights WHERE dia BETWEEN", _INV_ROWS),
                ("origem_lead = 'meta'", _meta_rows())])
    meta = lp.midia(cur, HOJE_M)["meta"]
    camp = {i["chave"]: i for i in meta["por_campanha"]}
    x = camp["C1"]  # 18 leads maduros, 2 matrículas
    assert x["maduras"]["leads"] == 18 and x["maduras"]["matriculas"] == 2
    assert (x["investimento"]["gasto"], x["investimento"]["custo_lead"], x["investimento"]["custo_matricula"]) == (300.0, 16.67, 100.0)
    assert {i["chave"]: i for i in meta["por_conjunto"]}["S1"]["investimento"]["gasto"] == 300.0
    assert "investimento" not in {i["chave"]: i for i in meta["por_conjunto"]}["S2"]
    # gastou e não trouxe lead: aparece com zero leads
    z = camp["Camp Z"]
    assert z["sem_lead"] and z["maduras"]["leads"] == 0 and z["investimento"]["custo_lead"] is None
    anuncios = {i["chave"]: i for i in meta["por_anuncio"]}
    assert anuncios["ad9"]["nome"] == "Sem lead" and anuncios["ad1"]["nome"] == "Vídeo ADM"
    inv = meta["investimento"]
    assert inv["disponivel"] and inv["gasto"] == 350.0 and inv["gasto_maduras"] == 250.0 and inv["conversas"] == 40
    assert inv["leads_crm"] == 18 and inv["matriculas_maduras"] == 2
    assert (inv["custo_lead"], inv["custo_matricula"]) == (19.44, 125.0)
    assert inv["atualizado_em"].startswith("2026-12-09T11")


def test_hoje_traz_gasto_por_dia_e_o_card_do_dia():
    cur = _Cur([
        ("to_regclass('meta_ads_insights')", [(True,)]),
        ("FROM meta_ads_insights", [(date(2026, 10, 2), 100.0, 9, datetime(2026, 10, 3, 8, tzinfo=BRT)),
                                    (date(2026, 10, 3), 40.0, 3, datetime(2026, 10, 3, 9, tzinfo=BRT))]),
        ("origem_lead = 'meta' AND", [(date(2026, 10, 3), 8)]),
    ])
    r = lp.hoje(cur, datetime(2026, 10, 3, 9, 30, tzinfo=lp.BRT))
    assert [e["gasto_meta"] for e in r["evolucao"]] == [0, 100.0, 40.0]
    assert r["evolucao"][2]["leads_meta"] == 8
    inv = r["investimento_meta"]
    assert (inv["gasto"], inv["gasto_ontem"], inv["leads_meta"], inv["custo_lead"]) == (40.0, 100.0, 8, 5.0)


def test_hoje_sem_tabela_da_meta():
    r = lp.hoje(_Cur([]), datetime(2026, 10, 3, 9, 30, tzinfo=lp.BRT))
    assert r["investimento_meta"]["disponivel"] is False and "gasto_meta" not in r["evolucao"][0]
