"""Job que copia os negócios do Bwipo (dcz_sync) para leads_midia (google_ads)."""

from datetime import datetime, timezone

from services import leads_midia as lm

T0 = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
T1 = datetime(2026, 12, 3, 15, 0, tzinfo=timezone.utc)


def _fonte(**kw):
    base = {
        "number": 101, "id": "d1", "contact_id": "c1", "phone_norm": "5511999990000",
        "curso": "Administração", "polo": "SP", "origem": None, "status": "OPEN",
        "pipeline_name": "Pipeline Principal", "stage_name": "Novo", "owner_id": "9",
        "owner_name": "Ana", "lost_reason": None, "rgm_norm": None,
        "created_at": T0, "closed_at": None, "is_deleted": False,
        "matricula_data": None, "matricula_situacao": None, "coletado": True,
        "utm_source": None, "utm_medium": None, "utm_campaign": None, "utm_content": None,
        "utm_term": None, "gclid": None, "ctwa_clid": None, "ad_source_id": None,
        "ad_campaign_name": None, "ad_adset_name": None, "ad_name": None,
        "ad_source_type": None, "fbclid": None,
    }
    base.update(kw)
    return base


def test_montar_linha_excluido_vira_cancelado():
    l = lm.montar_linha(_fonte(is_deleted=True), None, None)
    assert l["cancelado"] is True
    assert l["cancelado_motivo"] == "negocio_excluido_no_bwipo"
    assert l["cancelado_em"] is not None


def test_montar_linha_nao_cancelado_por_padrao():
    l = lm.montar_linha(_fonte(), None, None)
    assert l["cancelado"] is False
    assert l["cancelado_motivo"] is None


def test_montar_linha_won_preenche_ganho_em():
    l = lm.montar_linha(_fonte(status="won", closed_at=T1), None, None)
    assert l["status"] == "WON"
    assert l["ganho_em"] == T1
    assert l["perdido_em"] is None


def test_montar_linha_lost_preenche_perdido_em_e_motivo():
    l = lm.montar_linha(_fonte(status="LOST", closed_at=T1, lost_reason="Sem interesse"), None, None)
    assert l["perdido_em"] == T1
    assert l["ganho_em"] is None
    assert l["motivo_perda"] == "Sem interesse"


def test_montar_linha_preserva_origem_existente():
    existente = {"utm_campaign": "a", "origem_lead": "google", "gclid": "g1"}
    l = lm.montar_linha(_fonte(utm_campaign="b", gclid="g1"), existente, None)
    assert l["utm_campaign"] == "a"
    assert l["utm_campaign_2"] == "b"
    assert l["origem_lead"] == "google"
    assert l["segundo_toque_em"] is not None


def test_montar_linha_nao_inventa_primeiro_contato():
    l = lm.montar_linha(_fonte(), None, None)
    assert l.get("primeiro_contato_em") is None
    assert l.get("atendimento_em") is None


def test_montar_linha_mapeia_campos_do_meta():
    l = lm.montar_linha(
        _fonte(ctwa_clid="A1", ad_source_id="123", ad_campaign_name="C", ad_adset_name="S", ad_name="N"),
        None, None,
    )
    assert (l["meta_ad_id"], l["ad_campanha_nome"], l["ad_conjunto_nome"], l["ad_nome"]) == ("123", "C", "S", "N")
    assert l["origem_lead"] == "meta"


def test_montar_linha_contato_ainda_nao_coletado_fica_pendente_e_depois_classifica():
    pend = lm.montar_linha(_fonte(coletado=False), None, None)
    assert pend["origem_lead"] == "pendente"
    depois = lm.montar_linha(_fonte(gclid="g9"), {"origem_lead": "pendente"}, None)
    assert depois["origem_lead"] == "google"


def test_montar_linha_usa_enriquecimento_do_google_ads_e_modalidade():
    extra = {"gbraid": "gb", "wbraid": None, "fbc": "fb", "ref": "site1", "nivel": "grad"}
    l = lm.montar_linha(_fonte(rgm_norm="50752405"), None, extra)
    assert (l["gbraid"], l["fbc"], l["ref"], l["modalidade"]) == ("gb", "fb", "site1", "grad")


def test_montar_linha_cancelado_e_pegajoso():
    l = lm.montar_linha(_fonte(), {"cancelado": True, "cancelado_motivo": "duplicado"}, None)
    assert l["cancelado"] is True
    assert l["cancelado_motivo"] == "duplicado"


class _Conn:
    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def close(self):
        pass

    def commit(self):
        pass


def test_sincronizar_dois_negocios_do_mesmo_contato_geram_duas_linhas(monkeypatch):
    gravado = []
    monkeypatch.setattr(lm, "get_conn", lambda: _Conn())
    monkeypatch.setattr(lm, "get_google_ads_conn", lambda: _Conn())
    monkeypatch.setattr(lm, "ensure_schema", lambda conn: None)
    monkeypatch.setattr(lm, "ler_fonte", lambda cur: [_fonte(number=101), _fonte(number=102, id="d2")])
    monkeypatch.setattr(lm, "ler_existentes", lambda cur, numeros: {})
    monkeypatch.setattr(lm, "enriquecer_google_ads", lambda cur, rgms: {})
    monkeypatch.setattr(lm, "gravar", lambda cur, linhas: gravado.extend(linhas))
    r = lm.sincronizar()
    assert sorted(l["numero_negocio"] for l in gravado) == [101, 102]
    assert r == {"lidos": 2, "gravados": 2, "cancelados": 0}


def test_ler_fonte_sql_filtra_principal_e_corte_e_le_todos_os_negocios():
    class Cur:
        description = [("number",)]

        def execute(self, sql, params=None):
            self.sql, self.params = sql, params

        def fetchall(self):
            return []

    c = Cur()
    assert lm.ler_fonte(c) == []
    assert "bwipo_contact_ads" in c.sql and "bwipo_painel_base" in c.sql
    assert "principal" in c.sql.lower()
    # reativação move o negócio para outra fila: a SQL lê todos os pipelines e marca o Principal
    assert "AS principal" in c.sql
    assert "WHERE " + "(position('principal'" not in " ".join(c.sql.split())
    # sem filtro incremental: exclusão, matrícula do SIAA e origem coletada depois não mudam bwipo_deals.synced_at
    assert "synced_at" not in c.sql


def test_sincronizar_nao_regrava_linha_que_nao_mudou(monkeypatch):
    gravado = []
    fonte = _fonte(number=101)
    igual = lm.montar_linha(fonte, None, None)
    monkeypatch.setattr(lm, "get_conn", lambda: _Conn())
    monkeypatch.setattr(lm, "get_google_ads_conn", lambda: _Conn())
    monkeypatch.setattr(lm, "ensure_schema", lambda conn: None)
    monkeypatch.setattr(lm, "ler_fonte", lambda cur: [fonte, _fonte(number=102, id="d2")])
    monkeypatch.setattr(lm, "ler_existentes", lambda cur, numeros: {101: dict(igual)})
    monkeypatch.setattr(lm, "enriquecer_google_ads", lambda cur, rgms: {})
    monkeypatch.setattr(lm, "gravar", lambda cur, linhas: gravado.extend(linhas))
    r = lm.sincronizar()
    assert [l["numero_negocio"] for l in gravado] == [102]
    assert r["lidos"] == 2 and r["gravados"] == 1


def test_sincronizar_deduplica_numero_repetido(monkeypatch):
    gravado = []
    monkeypatch.setattr(lm, "get_conn", lambda: _Conn())
    monkeypatch.setattr(lm, "get_google_ads_conn", lambda: _Conn())
    monkeypatch.setattr(lm, "ensure_schema", lambda conn: None)
    monkeypatch.setattr(lm, "ler_fonte", lambda cur: [_fonte(number=101, id="a"), _fonte(number=101, id="b")])
    monkeypatch.setattr(lm, "ler_existentes", lambda cur, numeros: {})
    monkeypatch.setattr(lm, "enriquecer_google_ads", lambda cur, rgms: {})
    monkeypatch.setattr(lm, "gravar", lambda cur, linhas: gravado.extend(linhas))
    lm.sincronizar()
    assert [l["deal_id"] for l in gravado] == ["b"]  # duas linhas com a mesma chave quebrariam o ON CONFLICT


def test_negocio_restaurado_no_bwipo_deixa_de_ser_cancelado():
    existente = {"cancelado": True, "cancelado_motivo": "negocio_excluido_no_bwipo"}
    l = lm.montar_linha(_fonte(is_deleted=False), existente, None)
    assert l["cancelado"] is False
    assert l["cancelado_motivo"] is None


def test_cancelamento_manual_continua_pegajoso_mesmo_com_negocio_vivo():
    l = lm.montar_linha(_fonte(), {"cancelado": True, "cancelado_motivo": "duplicado"}, None)
    assert l["cancelado"] is True


def test_gravar_deixa_o_banco_descancelar_so_o_que_foi_excluido_no_bwipo(monkeypatch):
    capturado = {}
    monkeypatch.setattr(lm, "execute_values", lambda cur, sql, valores, page_size=0: capturado.update(sql=sql))
    lm.gravar(object(), [lm.montar_linha(_fonte(), None, None)])
    assert "leads_midia.cancelado_motivo = 'negocio_excluido_no_bwipo'" in capturado["sql"]


# ---------------------------------------------------------------- Último toque (10/12/2026)


def test_ultimo_toque_novo_lead_igual_a_origem():
    l = lm.montar_linha(_fonte(gclid="g1"), None, None)
    assert l["origem_lead"] == "google"
    assert l["origem_ultima"] == "google"
    assert l["canais_vistos"] == "google"


def test_ultimo_toque_muda_e_a_primeira_origem_fica():
    existente = {"origem_lead": "google", "gclid": "g1", "origem_ultima": "google", "canais_vistos": "google"}
    l = lm.montar_linha(_fonte(gclid="g1", ctwa_clid="w1"), existente, None)
    assert l["origem_lead"] == "google"
    assert l["origem_ultima"] == "meta"
    assert l["canais_vistos"] == "google>meta"
    assert l["ultimo_toque_em"] is not None


def test_ultimo_toque_repetido_nao_duplica_o_canal():
    existente = {"origem_lead": "google", "origem_ultima": "meta", "canais_vistos": "google>meta", "ultimo_toque_em": T1}
    l = lm.montar_linha(_fonte(ctwa_clid="w1"), existente, None)
    assert l["canais_vistos"] == "google>meta"
    assert l["ultimo_toque_em"] == T1


def test_ultimo_toque_congela_depois_da_matricula():
    existente = {"origem_lead": "google", "origem_ultima": "meta", "canais_vistos": "google>meta",
                 "ultimo_toque_em": T1, "matricula_em": T1.date()}
    l = lm.montar_linha(_fonte(gclid="g9", matricula_data=T1.date()), existente, None)
    assert l["origem_ultima"] == "meta"
    assert l["canais_vistos"] == "google>meta"


def test_ultimo_toque_ignora_contato_nao_coletado():
    l = lm.montar_linha(_fonte(coletado=False), None, None)
    assert l["origem_lead"] == "pendente"
    assert l["origem_ultima"] == "pendente"
    assert not l["canais_vistos"]


def test_colunas_de_ultimo_toque_existem_na_tabela():
    for c in ("origem_ultima TEXT", "ultimo_toque_em TIMESTAMPTZ", "canais_vistos TEXT"):
        assert f"ADD COLUMN IF NOT EXISTS {c}" in lm.DDL
    assert {"origem_ultima", "ultimo_toque_em", "canais_vistos"} <= set(lm._COLS_GRAVAR)


# ---------------------------------------------------------------- Rastro que chega depois (10/12/2026)


def _agora_menos(horas):
    from datetime import timedelta
    return datetime.now(timezone.utc) - timedelta(hours=horas)


def test_organico_sem_rastro_vira_campanha_se_o_rastro_chega_na_janela():
    existente = {"origem_lead": "organico", "origem_ultima": "organico", "canais_vistos": "organico"}
    l = lm.montar_linha(_fonte(created_at=_agora_menos(1), gclid="g1"), existente, None)
    assert l["origem_lead"] == "google"
    assert l["gclid"] == "g1"
    assert l["canais_vistos"] == "google"
    assert l["origem_ultima"] == "google"


def test_organico_antigo_continua_organico_e_o_canal_novo_vai_para_o_ultimo_toque():
    existente = {"origem_lead": "organico", "origem_ultima": "organico", "canais_vistos": "organico"}
    l = lm.montar_linha(_fonte(created_at=_agora_menos(72), gclid="g1"), existente, None)
    assert l["origem_lead"] == "organico"
    assert l["origem_ultima"] == "google"
    assert l["canais_vistos"] == "organico>google"


def test_origem_de_campanha_nunca_e_trocada_mesmo_na_janela():
    existente = {"origem_lead": "meta", "ctwa_clid": "w1", "origem_ultima": "meta", "canais_vistos": "meta"}
    l = lm.montar_linha(_fonte(created_at=_agora_menos(1), ctwa_clid="w1", gclid="g1"), existente, None)
    assert l["origem_lead"] == "meta"


def test_gravar_deixa_trocar_organico():
    sql = []

    class C:
        def execute(self, s, p=None):
            sql.append(s)

        def mogrify(self, s, p=None):
            return b"(1)"

    import psycopg2.extras as ex
    orig = ex.execute_values
    try:
        ex.execute_values = lambda cur, s, rows, page_size=100: sql.append(s)
        lm.execute_values = ex.execute_values
        lm.gravar(C(), [{"numero_negocio": 1}])
    finally:
        ex.execute_values = orig
        lm.execute_values = orig
    assert "leads_midia.origem_lead IN ('pendente', 'organico')" in sql[0]
    # SIAA só vira canal pago (rastro chegou depois), nunca orgânico
    assert "leads_midia.origem_lead = 'siaa' AND EXCLUDED.origem_lead IN ('google', 'meta', 'outras')" in sql[0]



# ---------------------------------------------------------------- Negócio reativado em outra fila (10/12/2026)


def _sync(monkeypatch, fontes, existentes):
    gravado = []
    monkeypatch.setattr(lm, "get_conn", lambda: _Conn())
    monkeypatch.setattr(lm, "get_google_ads_conn", lambda: _Conn())
    monkeypatch.setattr(lm, "ensure_schema", lambda conn: None)
    monkeypatch.setattr(lm, "ler_fonte", lambda cur: fontes)
    monkeypatch.setattr(lm, "ler_existentes", lambda cur, numeros: {n: e for n, e in existentes.items() if n in numeros})
    monkeypatch.setattr(lm, "enriquecer_google_ads", lambda cur, rgms: {})
    monkeypatch.setattr(lm, "gravar", lambda cur, linhas: gravado.extend(linhas))
    return lm.sincronizar(), gravado


def test_negocio_que_saiu_do_principal_continua_sendo_atualizado(monkeypatch):
    antes = lm.montar_linha(_fonte(number=101), None, None)
    movido = _fonte(number=101, principal=False, pipeline_name="Ativações", rgm_norm="12345678", matricula_data=T1.date())
    r, gravado = _sync(monkeypatch, [movido], {101: antes})
    assert [l["numero_negocio"] for l in gravado] == [101]
    assert gravado[0]["matricula_em"] == T1.date() and gravado[0]["funil"] == "Ativações"


def test_negocio_que_nasceu_fora_do_principal_nao_entra(monkeypatch):
    r, gravado = _sync(monkeypatch, [_fonte(number=202, principal=False, pipeline_name="Ativações")], {})
    assert gravado == [] and r["lidos"] == 0
