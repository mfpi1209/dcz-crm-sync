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
    monkeypatch.setattr(lm, "ultimo_sync", lambda cur: None)
    monkeypatch.setattr(lm, "ler_fonte", lambda cur, desde: [_fonte(number=101), _fonte(number=102, id="d2")])
    monkeypatch.setattr(lm, "ler_existentes", lambda cur, numeros: {})
    monkeypatch.setattr(lm, "enriquecer_google_ads", lambda cur, rgms: {})
    monkeypatch.setattr(lm, "gravar", lambda cur, linhas: gravado.extend(linhas))
    r = lm.sincronizar()
    assert sorted(l["numero_negocio"] for l in gravado) == [101, 102]
    assert r == {"lidos": 2, "gravados": 2, "cancelados": 0}


def test_ler_fonte_sql_filtra_principal_corte_e_desde():
    class Cur:
        description = [("number",)]

        def execute(self, sql, params=None):
            self.sql, self.params = sql, params

        def fetchall(self):
            return []

    c = Cur()
    desde = datetime(2026, 12, 5, tzinfo=timezone.utc)
    assert lm.ler_fonte(c, desde) == []
    assert "bwipo_contact_ads" in c.sql and "bwipo_painel_base" in c.sql
    assert "principal" in c.sql.lower()
    assert desde in c.params
    c2 = Cur()
    lm.ler_fonte(c2, None)
    assert desde not in c2.params
