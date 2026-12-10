"""Tabela leads_midia (google_ads): regras de gravação e classificação de origem."""

from services.leads_midia import CHAVES_MIDIA, DDL, classificar_origem, merge_toque


def test_merge_toque_nao_sobrescreve_origem():
    r = merge_toque({"utm_campaign": "a", "gclid": "g1"}, {"utm_campaign": "b", "gclid": "g2"})
    assert r["utm_campaign_2"] == "b"
    assert r["gclid_2"] == "g2"
    assert "utm_campaign" not in r
    assert "gclid" not in r
    assert r["segundo_toque_em"] is True


def test_merge_toque_preenche_vazio():
    assert merge_toque({"utm_campaign": None}, {"utm_campaign": "b"}) == {"utm_campaign": "b"}


def test_merge_toque_igual_nao_gera_segundo_toque():
    assert merge_toque({"utm_campaign": "a", "gclid": "g"}, {"utm_campaign": "a", "gclid": "g"}) == {}


def test_merge_toque_novo_vazio_nao_apaga():
    assert merge_toque({"utm_campaign": "a"}, {"utm_campaign": None}) == {}


def test_merge_toque_sem_coluna_2_ignora_diferenca():
    # utm_term não tem coluna _2: diferente do existente, nada é gravado
    assert merge_toque({"utm_term": "x"}, {"utm_term": "y"}) == {}


def test_classificar_origem():
    assert classificar_origem({"ctwa_clid": "A"}, None) == "meta"
    assert classificar_origem({"gclid": "g"}, None) == "google"
    assert classificar_origem({}, "SIAA") == "siaa"
    assert classificar_origem({}, None) == "organico"
    assert classificar_origem({"utm_source": "newsletter"}, None) == "outras"
    # qualquer rastro é pago, inclusive no negócio do SIAA; referrer e nome do formulário não são rastro
    assert classificar_origem({"utm_medium": "cpc"}, None) == "outras"
    assert classificar_origem({"ad_campaign_name": "camp"}, None) == "outras"
    assert classificar_origem({"utm_source": "newsletter"}, "SIAA") == "outras"
    assert classificar_origem({"referrer": "https://x.com", "contact_source": "form-cruzeiro"}, None) == "organico"


def test_ddl_tem_chave_e_cancelado():
    assert "numero_negocio INTEGER PRIMARY KEY" in DDL
    assert "cancelado BOOLEAN NOT NULL DEFAULT FALSE" in DDL
    for c in CHAVES_MIDIA:
        assert c in DDL


def test_referrer_e_chave_de_origem_e_tem_coluna_na_tabela_existente():
    from services import leads_midia as lm
    assert "referrer" in lm.CHAVES_MIDIA
    assert "ADD COLUMN IF NOT EXISTS referrer TEXT" in lm.DDL


def test_origem_do_formulario_e_guardada():
    from services import leads_midia as lm
    assert "contact_source" in lm.CHAVES_MIDIA
    assert "ADD COLUMN IF NOT EXISTS contact_source TEXT" in lm.DDL
