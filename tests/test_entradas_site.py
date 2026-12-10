"""Cópia do Supabase campanhas_google para google_ads.entradas_site."""

from services import entradas_site as es


def test_sem_repeticao_e_repetida():
    assert es.sem_repeticao("google_cruzeiroead,google_cruzeiroead") == "google_cruzeiroead"
    assert es.sem_repeticao("a, b,a") == "a,b"
    assert es.sem_repeticao("") is None
    assert es.repetida("adsforms,adsforms")
    assert not es.repetida("adsforms")
    assert not es.repetida("a,b")


def test_canal():
    assert es.classificar_canal("google_cruzeiroead", "pm_grad", "abc") == "google"
    assert es.classificar_canal(None, None, "abc") == "google"  # só gclid
    assert es.classificar_canal("ig", None, None) == "meta"
    assert es.classificar_canal("ads-meta-ig", None, None) == "meta"
    assert es.classificar_canal("chatgpt.com", None, None) == "outras"
    assert es.classificar_canal(None, None, None) == "organico"
    # orgânico só sem nenhum rastro: utm_medium/content/term sozinhos já são pago
    assert es.classificar_canal(None, None, None, True) == "outras"
    assert es.montar({"id": 1, "utm_term": "pedagogia ead"})["canal"] == "outras"
    assert es.montar({"id": 2})["canal"] == "organico"


def test_site_pela_origem_e_pelo_utm():
    assert es.classificar_site("form-cruzeiro", "google_eduit") == "Cruzeiro EAD"  # origem manda
    assert es.classificar_site("form-eduit", None) == "Eduit"
    assert es.classificar_site("form-eadeduit", None) == "ead.eduit"
    assert es.classificar_site("Lp Pos - Google BR", None) == "LP Pós"
    assert es.classificar_site(None, "google_cruzeiroead") == "Cruzeiro EAD"
    assert es.classificar_site(None, "google_eduit") == "Eduit"
    assert es.classificar_site(None, "chatgpt.com") == es.SEM_SITE
    assert es.classificar_site("form-novo", None) == "form-novo"


def test_montar_linha():
    l = es.montar({
        "id": 10, "data_criacao": "2026-12-09T10:00:00+00:00", "telefone": 11987654321,
        "origem": "", "utm_source": "google_cruzeiroead,google_cruzeiroead", "utm_medium": "adsforms,adsforms",
        "utm_campaign": "pm_grad,pm_grad", "gclid": "Cj0", "recadastro": None, "id_lead": None,
    })
    assert l["telefone_norm"] == "11987654321"
    assert l["canal"] == "google"
    assert l["site"] == "Cruzeiro EAD"
    assert l["utm_campaign"] == "pm_grad"
    assert l["utm_duplicada"] is True
    assert l["recadastro"] is False
    assert l["origem"] is None


def test_telefone_com_55_e_invalido():
    assert es._tel("5511987654321") == "11987654321"
    assert es._tel(1.1987654321e10) == "11987654321"
    assert es._tel("123") is None
    assert es._tel(None) is None


class _Cur:
    def __init__(self, log):
        self.log = log

    def execute(self, sql, params=None):
        self.log.append(sql)

    def fetchone(self):
        return (None,)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _Conn:
    def __init__(self):
        self.log = []

    def cursor(self):
        return _Cur(self.log)

    def commit(self):
        pass

    def close(self):
        pass


def test_sincronizar_pagina_ate_acabar(monkeypatch):
    conn = _Conn()
    gravadas = []
    monkeypatch.setattr(es, "get_google_ads_conn", lambda: conn)
    monkeypatch.setattr(es, "gravar", lambda cur, linhas: gravadas.extend(linhas) or len(linhas))
    monkeypatch.setattr(es, "PAGINA", 2)
    paginas = {None: [{"id": 1, "data_criacao": "2026-10-02T00:00:00Z"}, {"id": 2, "data_criacao": "2026-10-02T00:00:00Z"}],
               2: [{"id": 3, "data_criacao": "2026-10-03T00:00:00Z"}]}
    pedidos = []

    def buscar(depois_de):
        pedidos.append(depois_de)
        return paginas.get(depois_de, [])

    r = es.sincronizar(buscar)
    assert pedidos == [None, 2]  # primeira carga pela data, depois pelo id
    assert [g["id"] for g in gravadas] == [1, 2, 3]
    assert r == {"copiadas": 3, "ultimo_id": 3}
    assert "CREATE TABLE IF NOT EXISTS entradas_site" in conn.log[0]
