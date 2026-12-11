"""Investimento da Meta: cópia da Marketing API para meta_ads_insights."""

from datetime import date

from services import meta_ads as m

_API = {
    "date_start": "2026-12-01", "ad_id": "120", "ad_name": "Vídeo ADM", "adset_id": "121", "adset_name": "Conj A",
    "campaign_id": "122", "campaign_name": "Camp X", "spend": "10.456", "impressions": "1000", "reach": "800",
    "clicks": "30", "actions": [
        {"action_type": m.ACAO_CONVERSA, "value": "7"}, {"action_type": "lead", "value": "2"},
        {"action_type": "link_click", "value": "25"}, {"action_type": "post_engagement", "value": "99"},
    ],
}


def test_montar_guarda_gasto_e_as_acoes_que_importam():
    l = m.montar(_API, "act_1")
    assert l["dia"] == "2026-12-01" and l["ad_id"] == "120" and l["conta"] == "act_1"
    assert l["gasto"] == 10.46 and l["impressoes"] == 1000 and l["cliques"] == 30
    assert (l["conversas"], l["leads_meta"], l["cliques_link"]) == (7, 2, 25)
    assert l["campanha_nome"] == "Camp X" and l["conjunto_nome"] == "Conj A"


def test_montar_sem_acoes_e_sem_ad_id():
    assert m.montar({**_API, "actions": None}, "a")["conversas"] == 0
    assert m.montar({**_API, "ad_id": None}, "a") is None


def test_blocos_cobrem_o_intervalo_sem_buraco():
    b = m.blocos(date(2026, 10, 1), date(2026, 12, 11))
    assert b[0] == (date(2026, 10, 1), date(2026, 10, 31)) and b[-1][1] == date(2026, 12, 11)
    assert all((y[0] - x[1]).days == 1 for x, y in zip(b, b[1:]))
    assert m.blocos(date(2026, 12, 11), date(2026, 12, 11)) == [(date(2026, 12, 11), date(2026, 12, 11))]


def test_contas_aceita_lista_e_poe_prefixo(monkeypatch):
    monkeypatch.setenv("META_AD_ACCOUNT_ID", "123, act_456")
    assert m.contas() == ["act_123", "act_456"]
    monkeypatch.delenv("META_AD_ACCOUNT_ID")
    assert m.contas() == [m.CONTA_PADRAO]


def test_sem_token_nao_sincroniza_nem_agenda(monkeypatch):
    monkeypatch.delenv("META_ADS_TOKEN", raising=False)
    assert m.sincronizar()["ok"] is False

    class _Sched:
        jobs = []

        def add_job(self, *a, **k):
            self.jobs.append(k)

    s = _Sched()
    m.register_meta_ads_job(s)
    assert s.jobs == []


class _Cur:
    def __init__(self, ultimo):
        self.ultimo, self.sqls, self._r = ultimo, [], None

    def execute(self, sql, params=None):
        self.sqls.append(sql)
        self._r = (self.ultimo,) if "max(dia)" in sql else None

    def fetchone(self):
        return self._r

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _Conn:
    def __init__(self, ultimo):
        self.cur = _Cur(ultimo)
        self.commits = 0

    def cursor(self):
        return self.cur

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass

    def close(self):
        pass


def _rodar(monkeypatch, ultimo):
    monkeypatch.setenv("META_ADS_TOKEN", "x")
    monkeypatch.setenv("META_AD_ACCOUNT_ID", "act_1")
    conn = _Conn(ultimo)
    monkeypatch.setattr(m, "get_google_ads_conn", lambda: conn)
    gravadas = []
    monkeypatch.setattr(m, "gravar", lambda cur, linhas: gravadas.extend(linhas) or len(linhas))
    chamadas = []

    def busca(conta, a, b):
        chamadas.append((a, b))
        return [_API]

    r = m.sincronizar(date(2026, 12, 11), busca)
    return r, chamadas, gravadas


def test_sem_nada_gravado_carrega_desde_01_10(monkeypatch):
    r, chamadas, gravadas = _rodar(monkeypatch, None)
    assert chamadas[0][0] == date(2026, 10, 1) and chamadas[-1][1] == date(2026, 12, 11)
    assert r == {"ok": True, "gravadas": len(chamadas)} and len(gravadas) == len(chamadas)


def test_depois_busca_do_ultimo_dia_gravado_ate_hoje(monkeypatch):
    _, chamadas, _ = _rodar(monkeypatch, date(2026, 12, 10))
    assert chamadas == [(date(2026, 12, 10), date(2026, 12, 11))]
