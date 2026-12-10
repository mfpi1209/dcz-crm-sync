"""Contato coletado sem rastro é relido: o n8n grava campanha/gclid depois de criar o lead (10/12/2026)."""
from services import bwipo_campanhas as bc


class _Cur:
    def __init__(self):
        self.sql = ""
        self.params = None

    def execute(self, sql, params=None):
        self.sql, self.params = sql, params

    def fetchall(self):
        return []


def test_pendentes_reler_contato_sem_rastro_recente():
    cur = _Cur()
    bc._pendentes(cur, 10)
    sql = " ".join(cur.sql.split())
    assert "COALESCE(a.utm_source, a.utm_campaign, a.gclid, a.fbclid, a.ctwa_clid, a.ad_source_id) IS NULL" in sql
    assert f"a.fetched_at < NOW() - INTERVAL '{bc.RELER_SEM_RASTRO_MIN} minutes'" in sql
    assert f"max(d.created_at) > NOW() - INTERVAL '{bc.JANELA_RASTRO_HORAS} hours'" in sql
    assert cur.params.count(bc._MAX_TENTATIVAS) == 3
