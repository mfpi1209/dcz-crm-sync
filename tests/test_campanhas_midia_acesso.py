"""Acesso à página Campanhas (`campanhas_midia`) por login nomeado no código (10/12/2026)."""
import db


class _Cur:
    def __init__(self, log):
        self.log = log
        self.rowcount = 1

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.log.append((sql, params))


class _Conn:
    def __init__(self):
        self.log = []
        self.commits = 0
        self.closed = False

    def cursor(self):
        return _Cur(self.log)

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


def test_mikami_esta_na_lista():
    assert "mikami@eduit.com.br" in db.CAMPANHAS_MIDIA_ALLOWLIST


def test_concede_por_username_ou_email_sem_revogar(monkeypatch):
    conn = _Conn()
    monkeypatch.setattr(db, "get_conn", lambda: conn)
    db._ensure_campanhas_midia_page()
    assert conn.commits == 1 and conn.closed
    sqls = " ".join(s for s, _ in conn.log)
    assert "INSERT INTO user_permissions" in sqls
    assert "'campanhas_midia'" in sqls
    assert "email_cruzeiro" in sqls and "username" in sqls
    assert "ON CONFLICT" in sqls
    assert "DELETE" not in sqls.upper()
    assert any(p and "mikami@eduit.com.br" in p[0] for _, p in conn.log)


def test_falha_no_banco_nao_derruba_o_boot(monkeypatch):
    def quebra():
        raise RuntimeError("sem banco")
    monkeypatch.setattr(db, "get_conn", quebra)
    db._ensure_campanhas_midia_page()


def test_roda_no_boot():
    src = open("app.py", encoding="utf-8").read()
    assert "_ensure_campanhas_midia_page()" in src
