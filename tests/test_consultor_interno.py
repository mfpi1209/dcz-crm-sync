"""10/12: consultor interno = consultor que só existe no Bwipo (sem conta no Kommo).

Ganha um número a partir de 900.000.000, ligado ao usuário do Bwipo em
bwipo_kommo_user_depara (match_type 'interno'). Quem já tem Kommo ID não muda.
"""
import pytest

from services import consultor_interno as ci


class _Banco:
    """Postgres de mentira só com o que o serviço usa."""

    def __init__(self, bwipo=None, depara=None, internos=None, tem_tabela=True):
        self.bwipo = dict(bwipo or {})          # id -> (name, email)
        self.depara = dict(depara or {})        # bwipo_user_id -> (kommo_user_id, match_type, kommo_name)
        self.internos = dict(internos or {})    # id -> (bwipo_user_id, nome, email)
        self.tem_tabela = tem_tabela
        self.sqls = []


class _Cur:
    def __init__(self, b: _Banco):
        self.b = b
        self._res = []

    def execute(self, sql, params=()):
        b = self.b
        s = " ".join(sql.split())
        b.sqls.append(s)
        self._res = []
        if s.startswith("CREATE TABLE IF NOT EXISTS consultor_interno"):
            b.tem_tabela = True
        elif s.startswith("SELECT to_regclass"):
            self._res = [("consultor_interno" if b.tem_tabela else None,)]
        elif s.startswith("LOCK TABLE"):
            pass
        elif "FROM consultor_interno WHERE bwipo_user_id" in s:
            self._res = [(i, v[1]) for i, v in b.internos.items() if v[0] == params[0]]
        elif s.startswith("SELECT name, email FROM bwipo_users WHERE id"):
            self._res = [b.bwipo[params[0]]] if params[0] in b.bwipo else []
        elif s.startswith("SELECT kommo_user_id, match_type FROM bwipo_kommo_user_depara"):
            d = b.depara.get(params[0])
            self._res = [(d[0], d[1])] if d else []
        elif s.startswith("SELECT COALESCE(MAX(id)"):
            self._res = [((max(b.internos) if b.internos else params[0]) + 1,)]
        elif s.startswith("INSERT INTO consultor_interno"):
            i, bid, nome, email, _por = params
            b.internos[i] = (bid, nome, email)
        elif s.startswith("INSERT INTO bwipo_kommo_user_depara"):
            bid, kid, _email, _bn, kn = params
            b.depara[bid] = (kid, "interno", kn)
        elif s.startswith("SELECT id, nome, email, bwipo_user_id FROM consultor_interno"):
            self._res = sorted(((i, v[1], v[2], v[0]) for i, v in b.internos.items()), key=lambda r: r[1])
        elif s.startswith("SELECT id, nome FROM consultor_interno WHERE id = ANY"):
            self._res = [(i, v[1]) for i, v in b.internos.items() if i in params[0]]
        else:
            raise AssertionError(f"SQL inesperado: {s}")

    def fetchone(self):
        return self._res[0] if self._res else None

    def fetchall(self):
        return list(self._res)


def test_primeiro_interno_recebe_900000000_e_fica_ligado_ao_bwipo():
    b = _Banco(bwipo={"bw1": ("Thalyta Ruf", "Thalyta@X.com ")})
    r = ci.criar(_Cur(b), "bw1", por="admin")
    assert r == {"id": 900_000_000, "nome": "Thalyta Ruf", "novo": True}
    assert b.internos[900_000_000] == ("bw1", "Thalyta Ruf", "thalyta@x.com")
    assert b.depara["bw1"] == (900_000_000, "interno", "Thalyta Ruf")


def test_numeros_seguem_em_sequencia():
    b = _Banco(bwipo={"bw1": ("A", ""), "bw2": ("B", "")})
    cur = _Cur(b)
    assert ci.criar(cur, "bw1")["id"] == 900_000_000
    assert ci.criar(cur, "bw2")["id"] == 900_000_001


def test_criar_de_novo_devolve_o_mesmo_numero():
    b = _Banco(bwipo={"bw1": ("A", "")}, internos={900_000_000: ("bw1", "A", "")})
    r = ci.criar(_Cur(b), "bw1")
    assert r == {"id": 900_000_000, "nome": "A", "novo": False}
    assert not any(s.startswith("INSERT") for s in b.sqls)


def test_usuario_bwipo_ja_ligado_a_consultor_do_kommo_nao_vira_interno():
    b = _Banco(bwipo={"bw1": ("Rahi Costa", "")}, depara={"bw1": (15352480, "email", "Rahi")})
    with pytest.raises(ci.ConsultorInternoErro, match="15352480"):
        ci.criar(_Cur(b), "bw1")
    assert b.internos == {}
    assert b.depara["bw1"][0] == 15352480


def test_usuario_fora_do_espelho_do_bwipo():
    with pytest.raises(ci.ConsultorInternoErro, match="espelho"):
        ci.criar(_Cur(_Banco()), "nao-existe")


def test_sem_bwipo_user_id():
    with pytest.raises(ci.ConsultorInternoErro):
        ci.criar(_Cur(_Banco()), "  ")


def test_eh_interno_pela_faixa():
    assert ci.eh_interno(900_000_000)
    assert ci.eh_interno("900000123")
    assert not ci.eh_interno(15352480)
    assert not ci.eh_interno(None)
    assert not ci.eh_interno("bw:Fulana")


def test_listar_e_nomes():
    b = _Banco(internos={900_000_001: ("bw2", "Bruna", "b@x"), 900_000_000: ("bw1", "Ana", "a@x")})
    cur = _Cur(b)
    assert [x["nome"] for x in ci.listar(cur)] == ["Ana", "Bruna"]
    assert ci.listar(cur)[0] == {"id": 900_000_000, "nome": "Ana", "email": "a@x", "bwipo_user_id": "bw1"}
    assert ci.nomes(cur, [900_000_001, 15352480]) == {900_000_001: "Bruna"}


def test_nomes_sem_interno_na_lista_nao_consulta_o_banco():
    b = _Banco()
    assert ci.nomes(_Cur(b), [15352480, 8261837]) == {}
    assert b.sqls == []


def test_sem_a_tabela_listar_e_nomes_voltam_vazios_sem_erro():
    b = _Banco(tem_tabela=False)
    cur = _Cur(b)
    assert ci.listar(cur) == []
    assert ci.nomes(cur, [900_000_000]) == {}
    assert all(s.startswith("SELECT to_regclass") for s in b.sqls)


# ── Ligações no painel ────────────────────────────────────────────────────────

import flask  # noqa: E402

from routes import bwipo_sync as bs  # noqa: E402


class _Fake:
    """Conexão de mentira: devolve linhas pelo primeiro trecho de SQL que casar."""

    def __init__(self, respostas=None):
        self.respostas = respostas or {}
        self.sqls = []
        self.commits = 0

    def cursor(self, *a, **k):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=()):
        s = " ".join(sql.split())
        self.sqls.append((s, params))
        self._res = next((v for k, v in self.respostas.items() if k in s), [])

    def fetchall(self):
        return list(self._res)

    def fetchone(self):
        return self._res[0] if self._res else None

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass

    def close(self):
        pass


def _cliente(role="admin"):
    app = flask.Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(bs.bwipo_bp)
    cli = app.test_client()
    with cli.session_transaction() as s:
        s["role"] = role
        s["username"] = "william"
    return cli


def test_rota_criar_interno_so_admin(monkeypatch):
    monkeypatch.setattr(bs, "get_conn", lambda: (_ for _ in ()).throw(AssertionError("não devia abrir o banco")))
    r = _cliente("viewer").post("/api/bwipo/painel/consultor-interno", json={"bwipo_user_id": "bw1"})
    assert r.status_code == 403


def test_rota_criar_interno_grava_e_remonta_a_base(monkeypatch):
    conn = _Fake()
    chamadas = {}
    monkeypatch.setattr(bs, "get_conn", lambda: conn)
    monkeypatch.setattr(ci, "criar", lambda cur, bid, por=None: chamadas.update(bid=bid, por=por) or {"id": 900_000_000, "nome": "Thalyta", "novo": True})
    monkeypatch.setattr(bs, "schedule_painel_base_rebuild", lambda: chamadas.update(rebuild=True))
    r = _cliente().post("/api/bwipo/painel/consultor-interno", json={"bwipo_user_id": "bw1"})
    assert r.status_code == 200
    assert r.get_json() == {"ok": True, "id": 900_000_000, "nome": "Thalyta", "novo": True}
    assert chamadas == {"bid": "bw1", "por": "william", "rebuild": True}
    assert conn.commits == 1


def test_rota_criar_interno_recusa_com_a_mensagem(monkeypatch):
    conn = _Fake()
    monkeypatch.setattr(bs, "get_conn", lambda: conn)

    def recusa(cur, bid, por=None):
        raise ci.ConsultorInternoErro("Usuário do Bwipo já está ligado ao consultor #15352480")

    monkeypatch.setattr(ci, "criar", recusa)
    monkeypatch.setattr(bs, "schedule_painel_base_rebuild", lambda: (_ for _ in ()).throw(AssertionError("sem rebuild")))
    r = _cliente().post("/api/bwipo/painel/consultor-interno", json={"bwipo_user_id": "bw1"})
    assert r.status_code == 400
    assert "15352480" in r.get_json()["error"]
    assert conn.commits == 0


def test_editar_consultores_lista_o_interno_junto_dos_do_kommo(monkeypatch):
    import routes.comercial_rgm as cr

    kommo = _Fake({"FROM users": [(15352480, "Rahi", "rahi@x")]})
    painel = _Fake({"FROM bwipo_users u": [
        ("bw1", "Thalyta Ruf", "t@x", 900_000_000, "interno", 53),
        ("bw2", "Rahi Costa", "rahi@x", 15352480, "email", 40),
        ("bw3", "Dayane", "d@x", None, None, 35),
    ]})
    monkeypatch.setattr(bs, "_pg_kommo", lambda: kommo)
    monkeypatch.setattr(bs, "get_conn", lambda: painel)
    monkeypatch.setattr(bs, "_tombamentos", lambda: {})
    monkeypatch.setattr(cr, "_load_consultor_ajustes", lambda: {})
    monkeypatch.setattr(cr, "_admin_sistema_uid", lambda: 8261837)
    monkeypatch.setattr(ci, "listar", lambda cur: [{"id": 900_000_000, "nome": "Thalyta Ruf", "email": "t@x", "bwipo_user_id": "bw1"}])
    d = _cliente().get("/api/bwipo/painel/consultores").get_json()
    por_id = {c["id"]: c for c in d["consultores"]}
    assert por_id[15352480]["interno"] is False
    assert por_id[900_000_000]["interno"] is True
    assert por_id[900_000_000]["name"] == "Thalyta Ruf"
    assert [b["id"] for b in por_id[900_000_000]["bwipo"]] == ["bw1"]
    assert [b["id"] for b in d["bwipo_sem_depara"]] == ["bw3"]


def test_sync_de_agentes_nao_sobrescreve_o_interno(monkeypatch):
    kommo = _Fake({"FROM users": [(15352480, "Thalyta Ruf", "t@x")]})
    painel = _Fake({"FROM bwipo_users": [("bw1", "Thalyta Ruf", "t@x")]})
    monkeypatch.setattr(bs, "_pg_kommo", lambda: kommo)
    monkeypatch.setattr(bs, "_set_meta", lambda *a, **k: None)
    monkeypatch.setattr(bs, "_task_log", lambda *a, **k: None)
    bs._rebuild_user_depara(painel, {})
    ins = [s for s, _p in painel.sqls if s.startswith("INSERT INTO bwipo_kommo_user_depara")]
    assert ins and "IN ('manual', 'interno')" in ins[0]
    assert "= 'manual'" not in ins[0]


def test_nomes_do_kommo_resolvem_o_interno_sem_chamar_a_api(monkeypatch):
    import routes.comercial_rgm as cr

    monkeypatch.setattr(cr, "_pg_kommo", lambda: _Fake({"FROM users": [(15352480, "Rahi")]}))
    monkeypatch.setattr(cr, "_pg", lambda: _Fake())
    monkeypatch.setattr(ci, "nomes", lambda cur, ids: {900_000_000: "Thalyta Ruf"} if 900_000_000 in ids else {})
    monkeypatch.setattr(cr.requests, "get", lambda *a, **k: (_ for _ in ()).throw(AssertionError("não devia chamar o Kommo")))
    assert cr._fetch_kommo_user_names([15352480, 900_000_000]) == {15352480: "Rahi", 900_000_000: "Thalyta Ruf"}


def _mp_app():
    from routes import minha_performance as mp

    app = flask.Flask(__name__)
    app.secret_key = "t"
    app.register_blueprint(mp.minha_performance_bp)
    return app.test_client()


def test_agentes_da_premiacao_e_minha_performance_incluem_o_interno(monkeypatch):
    from routes import minha_performance as mp

    monkeypatch.setattr(mp, "_can_manage_premiacao", lambda: True)
    monkeypatch.setattr(mp, "_get_suporte_kommo_uids", lambda: [])
    monkeypatch.setattr(mp, "_pg_kommo", lambda: _Fake({"FROM users u": [(15352480, "Rahi"), (12158628, "Hugo")]}))
    monkeypatch.setattr(mp, "_pg", lambda: _Fake())
    monkeypatch.setattr(ci, "listar", lambda cur: [{"id": 900_000_000, "nome": "Thalyta Ruf", "email": "", "bwipo_user_id": "bw1"}])
    d = _mp_app().get("/api/minha-performance/agentes").get_json()
    assert [(a["kommo_uid"], a["name"]) for a in d["agentes"]] == [
        (12158628, "Hugo"), (15352480, "Rahi"), (900_000_000, "Thalyta Ruf")]


def test_nome_exibido_do_interno_sem_login(monkeypatch):
    from routes import minha_performance as mp

    monkeypatch.setattr(mp, "_pg", lambda: _Fake())  # app_users sem login para esse número
    monkeypatch.setattr(mp, "_pg_kommo", lambda: (_ for _ in ()).throw(AssertionError("interno não está no Kommo")))
    monkeypatch.setattr(ci, "nomes", lambda cur, ids: {900_000_000: "Thalyta Ruf"})
    assert mp._kommo_user_display_name(900_000_000) == "Thalyta Ruf"
