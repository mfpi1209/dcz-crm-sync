"""Financeiro: cada rota exige a subpermissão certa no servidor (lido do código, sem banco)."""
import ast
import os
import re

ARQ = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "routes", "financeiro.py")


def _rotas():
    arv = ast.parse(open(ARQ, encoding="utf-8").read())
    consts = {"P_CONS": "financeiro_consultar", "P_IMP": "financeiro_importar", "P_CONC": "financeiro_conciliar",
              "P_REG": "financeiro_regras", "P_REP": "financeiro_reprocessar", "P_DASH": "financeiro_dashboards",
              "P_SIM": "financeiro_simulador"}
    todas = set(consts.values()) - {"financeiro_dashboards", "financeiro_simulador"}
    out = {}
    for f in arv.body:
        if not isinstance(f, ast.FunctionDef):
            continue
        rota, metodos, pags = None, ["GET"], None
        for d in f.decorator_list:
            if isinstance(d, ast.Call) and getattr(d.func, "attr", "") == "route":
                rota = d.args[0].value
                for kw in d.keywords:
                    if kw.arg == "methods":
                        metodos = [e.value for e in kw.value.elts]
            if isinstance(d, ast.Call) and getattr(d.func, "id", "") == "exige_pagina":
                pags = set()
                for a in d.args:
                    if isinstance(a, ast.Starred):
                        pags |= todas
                    else:
                        pags.add(consts[a.id])
            if isinstance(d, ast.Name) and d.id == "so_admin":
                pags = set()
        if rota:
            out[(rota, tuple(metodos))] = pags
    return out


def test_toda_rota_tem_permissao():
    rotas = _rotas()
    assert len(rotas) >= 30
    assert all(p is not None for p in rotas.values()), [r for r, p in rotas.items() if p is None]


# POST só por causa do tamanho do corpo: calculam e devolvem, não gravam nada.
POST_SO_LEITURA = {"/api/financeiro/simulador/simular", "/api/financeiro/simulador/exportar"}


def test_escrita_nao_aceita_so_consultar():
    for (rota, metodos), pags in _rotas().items():
        if any(m in ("POST", "PUT", "DELETE") for m in metodos) and rota not in POST_SO_LEITURA:
            assert "financeiro_consultar" not in pags, rota


def test_permissoes_especificas():
    r = _rotas()
    assert r[("/api/financeiro/regras/<int:rid>/publicar", ("POST",))] == {"financeiro_regras"}
    assert r[("/api/financeiro/importacoes/previa", ("POST",))] == {"financeiro_importar"}
    assert r[("/api/financeiro/repasses/<int:rid>/alocar", ("POST",))] == {"financeiro_conciliar"}
    assert r[("/api/financeiro/reprocessar/comissoes", ("POST",))] == {"financeiro_reprocessar"}
    assert r[("/api/financeiro/instalar", ("POST",))] == set()          # só admin
    assert r[("/api/financeiro/importacoes/<int:iid>/linhas", ("GET",))] == {"financeiro_importar"}  # dado bruto/PII


def _ler(p):
    return open(os.path.join(os.path.dirname(os.path.dirname(ARQ)), p), encoding="utf-8").read()


TELAS_FIN = ("financeiro", "financeiro_dashboards", "financeiro_simulador")


def test_pagina_registrada_no_painel():
    # 09/12/2026: as telas ficam só no front novo (/app/); o painel antigo redireciona para lá.
    import navegacao
    for sub in ("financeiro_consultar", "financeiro_importar", "financeiro_conciliar", "financeiro_regras", "financeiro_reprocessar"):
        assert f'"{sub}"' in _ler("helpers.py") and f"{sub}:" in _ler("frontend/src/paginas/configuracoes/permissoes.ts")
    assert "financeiro_bp" in _ler("app.py") and 'startswith("financeiro_")' in _ler("navegacao.py")
    assert set(TELAS_FIN) <= navegacao.TELAS_FRONT_NOVO
    telas, titulos = _ler("frontend/src/telas.tsx"), _ler("frontend/src/titulos.ts")
    for t in TELAS_FIN:
        assert f"  {t}: " in telas and f'"{t}":' in titulos, t
    assert '{ nome: "financeiro"' in _ler("frontend/src/menu.ts")
    assert "FINANCEIRO_ENABLED" in _ler("db.py")


def test_dashboards_so_leitura_e_permissao_propria():
    r = _rotas()
    dash = {k: v for k, v in r.items() if k[0].startswith("/api/financeiro/dash/")}
    assert len(dash) == 2
    for (rota, metodos), pags in dash.items():
        assert metodos == ("GET",) and pags == {"financeiro_dashboards", "financeiro_consultar"}, rota


def test_dashboards_registrados_no_painel():
    assert '"financeiro_dashboards"' in _ler("helpers.py")
    assert "financeiro_dashboards:" in _ler("frontend/src/paginas/configuracoes/permissoes.ts")
    tsx = _ler("frontend/src/paginas/FinanceiroDashboards.tsx")
    assert "/dash/" in tsx and "Math.round" not in tsx and "* 100" not in tsx and "/ 100" not in tsx   # sem fórmula no front


def test_simulador_permissoes():
    r = _rotas()
    sim = {k: v for k, v in r.items() if k[0].startswith(("/api/financeiro/simulador/", "/api/financeiro/metas"))}
    assert len(sim) >= 14
    for (rota, metodos), pags in sim.items():
        grava = metodos != ("GET",) and rota not in POST_SO_LEITURA
        if grava:   # salvar/alterar/arquivar cenário e cadastrar/desativar meta: só a permissão própria
            assert pags == {"financeiro_simulador"}, rota
        else:
            assert "financeiro_simulador" in pags and "financeiro_consultar" in pags, rota
            assert not (pags & {"financeiro_importar", "financeiro_conciliar", "financeiro_regras"}), rota
    # simular é cálculo puro: não abre conexão nem grava (não chama _tx)
    fonte = open(ARQ, encoding="utf-8").read()
    corpo = fonte.split("def fin_sim_simular")[1].split("@financeiro_bp.route")[0]
    assert "_tx(" not in corpo and "get_conn" not in corpo


def test_simulador_registrado_no_painel():
    assert '"financeiro_simulador"' in _ler("helpers.py")
    # simulador não dá acesso às telas administrativas do financeiro
    assert '("financeiro_dashboards", "financeiro_simulador")' in _ler("navegacao.py")
    tsx = _ler("frontend/src/paginas/FinanceiroSimulador.tsx")
    assert "/api/financeiro/simulador" in tsx and "Math.round" not in tsx and "* 100" not in tsx and "/ 100" not in tsx


def test_front_sem_formula():
    # Nas três telas nenhuma conta: só formatação. Centavos→reais é a única divisão, no comum.
    for p in ("Financeiro.tsx", "FinanceiroDashboards.tsx", "FinanceiroSimulador.tsx"):
        tsx = _ler(f"frontend/src/paginas/{p}")
        assert "/api/financeiro" in tsx or "B}/" in tsx, p
        assert not re.search(r"Math\.round|\* ?100|/ ?100", tsx), p
    comum = _ler("frontend/src/paginas/financeiro/comum.tsx")
    assert [l for l in comum.splitlines() if "/ 100" in l] == [l for l in comum.splitlines() if "/ 100" in l and ("centavos" in l or "emReais" in l)]
