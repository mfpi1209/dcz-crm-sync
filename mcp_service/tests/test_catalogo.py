"""Catálogo: contrato com o gateway do painel e regras fixas (escrita desligada, confirmação por risco)."""
from __future__ import annotations

import json
from pathlib import Path

from app import perm
from app.tools.catalogo import CATALOGO, schema

CONTRATO = Path(__file__).parent / "fixtures" / "contrato_painel.json"


def test_contrato_com_o_painel():
    """Gerado por tests/test_mcp_externo.py (ATUALIZAR_CONTRATO=1). Mudou o gateway: rode lá e depois aqui."""
    painel = {c["nome"]: c for c in json.loads(CONTRATO.read_text(encoding="utf-8"))}
    do_painel = {n: f for n, f in CATALOGO.items() if f.origem == "painel"}
    assert set(painel) == set(do_painel)
    for nome, f in do_painel.items():
        assert painel[nome]["recurso"] == f.recurso, nome
        assert painel[nome]["tipo"] == f.acao, nome
        assert painel[nome]["previa"] == f.previa, nome


def test_regras_fixas_do_catalogo():
    for f in CATALOGO.values():
        assert f.recurso is None or f.recurso in perm.RECURSOS, f.nome
        if f.acao == "escrita":
            assert not f.padrao_ligada, f.nome
            assert not f.cache, f.nome
        if f.risco in ("sensivel", "destrutiva", "privilegio"):
            assert f.confirmacao
        if f.recurso in ("automacoes", "administracao"):
            assert f.so_admin, f.nome
        s = schema(f)
        assert s["additionalProperties"] is False
        assert len(f.descricao) > 20
    nomes = " ".join(CATALOGO)
    for proibido in ("sql", "shell", "exec", "proxy", "whatsapp", "disparo", "email"):
        assert proibido not in nomes  # nada de SQL livre, comando, proxy ou comunicação com cliente
