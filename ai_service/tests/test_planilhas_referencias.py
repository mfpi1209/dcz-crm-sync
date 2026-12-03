"""Referências do painel no worker: escopo por perfil, filtro por dono, cache por versão e ids seguros."""
from __future__ import annotations

import gzip
import os
import time

import pytest

from app import perm
from app.planilhas import consulta, referencias


def _gz(texto: str) -> bytes:
    return gzip.compress(texto.encode("utf-8"))


@pytest.fixture
async def amb(ambiente, tmp_path):
    ambiente["cfg"].planilhas_dir = str(tmp_path)
    referencias.reset_estado()
    p = ambiente["painel"]
    p.usuario(1, role="admin", categoria="", paginas=["assistente_ia"], nome="Admin")
    p.usuario(10, kommo=110, bwipo=["b10"], nome="Ana")
    p.usuario(11, kommo=111, bwipo=["b11"], nome="Bia")
    p.usuario(20, categoria="Supervisor Comercial", kommo=120, bwipo=["b20"], nome="Coord")
    p.equipes["Equipe A"] = [10, 11, 20]
    async with ambiente["pool"].acquire() as conn:
        await conn.execute("INSERT INTO ai_user_teams (user_id, equipe) VALUES (20, 'Equipe A')")
    await perm.invalidar()
    p.referencias["ref_bwipo_negocios"] = ("v1", _gz("numero,dono_bwipo_id\n1,b10\n2,b11\n"))
    p.referencias["ref_vendas"] = ("v1", _gz("rgm,dono_key\n1,110\n"))
    p.referencias["ref_envio_matriculados"] = ("v1", _gz("rgm,nivel\n1,grad\n"))
    return ambiente


async def test_disponiveis_por_perfil(amb):
    admin = await perm.carregar_usuario(1)
    todas = await referencias.disponiveis(admin)
    assert {r["nome"] for r in todas} == set(referencias.CATALOGO)
    assert all(r["acesso"] for r in todas)
    # nada foi baixado só por listar, mas as colunas (do catálogo) aparecem desde o primeiro uso
    assert amb["painel"].baixadas == []
    assert all(r["colunas"] and r["colunas_extras"] == [] and r["linhas"] is None for r in todas)
    env = {r["nome"]: r for r in todas}["ref_envio_matriculados"]
    assert any(c.startswith("rgm VARCHAR — ") for c in env["colunas"])
    tel = next(c for c in env["colunas"] if c.startswith("telefone_hash"))
    assert "1º telefone não vazio" in tel and "cada coluna de telefone" in tel

    coord = await perm.carregar_usuario(20)
    por_nome = {r["nome"]: r for r in await referencias.disponiveis(coord)}
    env = por_nome["ref_envio_matriculados"]
    assert env["acesso"] is False and env["motivo"]
    assert por_nome["ref_bwipo_negocios"]["acesso"] is True
    assert por_nome["ref_vendas"]["acesso"] is True


async def test_disponiveis_traz_colunas_do_cache(amb):
    admin = await perm.carregar_usuario(1)
    await referencias.montar(admin, {"ref_bwipo_negocios"})
    r = {x["nome"]: x for x in await referencias.disponiveis(admin)}["ref_bwipo_negocios"]
    assert r["colunas_extras"] == [] and r["linhas"] == 2 and r["atualizado_em"]
    assert any(c.startswith("dono_bwipo_id VARCHAR") for c in r["colunas"])
    # coluna a mais no arquivo baixado (ex.: extra de um relatório) aparece em colunas_extras
    amb["painel"].referencias["ref_envio_matriculados"] = ("v1", _gz("rgm,nivel,dias_atraso\n1,grad,3\n"))
    await referencias.montar(admin, {"ref_envio_matriculados"})
    r = {x["nome"]: x for x in await referencias.disponiveis(admin)}["ref_envio_matriculados"]
    assert r["colunas_extras"] == ["dias_atraso"]


async def test_montar_le_com_os_tipos_do_catalogo(amb):
    """rgm de 8 dígitos e envio_id numérico chegam como texto: cruzam com o rgm (texto) da planilha."""
    amb["painel"].referencias["ref_envio_matriculados"] = ("v1", _gz(
        "envio_id,nivel,enviado_em,rgm,nome,cpf_hash\n"
        "7,,2026-12-03T10:00:00,50574191,Ana,\n7,,2026-12-03T10:00:00,00000123,Bia,\n"))
    admin = await perm.carregar_usuario(1)
    t = await referencias.montar(admin, {"ref_envio_matriculados"})
    assert t["ref_envio_matriculados"].tipos["rgm"] == "VARCHAR"
    assert t["ref_envio_matriculados"].tipos["enviado_em"] == "TIMESTAMP"
    import duckdb

    pq = amb["cfg"].planilhas_dir + "/s.parquet"
    con = duckdb.connect()
    con.execute(f"COPY (SELECT * FROM (VALUES ('50574191'), ('99999999')) v(rgm)) TO '{pq}' (FORMAT PARQUET)")
    con.close()
    t["planilha"] = consulta.TabelaFonte(caminho=pq, formato="parquet")

    def um(sql):
        return consulta.executar(sql, t, timeout_s=10, memoria_mb=256).linhas

    assert um("SELECT count(*) FROM planilha WHERE rgm IN (SELECT rgm FROM ref_envio_matriculados)") == [[1]]
    assert um("SELECT count(*) FROM planilha WHERE rgm NOT IN (SELECT rgm FROM ref_envio_matriculados)") == [[1]]
    assert um("SELECT rgm, typeof(envio_id), typeof(enviado_em) FROM ref_envio_matriculados ORDER BY rgm") == [
        ["00000123", "VARCHAR", "TIMESTAMP"], ["50574191", "VARCHAR", "TIMESTAMP"]]


async def test_montar_filtra_por_dono(amb):
    coord = await perm.carregar_usuario(20)
    t = await referencias.montar(coord, {"ref_bwipo_negocios", "ref_vendas"})
    assert t["ref_bwipo_negocios"].filtro_sql == "dono_bwipo_id IN ('b10','b11','b20')"
    assert t["ref_bwipo_negocios"].formato == "csv_gz"
    assert t["ref_vendas"].filtro_sql == "dono_key IN ('110','111','120')"
    admin = await perm.carregar_usuario(1)
    ta = await referencias.montar(admin, {"ref_bwipo_negocios"})
    assert ta["ref_bwipo_negocios"].filtro_sql is None


async def test_montar_sem_acesso_ou_desconhecida(amb):
    coord = await perm.carregar_usuario(20)
    with pytest.raises(consulta.ErroConsulta, match="acesso à referência ref_envio_matriculados"):
        await referencias.montar(coord, {"ref_envio_matriculados"})
    with pytest.raises(consulta.ErroConsulta):
        await referencias.montar(coord, {"ref_inexistente"})


async def test_cache_por_versao(amb):
    admin = await perm.carregar_usuario(1)
    p = amb["painel"]
    t1 = await referencias.montar(admin, {"ref_bwipo_negocios"})
    assert p.baixadas == ["ref_bwipo_negocios"]
    assert t1["ref_bwipo_negocios"].caminho.exists()
    await referencias.montar(admin, {"ref_bwipo_negocios"})
    assert len(p.baixadas) == 1
    # passou a janela de 60 s, mesma versão: consulta (304) e não baixa
    referencias._checado["ref_bwipo_negocios"] = time.monotonic() - 120
    await referencias.montar(admin, {"ref_bwipo_negocios"})
    assert len(p.baixadas) == 1
    # versão nova no painel: baixa de novo
    p.referencias["ref_bwipo_negocios"] = ("v2", _gz("numero,dono_bwipo_id\n1,b10\n"))
    referencias._checado["ref_bwipo_negocios"] = time.monotonic() - 120
    t2 = await referencias.montar(admin, {"ref_bwipo_negocios"})
    assert len(p.baixadas) == 2
    assert t2["ref_bwipo_negocios"].caminho != t1["ref_bwipo_negocios"].caminho


async def test_painel_fora_usa_cache_ou_falha(amb):
    admin = await perm.carregar_usuario(1)
    p = amb["painel"]
    await referencias.montar(admin, {"ref_bwipo_negocios"})
    p.fora_do_ar = True
    referencias._checado["ref_bwipo_negocios"] = time.monotonic() - 120
    t = await referencias.montar(admin, {"ref_bwipo_negocios"})
    assert t["ref_bwipo_negocios"].caminho.exists()
    with pytest.raises(consulta.ErroConsulta, match="ref_vendas não está disponível agora"):
        await referencias.montar(admin, {"ref_vendas"})


async def test_downloads_concorrentes_baixam_uma_vez(amb):
    import asyncio

    admin = await perm.carregar_usuario(1)
    amb["painel"].atraso_s = 0.05
    await asyncio.gather(*[referencias.montar(admin, {"ref_vendas"}) for _ in range(4)])
    assert amb["painel"].baixadas == ["ref_vendas"]


async def test_ids_seguros_no_filtro(amb):
    c = await perm.carregar_usuario(10)
    # id com aspas (vindo de um cadastro estranho) nunca vira SQL: recusado
    c.bwipo_user_ids = ["b10", "x') OR 1=1 --"]
    with pytest.raises(consulta.ErroConsulta, match="identificador"):
        await referencias.montar(c, {"ref_bwipo_negocios"})
    assert referencias.literal_ids(["a_b:c-1.2"]) == "('a_b:c-1.2')"
    for ruim in ["a'b", "a b", "", "x" * 101, "a;b", 'a"b', "abc\n"]:
        with pytest.raises(consulta.ErroConsulta):
            referencias.literal_ids([ruim])


def _fp(chave: bytes) -> str:
    import hashlib

    return hashlib.sha256(b"ref:" + chave).hexdigest()[:8]   # mesma receita do painel (`chave_versao()`)


async def test_chave_de_hash_diferente_do_painel(amb):
    admin = await perm.carregar_usuario(1)
    p = amb["painel"]
    chave = b"chave-de-teste"
    assert referencias.nz.impressao_chave(chave) == _fp(chave) and referencias.nz.impressao_chave(b"") == ""
    p.referencias["ref_bwipo_negocios"] = ("f2:2026|2|" + _fp(chave), _gz("numero,dono_bwipo_id,telefone_hash\n1,b10,aa\n"))
    p.referencias["ref_bwipo_contatos"] = ("f2:2026|1|" + _fp(b"outra"), _gz("numero,responsavel_bwipo_id,cpf_hash\n1,b10,aa\n"))
    # chave vazia no assistente: toda referência com *_hash fica marcada, mesmo antes de baixar
    amb["cfg"].ref_hash_key = b""
    por_nome = {r["nome"]: r for r in await referencias.disponiveis(admin)}
    assert por_nome["ref_bwipo_negocios"]["hash"] == referencias.AVISO_HASH
    assert por_nome["ref_vendas"]["hash"] is None                 # sem colunas de hash
    t = await referencias.montar(admin, {"ref_bwipo_negocios", "ref_vendas"})
    assert t["ref_bwipo_negocios"].hash_bloqueado and not t["ref_vendas"].hash_bloqueado
    # mesma chave do painel: liberada; chave diferente: bloqueada
    amb["cfg"].ref_hash_key = chave
    t = await referencias.montar(admin, {"ref_bwipo_negocios", "ref_bwipo_contatos"})
    assert not t["ref_bwipo_negocios"].hash_bloqueado and t["ref_bwipo_contatos"].hash_bloqueado
    por_nome = {r["nome"]: r for r in await referencias.disponiveis(admin)}
    assert por_nome["ref_bwipo_negocios"]["hash"] is None
    assert por_nome["ref_bwipo_contatos"]["hash"] == referencias.AVISO_HASH
    assert por_nome["ref_disparador_matriculados"]["hash"] is None   # não baixada: não dá para saber ainda
    with pytest.raises(consulta.ErroConsulta, match="chave de hash do assistente é diferente"):
        consulta.executar("SELECT cpf_hash FROM ref_bwipo_contatos", t, timeout_s=10, memoria_mb=256)
    assert consulta.executar("SELECT numero FROM ref_bwipo_contatos", t, timeout_s=10,
                             memoria_mb=256).linhas == [["1"]]


def test_saude_aponta_chave_de_hash_vazia():
    from app.config import Config

    c = Config()
    c.ref_hash_key = b""
    assert any(p.startswith("ASSISTENTE_IA_REF_HASH_KEY") for p in c.problemas())
    c.ref_hash_key = b"x"
    assert not any(p.startswith("ASSISTENTE_IA_REF_HASH_KEY") for p in c.problemas())


async def test_evicao_por_tamanho(amb):
    admin = await perm.carregar_usuario(1)
    amb["cfg"].ref_cache_mb = 0  # tudo é excesso; a referência corrente é preservada
    await referencias.montar(admin, {"ref_vendas"})
    p = amb["painel"]
    p.referencias["ref_vendas"] = ("v2", _gz("rgm,dono_key\n2,110\n"))
    referencias._checado["ref_vendas"] = time.monotonic() - 120
    t = await referencias.montar(admin, {"ref_vendas"})
    arquivos = [f for f in os.listdir(t["ref_vendas"].caminho.parent) if f.endswith(".csv.gz")]
    assert arquivos == [t["ref_vendas"].caminho.name]
