"""Camada de proteção de dados: objetos aninhados, texto livre, erros, auditoria, tetos e política."""
from __future__ import annotations

import json

from conftest import SEM_SEGREDO, chamar, conectar, liberar, token_admin

from app import privacy
from app.privacy import Politica, aplicar, resolver


def test_segredos_sempre_saem():
    pol = Politica(modos={c: "completo" for c in privacy.CATEGORIAS})
    d = aplicar({"senha": "x", "token": "abc", "api_key": "k", "nested": [{"password": "1", "ok": 1}],
                 "obs": "use Bearer abcdefghijkl123 e sk-abcdefghijklmnop e postgres://u:p@h/db e mcpat_abcdefghijklmn"}, pol)
    assert "senha" not in d and "token" not in d and "api_key" not in d and "password" not in d["nested"][0]
    assert "abcdefghijkl123" not in d["obs"] and "sk-abc" not in d["obs"] and "u:p@h" not in d["obs"]
    assert "mcpat_abc" not in d["obs"]


def test_documento_e_bancario_nunca_completos():
    pol = resolver({"global": {"documento": "completo", "bancario": "completo"}}, cliente=None, plataforma=None, recurso=None)
    d = aplicar({"cpf": "123.456.789-01", "conta_corrente": "12345-6", "texto": "CPF 12345678901 cartão 4111 1111 1111 1111"}, pol)
    assert d["cpf"] == "***.456.789-**"
    assert d["conta_corrente"].startswith("****")
    assert "12345678901" not in d["texto"] and "4111 1111 1111 1111" not in d["texto"]


def test_sensivel_bloqueado_por_padrao_e_aninhado():
    d = aplicar({"aluno": {"nome": "Maria Silva", "saude": "diabetes", "deficiencia": "visual",
                           "contatos": [{"telefone": "11987654321", "email": "maria@x.com"}]}}, Politica())
    assert "saude" not in d["aluno"] and "deficiencia" not in d["aluno"]
    assert d["aluno"]["contatos"][0]["telefone"] == "(**) *****-4321"
    assert d["aluno"]["contatos"][0]["email"] == "m***@x***.com"
    assert d["aluno"]["nome"] == "Maria Silva"  # nome completo por padrão


def test_contato_completo_so_quando_a_ferramenta_precisa():
    regras = {"global": {"telefone": "completo"}}
    sem = resolver(regras, cliente=None, plataforma=None, recurso="vendas", precisa_contato=False)
    com = resolver(regras, cliente=None, plataforma=None, recurso="vendas", precisa_contato=True)
    assert aplicar({"telefone": "11987654321"}, sem)["telefone"] != "11987654321"
    assert aplicar({"telefone": "11987654321"}, com)["telefone"] == "11987654321"


def test_regra_mais_especifica_vence():
    regras = {"global": {"nome": "completo"}, "plataforma:chatgpt": {"nome": "mascarado"},
              "cliente:dcr_x": {"nome": "bloqueado"}}
    assert aplicar({"nome": "Ana Souza"}, resolver(regras, cliente=None, plataforma="claude", recurso=None)) == {"nome": "Ana Souza"}
    assert aplicar({"nome": "Ana Souza"}, resolver(regras, cliente=None, plataforma="chatgpt", recurso=None)) == {"nome": "Ana S."}
    assert aplicar({"nome": "Ana Souza"}, resolver(regras, cliente="dcr_x", plataforma="chatgpt", recurso=None)) == {}


def test_ids_nao_viram_telefone():
    d = aplicar({"id": "12345678901", "rgm": "50000001", "numero": "11987654321", "obs": "ligar 11 98765-4321"}, Politica())
    assert d["id"] == "12345678901" and d["rgm"] == "50000001" and d["numero"] == "11987654321"
    assert "98765-4321" not in d["obs"]


def test_auditoria_e_erros_sem_dado_pessoal():
    p = privacy.sanitizar_parametros({"rgms": ["50000001"], "cpf": "12345678901", "obs": "email joao@x.com",
                                      "token": "segredo"})
    s = json.dumps(p)
    assert "12345678901" not in s and "joao@x.com" not in s and "segredo" not in s
    assert "joao@x.com" not in privacy.limpar_erro("falhou para joao@x.com")


async def test_contatos_ponta_a_ponta(cliente, ambiente):
    p = ambiente["painel"]
    p.usuario(1, role="admin", categoria="TI")
    p.usuario(10, kommo=100)
    await liberar(ambiente["pool"], 1, perfil="admin")
    await liberar(ambiente["pool"], 10)
    p.vendas = [{"rgm": "50000001", "nome": "Aluno A", "agente": "A", "kommo_uid": 100, "situacao": "EM CURSO",
                 "cpf": "12345678901", "telefone": "11987654321"},
                {"rgm": "50000003", "nome": "Aluno C", "agente": "C", "kommo_uid": 120, "situacao": "EM CURSO",
                 "cpf": "32345678901", "telefone": "11999990000"}]
    t = (await conectar(cliente, 10))["access_token"]
    args = {"dt_ini": "2026-10-01", "dt_fim": "2026-10-18", "rgms": ["50000001", "50000003"]}
    r = await chamar(cliente, t, "vendas_contatos", args)
    assert list(r["dados"]["contatos"]) == ["50000001"]  # o RGM de outro consultor não volta
    c = r["dados"]["contatos"]["50000001"]
    assert c["cpf"] == "***.456.789-**" and "98765" not in json.dumps(c)
    # admin libera telefone completo: agora o painel recebe pii=contato e o telefone sai inteiro
    r = await cliente.put("/admin/api/privacidade", json={"alvo": "global", "categoria": "telefone", "modo": "completo",
                                                          "confirmacao": "CONFIRMAR"}, headers=token_admin(1))
    assert r.status_code == 200
    r = await chamar(cliente, t, "vendas_contatos", args)
    assert r["dados"]["contatos"]["50000001"]["telefone"] == "11987654321"
    assert r["dados"]["contatos"]["50000001"]["cpf"] == "***.456.789-**"
    # e não dá para liberar CPF completo
    r = await cliente.put("/admin/api/privacidade", json={"alvo": "global", "categoria": "documento", "modo": "completo",
                                                          "confirmacao": "CONFIRMAR"}, headers=token_admin(1))
    assert r.status_code == 400
    async with ambiente["pool"].acquire() as conn:
        linhas = await conn.fetch("SELECT parametros, resultado_meta, motivo FROM mcp_audit")
    texto = json.dumps([dict(x) for x in linhas], default=str)
    assert "11987654321" not in texto and "12345678901" not in texto and not SEM_SEGREDO.search(texto)
