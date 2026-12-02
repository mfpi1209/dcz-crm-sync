"""Inscrição - Automática desligada/religada -> Avisos. Sem rede, sem serviço e sem banco real.

O banco é um dublê em memória dos três passos que ``sincronizar`` usa (vínculo, criar aviso,
reescrever), para conferir idempotência, janela, religada e destinatários.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import inscricao_avisos as ia  # noqa: E402

T0 = datetime(2026, 11, 30, 14, 0, tzinfo=timezone.utc)  # 11:00 em Brasília
SENSIVEIS = ("Bearer", "eduit_0", "cookie", "CPF", "529.")


def _iso(dt):
    return dt.isoformat().replace("+00:00", "Z")


def ev(eid, tipo, mensagem, minutos=0, nivel="info", dados=None):
    d = {"id": eid, "em": _iso(T0 + timedelta(minutes=minutos)), "tipo": tipo, "nivel": nivel, "mensagem": mensagem}
    if dados is not None:
        d["dados"] = dados
    return d


def desligada(eid=10, minutos=0, motivo="3 falhas seguidas (limite 3)", por="automatico"):
    return ev(eid, "automacao_desligada", f"Automação DESLIGADA: {motivo}", minutos, "erro",
              {"por": por, "ultimosErros": [{"em": _iso(T0), "code": "TELA_MUDOU", "engine": "api"},
                                            {"em": _iso(T0), "code": "TIMEOUT", "engine": "browser"}]})


REGRA_OK = ev(11, "crm1", "regra(s) desativada(s) no crm1: cmwwrs77q017nqh01tku1os7f", 0)
ZAP_TRAVA = ev(12, "alerta", "Inscrição automática DESLIGADA: 3 falhas seguidas; WhatsApp não enviado (trava ALERTA_GESTORES ligada)", 0, "aviso")


def ligada(eid=20, minutos=30, por="marcelo"):
    return ev(eid, "automacao_ligada", f"Automação LIGADA por {por}", minutos, "info", {"por": por})


def resp(*eventos, ok=True):
    # o serviço devolve do mais novo para o mais antigo
    return {"ok": ok, "eventos": list(reversed(eventos))}


# ---------------------------------------------------------------------------
# validação e pareamento
# ---------------------------------------------------------------------------

def test_resposta_invalida_nao_muda_nada():
    for ruim in (None, [], {"ok": False, "eventos": []}, {"ok": True, "eventos": "x"}, {"ok": True}):
        assert ia.validar(ruim) is None


def test_lista_branca_de_eventos_e_ordem_cronologica():
    evs = ia.validar(resp(desligada(), ev(5, "job", "job J1 concluído"), ev("x", "crm1", "regra"),
                          {"id": 7, "tipo": "crm1", "em": "ontem", "mensagem": "regra"}, REGRA_OK, ligada()))
    assert [(e["tipo"], e["id"]) for e in evs] == [("automacao_desligada", 10), ("crm1", 11), ("automacao_ligada", 20)]


def test_texto_com_cara_de_segredo_e_descartado():
    e = ia.validar(resp(ev(1, "crm1", "regra: Bearer eduit_0123456789abcdef")))[0]
    assert e["mensagem"] == ""
    e = ia.validar(resp(desligada(por="<script>")))[0]
    assert e["por"] == ""


def test_incidente_junta_regra_whatsapp_e_religada():
    [inc] = ia.incidentes(ia.validar(resp(desligada(), REGRA_OK, ZAP_TRAVA, ligada())))
    assert inc["motivo"] == "3 falhas seguidas (limite 3)"
    assert inc["erros"] == ["TELA_MUDOU (api)", "TIMEOUT (browser)"]
    assert inc["regra"] == {"ok": True, "texto": "regra(s) desativada(s) no crm1: cmwwrs77q017nqh01tku1os7f"}
    assert inc["whatsapp"]["texto"] == "não enviado (trava ALERTA_GESTORES ligada no serviço)."
    assert inc["religada_em"] == T0 + timedelta(minutes=30) and inc["religada_por"] == "marcelo"


def test_cada_desligamento_e_um_incidente_e_a_religada_fica_com_o_seu():
    incs = ia.incidentes(ia.validar(resp(desligada(10, 0), ligada(20, 10), desligada(30, 60, motivo="taxa 60%"))))
    assert [i["religada_em"] is not None for i in incs] == [True, False]
    assert incs[1]["motivo"] == "taxa 60%"
    assert incs[0]["chave"] != incs[1]["chave"]


def test_regra_depois_da_religada_vai_para_a_religada():
    reativa = ev(21, "crm1", "NÃO consegui reativar a regra no crm1 (x: rota inexistente); reative manualmente", 31, "erro")
    [inc] = ia.incidentes(ia.validar(resp(desligada(), REGRA_OK, ZAP_TRAVA, ligada(), reativa)))
    assert inc["regra"]["ok"] is True and inc["regra_religada"]["ok"] is False
    _, corpo, _ = ia.aviso(inc)
    assert "reative manualmente" in corpo and "desativada(s)" not in corpo and "WhatsApp" not in corpo


@pytest.mark.parametrize("msg,esperado", [
    ("Inscrição automática DESLIGADA: gestores avisados por WhatsApp", "enviado."),
    ("Inscrição automática DESLIGADA: x (alerta desativado no painel)", "não enviado (aviso aos gestores desativado na configuração)."),
    ("Inscrição automática DESLIGADA: falha ao avisar gestores (HTTP 404)", "falhou (HTTP 404)."),
])
def test_situacao_whatsapp(msg, esperado):
    assert ia.situacao_whatsapp(msg) == esperado


# ---------------------------------------------------------------------------
# texto
# ---------------------------------------------------------------------------

def test_aviso_desligada_e_urgente_com_motivo_hora_brt_e_link():
    [inc] = ia.incidentes(ia.validar(resp(desligada(), REGRA_OK, ZAP_TRAVA)))
    titulo, corpo, prio = ia.aviso(inc)
    assert titulo == "Inscrição automática DESLIGADA" and prio == "urgente"
    assert "3 falhas seguidas (limite 3)" in corpo
    assert "30/11/2026 11:00 (horário de Brasília)" in corpo
    assert "desligamento automático" in corpo
    assert "TELA_MUDOU (api)" in corpo
    assert "Regra no CRM Bwipo:" in corpo and "WhatsApp aos gestores:" in corpo
    assert 'href="/app/inscricao_automatica/visao-geral"' in corpo
    for s in SENSIVEIS:
        assert s not in corpo


def test_aviso_religada_e_normal_e_mostra_quem_religou():
    [inc] = ia.incidentes(ia.validar(resp(desligada(), ligada())))
    titulo, corpo, prio = ia.aviso(inc)
    assert titulo == "Inscrição automática religada" and prio == "normal"
    assert "religada por marcelo em 30/11/2026 11:30" in corpo
    assert "3 falhas seguidas" in corpo


def test_motivo_e_escapado():
    [inc] = ia.incidentes(ia.validar(resp(desligada(motivo="<img src=x onerror=alert(1)>"))))
    _, corpo, _ = ia.aviso(inc)
    assert "<img" not in corpo and "&lt;img" in corpo


def test_destinatarios_por_env(monkeypatch):
    monkeypatch.delenv("INSCRICAO_AVISOS_DESTINATARIOS", raising=False)
    assert ia.destinatarios() == ia.DESTINATARIOS_PADRAO
    monkeypatch.setenv("INSCRICAO_AVISOS_DESTINATARIOS", " Ana@eduit.com.br, ana@eduit.com.br ,bia@eduit.com.br")
    assert ia.destinatarios() == ("ana@eduit.com.br", "bia@eduit.com.br")


def test_ligado_por_padrao(monkeypatch):
    monkeypatch.delenv("INSCRICAO_AVISOS", raising=False)
    assert ia.ativo()
    monkeypatch.setenv("INSCRICAO_AVISOS", "0")
    assert not ia.ativo()


# ---------------------------------------------------------------------------
# sincronizar (banco em memória)
# ---------------------------------------------------------------------------

class Banco:
    def __init__(self, ids=(1, 2)):
        self.ids = list(ids)
        self.avisos = {}
        self.vinculos = {}
        self.commits = 0

    # conexão / cursor mínimos
    def cursor(self):
        banco = self

        class Cur:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                banco.ultimo_sql = sql

        return Cur()

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass


@pytest.fixture
def banco(monkeypatch):
    b = Banco()
    monkeypatch.setattr(ia, "resolver_destinatarios", lambda cur: (b.ids, []))
    monkeypatch.setattr(ia, "_vinculo", lambda cur, chave: b.vinculos.get(chave))

    def criar(cur, ids, titulo, corpo, prio, expira):
        aid = len(b.avisos) + 1
        b.avisos[aid] = {"titulo": titulo, "corpo": corpo, "prioridade": prio, "expira": expira, "ids": ids}
        return aid

    def inserir(cur, inc, aviso_id, assin):
        b.vinculos[inc["chave"]] = {"aviso_id": aviso_id, "estado": "religada" if inc["religada_em"] else "desligada",
                                    "assinatura": assin}

    def reescrever(cur, inc, v, titulo, corpo, prio, expira, assin):
        b.avisos[v["aviso_id"]].update(titulo=titulo, corpo=corpo, prioridade=prio, expira=expira)
        v.update(assinatura=assin, estado="religada" if inc["religada_em"] else "desligada")

    monkeypatch.setattr(ia, "_criar_aviso", criar)
    monkeypatch.setattr(ia, "_inserir_vinculo", inserir)
    monkeypatch.setattr(ia, "_reescrever", reescrever)
    return b


def sync(b, *eventos, agora=T0 + timedelta(minutes=1)):
    return ia.sincronizar(b, ia.validar(resp(*eventos)), agora)


def test_cria_um_aviso_e_nao_duplica(banco):
    r = sync(banco, desligada(), REGRA_OK)
    assert r["criados"] == 1 and len(banco.avisos) == 1
    assert banco.avisos[1]["prioridade"] == "urgente" and banco.avisos[1]["ids"] == [1, 2]
    r = sync(banco, desligada(), REGRA_OK)
    assert r["criados"] == 0 and r["atualizados"] == 0 and len(banco.avisos) == 1


def test_resultado_que_chega_depois_reescreve_o_mesmo_aviso(banco):
    sync(banco, desligada())
    assert "Regra no CRM Bwipo" not in banco.avisos[1]["corpo"]
    r = sync(banco, desligada(), REGRA_OK, ZAP_TRAVA)
    assert r["atualizados"] == 1 and len(banco.avisos) == 1
    assert "Regra no CRM Bwipo" in banco.avisos[1]["corpo"]


def test_religada_vira_normal_e_expira_em_7_dias(banco):
    sync(banco, desligada())
    r = sync(banco, desligada(), ligada(), agora=T0 + timedelta(minutes=31))
    assert r["atualizados"] == 1
    a = banco.avisos[1]
    assert a["titulo"] == "Inscrição automática religada" and a["prioridade"] == "normal"
    assert a["expira"] == T0 + timedelta(minutes=30) + ia.EXPIRA_RELIGADA


def test_desligamento_antigo_nao_vira_aviso_novo(banco):
    r = sync(banco, desligada(), agora=T0 + ia.JANELA + timedelta(minutes=1))
    assert r["criados"] == 0 and r["ignorados_antigos"] == 1 and not banco.avisos


def test_sem_destinatario_nao_cria_aviso_para_todos(banco):
    banco.ids = []
    r = sync(banco, desligada())
    assert r["criados"] == 0 and r["erro"] == "sem_destinatarios" and not banco.avisos


def test_job_com_servico_fora_do_ar_nao_toca_no_banco(monkeypatch):
    gravados = []
    monkeypatch.setattr(ia, "ativo", lambda: True)
    monkeypatch.setattr(ia, "_chamar_eventos", lambda: (None, "fora do ar"))
    monkeypatch.setattr(ia, "_gravar_status", lambda: gravados.append(ia._ULTIMO["erro"]))
    monkeypatch.setattr("db.get_conn", lambda: pytest.fail("não deveria abrir o banco"), raising=False)
    ia.executar_job()
    assert gravados == ["fora do ar"]
