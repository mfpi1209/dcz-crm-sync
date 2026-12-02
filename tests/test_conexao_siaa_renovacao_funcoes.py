"""Funções habilitadas, visão por módulo e repetição no proxy do status (sem rede)."""

from __future__ import annotations

import os
import re
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from tests import test_conexao_siaa_renovacao as _base  # noqa: E402

BASE, COOKIE, _Resp, _status = _base.BASE, _base.COOKIE, _base._Resp, _base._status

RAIZ = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

VISAO = {
    "estado": "aguardando_tentativa", "motivo": None, "ultima_falha": "tela_desconhecida",
    "proxima_tentativa": "2026-11-16T10:10:00Z",
    "proxima_verificacao": {"em": "2026-11-16T10:20:00Z", "motivo": "espacamento", "x": COOKIE},
    "tentativas": {"compartilhado": True, "usadas": 1, "limite": 3, "restantes": 2},
    "repeticao_ativa": True, "acao_manual": False, "cookie": COOKIE,
}
REPETICAO = {
    "politica_ativa": True, "limite": 3, "execucoes": 1, "saldo": 2,
    "proxima_tentativa_em": "2026-11-16T10:10:00Z", "aguardando_repeticao": ["financeiro"],
    "confirmando_recuperacao": [], "intervencao_necessaria": False, "ultima_falha": "tela_desconhecida",
    "liberacoes": 0, "segredo": COOKIE,
}


class FuncoesProxyTest(unittest.TestCase):
    # Mesma montagem da suíte da rota, sem herdar (e repetir) os testes dela.
    setUp = _base.RenovacaoTest.setUp
    tearDown = _base.RenovacaoTest.tearDown
    admin = _base.RenovacaoTest.admin
    _api = _base.RenovacaoTest._api

    def _get(self, st):
        with self._api(_Resp(200, st)):
            r = self.client.get(BASE + "/status")
        self.assertEqual(r.status_code, 200)
        self.assertNotIn(COOKIE, r.get_data(as_text=True))
        return r.get_json()

    def test_saudavel_repassa_funcoes_sem_episodio(self):
        st = _status()
        st["episodio"] = None
        st["funcoes"] = {"repeticao_automatica": True, "espacamento_pings": False, "extra": COOKIE}
        d = self._get(st)
        self.assertIsNone(d["episodio"])
        self.assertEqual(d["funcoes"], {"repeticao_automatica": True, "espacamento_pings": False,
                                        "renovacao_inscricoes": None})

    def test_valores_nao_booleanos_viram_null(self):
        st = _status()
        st["funcoes"] = {"repeticao_automatica": "1", "espacamento_pings": 1}
        self.assertEqual(self._get(st)["funcoes"], {"repeticao_automatica": None, "espacamento_pings": None,
                                                    "renovacao_inscricoes": None})

    def test_episodio_aberto_repassa_visao_e_repeticao(self):
        st = _status()
        st["funcoes"] = {"repeticao_automatica": True, "espacamento_pings": True}
        st["episodio"]["modulos_visao"] = {"financeiro": VISAO, "outro": VISAO}
        st["episodio"]["repeticao"] = REPETICAO
        d = self._get(st)
        ep = d["episodio"]
        self.assertEqual(list(ep["modulos_visao"]), ["financeiro"])
        v = ep["modulos_visao"]["financeiro"]
        self.assertEqual(v["estado"], "aguardando_tentativa")
        self.assertEqual(v["proxima_verificacao"], {"em": "2026-11-16T10:20:00Z", "motivo": "espacamento"})
        self.assertEqual(v["tentativas"], {"compartilhado": True, "usadas": 1, "limite": 3, "restantes": 2})
        self.assertNotIn("cookie", v)
        r = ep["repeticao"]
        self.assertEqual((r["execucoes"], r["saldo"], r["aguardando_repeticao"]), (1, 2, ["financeiro"]))
        self.assertNotIn("segredo", r)
        self.assertEqual(d["funcoes"], {"repeticao_automatica": True, "espacamento_pings": True,
                                        "renovacao_inscricoes": None})

    def test_api_antiga_fica_null_sem_assumir_desligado(self):
        d = self._get(_status())  # sem funcoes, modulos_visao nem repeticao
        self.assertIsNone(d["funcoes"])
        self.assertIsNone(d["episodio"]["modulos_visao"])
        self.assertIsNone(d["episodio"]["repeticao"])


class LimitesPadraoTest(unittest.TestCase):
    def _selecionado(self, ident):
        with open(os.path.join(RAIZ, "templates", "partials", "_conexao_siaa.html"), encoding="utf-8") as f:
            html = f.read()
        bloco = re.search(r'id="%s".*?</select>' % ident, html, re.S).group(0)
        return re.findall(r'<option value="(\d+)" selected>', bloco)

    def test_historico_de_renovacoes_10_por_vez(self):
        self.assertEqual(self._selecionado("cs-rn-limite"), ["10"])

    def test_historico_recente_25_por_vez(self):
        self.assertEqual(self._selecionado("cs-h-limite"), ["25"])


if __name__ == "__main__":
    unittest.main()
