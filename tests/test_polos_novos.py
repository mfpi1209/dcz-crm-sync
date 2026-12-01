"""Polos novos do SIAA (desde 30/11/2026): São Mateus, Cidade Ademar e Vila Gustavo.

No CRM (comercial e acadêmico), os nomes seguem as alternativas cadastradas no campo
Polo: "Sao mateus", "Cidade Ademar" e "Vila Gustavo". No painel, o nome de exibição
leva acento ("São Mateus").
"""
from pathlib import Path

import pytest

from helpers import normalize_polo_display
import match_merge_lib as mm

RAIZ = Path(__file__).resolve().parent.parent

NOVOS = {
    "9205 - POLO SP_SÃO MATEUS (MATEO BEI)": ("São Mateus", "Sao mateus"),
    "9206 - POLO SP_CIDADE ADEMAR": ("Cidade Ademar", "Cidade Ademar"),
    "9207 - POLO SP_VILA GUSTAVO (JD. BRASIL)": ("Vila Gustavo", "Vila Gustavo"),
}


@pytest.mark.parametrize("bruto,esperado", [(b, v[0]) for b, v in NOVOS.items()])
def test_painel_exibe_polo_novo(bruto, esperado):
    assert normalize_polo_display(bruto) == esperado


@pytest.mark.parametrize("bruto,esperado", [(b, v[1]) for b, v in NOVOS.items()])
def test_upload_comercial_nome_crm_do_polo_novo(bruto, esperado):
    polo, _marca = mm.normalizar_polo_procvs(bruto)
    assert polo == esperado
    assert mm.limpar_polo_display(bruto) == esperado


def test_polos_antigos_nao_mudam():
    assert normalize_polo_display("8932 - POLO SP_IBIRAPUERA (INDIANÓPOLIS)") == "Ibirapuera"
    assert mm.normalizar_polo_procvs("8932 - POLO SP_IBIRAPUERA (INDIANÓPOLIS)")[0] == "Ibirapuera"
    assert mm.normalizar_polo_procvs("1876 - POLO SP_SAPOPEMBA (VILA EMA)")[0] == "Sapopemba"
    assert mm.limpar_polo_display("50 - POLO SP_BARRA FUNDA") == "Barra Funda"
    assert mm.limpar_polo_display("1876 - POLO SP_SAPOPEMBA (VILA EMA)") == "Sapopemba"


def test_polo_desconhecido_sai_limpo_no_upload_comercial():
    """Polo que ainda não está no mapa não vai para o CRM com código e prefixo."""
    polo, _ = mm.normalizar_polo_procvs("9999 - POLO SP_JARDIM EXEMPLO (BAIRRO)")
    assert polo == "Jardim Exemplo"


def test_utils_js_tem_os_polos_novos():
    """static/js/utils.js repete a regra de helpers.normalize_polo_display."""
    js = (RAIZ / "static" / "js" / "utils.js").read_text(encoding="utf-8")
    assert "k.includes('sao mateus')) return 'São Mateus'" in js
    assert "k.includes('cidade ademar')) return 'Cidade Ademar'" in js
    assert "k.includes('vila gustavo')) return 'Vila Gustavo'" in js
