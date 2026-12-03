"""03/12: mudar a fase do chamado sem nota nova não apaga a nota anterior do card."""
import re
from pathlib import Path

FONTE = (Path(__file__).resolve().parents[1] / "routes" / "solicitacoes_ti.py").read_text(encoding="utf-8")


def _update_de_status() -> str:
    m = re.search(r"UPDATE ti_chamado\s+SET status = %s,(.*?)WHERE id = %s", FONTE, re.S)
    assert m, "UPDATE de status do chamado não encontrado"
    return m.group(1)


def test_fase_sem_nota_nova_mantem_a_anterior():
    sql = _update_de_status()
    assert re.search(r"status_nota\s*=\s*COALESCE\(%s,\s*status_nota\)", sql)


def test_nota_vazia_vira_none_para_o_coalesce_manter_a_anterior():
    # "" precisa chegar como NULL; senão o COALESCE gravaria texto vazio por cima.
    assert "(novo, nota or None, uid, autor, chamado_id)" in FONTE
