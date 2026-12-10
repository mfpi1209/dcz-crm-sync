"""Histórico de inadimplência (aba Histórico da tela Inadimplência).

Planilhas "Alunos com mensalidade em aberto" atualizadas, enviadas em rodadas (uma por dia de upload),
para acompanhar quem pagou fatura antiga. Não usa nem altera os snapshots da aba Atual.
O cálculo todo acontece no upload; as rotas de leitura só leem o resumo pronto.
"""
from __future__ import annotations

import os
import shutil
import tempfile
from datetime import date, datetime
from pathlib import Path

import csv
import io

from flask import Blueprint, Response, current_app, jsonify, request, session

from db import get_conn
from helpers import BRT
from permissoes import exige_pagina, so_admin
from services import inad_historico_db as dbh
from services.inad_historico import SITUACOES, agregar_por_aluno, classificar, resumir

inad_historico_bp = Blueprint("inad_historico", __name__)

_EXTENSOES = (".xlsx", ".xlsm")
# Repasse em aberto é especulação: valor em aberto × este % (pedido do usuário, 09/12/2026).
PCT_REPASSE_ESPECULADO = 30
_FORMATO_ERRADO = "Use a planilha 'Alunos com mensalidade em aberto'."


def _hoje() -> date:
    return datetime.now(BRT).date()


def ler_arquivo(caminho: str, nome: str) -> tuple[str, list[dict]]:
    """(competência, títulos) de uma planilha; a linha de total (sem vencimento) fica fora."""
    from routes.upload import (
        _compute_competencia_predominante,
        _detect_inadimplentes_format,
        _parse_alunos_mensalidade_aberto,
    )

    if _detect_inadimplentes_format(caminho) != "novo":
        raise ValueError(_FORMATO_ERRADO)
    entries = [e for e in _parse_alunos_mensalidade_aberto(caminho, nome)
               if (e.get("vencimento") or "").strip() and (e.get("rgm_digits") or "").strip()]
    if not entries:
        raise ValueError(_FORMATO_ERRADO)
    return _compute_competencia_predominante(entries), entries


def _data_da_rodada() -> tuple[date | None, str | None]:
    pedida = (request.form.get("data_rodada") or "").strip()
    if not pedida:
        return _hoje(), None
    if os.getenv("INAD_HIST_PERMITIR_DATA") != "1":
        return None, "data_rodada só é aceita no ambiente de teste."
    try:
        return date.fromisoformat(pedida), None
    except ValueError:
        return None, "data_rodada inválida (use AAAA-MM-DD)."


def _processar(caminho: str, nome: str, data: date, usuario: str | None) -> dict:
    competencia, entries = ler_arquivo(caminho, nome)
    atual = agregar_por_aluno(entries)
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            anterior = dbh.alunos_da_rodada_anterior(cur, competencia, data)
            base = None
            if anterior is None:
                anterior, base = _base_da_atual(cur, competencia, data, usuario)
            mid, matriculados = dbh.matriculados_do_momento(cur)
            alunos = classificar(anterior, atual, matriculados)
            resumo = resumir(alunos)
            rid = dbh.rodada_do_dia(cur, data, usuario)
            dbh.gravar_competencia(cur, rid, competencia, nome, len(entries), usuario, mid, alunos, resumo)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return {"nome": nome, "competencia": competencia, "titulos": len(entries), "alunos": len(atual),
            "pagaram": resumo["pagaram_rodada"], "sairam": resumo["sairam_rodada"],
            "sem_matricula": resumo["sem_matricula_rodada"], "entraram": resumo["entraram_rodada"],
            "base": base, "_rodada_id": rid}


def _base_da_atual(cur, competencia: str, data: date, usuario: str | None):
    """Competência nova no Histórico: o último relatório da aba Atual dela (antes da data) vira a rodada de base.

    Grava essa base como rodada própria, na data do relatório, para o gráfico já ter o ponto de partida.
    Devolve (alunos da base, {data, origem}) ou (None, None) se a Atual não tem relatório anterior.
    """
    achado = dbh.base_da_atual(cur, competencia, data)
    if not achado:
        return None, None
    sid, quando, entries = achado
    alunos = classificar(None, agregar_por_aluno(entries), {})
    origem = f"Aba Atual (relatório #{sid})"
    rid = dbh.rodada_do_dia(cur, quando, usuario)
    dbh.gravar_competencia(cur, rid, competencia, origem, len(entries), usuario, None, alunos, resumir(alunos))
    return alunos, {"data": quando.isoformat(), "origem": origem}


@inad_historico_bp.route("/api/inadimplencia/historico/upload", methods=["POST"])
@exige_pagina("update")
def api_inad_historico_upload():
    arquivos = [f for f in request.files.getlist("files") if f and f.filename]
    validos = [f for f in arquivos if f.filename.lower().endswith(_EXTENSOES)]
    if not validos:
        return jsonify({"ok": False, "error": "Nenhum arquivo .xlsx/.xlsm válido."}), 400

    data, erro = _data_da_rodada()
    if erro:
        return jsonify({"ok": False, "error": erro}), 400
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            ultima = dbh.ultima_rodada(cur)
    finally:
        conn.close()
    if ultima and data < ultima[1]:
        return jsonify({"ok": False, "error": f"A data da rodada não pode ser anterior à última ({ultima[1]:%d/%m/%Y})."}), 400

    usuario = session.get("username")
    pasta = tempfile.mkdtemp(prefix="inad_hist_")
    resultados, rodada_id = [], None
    try:
        for f in validos:
            nome = Path(f.filename).name
            caminho = os.path.join(pasta, nome)
            f.save(caminho)
            try:
                item = _processar(caminho, nome, data, usuario)
                rodada_id = item.pop("_rodada_id")
                resultados.append(item)
            except ValueError as e:
                resultados.append({"nome": nome, "erro": str(e)})
            except Exception:  # arquivo corrompido, HTML salvo como .xlsx, falha de banco: só este arquivo
                current_app.logger.exception("inad_historico: falha no arquivo %s", nome)
                resultados.append({"nome": nome, "erro": "Não foi possível ler ou gravar este arquivo. "
                                                         "Confira se é a planilha .xlsx original."})
    finally:
        shutil.rmtree(pasta, ignore_errors=True)

    ok = rodada_id is not None
    if ok:
        _recalcular_repasse()
    corpo = {"ok": ok, "rodada": {"id": rodada_id, "data": data.isoformat()} if ok else None, "arquivos": resultados}
    if not ok:
        corpo["error"] = "; ".join(f"{a['nome']}: {a['erro']}" for a in resultados)
    return jsonify(corpo), (200 if ok else 400)


# ── leitura ───────────────────────────────────────────────────────────────

ROTULO_SITUACAO = {"devendo": "Devendo", "pagou": "Pagou", "saiu": "Saiu do curso",
                   "sem_matricula": "Sem matrícula encontrada", "entrou": "Entrou de novo"}


def _rotulo(competencia: str) -> str:
    from routes.inadimplencia import _competencia_label
    return _competencia_label(competencia)


def _lista(param: str, conv=str) -> list | None:
    bruto = (request.args.get(param) or "").strip()
    if not bruto:
        return None
    try:
        return [conv(x.strip()) for x in bruto.split(",") if x.strip()] or None
    except ValueError:
        return None


def _com_leitura(func):
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            return func(cur)
    finally:
        conn.close()


def montar_resumo(linhas: list[dict]) -> dict:
    """Séries por competência e a posição na data mais recente do filtro.

    Repasse (09/12/2026): ``repasse_aberto`` é especulação (valor em aberto × PCT_REPASSE_ESPECULADO);
    ``repasse_recuperado`` é real, da planilha de comissão (recalculado no upload).
    """
    linhas = [{**l, "repasse_aberto": round((l.get("valor_aberto") or 0) * PCT_REPASSE_ESPECULADO / 100, 2),
               "repasse_recuperado": l.get("repasse_recuperado") or 0, "pagou_sem_comissao": l.get("pagou_sem_comissao") or 0}
              for l in linhas]
    linhas = sorted(linhas, key=lambda l: (l["data"], l["competencia"]))
    rodadas = sorted({(l["rodada_id"], l["data"]) for l in linhas}, key=lambda r: r[1])
    comps = sorted({l["competencia"] for l in linhas})
    series = [{"competencia": c, "label": _rotulo(c), "pontos": [l for l in linhas if l["competencia"] == c]}
              for c in comps]
    posicao = None
    if linhas:
        ultimas = [s["pontos"][-1] for s in series]
        soma = lambda campo: round(sum(l[campo] or 0 for l in ultimas), 2)
        posicao = {
            "data": rodadas[-1][1],
            "cartoes": {"alunos_devendo": soma("alunos_devendo"), "valor_aberto": soma("valor_aberto"),
                        "pagaram": soma("pagaram_rodada"), "valor_pago": soma("valor_pago_rodada"),
                        "sairam": soma("sairam_rodada"), "sem_matricula": soma("sem_matricula_rodada"),
                        "entraram": soma("entraram_rodada"), "valor_recuperado": soma("valor_recuperado"),
                        "repasse_aberto": soma("repasse_aberto"), "repasse_recuperado": soma("repasse_recuperado"),
                        "pagou_sem_comissao": soma("pagou_sem_comissao")},
            "tabela": [{**l, "label": _rotulo(l["competencia"])} for l in ultimas],
        }
    return {"rodadas": [{"id": r, "data": d} for r, d in rodadas],
            "competencias": [{"value": c, "label": _rotulo(c)} for c in comps],
            "series": series, "posicao": posicao, "pct_repasse_especulado": PCT_REPASSE_ESPECULADO}


@inad_historico_bp.route("/api/inadimplencia/historico/rodadas")
@exige_pagina("inadimplencia")
def api_inad_historico_rodadas():
    return jsonify({"rodadas": _com_leitura(dbh.listar_rodadas)})


def _eh_admin() -> bool:
    """Mesma regra de permissoes.tem_alguma_pagina: papel admin ou o login de emergência (user_id 0)."""
    return (session.get("role") or "") == "admin" or session.get("user_id", 0) == 0


# Campos com valores do que a empresa ganha ou tem a receber (R$, repasse, % do valor). Só admin vê (10/12/2026).
_CAMPOS_DE_VALOR = ("valor", "repasse", "media_por_aluno", "base_valor", "pct_recuperado_valor",
                    "pagou_sem_comissao", "pct_repasse_especulado")


def _sem_valores(obj):
    if isinstance(obj, dict):
        return {k: _sem_valores(v) for k, v in obj.items()
                if not any(k.startswith(p) or p in k for p in _CAMPOS_DE_VALOR)}
    if isinstance(obj, list):
        return [_sem_valores(x) for x in obj]
    return obj


@inad_historico_bp.route("/api/inadimplencia/historico/resumo")
@exige_pagina("inadimplencia")
def api_inad_historico_resumo():
    rodadas, comps = _lista("rodadas", int), _lista("competencias")
    resumo = montar_resumo(_com_leitura(lambda cur: dbh.linhas_resumo(cur, rodadas, comps)))
    if not _eh_admin():
        resumo = _sem_valores(resumo)  # quem não é admin vê só quantidades e % de alunos
    resumo["completo"] = _eh_admin()
    return jsonify(resumo)


def _moeda(v) -> str:
    return "" if v is None else f"{float(v):.2f}".replace(".", ",")


@inad_historico_bp.route("/api/inadimplencia/historico/alunos")
@so_admin  # a lista e o CSV trazem valores em aberto e pagos: só admin (10/12/2026)
def api_inad_historico_alunos():
    try:
        rodada = int(request.args.get("rodada") or "")
        pagina = max(int(request.args.get("pagina") or 1), 1)
    except ValueError:
        return jsonify({"ok": False, "error": "rodada e pagina são números."}), 400
    competencia = (request.args.get("competencia") or "").strip() or None
    situacao = (request.args.get("situacao") or "").strip() or None
    if situacao and situacao not in SITUACOES:
        return jsonify({"ok": False, "error": f"situacao deve ser uma de: {', '.join(SITUACOES)}."}), 400
    csv_pedido = request.args.get("formato") == "csv"

    def ler(cur):
        alunos, total = dbh.alunos_pagina(cur, rodada, competencia, situacao, pagina, 0 if csv_pedido else 50)
        data = next((r["data"] for r in dbh.listar_rodadas(cur) if r["id"] == rodada), str(rodada)) if csv_pedido else None
        return alunos, total, data

    alunos, total, data = _com_leitura(ler)
    if not csv_pedido:
        return jsonify({"alunos": alunos, "total": total, "pagina": pagina, "por_pagina": 50})
    buf = io.StringIO()
    w = csv.writer(buf, delimiter=";", lineterminator="\n")
    w.writerow(["RGM", "Nome", "Polo", "Curso", "Competência", "Valor em aberto", "Valor anterior", "Situação",
                "Situação no Matriculados"])
    for a in alunos:
        w.writerow([a["rgm"], a["nome"], a["polo"], a["curso"], _rotulo(a["competencia"]), _moeda(a["valor_aberto"]),
                    _moeda(a["valor_anterior"]), ROTULO_SITUACAO.get(a["situacao"], a["situacao"]),
                    a.get("situacao_matriculado") or ""])
    return Response("\ufeff" + buf.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename=inadimplencia_historico_{data}.csv"})


@inad_historico_bp.route("/api/inadimplencia/historico/rodada/<int:rodada_id>", methods=["DELETE"])
@so_admin
def api_inad_historico_apagar(rodada_id: int):
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            ok = dbh.apagar_ultima_rodada(cur, rodada_id)
        if not ok:
            conn.rollback()
            return jsonify({"ok": False, "error": "Só a última rodada pode ser apagada."}), 409
        conn.commit()
    finally:
        conn.close()
    return jsonify({"ok": True})


# ── Comissão (repasse da faculdade, 09/12/2026) ─────────────────────────────────────────────────

_CABECALHO_COMISSAO = {
    "rgmaluno": "rgm", "nrtitulo": "titulo", "tipotitulo": "tipo_titulo", "datapgto": "data_pgto",
    "tipopgto": "forma", "descricaocomissao": "descricao", "valorpago": "valor_pago", "valorcomissao": "valor_comissao",
}
_FORMATO_COMISSAO = ("Use a planilha de comissão (colunas RGM Aluno, Nr. Titulo, Data Pgto, Tipo Pgto., "
                     "Descrição Comissão, Valor Pago e Valor Comissão).")


def _chave(texto) -> str:
    import unicodedata

    t = unicodedata.normalize("NFKD", str(texto or "")).encode("ascii", "ignore").decode().lower()
    return "".join(ch for ch in t if ch.isalnum())


def ler_comissao(caminho: str) -> list[dict]:
    """Pagamentos da planilha "Comissão Detalhado": só o que o cálculo usa (sem nome do aluno)."""
    import openpyxl

    from services.inad_historico import pct_da_descricao

    wb = openpyxl.load_workbook(caminho, read_only=True, data_only=True)
    try:
        linhas = wb.worksheets[0].iter_rows(values_only=True)
        cab = next(linhas, None) or ()
        idx = {_CABECALHO_COMISSAO[_chave(h)]: i for i, h in enumerate(cab) if _chave(h) in _CABECALHO_COMISSAO}
        if not {"rgm", "data_pgto", "valor_comissao"} <= set(idx):
            raise ValueError(_FORMATO_COMISSAO)
        pega = lambda r, k: r[idx[k]] if k in idx and idx[k] < len(r) else None
        out = []
        for r in linhas:
            rgm, dia = pega(r, "rgm"), pega(r, "data_pgto")
            if rgm in (None, "") or not isinstance(dia, (datetime, date)):
                continue
            rgm = str(int(rgm)) if isinstance(rgm, (int, float)) else str(rgm).strip()
            out.append({
                "rgm": rgm, "titulo": str(pega(r, "titulo") or "").strip(),
                "tipo_titulo": str(pega(r, "tipo_titulo") or "").strip(),
                "data_pgto": dia.date() if isinstance(dia, datetime) else dia,
                "forma": str(pega(r, "forma") or "").strip(), "pct": pct_da_descricao(pega(r, "descricao")),
                "valor_pago": round(float(pega(r, "valor_pago") or 0), 2),
                "valor_comissao": round(float(pega(r, "valor_comissao") or 0), 2),
            })
        if not out:
            raise ValueError(_FORMATO_COMISSAO)
        return out
    finally:
        wb.close()


def _recalcular_repasse() -> None:
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            dbh.recalcular_repasse(cur)
        conn.commit()
    finally:
        conn.close()


@inad_historico_bp.route("/api/inadimplencia/historico/comissao", methods=["GET"])
@exige_pagina("update", "inadimplencia")
def api_inad_historico_comissao_info():
    return jsonify({"comissao": _com_leitura(dbh.resumo_comissao)})


@inad_historico_bp.route("/api/inadimplencia/historico/comissao", methods=["POST"])
@exige_pagina("update")
def api_inad_historico_comissao():
    f = request.files.get("file")
    if not f or not f.filename or not f.filename.lower().endswith(_EXTENSOES):
        return jsonify({"ok": False, "error": "Envie a planilha de comissão (.xlsx)."}), 400
    pasta = tempfile.mkdtemp(prefix="inad_com_")
    try:
        caminho = os.path.join(pasta, Path(f.filename).name)
        f.save(caminho)
        try:
            linhas = ler_comissao(caminho)
        except ValueError as e:
            return jsonify({"ok": False, "error": str(e)}), 400
        except Exception:
            current_app.logger.exception("inad_historico: planilha de comissão ilegível")
            return jsonify({"ok": False, "error": _FORMATO_COMISSAO}), 400
    finally:
        shutil.rmtree(pasta, ignore_errors=True)
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            novas = dbh.gravar_comissao(cur, linhas, Path(f.filename).name, session.get("username"))
            dbh.recalcular_repasse(cur)
            resumo = dbh.resumo_comissao(cur)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return jsonify({"ok": True, "linhas": len(linhas), "novas": novas, "comissao": resumo})
