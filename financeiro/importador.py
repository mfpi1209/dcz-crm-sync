"""Leitura e prévia do relatório de repasse/comissão da instituição.

Formato conhecido em 08/12/2026 ("repase geral.xlsx"): uma linha = uma baixa de
um título (parcela) de um aluno, com o valor pago e a comissão calculada pela
instituição. O arquivo não traz id de evento; a chave de idempotência é a
combinação dos campos que identificam a baixa (ver `chave_evento`).
"""
from __future__ import annotations

import csv
import hashlib
import io
import re
from collections import Counter, defaultdict

from .normaliza import chave_texto, data_br, mes, so_digitos, texto, valor_centavos

FONTE_REPASSE = "relatorio_repasse"
FORMATO_REPASSE = "repasse_comissao"
MAPEAMENTO_VERSAO = "repasse_comissao_v1"

# campo lógico → apelidos do cabeçalho (comparados por chave_texto)
COLUNAS = {
    "instituicao_codigo": ["CODIGO INSTITUICAO", "COD INSTITUICAO", "COD. INSTITUICAO"],
    "instituicao_nome": ["NOME INSTITUICAO", "INSTITUICAO"],
    "rgm": ["RGM ALUNO", "RGM"],
    "aluno_nome": ["NOME DO ALUNO", "NOME ALUNO", "ALUNO"],
    "curso": ["CURSO"],
    "titulo": ["NR. TITULO", "NR TITULO", "NUMERO TITULO", "TITULO"],
    "tipo_titulo": ["TIPO TITULO"],
    "data_pagamento": ["DATA PGTO", "DATA PGTO.", "DATA PAGAMENTO"],
    "tipo_pagamento": ["TIPO PGTO.", "TIPO PGTO", "TIPO PAGAMENTO"],
    "descricao_comissao": ["DESCRICAO COMISSAO"],
    "valor_pago": ["VALOR PAGO"],
    "valor_comissao": ["VALOR COMISSAO"],
    # opcional: no .zip, a planilha de onde veio a linha (rastreio; não entra na chave do evento)
    "arquivo_origem": ["ARQUIVO DE ORIGEM"],
}
OBRIGATORIAS = ("instituicao_codigo", "rgm", "titulo", "tipo_titulo", "data_pagamento", "tipo_pagamento", "valor_pago")
# Campos com dado pessoal: não saem nas respostas da API.
PII = ("aluno_nome",)


def hash_arquivo(conteudo: bytes) -> str:
    return hashlib.sha256(conteudo).hexdigest()


def detectar_colunas(cabecalho: list) -> tuple[dict, list]:
    norm = {i: chave_texto(h) for i, h in enumerate(cabecalho) if h is not None}
    mapa = {}
    for campo, apelidos in COLUNAS.items():
        for ap in apelidos:
            hit = next((i for i, h in norm.items() if h == chave_texto(ap) and i not in mapa.values()), None)
            if hit is not None:
                mapa[campo] = hit
                break
    faltando = [c for c in OBRIGATORIAS if c not in mapa]
    return mapa, faltando


def ler_arquivo(conteudo: bytes, nome: str) -> tuple[list, list[list]]:
    """(cabeçalho, linhas) de .zip, .xlsx ou .csv. Valores crus, sem conversão."""
    cab, linhas, _ = ler_arquivo_conferido(conteudo, nome)
    return cab, linhas


# Exportação do portal (09/12/2026): .zip com um .xlsx por relatório; cada .xlsx tem as abas
# "Conta Corrente Lançamentos" e "Comissão Detalhado" (a que vale). Na aba, o cabeçalho vem depois
# do logo, do título "Relatório Comissão (<polo>)" e da linha "Total Comissão: R$ <valor>".
ABA_DETALHE = "COMISSAO DETALHADO"
COLUNA_ARQUIVO = "Arquivo de origem"
MAX_ZIP_PLANILHAS = 500
MAX_ZIP_DESCOMPACTADO = 300 * 1024 * 1024
_EXT_PLANILHA = (".xlsx", ".xlsm", ".csv")


def _achar_cabecalho(rows: list) -> int | None:
    """Primeira linha (entre as 30 primeiras) que tem todas as colunas obrigatórias."""
    for i, r in enumerate(rows[:30]):
        if r and not detectar_colunas(list(r))[1]:
            return i
    return None


def _ler_xlsx(conteudo: bytes, nome: str) -> tuple[list, list[list], dict]:
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(conteudo), read_only=True, data_only=True)
    try:
        ws = next((w for w in wb.worksheets if chave_texto(w.title) == ABA_DETALHE), wb.worksheets[0])
        rows = [list(r) for r in ws.iter_rows(values_only=True)]
        aba = ws.title
    finally:
        wb.close()
    h = _achar_cabecalho(rows)
    h = 0 if h is None else h          # formato antigo: cabeçalho na 1ª linha
    titulo, declarada = None, None
    for r in rows[:h]:
        cel = [c for c in r if c not in (None, "")]
        for j, c in enumerate(cel):
            k = chave_texto(c) if isinstance(c, str) else ""
            if k.startswith("RELATORIO") and titulo is None:
                titulo = texto(c)
            if k.startswith("TOTAL COMISSAO") and j + 1 < len(cel):
                try:
                    declarada = valor_centavos(cel[j + 1])
                except ValueError:
                    declarada = None
    cab = rows[h] if rows else []
    linhas = [r for r in rows[h + 1:] if r and any(c not in (None, "") for c in r)]
    info = {"arquivo": nome, "aba": aba, "titulo": titulo, "linhas": len(linhas), "comissao_declarada": declarada}
    return cab, linhas, info


def _ler_csv(conteudo: bytes) -> tuple[list, list[list]]:
    for enc in ("utf-8-sig", "cp1252", "latin-1"):
        try:
            txt = conteudo.decode(enc)
            break
        except UnicodeDecodeError:
            continue
    dial = csv.Sniffer().sniff(txt[:4096], delimiters=";,\t") if txt.strip() else csv.excel
    rows = [r for r in csv.reader(io.StringIO(txt), dial) if any(c.strip() for c in r)]
    return (rows[0] if rows else []), rows[1:]


def _ler_um(conteudo: bytes, nome: str) -> tuple[list, list[list], dict]:
    if (nome or "").lower().endswith((".xlsx", ".xlsm")):
        return _ler_xlsx(conteudo, nome)
    cab, linhas = _ler_csv(conteudo)
    return cab, linhas, {"arquivo": nome, "aba": None, "titulo": None, "linhas": len(linhas), "comissao_declarada": None}


def _comissao_lida(cab: list, linhas: list[list]) -> int | None:
    """Soma da coluna Valor Comissão do arquivo (para conferir com o total declarado no topo)."""
    mapa, _ = detectar_colunas(cab)
    idx = mapa.get("valor_comissao")
    if idx is None:
        return None
    soma = 0
    for r in linhas:
        try:
            soma += valor_centavos(r[idx] if idx < len(r) else None) or 0
        except ValueError:
            return None
    return soma


def ler_arquivo_conferido(conteudo: bytes, nome: str) -> tuple[list, list[list], list[dict]]:
    """(cabeçalho, linhas, conferência por arquivo). Um .zip vira uma tabela só, com a coluna
    "Arquivo de origem"; as colunas de cada planilha são casadas pelo nome (a ordem pode mudar)."""
    if not (nome or "").lower().endswith(".zip"):
        cab, linhas, info = _ler_um(conteudo, nome)
        info["comissao_lida"] = _comissao_lida(cab, linhas)
        return cab, linhas, [info]
    import zipfile
    try:
        z = zipfile.ZipFile(io.BytesIO(conteudo))
    except zipfile.BadZipFile as e:
        raise ValueError("Arquivo .zip inválido.") from e
    itens = sorted((i for i in z.infolist() if not i.is_dir() and "__MACOSX" not in i.filename
                    and i.filename.lower().endswith(_EXT_PLANILHA)), key=lambda i: i.filename)
    if not itens:
        raise ValueError("O .zip não tem planilha (.xlsx ou .csv).")
    if len(itens) > MAX_ZIP_PLANILHAS:
        raise ValueError(f"O .zip tem {len(itens)} planilhas; o limite é {MAX_ZIP_PLANILHAS}.")
    if sum(i.file_size for i in itens) > MAX_ZIP_DESCOMPACTADO:
        raise ValueError("O .zip descompactado passa de 300 MB.")
    cab_final: list = []
    chaves: list[str] = []
    linhas_final: list[list] = []
    conferencia = []
    for it in itens:
        arq = it.filename.rsplit("/", 1)[-1]
        cab, linhas, info = _ler_um(z.read(it), arq)
        faltando = detectar_colunas(cab)[1]
        if faltando:
            raise ValueError(f"{arq}: colunas obrigatórias ausentes ({', '.join(faltando)}). Aba lida: {info['aba'] or '—'}.")
        if not cab_final:
            cab_final = [h for h in cab if h not in (None, "")]
            chaves = [chave_texto(h) for h in cab_final]
        pos = {chave_texto(h): j for j, h in enumerate(cab) if h not in (None, "")}
        for r in linhas:
            linhas_final.append([r[pos[k]] if k in pos and pos[k] < len(r) else None for k in chaves] + [arq])
        info["comissao_lida"] = _comissao_lida(cab, linhas)
        conferencia.append(info)
    return cab_final + [COLUNA_ARQUIVO], linhas_final, conferencia


def anexar_conferencia(previa: dict, conferencia: list[dict]) -> dict:
    """Põe na prévia a conferência por arquivo e avisa quando a soma da comissão difere do
    "Total Comissão" declarado no topo da planilha (diferença de até 1 centavo por arquivo tolerada)."""
    if not previa.get("ok"):
        return previa
    div = [c for c in conferencia if c.get("comissao_declarada") is not None and c.get("comissao_lida") is not None
           and abs(c["comissao_declarada"] - c["comissao_lida"]) > 1]
    for c in conferencia:
        c["confere"] = None if c.get("comissao_declarada") is None or c.get("comissao_lida") is None else c not in div
    previa["totais"]["arquivos"] = conferencia
    if div:
        previa["totais"]["aviso"] = (f"Total de comissão diferente do declarado em {len(div)} de {len(conferencia)} arquivo(s): "
                                     + ", ".join(c["arquivo"] for c in div[:5]) + ("…" if len(div) > 5 else "") + ".")
    return previa


def natureza(tipo_pagamento: str | None, valor_pago: int | None) -> str:
    t = chave_texto(tipo_pagamento)
    if t == "CANCELAMENTO":
        return "cancelamento"
    if t.startswith("ISENCAO"):
        return "isencao"
    if "ESTORNO" in t:
        return "estorno"
    if valor_pago:
        return "pagamento"
    return "baixa_sem_valor"


_PCT = re.compile(r"(\d+(?:[.,]\d+)?)\s*%")
_TITULO = re.compile(r"^(\d{2})([12])(\d{2})/(\d{2})$")


def ler_descricao_comissao(desc: str | None) -> tuple[str | None, str | None]:
    """'Comissão por percentual de 30.00% -> Padrão' → ('30.00', 'Padrão')."""
    if not desc:
        return None, None
    m = _PCT.search(desc)
    pct = m.group(1).replace(",", ".") if m else None
    cat = desc.split("->", 1)[1].strip() if "->" in desc else None
    return pct, cat


def dica_titulo(titulo: str | None) -> dict | None:
    """'26203/06' → ciclo 2026/2, parcela 3 de 6. HIPÓTESE: só usada se o formato for validado."""
    m = _TITULO.match((titulo or "").strip())
    if not m:
        return None
    return {"ciclo": f"20{m.group(1)}/{m.group(2)}", "parcela": int(m.group(3)), "total": int(m.group(4))}


def normalizar(bruto: dict) -> tuple[dict, list[str]]:
    erros = []
    n = {
        "instituicao_codigo": so_digitos(bruto.get("instituicao_codigo")) or None,
        "instituicao_nome": texto(bruto.get("instituicao_nome")),
        "rgm": so_digitos(bruto.get("rgm")) or None,
        "curso": texto(bruto.get("curso")),
        "titulo": texto(bruto.get("titulo")),
        "rubrica": texto(bruto.get("tipo_titulo")),
        "tipo_pagamento": texto(bruto.get("tipo_pagamento")),
        "descricao_comissao": texto(bruto.get("descricao_comissao")),
    }
    for campo, fn in (("data_pagamento", data_br), ("valor_pago", valor_centavos), ("valor_comissao", valor_centavos)):
        try:
            n[campo] = fn(bruto.get(campo))
        except ValueError as e:
            n[campo] = None
            erros.append(str(e))
    for c in ("instituicao_codigo", "rgm", "titulo", "rubrica", "data_pagamento", "tipo_pagamento"):
        if not n.get(c):
            erros.append(f"{c} ausente")
    if n.get("valor_pago") is None:
        erros.append("valor_pago ausente")
    elif n["valor_pago"] < 0:
        erros.append("valor_pago negativo (estorno sem regra de tratamento)")
    if n.get("valor_comissao") is not None and n["valor_comissao"] < 0:
        erros.append("valor_comissao negativo (estorno sem regra de tratamento)")
    pct, cat = ler_descricao_comissao(n["descricao_comissao"])
    n["percentual_reportado"] = pct
    n["categoria_comissao"] = cat
    n["natureza"] = natureza(n["tipo_pagamento"], n.get("valor_pago"))
    n["titulo_dica"] = dica_titulo(n["titulo"])
    if n.get("data_pagamento"):
        n["data_pagamento"] = n["data_pagamento"].isoformat()
    return n, erros


def chave_evento(n: dict) -> str:
    partes = [FONTE_REPASSE, n.get("instituicao_codigo"), n.get("rgm"), n.get("titulo"), chave_texto(n.get("rubrica")),
              n.get("data_pagamento"), chave_texto(n.get("tipo_pagamento")), n.get("valor_pago"), n.get("valor_comissao")]
    return hashlib.sha256("|".join("" if p is None else str(p) for p in partes).encode()).hexdigest()


def chave_base(n: dict) -> str:
    """A mesma baixa sem o valor da comissão (auditoria 10/12/2026): se a instituição corrigir a comissão
    num relatório posterior, a chave do evento muda, mas a base não — a linha não entra de novo."""
    partes = [FONTE_REPASSE, n.get("instituicao_codigo"), n.get("rgm"), n.get("titulo"), chave_texto(n.get("rubrica")),
              n.get("data_pagamento"), chave_texto(n.get("tipo_pagamento")), n.get("valor_pago")]
    return hashlib.sha256("|".join("" if p is None else str(p) for p in partes).encode()).hexdigest()


REVISADA = "comissão revisada pela instituição"


def preparar(cabecalho: list, linhas: list[list], chaves_existentes: set[str], bases_existentes: dict | None = None) -> dict:
    """Prévia sem gravar: status por linha e totais. Nada ausente vira zero."""
    mapa, faltando = detectar_colunas(cabecalho)
    if faltando:
        return {"ok": False, "erro": "Colunas obrigatórias ausentes: " + ", ".join(faltando),
                "cabecalho": [str(h) for h in cabecalho], "linhas": []}
    out, vistas = [], set()
    tot = Counter()
    por_nat = defaultdict(lambda: {"linhas": 0, "valor_pago": 0, "valor_comissao": 0})
    por_mes = defaultdict(lambda: {"linhas": 0, "valor_pago": 0, "valor_comissao": 0})
    datas = []
    for i, row in enumerate(linhas, start=2):
        bruto = {campo: (row[idx] if idx < len(row) else None) for campo, idx in mapa.items()}
        bruto_json = {k: (v if isinstance(v, (str, int, float)) or v is None else str(v)) for k, v in bruto.items()}
        n, erros = normalizar(bruto)
        if erros:
            status, ch = "invalida", None
        else:
            ch = chave_evento(n)
            if ch in vistas:
                status = "duplicada_arquivo"
            elif ch in chaves_existentes:
                status = "ja_importada"
            elif bases_existentes and chave_base(n) in bases_existentes:
                # mesma baixa, comissão diferente: não soma de novo; vira pendência na publicação
                status = "ja_importada"
                tot["comissao_revisada"] += 1
                erros.append(f"{REVISADA}: antes {bases_existentes[chave_base(n)]}, agora {n.get('valor_comissao')} "
                             "(centavos); não somado, vira pendência")
            else:
                status = "valida"
            vistas.add(ch)
        tot[status] += 1
        if status == "valida":
            for agg, k in ((por_nat, n["natureza"]), (por_mes, (n["data_pagamento"] or "")[:7] or "sem_data")):
                agg[k]["linhas"] += 1
                agg[k]["valor_pago"] += n["valor_pago"] or 0
                agg[k]["valor_comissao"] += n["valor_comissao"] or 0
            datas.append(n["data_pagamento"])
        out.append({"n_linha": i, "chave_evento": ch, "status": status, "bruto": bruto_json,
                    "normalizado": n, "erro": "; ".join(erros) or None})
    return {
        "ok": True,
        "mapeamento": {k: str(cabecalho[v]) for k, v in mapa.items()},
        "linhas": out,
        "totais": {
            "linhas": len(linhas),
            "validas": tot["valida"],
            "duplicadas_arquivo": tot["duplicada_arquivo"],
            "ja_importadas": tot["ja_importada"],
            "comissao_revisada": tot["comissao_revisada"],
            "invalidas": tot["invalida"],
            # somas das linhas válidas (centavos): o que o aluno pagou e a comissão do relatório
            "valor_pago": sum(v["valor_pago"] for v in por_nat.values()),
            "valor_comissao": sum(v["valor_comissao"] for v in por_nat.values()),
            "por_natureza": dict(por_nat),
            "por_mes_pagamento": dict(sorted(por_mes.items())),
            "competencia": "desconhecida (o relatório não traz competência; depende do calendário)",
            "periodo_pagamento": [min(datas), max(datas)] if datas else None,
        },
    }


def meses_do_periodo(ini: str | None, fim: str | None) -> list:
    from datetime import date
    from .normaliza import soma_meses
    if not ini or not fim:
        return []
    a, b = mes(date.fromisoformat(ini)), mes(date.fromisoformat(fim))
    out = []
    while a <= b:
        out.append(a)
        a = soma_meses(a, 1)
    return out
