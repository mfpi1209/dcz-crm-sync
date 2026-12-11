"""
Leitura das telas Campanhas (Hoje, Funil, Mídia) sobre `leads_midia` (banco google_ads).

Só SQL sobre a tabela pronta: nada de Bwipo nem de dcz_sync. Toda contagem exclui `cancelado`;
todo agrupamento por dia/hora usa America/Sao_Paulo. Métrica que depende de `primeiro_contato_em`
(o Bwipo não entrega) responde `{"disponivel": False}` enquanto a coluna estiver vazia.
"""

from __future__ import annotations

import calendar
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

BRT = timezone(timedelta(hours=-3))  # sem horário de verão desde 2019
TZ_SQL = "America/Sao_Paulo"
_LOCAL = f"(criado_em AT TIME ZONE '{TZ_SQL}')"
MOTIVO_SEM_CONTATO = "primeiro contato não é entregue pelo Bwipo"
DIAS_GRAFICO = 30  # gráfico de leads por dia da aba Hoje


def acumular_por_hora(contagens: dict, ate_hora: int = 23) -> list[int]:
    """Contagem por hora (0-23) -> acumulado de 0 até `ate_hora`."""
    out, total = [], 0
    for h in range(ate_hora + 1):
        total += int(contagens.get(h, 0))
        out.append(total)
    return out


def mediana(valores) -> float | None:
    v = sorted(x for x in valores if x is not None)
    if not v:
        return None
    m = len(v) // 2
    return float(v[m]) if len(v) % 2 else (v[m - 1] + v[m]) / 2


def _series(linhas, dias: dict, ate_hora: int, chave_idx) -> dict:
    """linhas (dia, hora, origem, curso, n) -> {chave: {serie: acumulado}} para as 3 séries."""
    por = defaultdict(lambda: {s: defaultdict(int) for s in dias})
    for dia, hora, origem, curso, n in linhas:
        serie = next((s for s, d in dias.items() if d == dia), None)
        if serie is None:
            continue
        chave = chave_idx(origem, curso)
        por[chave][serie][int(hora)] += int(n)
    return {c: {s: acumular_por_hora(h, ate_hora) for s, h in series.items()} for c, series in por.items()}


def hoje(cur, agora: datetime, dia: date | None = None) -> dict:
    """Leads de um dia (hoje, até agora; dia passado, inteiro) contra o dia anterior no mesmo horário."""
    agora = agora.astimezone(BRT)
    e_hoje = dia is None or dia >= agora.date()
    dia_hoje, hora = (agora.date(), agora.hour) if e_hoje else (dia, 23)
    # Comparação com ontem no mesmo horário; há 7 dias fica só como linha de contexto do gráfico.
    dias = {"hoje": dia_hoje, "ontem": dia_hoje - timedelta(days=1), "semana_-1": dia_hoje - timedelta(days=7)}

    cur.execute(
        f"""
        SELECT {_LOCAL}::date AS dia, EXTRACT(HOUR FROM {_LOCAL})::int AS hora,
               COALESCE(origem_lead, 'pendente'), COALESCE(NULLIF(curso, ''), '(sem curso)'), count(*)
        FROM leads_midia
        WHERE NOT cancelado AND {_LOCAL}::date = ANY(%s)
        GROUP BY 1, 2, 3, 4
        """,
        (list(dias.values()),),
    )
    linhas = cur.fetchall()
    total = _series(linhas, dias, hora, lambda o, c: "total").get("total") or {s: [0] * (hora + 1) for s in dias}

    cur.execute("SELECT count(primeiro_contato_em) FROM leads_midia WHERE NOT cancelado")
    r = cur.fetchone()
    tem_contato = bool(r and r[0])

    cur.execute(
        f"""
        SELECT COALESCE(atendente_nome, '(sem atendente)') AS atendente, count(*) AS recebidos,
               count(*) FILTER (WHERE primeiro_contato_em IS NOT NULL) AS tocados
        FROM leads_midia
        WHERE NOT cancelado AND {_LOCAL}::date = %s
        GROUP BY atendente_nome ORDER BY recebidos DESC
        """,
        (dia_hoje,),
    )
    recebidos = [
        {"atendente": a, "recebidos": int(n), "tocados": int(t) if tem_contato else None}
        for a, n, t in cur.fetchall()
    ]

    indisponivel = {"disponivel": False, "motivo": MOTIVO_SEM_CONTATO}
    fila, med = indisponivel, indisponivel
    if tem_contato:
        cur.execute(
            """
            SELECT COALESCE(atendente_nome, '(sem atendente)') AS atendente, count(*) AS leads,
                   max(EXTRACT(EPOCH FROM (NOW() - criado_em))) AS espera
            FROM leads_midia
            WHERE NOT cancelado AND status = 'OPEN' AND primeiro_contato_em IS NULL
            GROUP BY atendente_nome ORDER BY espera DESC
            """
        )
        fila = {"disponivel": True, "itens": [
            {"atendente": a, "leads": int(n), "espera_max_s": float(e)} for a, n, e in cur.fetchall()]}
        cur.execute(
            f"""
            SELECT {_LOCAL}::date AS dia,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (primeiro_contato_em - criado_em)))
            FROM leads_midia
            WHERE NOT cancelado AND primeiro_contato_em IS NOT NULL AND {_LOCAL}::date = ANY(%s)
            GROUP BY dia
            """,
            (list(dias.values()),),
        )
        por_dia = {d: float(m) for d, m in cur.fetchall()}
        med = {
            "disponivel": True,
            "hoje_s": por_dia.get(dias["hoje"]),
            "semanas_anteriores_s": {s: por_dia[d] for s, d in dias.items() if s != "hoje" and d in por_dia},
        }

    # Leads por dia nos últimos DIAS_GRAFICO dias, por origem (hoje incluído, até agora).
    ini_dias = dia_hoje - timedelta(days=DIAS_GRAFICO - 1)
    cur.execute(
        f"""
        SELECT {_LOCAL}::date AS dia, COALESCE(origem_lead, 'pendente'), count(*)
        FROM leads_midia
        WHERE NOT cancelado AND criado_em >= %s
        GROUP BY 1, 2
        """,
        (datetime(ini_dias.year, ini_dias.month, ini_dias.day, tzinfo=BRT),),
    )
    por_dia_map = {ini_dias + timedelta(days=i): {} for i in range(DIAS_GRAFICO)}
    for dia, origem, n in cur.fetchall():
        if dia in por_dia_map:
            por_dia_map[dia][origem] = por_dia_map[dia].get(origem, 0) + int(n)
    por_dia = [{"dia": d.isoformat(), "total": sum(v.values()), "por_origem": v} for d, v in sorted(por_dia_map.items())]

    # Mesmo dia do mês anterior (31/03 → 28 ou 29/02), até a mesma hora quando o dia mostrado é hoje.
    ano, mes = (dia_hoje.year, dia_hoje.month - 1) if dia_hoje.month > 1 else (dia_hoje.year - 1, 12)
    dia_mes = date(ano, mes, min(dia_hoje.day, calendar.monthrange(ano, mes)[1]))
    if dia_mes < INICIO_DADOS:
        mes_anterior = {"disponivel": False, "dia": dia_mes.isoformat(),
                        "motivo": f"os leads começam em {INICIO_DADOS:%d/%m/%Y}"}
    else:
        cur.execute(
            f"""
            SELECT count(*) FROM leads_midia
            WHERE NOT cancelado AND {_LOCAL}::date = %s AND EXTRACT(HOUR FROM {_LOCAL}) <= %s
            """,
            (dia_mes, hora),
        )
        r = cur.fetchone()
        mes_anterior = {"disponivel": True, "dia": dia_mes.isoformat(), "total": int((r or (0,))[0] or 0)}

    # Evolução diária desde o início dos dados: leads criados (dia em BRT) e matrículas (data da matrícula).
    # Uma linha por dia; o front agrupa por semana/mês e compara com o período anterior.
    cur.execute(
        f"""
        SELECT {_LOCAL}::date AS dia, count(*) FROM leads_midia
        WHERE NOT cancelado AND {_LOCAL}::date BETWEEN %s AND %s
        GROUP BY 1
        """,
        (INICIO_DADOS, dia_hoje),
    )
    ev_leads = {d: int(n) for d, n in cur.fetchall()}
    cur.execute(
        """
        SELECT matricula_em, count(DISTINCT rgm) FROM leads_midia
        WHERE NOT cancelado AND COALESCE(rgm, '') <> '' AND matricula_em BETWEEN %s AND %s
        GROUP BY 1
        """,
        (INICIO_DADOS, dia_hoje),
    )
    ev_mat = {d: int(n) for d, n in cur.fetchall()}
    evolucao = [
        {"dia": (INICIO_DADOS + timedelta(days=i)).isoformat(),
         "leads": ev_leads.get(INICIO_DADOS + timedelta(days=i), 0),
         "matriculas": ev_mat.get(INICIO_DADOS + timedelta(days=i), 0)}
        for i in range(max((dia_hoje - INICIO_DADOS).days + 1, 0))
    ]
    investimento = _investimento_dia(cur, evolucao, dia_hoje)

    return {
        "dia": dia_hoje.isoformat(),
        "mes_anterior": mes_anterior,
        "evolucao": evolucao,
        "investimento_meta": investimento,
        "e_hoje": e_hoje,
        "por_hora": total,
        "por_dia": por_dia,
        "por_origem": _series(linhas, dias, hora, lambda o, c: o),
        "por_curso": _series(linhas, dias, hora, lambda o, c: c),
        "recebidos_por_atendente": recebidos,
        "fila": fila,
        "mediana_primeiro_contato": med,
    }


# ---------------------------------------------------------------------------
# Investimento da Meta (tabela meta_ads_insights, job services.meta_ads)
# ---------------------------------------------------------------------------

SEM_INVESTIMENTO = {"disponivel": False, "motivo": "o gasto da Meta ainda não foi sincronizado (META_ADS_TOKEN)"}


def _tem_meta_ads(cur) -> bool:
    cur.execute("SELECT to_regclass('meta_ads_insights') IS NOT NULL")
    r = cur.fetchone()
    return bool(r and r[0])


def _div(a, b) -> float | None:
    return round(a / b, 2) if b else None


def _investimento_dia(cur, evolucao: list[dict], dia: date) -> dict:
    """Põe gasto_meta e leads_meta (leads do CRM com origem Meta) em cada dia da evolução; devolve o card do dia."""
    if not _tem_meta_ads(cur):
        return dict(SEM_INVESTIMENTO)
    cur.execute(
        "SELECT dia, sum(gasto), sum(conversas), max(sincronizado_em) FROM meta_ads_insights "
        "WHERE dia BETWEEN %s AND %s GROUP BY dia",
        (INICIO_DADOS, dia),
    )
    gasto, conversas, atualizado = {}, {}, None
    for d, g, c, s in cur.fetchall():
        gasto[d], conversas[d] = float(g or 0), int(c or 0)
        atualizado = max(atualizado, s) if atualizado and s else (s or atualizado)
    cur.execute(
        f"""
        SELECT {_LOCAL}::date AS dia, count(*) FROM leads_midia
        WHERE NOT cancelado AND origem_lead = 'meta' AND {_LOCAL}::date BETWEEN %s AND %s
        GROUP BY 1
        """,
        (INICIO_DADOS, dia),
    )
    leads = {d: int(n) for d, n in cur.fetchall()}
    for e in evolucao:
        d = date.fromisoformat(e["dia"])
        e["gasto_meta"] = round(gasto.get(d, 0.0), 2)
        e["leads_meta"] = leads.get(d, 0)
    ontem = dia - timedelta(days=1)
    g, l = gasto.get(dia, 0.0), leads.get(dia, 0)
    return {
        "disponivel": True, "dia": dia.isoformat(), "gasto": round(g, 2), "gasto_ontem": round(gasto.get(ontem, 0.0), 2),
        "leads_meta": l, "conversas": conversas.get(dia, 0), "custo_lead": _div(g, l),
        "atualizado_em": atualizado.isoformat() if atualizado else None,
    }


def _soma_inv(a: dict, b: dict) -> dict:
    return {k: round(a.get(k, 0) + b.get(k, 0), 2) if k.startswith("gasto") else a.get(k, 0) + b.get(k, 0)
            for k in ("gasto", "gasto_maduras", "impressoes", "cliques", "conversas", "leads_meta")}


def _investimento_midia(cur, per: dict, meta: dict) -> dict:
    """Gasto da Meta no período ligado às linhas da aba Campanhas (anúncio pelo id; conjunto e campanha pelo nome).

    Custo por lead = gasto do período ÷ leads do período (maduras + maturando).
    Custo por matrícula = gasto das semanas maduras ÷ matrículas dessas semanas (as recentes ainda não tiveram tempo).
    Anúncio, conjunto ou campanha que gastou e não trouxe lead entra na lista com zero leads.
    """
    if not _tem_meta_ads(cur) or not per.get("ini"):
        return dict(SEM_INVESTIMENTO)
    cur.execute(
        """
        SELECT ad_id, (array_agg(ad_nome ORDER BY dia DESC))[1], (array_agg(conjunto_nome ORDER BY dia DESC))[1],
               (array_agg(campanha_nome ORDER BY dia DESC))[1], sum(gasto),
               COALESCE(sum(gasto) FILTER (WHERE dia BETWEEN %s::date AND %s::date), 0),
               sum(impressoes), sum(cliques), sum(conversas), sum(leads_meta), max(sincronizado_em)
        FROM meta_ads_insights WHERE dia BETWEEN %s AND %s
        GROUP BY ad_id
        """,
        (per.get("maduras_ini"), per.get("maduras_fim"), per["ini"], per["fim"]),
    )
    por = {"por_anuncio": {}, "por_conjunto": {}, "por_campanha": {}}
    nomes, total, atualizado = {}, {}, None
    for ad, nome, conj, camp, g, gm, imp, cli, conv, lm, sinc in cur.fetchall():
        inv = {"gasto": float(g or 0), "gasto_maduras": float(gm or 0), "impressoes": int(imp or 0),
               "cliques": int(cli or 0), "conversas": int(conv or 0), "leads_meta": int(lm or 0)}
        nomes[ad] = nome
        for dim, chave in (("por_anuncio", ad), ("por_conjunto", conj or "(sem conjunto)"), ("por_campanha", camp or "(sem campanha)")):
            por[dim][chave] = _soma_inv(por[dim].get(chave, {}), inv)
        total = _soma_inv(total, inv)
        atualizado = max(atualizado, sinc) if atualizado and sinc else (sinc or atualizado)

    def _custos(item: dict, inv: dict) -> None:
        leads = item["maduras"]["leads"] + item["maturando"]["leads"]
        item["investimento"] = {**inv, "custo_lead": _div(inv["gasto"], leads),
                                "custo_matricula": _div(inv["gasto_maduras"], item["maduras"]["matriculas"])}

    for dim, mapa in por.items():
        itens = meta.get(dim, [])
        vistos = set()
        for item in itens:
            if dim == "por_anuncio" and nomes.get(item["chave"]):
                item["nome"] = nomes[item["chave"]]
            if item["chave"] in mapa:
                vistos.add(item["chave"])
                _custos(item, mapa[item["chave"]])
        for chave, inv in mapa.items():
            if chave not in vistos and inv["gasto"] > 0:
                novo = {"chave": chave, "maduras": dict(_VAZIO), "maturando": dict(_VAZIO), "sem_lead": True}
                if dim == "por_anuncio" and nomes.get(chave):
                    novo["nome"] = nomes[chave]
                _custos(novo, inv)
                itens.append(novo)
        meta[dim] = itens

    camp = meta.get("por_campanha", [])
    leads = sum(i["maduras"]["leads"] + i["maturando"]["leads"] for i in camp)
    leads_mad = sum(i["maduras"]["leads"] for i in camp)
    mat = sum(i["maduras"]["matriculas"] for i in camp)
    return {
        "disponivel": True, **{k: (round(v, 2) if isinstance(v, float) else v) for k, v in total.items()},
        "leads_crm": leads, "leads_crm_maduras": leads_mad, "matriculas_maduras": mat,
        "custo_lead": _div(total.get("gasto", 0), leads), "custo_matricula": _div(total.get("gasto_maduras", 0), mat),
        "atualizado_em": atualizado.isoformat() if atualizado else None,
    }


# ---------------------------------------------------------------------------
# Funil
# ---------------------------------------------------------------------------

DIAS_MATURACAO = 10
_ETAPAS = ("criado", "primeiro_contato", "atendimento", "matricula")


def semana_madura(inicio_semana: date, hoje: date) -> bool:
    """Semana de entrada (segunda a domingo) amadurece 10 dias depois do seu último dia."""
    return (hoje - (inicio_semana + timedelta(days=6))).days >= DIAS_MATURACAO


def _taxa(parte, todo) -> float | None:
    return round(parte / todo, 4) if todo else None


def _inicio_janela(hoje: date, semanas: int) -> datetime:
    segunda = hoje - timedelta(days=hoje.weekday())
    ini = segunda - timedelta(weeks=semanas - 1)
    return datetime(ini.year, ini.month, ini.day, tzinfo=BRT)


def _meia_noite(d: date) -> datetime:
    return datetime(d.year, d.month, d.day, tzinfo=BRT)


def janela(hoje: date, semanas: int = 12, ini: date | None = None, fim: date | None = None) -> tuple[datetime, datetime]:
    """Limites [a, b) da data de entrada do lead. Sem datas escolhidas: as últimas `semanas` semanas até hoje."""
    a = _meia_noite(ini) if ini else _inicio_janela(hoje, semanas)
    b = _meia_noite(min(fim or hoje, hoje)) + timedelta(days=1)
    return a, b


def funil(cur, hoje: date, semanas: int = 12, ini_dia: date | None = None, fim_dia: date | None = None) -> dict:
    ini, fim = janela(hoje, semanas, ini_dia, fim_dia)

    cur.execute(
        """
        SELECT count(*) AS criados, count(primeiro_contato_em), count(atendimento_em), count(DISTINCT rgm) FILTER (WHERE matricula_em IS NOT NULL)
        FROM leads_midia
        WHERE NOT cancelado AND criado_em >= %s AND criado_em < %s
        """,
        (ini, fim),
    )
    r = cur.fetchone() or (0, 0, 0, 0)
    totais = dict(zip(_ETAPAS, (int(x or 0) for x in r)))
    etapas, anterior = [], None
    for nome in _ETAPAS:
        total = totais[nome]
        disponivel = nome in ("criado", "matricula") or total > 0
        taxa = _taxa(total, anterior) if (disponivel and anterior is not None) else None
        etapas.append({"etapa": nome, "total": total, "taxa_desde_anterior": taxa, "disponivel": disponivel})
        if disponivel:
            anterior = total

    cur.execute(
        f"""
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (primeiro_contato_em - criado_em)) / 86400),
               percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (atendimento_em - primeiro_contato_em)) / 86400),
               percentile_cont(0.5) WITHIN GROUP (ORDER BY (matricula_em - {_LOCAL}::date))
                   FILTER (WHERE matricula_em >= {_LOCAL}::date) AS medianas
        FROM leads_midia
        WHERE NOT cancelado AND criado_em >= %s AND criado_em < %s
        """,
        (ini, fim),
    )
    m = cur.fetchone() or (None, None, None)
    chaves = ("criado_para_primeiro_contato", "primeiro_contato_para_atendimento", "criado_para_matricula")
    medianas = {k: round(float(v), 2) for k, v in zip(chaves, m) if v is not None}

    cur.execute(
        """
        SELECT COALESCE(etapa, '(sem etapa)') AS etapa, COALESCE(origem_lead, 'pendente'), motivo_perda,
               count(*) AS motivos
        FROM leads_midia
        WHERE NOT cancelado AND status = 'LOST' AND criado_em >= %s AND criado_em < %s
        GROUP BY 1, 2, 3 ORDER BY motivos DESC
        """,
        (ini, fim),
    )
    motivos = [
        {"etapa": e, "origem": o, "motivo": mt or "(sem motivo)", "total": int(n)} for e, o, mt, n in cur.fetchall()
    ]

    cur.execute(
        f"""
        SELECT date_trunc('week', {_LOCAL})::date AS semana, count(*), count(DISTINCT rgm) FILTER (WHERE matricula_em IS NOT NULL)
        FROM leads_midia
        WHERE NOT cancelado AND criado_em >= %s AND criado_em < %s
        GROUP BY semana ORDER BY semana
        """,
        (ini, fim),
    )
    maduras, maturando = [], []
    for inicio, leads, mats in cur.fetchall():
        item = {"semana": inicio.isoformat(), "leads": int(leads), "matriculas": int(mats), "taxa": _taxa(mats, leads)}
        (maduras if semana_madura(inicio, hoje) else maturando).append(item)

    return {
        "etapas": etapas,
        "mediana_dias_entre_etapas": medianas,
        "motivos_perda": motivos,
        "semanas": {"maduras": maduras, "maturando": maturando},
        "atribuicao": atribuicao(cur, ini, fim),
        "leads_por_origem": _leads_por_origem(cur, ini, fim),
        "outras_detalhe": _outras_detalhe(cur, ini, fim),
        "google_detalhe": _google_detalhe(cur, ini, fim),
        "organico_detalhe": _organico_detalhe(cur, ini, fim),
        "desde": max(ini.date(), INICIO_DADOS).isoformat(),
        "ate": (fim - timedelta(days=1)).date().isoformat(),
    }


# ---------------------------------------------------------------------------
# Atribuição da matrícula: último canal antes de matricular (10/12/2026)
# ---------------------------------------------------------------------------

_SEM_ORIGEM = {"pendente", "", None}


def _leads_por_origem(cur, ini, fim) -> dict:
    """Leads criados na janela por origem do lead (para pôr ao lado das matrículas de cada canal)."""
    cur.execute(
        """
        SELECT COALESCE(origem_lead, 'pendente'), count(*) FROM leads_midia
        WHERE NOT cancelado AND criado_em >= %s AND criado_em < %s GROUP BY 1
        """,
        (ini, fim),
    )
    return {o: int(n) for o, n in cur.fetchall()}


# O que é "Outras" de verdade: a fonte do rastro que não é Google nem Meta (utm_source como chatgpt.com, bing;
# sem ela, o primeiro outro campo de rastro preenchido).
_FONTE_OUTRAS = (
    "COALESCE(NULLIF(lower(trim(utm_source)), ''), "
    "'utm_medium: ' || NULLIF(trim(utm_medium), ''), 'utm_content: ' || NULLIF(trim(utm_content), ''), "
    "'utm_term: ' || NULLIF(trim(utm_term), ''), 'anúncio: ' || NULLIF(trim(ad_campanha_nome), ''), "
    "'(sem detalhe)')"
)


def _detalhe_origem(cur, ini, fim, origem: str, expr: str, com_site: bool = False) -> list[dict]:
    """Leads de uma origem criados na janela, abertos por `expr` (fonte ou site), com as matrículas desses leads.
    Com `com_site`, cada fonte vem também separada pelo site (ex.: chatgpt.com · Cruzeiro EAD)."""
    site = f", {_SITE} AS site" if com_site else ""
    grupo = "1, 2" if com_site else "1"
    cur.execute(
        f"""
        SELECT {expr} AS fonte{site}, count(*),
               count(DISTINCT rgm) FILTER (WHERE matricula_em IS NOT NULL)
        FROM leads_midia
        WHERE NOT cancelado AND origem_lead = %s AND criado_em >= %s AND criado_em < %s
        GROUP BY {grupo} ORDER BY {len(grupo.split(',')) + 1} DESC, 1 LIMIT 15
        """,
        (origem, ini, fim),
    )
    if com_site:
        return [{"fonte": f, "site": st, "leads": int(n), "matriculas": int(m)} for f, st, n, m in cur.fetchall()]
    return [{"fonte": f, "leads": int(n), "matriculas": int(m)} for f, n, m in cur.fetchall()]


def _outras_detalhe(cur, ini, fim) -> list[dict]:
    """Outras pela fonte real do rastro (utm_source etc.) e pelo site de onde o lead veio."""
    return _detalhe_origem(cur, ini, fim, "outras", _FONTE_OUTRAS, com_site=True)


def _organico_detalhe(cur, ini, fim) -> list[dict]:
    """Orgânico por onde entrou: indicação de consultor, site do formulário, WhatsApp do site sem campanha,
    página de origem (referrer) ou a origem do negócio no CRM (origem_bruta)."""
    return _detalhe_origem(cur, ini, fim, "organico", _ENTRADA_ORGANICO)


def _google_detalhe(cur, ini, fim) -> list[dict]:
    """Google Ads pelo site (mesma regra do _SITE da aba Campanhas)."""
    return _detalhe_origem(cur, ini, fim, "google", _SITE)


def jornada(origens_negocios, canais_vistos) -> list[str]:
    """Canais da pessoa em ordem: a origem de cada negócio dela, depois os toques vistos no negócio da
    matrícula. Sem `pendente` e sem repetir o mesmo canal em seguida."""
    seq = [o for o in (origens_negocios or []) if o not in _SEM_ORIGEM]
    seq += [c for c in (canais_vistos or "").split(">") if c not in _SEM_ORIGEM]
    out: list[str] = []
    for c in seq:
        if not out or out[-1] != c:
            out.append(c)
    return out


def atribuicao(cur, ini, fim=None) -> dict:
    """Matrículas (RGM distinto, lead criado na janela) por canal que converteu (último toque) e por primeiro
    toque, quantos canais a pessoa passou e os caminhos mais comuns."""
    cur.execute(
        """
        WITH mat AS (
            SELECT DISTINCT ON (rgm) rgm, contact_id, criado_em, canais_vistos,
                   COALESCE(NULLIF(origem_ultima, ''), origem_lead) AS ultima
            FROM leads_midia
            WHERE NOT cancelado AND matricula_em IS NOT NULL AND COALESCE(rgm, '') <> ''
              AND criado_em >= %s AND (%s::timestamptz IS NULL OR criado_em < %s)
            ORDER BY rgm, criado_em DESC
        )
        SELECT m.rgm, m.ultima, m.canais_vistos,
               ARRAY(SELECT l.origem_lead FROM leads_midia l
                     WHERE l.contact_id = m.contact_id AND NOT l.cancelado AND l.criado_em <= m.criado_em
                     ORDER BY l.criado_em) AS jornada
        FROM mat m
        """,
        (ini, fim, fim),
    )
    ultimo: dict = defaultdict(int)
    primeiro: dict = defaultdict(int)
    canais = {"1": 0, "2": 0, "3+": 0, "sem_origem": 0}
    caminhos: dict = defaultdict(int)
    rows = cur.fetchall()
    for _rgm, ultima, vistos, negocios in rows:
        seq = jornada(negocios, vistos)
        fim = ultima if ultima not in _SEM_ORIGEM else (seq[-1] if seq else "pendente")
        if seq and seq[-1] != fim:
            seq.append(fim)
        ultimo[fim] += 1
        if seq:
            primeiro[seq[0]] += 1
            n = len(set(seq))
            canais["1" if n == 1 else "2" if n == 2 else "3+"] += 1
            if len(seq) > 1:
                caminhos[tuple(seq)] += 1
        else:
            canais["sem_origem"] += 1
    total = len(rows)
    origens = sorted(set(ultimo) | set(primeiro), key=lambda o: (-ultimo.get(o, 0), -primeiro.get(o, 0), o))
    return {
        "total": total,
        "por_origem": [
            {"origem": o, "matriculas": ultimo.get(o, 0), "participacao": _taxa(ultimo.get(o, 0), total),
             "primeiro_toque": primeiro.get(o, 0)}
            for o in origens
        ],
        "canais": canais,
        "caminhos": [{"caminho": list(c), "matriculas": n}
                     for c, n in sorted(caminhos.items(), key=lambda x: (-x[1], x[0]))[:8]],
    }


# ---------------------------------------------------------------------------
# Mídia
# ---------------------------------------------------------------------------

_SEM_CURSO = "(sem curso)"
_SEM_MODALIDADE = "(sem modalidade)"
_SEM_UTM = "(sem utm_campaign)"
_SEM_SITE = "(sem site)"
# Site = origem do formulário (contact_source: form-cruzeiro, form-eduit..., gravada pelo n8n); sem ela, o domínio do
# referrer sem esquema e sem "www" (precisa ter ponto). O resto vira "(sem site)".
INDICACAO = "Indicação de consultor"


def _site_por(col: str) -> str:
    """Nome do site a partir de uma coluna (origem do formulário ou utm_source); NULL se não reconhecer."""
    v = f"lower(trim(COALESCE({col}, '')))"
    return (
        # Comercial, Comercial 2, Comercial Cruzeiro: indicação entre consultores, não é site (10/12/2026).
        # Em negócio com campanha o _SITE nem chega aqui (ver _COMERCIAL_COM_CAMPANHA).
        f"CASE WHEN {v} LIKE 'comercial%%' THEN '{INDICACAO}' "
        f"WHEN {v} IN ('form-cruzeiro') OR {v} LIKE '%%cruzeiroead%%' THEN 'Cruzeiro EAD' "
        f"WHEN {v} IN ('form-eadeduit', 'form-ead-eduit') OR {v} LIKE '%%eadeduit%%' THEN 'ead.eduit' "
        f"WHEN {v} IN ('form-soead') OR {v} LIKE '%%soead%%' THEN 'soead' "
        f"WHEN {v} IN ('form-eduit') OR {v} LIKE '%%eduit%%' THEN 'Eduit' END"
    )


# Site = origem do formulário (contact_source, gravada pelo n8n); sem ela, a conta do Google Ads no utm_source
# (google_cruzeiroead, google_eduit); sem as duas, o domínio do referrer (sem esquema e sem "www").
# Indicação de consultor = negócio criado pelo Comercial/Comercial 2 SEM campanha (origem não paga). Se o negócio
# tem campanha (Google, Meta, Outras), o contact_source "Comercial..." é ignorado e o site sai do utm/referrer.
_REFERRER = (
    "NULLIF(substring(lower(trim(referrer)) from "
    "'^(?:[a-z][a-z0-9+.-]*://)?(?:www\\.)?([a-z0-9-]+(?:\\.[a-z0-9-]+)+)'), '')"
)
_COMERCIAL_COM_CAMPANHA = (
    "lower(trim(COALESCE(contact_source, ''))) LIKE 'comercial%%' AND origem_lead IN ('google', 'meta', 'outras')"
)
_SITE = (
    f"CASE WHEN {_COMERCIAL_COM_CAMPANHA} "
    f"THEN COALESCE({_site_por('utm_source')}, {_REFERRER}, '{_SEM_SITE}') "
    f"ELSE COALESCE({_site_por('contact_source')}, NULLIF(trim(contact_source), ''), {_site_por('utm_source')}, "
    f"{_REFERRER}, '{_SEM_SITE}') END"
)
# Orgânico não tem rastro de campanha; o que dá para mostrar é por onde a pessoa entrou.
_ENTRADA_ORGANICO = (
    # _site_por já devolve "Indicação de consultor" para Comercial / Comercial 2 (orgânico não tem campanha).
    f"COALESCE({_site_por('contact_source')}, NULLIF(trim(contact_source), ''), "
    "CASE WHEN NULLIF(trim(ref), '') IS NOT NULL THEN 'WhatsApp do site (sem campanha)' END, "
    f"'página: ' || {_REFERRER}, "
    "'CRM: ' || NULLIF(trim(origem_bruta), ''), "
    "'(sem informação)')"
)
# leads_midia só tem negócios desde 01/10/2026 (services.leads_midia.CORTE).
INICIO_DADOS = date(2026, 10, 1)


def periodo(hoje: date, semanas: int = 12, ini_dia: date | None = None, fim_dia: date | None = None) -> dict:
    """Datas que a aba Mídia considera, pela data de entrada do lead.

    Maduras: do início da janela (ou de 01/10/2026, o que vier depois) até o domingo da última semana
    que já fechou há DIAS_MATURACAO dias. Maturando: do dia seguinte até o fim escolhido (ou hoje).
    Com datas escolhidas, um dos dois lados pode ficar vazio (None).
    """
    a, b = janela(hoje, semanas, ini_dia, fim_dia)
    ini, ate = max(a.date(), INICIO_DADOS), (b - timedelta(days=1)).date()
    limite = hoje - timedelta(days=DIAS_MATURACAO)
    corte = limite - timedelta(days=(limite.weekday() + 1) % 7)  # domingo em ou antes do limite
    mad_fim = min(corte, ate)
    mat_ini = max(corte + timedelta(days=1), ini)
    tem_mad, tem_mat = mad_fim >= ini, ate >= mat_ini
    return {
        "ini": ini.isoformat(), "fim": ate.isoformat(), "escolhido": ini_dia is not None or fim_dia is not None,
        "maduras_ini": ini.isoformat() if tem_mad else None, "maduras_fim": mad_fim.isoformat() if tem_mad else None,
        "maturando_ini": mat_ini.isoformat() if tem_mat else None, "maturando_fim": ate.isoformat() if tem_mat else None,
        "dias_maturacao": DIAS_MATURACAO,
    }
_VAZIO = {"leads": 0, "matriculas": 0, "taxa": None}


def _consulta(cur, filtro: str, dims: tuple[str, ...], ini: datetime, fim: datetime | None = None) -> list[tuple]:
    """Linhas (semana, *dims, leads, matriculas) por semana de entrada do lead."""
    cur.execute(
        f"""
        SELECT date_trunc('week', {_LOCAL})::date AS semana, {', '.join(dims)},
               count(*) AS leads, count(DISTINCT rgm) FILTER (WHERE matricula_em IS NOT NULL) AS matriculas
        FROM leads_midia
        WHERE NOT cancelado AND criado_em >= %s AND (%s::timestamptz IS NULL OR criado_em < %s) AND {filtro}
        GROUP BY semana, {', '.join(str(i + 2) for i in range(len(dims)))}
        """,
        (ini, fim, fim),
    )
    return cur.fetchall()


def _agregar(rows: list[tuple], idx: int, hoje: date, rotulo_vazio: str | None = None) -> list[dict]:
    """Soma as linhas pela dimensão `idx` (posição em `rows`), separando semanas maduras e maturando."""
    acc: dict = defaultdict(lambda: {"maduras": [0, 0], "maturando": [0, 0]})
    for row in rows:
        chave = row[idx] if row[idx] not in (None, "") else rotulo_vazio
        if chave is None:
            continue
        lado = "maduras" if semana_madura(row[0], hoje) else "maturando"
        acc[chave][lado][0] += int(row[-2])
        acc[chave][lado][1] += int(row[-1])
    itens = [
        {
            "chave": chave,
            **{lado: ({"leads": l, "matriculas": m, "taxa": _taxa(m, l)} if l else dict(_VAZIO)) for lado, (l, m) in v.items()},
        }
        for chave, v in acc.items()
    ]
    itens.sort(key=lambda i: -(i["maduras"]["leads"] + i["maturando"]["leads"]))
    return itens


def _com_site(itens: list[dict], rows: list[tuple], idx: int, idx_site: int) -> list[dict]:
    """Põe em cada item o site de onde vieram mais leads dele (e quantos sites ao todo)."""
    por: dict = defaultdict(lambda: defaultdict(int))
    for row in rows:
        por[row[idx]][row[idx_site] or _SEM_SITE] += int(row[-2])
    for i in itens:
        sites = por.get(i["chave"], {})
        i["site"] = max(sites, key=lambda s: (sites[s], s)) if sites else None
        i["sites"] = len(sites)
    return itens


def midia(cur, hoje: date, semanas: int = 12, ini_dia: date | None = None, fim_dia: date | None = None) -> dict:
    ini, fim = janela(hoje, semanas, ini_dia, fim_dia)
    curso = f"COALESCE(NULLIF(curso, ''), '{_SEM_CURSO}')"
    modal = f"COALESCE(NULLIF(modalidade, ''), '{_SEM_MODALIDADE}')"

    g = _consulta(cur, "origem_lead = 'google'", (f"COALESCE(NULLIF(utm_campaign, ''), '{_SEM_UTM}')", curso, modal, _SITE), ini, fim)
    google = {
        "por_campanha": _com_site(_agregar(g, 1, hoje), g, 1, 4),
        "por_curso": _agregar(g, 2, hoje, _SEM_CURSO),
        "por_modalidade": _agregar(g, 3, hoje, _SEM_MODALIDADE),
        "por_site": _agregar(g, 4, hoje, _SEM_SITE),
    }

    m = _consulta(
        cur, "origem_lead = 'meta'",
        ("COALESCE(meta_ad_id, '(sem anúncio)')", "ad_nome",
         "COALESCE(NULLIF(ad_conjunto_nome, ''), '(sem conjunto)')",
         "COALESCE(NULLIF(ad_campanha_nome, ''), '(sem campanha)')", curso, modal, _SITE),
        ini, fim,
    )
    meta = {
        "por_anuncio": _agregar(m, 1, hoje),
        "por_conjunto": _agregar(m, 3, hoje),
        "por_campanha": _com_site(_agregar(m, 4, hoje), m, 4, 7),
        "por_curso": _agregar(m, 5, hoje, _SEM_CURSO),
        "por_modalidade": _agregar(m, 6, hoje, _SEM_MODALIDADE),
        "por_site": _agregar(m, 7, hoje, _SEM_SITE),
    }
    per = periodo(hoje, semanas, ini_dia, fim_dia)
    meta["investimento"] = _investimento_midia(cur, per, meta)

    w = _consulta(cur, "ref IS NOT NULL AND ref <> ''", ("ref", curso, modal), ini, fim)
    whatsapp = {
        # leads_midia.ref só é preenchido quando o lead vira matrícula (vem de matriculas_google).
        # A contagem completa de conversas com ref depende de whatsapp_clique (colunas ainda não confirmadas).
        "fonte": "leads_midia.ref",
        "conversas_com_ref": sum(int(r[-2]) for r in w),
        "por_ref": _agregar(w, 1, hoje),
        "por_curso": _agregar(w, 2, hoje, _SEM_CURSO),
        "por_modalidade": _agregar(w, 3, hoje, _SEM_MODALIDADE),
    }
    c = _consulta(cur, "TRUE", ("COALESCE(origem_lead, 'pendente')",), ini, fim)
    por_canal = _agregar(c, 1, hoje)
    return {"google": google, "meta": meta, "whatsapp_site": whatsapp, "por_canal": por_canal, "periodo": per}
