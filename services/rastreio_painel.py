"""
Aba Rastreio da tela Campanhas: entradas nos sites (`entradas_site`) ligadas aos leads do CRM
(`leads_midia`) pelo telefone. Só SQL sobre as duas tabelas do banco google_ads.

Matrícula vai para o último toque antes dela. Toques de uma pessoa (mesmo telefone):
- cada formulário enviado nos sites (entradas_site), com o canal da campanha ou orgânico;
- cada negócio dela no CRM (leads_midia), com a origem do negócio (pega WhatsApp e anúncio da Meta, que
  não passam pelo formulário). Negócio criado até 10 min depois de uma entrada no site é a própria entrada.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone

BRT = timezone(timedelta(hours=-3))
TZ_SQL = "America/Sao_Paulo"
INICIO_DADOS = date(2026, 10, 1)
PERIODOS = (7, 30, 90, 0)  # 0 = desde 01/10/2026
MESMA_ENTRADA = timedelta(minutes=10)
SEM_CAMPANHA = "(sem campanha)"
CANAIS = ("google", "meta", "outras", "organico")
_SEM_ORIGEM = {"pendente", "", None}


def periodo(hoje: date, dias: int, ini: date | None = None, fim: date | None = None) -> tuple[date, date]:
    """Datas escolhidas (presas entre 01/10/2026 e hoje) ou, sem elas, os últimos `dias` dias até hoje."""
    if ini or fim:
        a = max(ini or INICIO_DADOS, INICIO_DADOS)
        b = min(fim or hoje, hoje)
        return (a, b) if a <= b else (b, a)
    if dias not in PERIODOS:
        dias = 30
    ini = INICIO_DADOS if dias == 0 else max(hoje - timedelta(days=dias - 1), INICIO_DADOS)
    return ini, hoje


def _limites(ini: date, fim: date) -> tuple[datetime, datetime]:
    a = datetime(ini.year, ini.month, ini.day, tzinfo=BRT)
    b = datetime(fim.year, fim.month, fim.day, tzinfo=BRT) + timedelta(days=1)
    return a, b


def _taxa(parte, todo) -> float | None:
    return round(parte / todo, 4) if todo else None


def _camp(v) -> str:
    partes: list[str] = []
    for p in str(v or "").split(","):
        p = p.strip()
        if p and p not in partes:
            partes.append(p)
    return ",".join(partes) or SEM_CAMPANHA


# ---------------------------------------------------------------------------
# Jornada e atribuição (puro: testável sem banco)
# ---------------------------------------------------------------------------

def toques_da_pessoa(entradas: list[tuple], negocios: list[tuple]) -> list[dict]:
    """entradas (criado_em, canal, campanha, site, recadastro[, fonte]); negocios (criado_em, origem, campanha).

    fonte = "site" (formulário, padrão) ou "whatsapp" (clique no botão do site). Negócio com origem pendente
    sai; negócio criado até 10 min depois de uma entrada é a mesma entrada. Retorna os toques em ordem de data.
    """
    out = [{"em": e[0], "canal": e[1], "campanha": _camp(e[2]) if e[1] != "organico" else SEM_CAMPANHA,
            "site": e[3], "fonte": e[5] if len(e) > 5 else "site", "recadastro": bool(e[4])} for e in entradas]
    datas_site = [e[0] for e in entradas]
    for em, origem, campanha in negocios:
        if origem in _SEM_ORIGEM:
            continue
        if any(timedelta(0) <= em - d <= MESMA_ENTRADA for d in datas_site):
            continue
        canal = origem if origem in CANAIS else "outras"
        out.append({"em": em, "canal": canal, "campanha": _camp(campanha) if canal != "organico" else SEM_CAMPANHA,
                    "site": None, "fonte": "crm", "recadastro": False})
    out.sort(key=lambda t: t["em"])
    return out


def caminho(toques: list[dict]) -> list[str]:
    """Canais em ordem, sem repetir o mesmo canal em seguida."""
    seq: list[str] = []
    for t in toques:
        if not seq or seq[-1] != t["canal"]:
            seq.append(t["canal"])
    return seq


def atribuir(matriculas: list[tuple], entradas_por_tel: dict, negocios_por_tel: dict) -> dict:
    """matriculas (rgm, telefone, matricula_em) -> matrículas por canal do último e do primeiro toque."""
    ultimo: Counter = Counter()
    primeiro: Counter = Counter()
    por_campanha: Counter = Counter()
    por_site: Counter = Counter()
    toques_n = {"1": 0, "2": 0, "3+": 0, "sem_rastro": 0}
    caminhos: Counter = Counter()
    passou_site = recadastrou = clicou_whatsapp = 0
    for _rgm, tel, matricula_em in matriculas:
        limite = datetime(matricula_em.year, matricula_em.month, matricula_em.day, tzinfo=BRT) + timedelta(days=1)
        ent = [e for e in entradas_por_tel.get(tel, []) if e[0] < limite]
        neg = [n for n in negocios_por_tel.get(tel, []) if n[0] < limite]
        ts = toques_da_pessoa(ent, neg)
        if not ts:
            toques_n["sem_rastro"] += 1
            ultimo["sem_rastro"] += 1
            continue
        fim = ts[-1]
        ultimo[fim["canal"]] += 1
        primeiro[ts[0]["canal"]] += 1
        if fim["canal"] != "organico":
            por_campanha[fim["campanha"]] += 1
        sites = [t for t in ts if t["fonte"] == "site"]
        if sites:
            passou_site += 1
            por_site[sites[-1]["site"]] += 1
        if any(t["recadastro"] for t in ts):
            recadastrou += 1
        if any(t["fonte"] == "whatsapp" for t in ts):
            clicou_whatsapp += 1
        n = len(ts)
        toques_n["1" if n == 1 else "2" if n == 2 else "3+"] += 1
        seq = caminho(ts)
        if len(seq) > 1:
            caminhos[tuple(seq)] += 1
    total = len(matriculas)
    canais = sorted(set(ultimo) | set(primeiro), key=lambda c: (-ultimo.get(c, 0), -primeiro.get(c, 0), c))
    return {
        "total": total,
        "por_canal": [{"canal": c, "ultimo": ultimo.get(c, 0), "participacao": _taxa(ultimo.get(c, 0), total),
                       "primeiro": primeiro.get(c, 0)} for c in canais],
        "toques": toques_n,
        "passou_site": passou_site,
        "recadastrou": recadastrou,
        "clicou_whatsapp": clicou_whatsapp,
        "caminhos": [{"caminho": list(c), "matriculas": n}
                     for c, n in sorted(caminhos.items(), key=lambda x: (-x[1], x[0]))[:8]],
        "por_campanha": dict(por_campanha),
        "por_site": dict(por_site),
    }


# ---------------------------------------------------------------------------
# Cliques no botão de WhatsApp dos sites (n8n whatsapp-clique)
# ---------------------------------------------------------------------------
# O clique grava uma linha em `whatsapp_clique` (banco google_ads) com ref, utm (ou pt_utm_*, a utm guardada
# pelo site), gclid/gbraid/wbraid, fbclid/fbc e a página. Quando a pessoa manda mensagem, o fluxo grava o ref
# em `ref-falou` (= conversou). O clique não tem telefone: só liga a uma pessoa se `ref-falou` tiver contact_id.

_COLS_CLIQUE = ("ref", "criado_em", "pagina", "utm_source", "pt_utm_source", "utm_campaign", "pt_utm_campaign",
                "gclid", "gbraid", "wbraid", "fbclid", "fbc")
SEM_PAGINA = "(sem página)"


def _colunas(cur, tabela: str) -> set[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = %s",
        (tabela,),
    )
    return {r[0] for r in cur.fetchall()}


def canal_clique(src, camp, google: bool, meta: bool, outro: bool = False) -> str:
    """Mesma regra do formulário; fbclid/fbc sem gclid é Meta; qualquer outra utm = pago (Outras)."""
    from services.entradas_site import classificar_canal

    if meta and not google:
        return "meta"
    return classificar_canal(src, camp, "g" if google else None, outro)


def _expr_cliques(cols: set[str]) -> dict[str, str]:
    def c(n):
        return f"NULLIF(c.{n}, '')" if n in cols else "NULL::text"
    return {
        "src": f"COALESCE({c('utm_source')}, {c('pt_utm_source')})",
        "camp": f"COALESCE({c('utm_campaign')}, {c('pt_utm_campaign')})",
        "g": f"(COALESCE({c('gclid')}, {c('gbraid')}, {c('wbraid')}) IS NOT NULL)",
        "f": f"(COALESCE({c('fbclid')}, {c('fbc')}) IS NOT NULL)",
        "x": f"(COALESCE({c('utm_medium')}, {c('pt_utm_medium')}, {c('utm_content')}, {c('utm_term')}) IS NOT NULL)",
        "pag": f"COALESCE({c('pagina')}, '{SEM_PAGINA}')",
    }


def cliques(cur, a: datetime, b: datetime) -> dict:
    cols = _colunas(cur, "whatsapp_clique")
    if not {"ref", "criado_em"} <= cols:
        return {"disponivel": False, "motivo": "tabela whatsapp_clique não encontrada no banco google_ads"}
    cols_falou = _colunas(cur, "ref-falou")
    tem_falou = "ref" in cols_falou
    e = _expr_cliques(cols)
    conversou = 'EXISTS (SELECT 1 FROM "ref-falou" r WHERE r.ref = c.ref)' if tem_falou else "FALSE"
    cur.execute(
        f"""
        SELECT (c.criado_em AT TIME ZONE '{TZ_SQL}')::date, {e['src']}, {e['camp']}, {e['g']}, {e['f']}, {e['x']}, {e['pag']},
               {conversou}, count(*)
        FROM whatsapp_clique c WHERE c.criado_em >= %s AND c.criado_em < %s
        GROUP BY 1, 2, 3, 4, 5, 6, 7, 8
        """,
        (a, b),
    )
    from services.entradas_site import classificar_site, sem_repeticao

    total = conversaram = 0
    por_canal: Counter = Counter()
    dias_map: dict = {}
    paginas: dict = defaultdict(lambda: [0, 0])
    camps: dict = defaultdict(lambda: [0, 0])
    sites: dict = defaultdict(lambda: [0, 0])
    for dia, src, camp, g, f, x, pag, conv, n in cur.fetchall():
        n = int(n)
        src, camp = sem_repeticao(src), sem_repeticao(camp)
        canal = canal_clique(src, camp, bool(g), bool(f), bool(x))
        total += n
        conversaram += n if conv else 0
        por_canal[canal] += n
        d = dias_map.setdefault(dia, {"dia": dia.isoformat(), **{c: 0 for c in CANAIS}})
        d[canal] += n
        paginas[pag][0] += n
        paginas[pag][1] += n if conv else 0
        if canal != "organico":
            k = (_camp(camp), canal)
            camps[k][0] += n
            camps[k][1] += n if conv else 0
        site = classificar_site(None, src)
        sites[site][0] += n
        sites[site][1] += n if conv else 0
    cur.execute("SELECT min(criado_em) FROM whatsapp_clique")
    desde = (cur.fetchone() or (None,))[0]
    ordem = lambda d: sorted(d.items(), key=lambda x: (-x[1][0], str(x[0])))  # noqa: E731
    return {
        "disponivel": True,
        "desde": desde.isoformat() if desde else None,
        "total": total,
        "conversaram": conversaram if tem_falou else None,
        "pct_conversaram": _taxa(conversaram, total) if tem_falou else None,
        "com_campanha": total - por_canal.get("organico", 0),
        "pct_com_campanha": _taxa(total - por_canal.get("organico", 0), total),
        "ligado_a_matricula": "contact_id" in cols_falou,
        "por_canal": {c: por_canal.get(c, 0) for c in CANAIS},
        "por_dia": [dias_map[k] for k in sorted(dias_map)],
        "por_pagina": [{"pagina": p, "cliques": v[0], "conversaram": v[1] if tem_falou else None}
                       for p, v in ordem(paginas)[:15]],
        "por_campanha": [{"campanha": k[0], "canal": k[1], "cliques": v[0], "conversaram": v[1] if tem_falou else None}
                         for k, v in ordem(camps)[:30]],
        "por_site": [{"site": k, "cliques": v[0], "conversaram": v[1] if tem_falou else None} for k, v in ordem(sites)],
    }


def cliques_das_pessoas(cur, tels: list[str]) -> dict:
    """telefone -> [(criado_em, canal, campanha, site, False, "whatsapp")]. Só funciona com contact_id em ref-falou."""
    out: dict = defaultdict(list)
    if not tels:
        return out
    cols = _colunas(cur, "whatsapp_clique")
    if not {"ref", "criado_em"} <= cols or "contact_id" not in _colunas(cur, "ref-falou"):
        return out
    from services.entradas_site import classificar_site, sem_repeticao

    e = _expr_cliques(cols)
    cur.execute(
        f"""
        SELECT DISTINCT l.telefone_norm, c.ref, c.criado_em, {e['src']}, {e['camp']}, {e['g']}, {e['f']}, {e['x']}
        FROM whatsapp_clique c
        JOIN "ref-falou" r ON r.ref = c.ref
        JOIN leads_midia l ON l.contact_id = r.contact_id::text
        WHERE l.telefone_norm = ANY(%s) AND NOT l.cancelado
        """,
        (tels,),
    )
    for tel, _ref, em, src, camp, g, f, x in cur.fetchall():
        src, camp = sem_repeticao(src), sem_repeticao(camp)
        out[tel].append((em, canal_clique(src, camp, bool(g), bool(f), bool(x)), camp, classificar_site(None, src), False, "whatsapp"))
    for v in out.values():
        v.sort(key=lambda x: x[0])
    return out


# ---------------------------------------------------------------------------
# Consulta
# ---------------------------------------------------------------------------

_DIA = f"(e.criado_em AT TIME ZONE '{TZ_SQL}')::date"
_NO_CRM = "EXISTS (SELECT 1 FROM leads_midia l WHERE l.telefone_norm = e.telefone_norm AND NOT l.cancelado)"


def rastreio(cur, hoje: date, dias: int = 30, ini_dia: date | None = None, fim_dia: date | None = None) -> dict:
    escolhido = ini_dia is not None or fim_dia is not None
    ini, fim = periodo(hoje, dias, ini_dia, fim_dia)
    a, b = _limites(ini, fim)
    janela = "e.criado_em >= %s AND e.criado_em < %s"

    cur.execute(
        f"""
        SELECT count(*), count(DISTINCT e.telefone_norm),
               count(*) FILTER (WHERE e.recadastro),
               count(*) FILTER (WHERE e.canal <> 'organico'),
               count(*) FILTER (WHERE e.canal = 'google'),
               count(*) FILTER (WHERE e.canal = 'google' AND e.gclid IS NULL),
               count(DISTINCT e.telefone_norm) FILTER (WHERE {_NO_CRM}),
               count(*) FILTER (WHERE e.utm_duplicada),
               count(*) FILTER (WHERE e.site = '(não informado)'),
               count(*) FILTER (WHERE e.telefone_norm IS NULL),
               count(*) FILTER (WHERE e.origem IS NOT NULL)
        FROM entradas_site e WHERE {janela}
        """,
        (a, b),
    )
    (entradas, pessoas, recad, rastreadas, google, google_sem_gclid, no_crm, dup, sem_site, sem_tel,
     com_origem) = cur.fetchone()

    cur.execute(
        f"""
        SELECT {_DIA}, e.canal, count(*), count(*) FILTER (WHERE e.recadastro)
        FROM entradas_site e WHERE {janela} GROUP BY 1, 2 ORDER BY 1
        """,
        (a, b),
    )
    dias_map: dict = {}
    for dia, canal, n, r in cur.fetchall():
        d = dias_map.setdefault(dia, {"dia": dia.isoformat(), **{c: 0 for c in CANAIS}, "recadastros": 0})
        d[canal if canal in CANAIS else "outras"] += int(n)
        d["recadastros"] += int(r)
    por_dia = [dias_map[k] for k in sorted(dias_map)]

    cur.execute(
        f"""
        SELECT e.site, count(*), count(DISTINCT e.telefone_norm), count(*) FILTER (WHERE e.recadastro),
               count(*) FILTER (WHERE e.canal = 'google'), count(*) FILTER (WHERE e.canal = 'meta'),
               count(*) FILTER (WHERE e.canal = 'outras'), count(*) FILTER (WHERE e.canal = 'organico')
        FROM entradas_site e WHERE {janela} GROUP BY 1 ORDER BY 2 DESC
        """,
        (a, b),
    )
    sites = cur.fetchall()

    cur.execute(
        f"""
        SELECT COALESCE(e.utm_campaign, %s), e.canal, mode() WITHIN GROUP (ORDER BY e.site),
               count(*), count(DISTINCT e.telefone_norm), count(*) FILTER (WHERE e.recadastro)
        FROM entradas_site e WHERE {janela} AND e.canal <> 'organico'
        GROUP BY 1, 2 ORDER BY 4 DESC LIMIT 60
        """,
        (SEM_CAMPANHA, a, b),
    )
    campanhas = cur.fetchall()

    # Matrículas do período e os toques de cada pessoa (qualquer data desde 01/10)
    cur.execute(
        """
        SELECT DISTINCT ON (rgm) rgm, telefone_norm, matricula_em
        FROM leads_midia
        WHERE NOT cancelado AND COALESCE(rgm, '') <> '' AND telefone_norm IS NOT NULL
          AND matricula_em >= %s AND matricula_em <= %s
        ORDER BY rgm, criado_em DESC
        """,
        (ini, fim),
    )
    matriculas = cur.fetchall()
    tels = sorted({m[1] for m in matriculas})
    entradas_por_tel: dict = defaultdict(list)
    negocios_por_tel: dict = defaultdict(list)
    if tels:
        cur.execute(
            """
            SELECT telefone_norm, criado_em, canal, utm_campaign, site, recadastro
            FROM entradas_site WHERE telefone_norm = ANY(%s) ORDER BY criado_em
            """,
            (tels,),
        )
        for tel, em, canal, camp, site, rec in cur.fetchall():
            entradas_por_tel[tel].append((em, canal, camp, site, rec))
        cur.execute(
            """
            SELECT telefone_norm, criado_em, origem_lead, COALESCE(NULLIF(utm_campaign, ''), ad_campanha_nome)
            FROM leads_midia WHERE telefone_norm = ANY(%s) AND NOT cancelado AND criado_em IS NOT NULL
            ORDER BY criado_em
            """,
            (tels,),
        )
        for tel, em, origem, camp in cur.fetchall():
            negocios_por_tel[tel].append((em, origem, camp))
        for tel, lista in cliques_das_pessoas(cur, tels).items():
            entradas_por_tel[tel] = sorted(entradas_por_tel[tel] + lista, key=lambda x: x[0])
    atrib = atribuir(matriculas, entradas_por_tel, negocios_por_tel)
    mat_camp = atrib.pop("por_campanha")
    mat_site = atrib.pop("por_site")

    linhas_camp = []
    vistas = set()
    for camp, canal, site, n, p, r in campanhas:
        camp = _camp(camp)
        vistas.add(camp)
        linhas_camp.append({"campanha": camp, "canal": canal, "site": site, "entradas": int(n), "pessoas": int(p),
                            "recadastros": int(r), "matriculas": mat_camp.get(camp, 0)})
    for camp, m in mat_camp.items():
        if camp not in vistas:  # converteu no período, entrou antes dele (ou pelo WhatsApp/Meta)
            linhas_camp.append({"campanha": camp, "canal": None, "site": None, "entradas": 0, "pessoas": 0,
                                "recadastros": 0, "matriculas": m})
    linhas_camp.sort(key=lambda x: (-x["matriculas"], -x["entradas"], x["campanha"]))

    cur.execute("SELECT max(criado_em), max(sincronizado_em), min(criado_em) FILTER (WHERE origem IS NOT NULL) FROM entradas_site")
    ult_entrada, ult_sync, origem_desde = cur.fetchone()

    def iso(v):
        return v.isoformat() if v else None

    return {
        "periodo": {"ini": ini.isoformat(), "fim": fim.isoformat(), "dias": None if escolhido else (dias if dias in PERIODOS else 30)},
        "atualizado": {"ultima_entrada": iso(ult_entrada), "sincronizado_em": iso(ult_sync)},
        "kpis": {
            "entradas": int(entradas), "pessoas": int(pessoas), "recadastros": int(recad),
            "novos": int(entradas) - int(recad), "rastreadas": int(rastreadas),
            "pct_rastreadas": _taxa(rastreadas, entradas), "google": int(google),
            "pessoas_no_crm": int(no_crm), "pct_no_crm": _taxa(no_crm, pessoas),
        },
        "por_dia": por_dia,
        "por_site": [
            {"site": s, "entradas": int(n), "pessoas": int(p), "recadastros": int(r),
             "google": int(g), "meta": int(m), "outras": int(o), "organico": int(org),
             "pct_rastreadas": _taxa(int(n) - int(org), n), "matriculas": mat_site.get(s, 0)}
            for s, n, p, r, g, m, o, org in sites
        ],
        "por_campanha": linhas_camp[:50],
        "atribuicao": atrib,
        "cliques_whatsapp": cliques(cur, a, b),
        "qualidade": {
            "utm_repetida": int(dup), "sem_site": int(sem_site), "sem_telefone": int(sem_tel),
            "google_sem_gclid": int(google_sem_gclid),
            "pessoas_fora_do_crm": int(pessoas) - int(no_crm), "com_origem": int(com_origem),
            "origem_desde": iso(origem_desde),
        },
    }
