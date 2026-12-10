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


def periodo(hoje: date, dias: int) -> tuple[date, date]:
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
    """entradas (criado_em, canal, campanha, site, recadastro); negocios (criado_em, origem, campanha).

    Negócio com origem pendente sai; negócio criado até 10 min depois de uma entrada é a mesma entrada.
    Retorna os toques em ordem de data.
    """
    out = [{"em": e[0], "canal": e[1], "campanha": _camp(e[2]) if e[1] != "organico" else SEM_CAMPANHA,
            "site": e[3], "fonte": "site", "recadastro": bool(e[4])} for e in entradas]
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
    passou_site = recadastrou = 0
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
        "caminhos": [{"caminho": list(c), "matriculas": n}
                     for c, n in sorted(caminhos.items(), key=lambda x: (-x[1], x[0]))[:8]],
        "por_campanha": dict(por_campanha),
        "por_site": dict(por_site),
    }


# ---------------------------------------------------------------------------
# Consulta
# ---------------------------------------------------------------------------

_DIA = f"(e.criado_em AT TIME ZONE '{TZ_SQL}')::date"
_NO_CRM = "EXISTS (SELECT 1 FROM leads_midia l WHERE l.telefone_norm = e.telefone_norm AND NOT l.cancelado)"


def rastreio(cur, hoje: date, dias: int = 30) -> dict:
    ini, fim = periodo(hoje, dias)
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
        "periodo": {"ini": ini.isoformat(), "fim": fim.isoformat(), "dias": dias if dias in PERIODOS else 30},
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
        "qualidade": {
            "utm_repetida": int(dup), "sem_site": int(sem_site), "sem_telefone": int(sem_tel),
            "google_sem_gclid": int(google_sem_gclid),
            "pessoas_fora_do_crm": int(pessoas) - int(no_crm), "com_origem": int(com_origem),
            "origem_desde": iso(origem_desde),
        },
    }
