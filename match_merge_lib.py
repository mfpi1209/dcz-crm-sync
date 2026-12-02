"""
Match & Merge SIAA — Engine.

Pipeline completo:
1. Lê arquivos .xlsm/.xlsx (candidatos inscritos / matriculados por polo)
2. Merge em consolidado por tipo
3. Normalização (curso, polo, CPF, situação, modalidade, grau, preço)
4. Cruzamento inscritos × matriculados por CPF + similaridade de curso
5. Match SIAA × Kommo por CPF/telefone + curso
6. Geração de ações (APROVADO, MATRICULADO, NOVO)
7. Execução de updates no Kommo via API v4
"""

import io
import os
import re
import json
import time
import logging
import zipfile
import threading
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from difflib import SequenceMatcher
from pathlib import Path

import requests
import psycopg2
from psycopg2.extras import execute_values, RealDictCursor
from openpyxl import Workbook, load_workbook
from dotenv import load_dotenv

load_dotenv(Path(__file__).parent / ".env")

log = logging.getLogger("match_merge")

BRT = timezone(timedelta(hours=-3))

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
UPLOAD_DIR = BASE_DIR / "uploads" / "match_merge"

DB_DSN = dict(
    host=os.getenv("DB_HOST", "localhost"),
    port=os.getenv("DB_PORT", "5432"),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASS"),
    dbname=os.getenv("DB_NAME", "dcz_sync"),
)

KOMMO_DB_DSN = dict(
    host=os.getenv("KOMMO_PG_HOST", os.getenv("DB_HOST", "localhost")),
    port=os.getenv("KOMMO_PG_PORT", os.getenv("DB_PORT", "5432")),
    user=os.getenv("KOMMO_PG_USER", os.getenv("DB_USER")),
    password=os.getenv("KOMMO_PG_PASS", os.getenv("DB_PASS")),
    dbname=os.getenv("KOMMO_PG_DB", "kommo_sync"),
)

def _load_from_app_config(chave, fallback=""):
    """Read a config value from app_config table (shared DB) when env var is empty."""
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT valor FROM app_config WHERE chave = %s", (chave,))
            row = cur.fetchone()
        conn.close()
        return row[0] if row else fallback
    except Exception:
        return fallback

KOMMO_BASE_URL = os.getenv("KOMMO_BASE_URL", "") or _load_from_app_config("KOMMO_BASE_URL", "https://admamoeduitcombr.kommo.com")
KOMMO_TOKEN = os.getenv("KOMMO_TOKEN", "") or _load_from_app_config("KOMMO_TOKEN", "")

ACEITE_STATUS_ID = 48566207


_crm_tls = threading.local()


def set_upload_crm(name: str | None) -> None:
    """Override do destino neste thread: 'bwipo' | 'kommo' | None (volta ao env)."""
    _crm_tls.override = name


def bwipo_ui_enabled() -> bool:
    """Seletor 'Novo CRM' na UI: só com token + flag local. Produção fica sem o botão."""
    token = (os.getenv("BWIPO_CRM_TOKEN") or "").strip()
    flag = (os.getenv("MM_ALLOW_BWIPO_UI") or "").strip().lower()
    return bool(token) and flag in ("1", "true", "on", "yes")


def use_bwipo_crm() -> bool:
    """Upload Comercial no CRM Bwipo: override por request, senão env (produção = Kommo)."""
    ov = getattr(_crm_tls, "override", None)
    if ov == "bwipo":
        return True
    if ov == "kommo":
        return False
    flag = (os.getenv("UPLOAD_COMERCIAL_CRM") or "").strip().lower()
    return flag in ("bwipo", "1", "on", "true", "comercialcruzeiro")


def _as_lead_id(x):
    if x is None or x is False:
        return None
    if isinstance(x, int):
        return x
    s = str(x).strip()
    if not s:
        return None
    if s.isdigit():
        return int(s)
    return s

# Responsável padrão para leads criados pelo pipeline (NOVO). O Kommo atribui
# leads criados via API ao dono do token; quando o token muda de usuário (ex.:
# regeneração do bearer), os NOVO passam a cair nesse novo dono (foi o que
# aconteceu em 22/07: token virou "TI" e os 38 NOVO caíram no TI). Fixar o
# responsável aqui torna o comportamento independente do dono do token,
# mantendo "Admin Sistema" (8261837) como sempre foi. Override por env var.
NOVO_RESPONSIBLE_USER_ID = int(os.getenv("KOMMO_NOVO_RESPONSIBLE_UID", "8261837"))

DATACRAZY_API_BASE = "https://api.g1.datacrazy.io/api/v1"
DATACRAZY_API_TOKEN = os.getenv("DATACRAZY_API_TOKEN", "")

PREPOSICOES = {"de", "da", "do", "dos", "das", "e"}

EMPRESAS_PERMITIDAS = {"7", "12"}


def get_conn(retries=3, base_delay=5):
    for attempt in range(retries):
        try:
            conn = psycopg2.connect(**DB_DSN, connect_timeout=30)
            old_autocommit = conn.autocommit
            conn.autocommit = True
            with conn.cursor() as _c:
                _c.execute("SET max_parallel_workers_per_gather = 0")
            conn.autocommit = old_autocommit
            return conn
        except psycopg2.OperationalError:
            if attempt == retries - 1:
                raise
            wait = base_delay * (2 ** attempt)
            log.warning("get_conn falhou (tentativa %d/%d), retry em %ds", attempt + 1, retries, wait)
            time.sleep(wait)


def get_kommo_conn(retries=3, base_delay=5):
    for attempt in range(retries):
        try:
            conn = psycopg2.connect(**KOMMO_DB_DSN, connect_timeout=30)
            # /dev/shm do container Docker é limitado a 64 MB — desabilitar
            # parallel query evita alocação de shared memory extra que causa
            # "could not resize shared memory segment … No space left on device".
            old_autocommit = conn.autocommit
            conn.autocommit = True
            with conn.cursor() as _c:
                _c.execute("SET max_parallel_workers_per_gather = 0")
            conn.autocommit = old_autocommit
            return conn
        except psycopg2.OperationalError:
            if attempt == retries - 1:
                raise
            wait = base_delay * (2 ** attempt)
            log.warning("get_kommo_conn falhou (tentativa %d/%d), retry em %ds", attempt + 1, retries, wait)
            time.sleep(wait)


# ════════════════════════════════════════════════════════════════
#  REFERENCE DATA
# ════════════════════════════════════════════════════════════════

_precos = None
_procvs = None


def _load_json(name):
    with open(DATA_DIR / name, encoding="utf-8") as f:
        return json.load(f)


def get_precos():
    global _precos
    if _precos is None:
        data = _load_json("precos.json")
        _precos = {item["chave"].upper(): item for item in data}
    return _precos


def get_procvs():
    global _procvs
    if _procvs is None:
        _procvs = _load_json("procvs.json")
    return _procvs


# ════════════════════════════════════════════════════════════════
#  EXCEL READING  (from merge_excel.py)
# ════════════════════════════════════════════════════════════════

NS = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"


def _col_index(col_str):
    result = 0
    for c in col_str.upper():
        result = result * 26 + (ord(c) - ord('A') + 1)
    return result - 1


def _parse_cell_ref(ref):
    m = re.match(r"([A-Z]+)(\d+)", ref)
    return (m.group(1), int(m.group(2))) if m else (None, None)


def read_xlsm_xml(filepath, max_col=35):
    """Parse .xlsm/.xlsx via internal XML (handles inlineStr)."""
    rows_data = {}
    try:
        with zipfile.ZipFile(filepath) as z:
            sheet_path = None
            for name in z.namelist():
                if "worksheets/sheet1.xml" in name.lower():
                    sheet_path = name
                    break
            if not sheet_path:
                return []
            with z.open(sheet_path) as f:
                tree = ET.parse(f)

        root = tree.getroot()
        for row_el in root.iter(f"{{{NS}}}row"):
            row_num = int(row_el.get("r", 0))
            for cell_el in row_el.iter(f"{{{NS}}}c"):
                ref = cell_el.get("r", "")
                col_str, _ = _parse_cell_ref(ref)
                if not col_str:
                    continue
                col_idx = _col_index(col_str)
                if col_idx >= max_col:
                    continue

                value = None
                cell_type = cell_el.get("t", "")

                if cell_type == "inlineStr":
                    is_el = cell_el.find(f"{{{NS}}}is")
                    if is_el is not None:
                        t_el = is_el.find(f"{{{NS}}}t")
                        if t_el is not None and t_el.text:
                            value = t_el.text
                elif cell_type == "s":
                    v_el = cell_el.find(f"{{{NS}}}v")
                    if v_el is not None:
                        value = v_el.text
                else:
                    v_el = cell_el.find(f"{{{NS}}}v")
                    if v_el is not None:
                        value = v_el.text

                if value is not None:
                    if row_num not in rows_data:
                        rows_data[row_num] = {}
                    rows_data[row_num][col_idx] = value
    except Exception as e:
        log.error("Erro ao parsear XML de %s: %s", filepath, e)
        return []

    if not rows_data:
        return []

    max_col_found = max(max(cols.keys()) for cols in rows_data.values()) + 1
    result = []
    for row_num in sorted(rows_data.keys()):
        row = [rows_data[row_num].get(c) for c in range(max_col_found)]
        if any(v is not None for v in row):
            result.append(row)
    return result


def read_excel_file(filepath):
    """Read .xlsx (openpyxl) or .xlsm (XML fallback)."""
    rows = []
    if str(filepath).lower().endswith(".xlsx"):
        try:
            wb = load_workbook(filepath, read_only=True, data_only=True)
            ws = wb.active
            for row in ws.iter_rows(values_only=True):
                if any(v is not None for v in row):
                    rows.append(list(row))
            wb.close()
            if len(rows) > 1:
                return rows
        except Exception:
            pass

    rows = read_xlsm_xml(str(filepath))
    filtered = []
    for row in rows:
        first_val = str(row[0] or "").strip()
        if not filtered:
            if first_val == "" or first_val.upper().startswith("RELA"):
                continue
        filtered.append(row)
    return filtered


# ════════════════════════════════════════════════════════════════
#  MERGE
# ════════════════════════════════════════════════════════════════

def merge_uploaded_files(file_paths, tipo_label=""):
    """Merge multiple Excel files into a single list of rows (header + data)."""
    all_rows = []
    header_written = False
    total = 0

    for i, fpath in enumerate(file_paths):
        fname = os.path.basename(fpath)
        log.info("  [%d/%d] %s", i + 1, len(file_paths), fname)
        try:
            rows = read_excel_file(fpath)
            if not rows:
                log.warning("    -> 0 linhas")
                continue
            for idx, row in enumerate(rows):
                if idx == 0:
                    if not header_written:
                        all_rows.append(row + ["Arquivo_Origem"])
                        header_written = True
                    continue
                all_rows.append(row + [fname])
                total += 1
            log.info("    -> %d linhas", total)
        except Exception as e:
            log.error("  Erro ao processar %s: %s", fname, e)

    log.info("Merge %s: %d linhas de %d arquivos", tipo_label, total, len(file_paths))
    return all_rows


# ════════════════════════════════════════════════════════════════
#  NORMALIZATION  (from cruzamento.py)
# ════════════════════════════════════════════════════════════════

def limpar_nome(val):
    if not val or str(val).strip() in ("", "----"):
        return None
    palavras = str(val).strip().split()
    return " ".join(
        p.lower() if p.lower() in PREPOSICOES else p.capitalize()
        for p in palavras
    )


def limpar_cpf(val):
    if not val or str(val).strip() in ("", "----"):
        return None
    try:
        num = int(float(str(val)))
        cpf = str(num).zfill(11)
    except (ValueError, TypeError):
        cpf = re.sub(r"\D", "", str(val)).zfill(11)
    return cpf if len(cpf) == 11 else None


def limpar_telefone(ddd, fone):
    def to_digits(v):
        if not v or str(v).strip() in ("", "----"):
            return ""
        try:
            return str(int(float(str(v))))
        except (ValueError, TypeError):
            return re.sub(r"\D", "", str(v))
    d, f = to_digits(ddd), to_digits(fone)
    return (d + f) if (d or f) else None


def limpar_cep(val):
    if not val or str(val).strip() in ("", "----"):
        return None
    try:
        num = int(float(str(val)))
        cep = str(num).zfill(8)
        return f"{cep[:5]}-{cep[5:]}"
    except (ValueError, TypeError):
        return re.sub(r"\D", "", str(val))


def limpar_data(val):
    if not val or str(val).strip() in ("", "----"):
        return None
    try:
        return datetime.strptime(str(val).strip(), "%d/%m/%Y").date()
    except (ValueError, TypeError):
        return None


def limpar_valor(val):
    if not val:
        return None
    s = str(val).strip()
    return None if s in ("----", "") else s


def limpar_rgm(val):
    if not val or str(val).strip() in ("", "----"):
        return None
    try:
        return str(int(float(str(val))))
    except (ValueError, TypeError):
        return re.sub(r"\D", "", str(val)) or None


def detectar_grau(curso_raw):
    if not curso_raw:
        return None
    s = str(curso_raw).upper()
    if "CST" in s or "TECNÓLOGO" in s or "TECNOLOGO" in s:
        return "Tecnólogo"
    if "BACHAREL" in s:
        return "Bacharelado"
    if "LICENCIA" in s:
        return "Licenciatura"
    return None


def detectar_modalidade(curso_raw):
    if not curso_raw:
        return "EAD Digital"
    s = str(curso_raw)
    if "4.0i" in s or "aulas ao vivo" in s.lower():
        return "EaD com aulas ao vivo"
    if "4.0" in s or "semipresencial" in s.lower():
        return "EaD Semipresencial"
    return "EAD Digital"


def limpar_curso(curso_raw):
    if not curso_raw:
        return None
    s = str(curso_raw).strip()
    if s in ("", "----"):
        return None
    s = re.sub(r"^\d+\s*-\s*", "", s)
    s = re.sub(r"^CST\s+EM\s+", "", s, flags=re.IGNORECASE)
    s = re.sub(r"^Cst\s+[Ee]m\s+", "", s)
    s = re.sub(r"\s*\([^)]*\)", "", s)
    s = re.sub(r"\s+\d+\.\d+\w*.*$", "", s)
    s = " ".join(s.split()).strip()
    if not s:
        return None
    return " ".join(
        p.lower() if p.lower() in PREPOSICOES else p.capitalize()
        for p in s.split()
    )


def construir_chave_preco(curso_raw):
    if not curso_raw:
        return None
    s = str(curso_raw).strip()
    procvs = get_procvs()
    for correcao in procvs.get("cursos", []):
        if s.upper() == correcao["de"].upper():
            s = correcao["para"]
            break
    modalidade = detectar_modalidade(curso_raw)
    grau = detectar_grau(curso_raw)
    nome = re.sub(r"^\d+\s*-\s*", "", s)
    nome = re.sub(r"^CST\s+EM\s+", "", nome, flags=re.IGNORECASE)
    nome = re.sub(r"^Cst\s+[Ee]m\s+", "", nome)
    nome = re.sub(r"\s*\([^)]*\)", "", nome)
    nome = re.sub(r"\s+\d+\.\d+\w*.*$", "", nome)
    nome = " ".join(nome.split()).strip().upper()
    if not nome:
        return None
    grau_str = grau.upper() if grau else ""
    return f"{nome} ({modalidade}){grau_str}"


def normalizar_polo_procvs(polo_raw):
    if not polo_raw:
        return None, None
    procvs = get_procvs()
    polo_upper = str(polo_raw).strip().upper()
    for entry in procvs.get("polos", []):
        if entry["de"].upper() == polo_upper:
            return entry["para"], entry["marca"]
    return _normalizar_polo_fallback(polo_raw), None


POLO_MAP_FALLBACK = {
    "mituzi": "Taboão da Serra", "santos dumont": "Taboão da Serra - Centro",
    "ouro verde": "Campinas", "moinho velho": "Freguesia do Ó",
    "vila ema": "Sapopemba", "progredior": "Morumbi",
    "indianópolis": "Ibirapuera", "indianopolis": "Ibirapuera",
    "ibirapuera": "Ibirapuera", "campinas": "Campinas",
    "capivari": "Capivari", "itapira": "Itapira",
    "vila mariana": "Vila Mariana", "barra funda": "Barra Funda",
    "freguesia": "Freguesia do Ó", "morumbi": "Morumbi",
    "santana": "Santana", "sapopemba": "Sapopemba",
    "vila prudente": "Vila Prudente", "taboão": "Taboão da Serra",
    "taboao": "Taboão da Serra",
}

# Polos que o SIAA passou a mandar em 30/11/2026. O nome é o da alternativa
# cadastrada no campo Polo do CRM (comercial e acadêmico), por isso "Sao mateus".
POLOS_NOVOS_CRM = {
    "mateo bei": "Sao mateus", "são mateus": "Sao mateus", "sao mateus": "Sao mateus",
    "cidade ademar": "Cidade Ademar",
    "vila gustavo": "Vila Gustavo",
}
POLO_MAP_FALLBACK.update(POLOS_NOVOS_CRM)

POLO_PRIORITY = [
    "mituzi", "santos dumont", "ouro verde", "moinho velho",
    "vila ema", "progredior", "indianópolis", "indianopolis",
]


def _normalizar_polo_fallback(val):
    if not val:
        return None
    lower = val.lower()
    for term in POLO_PRIORITY:
        if term in lower:
            return POLO_MAP_FALLBACK[term]
    for keyword, polo in POLO_MAP_FALLBACK.items():
        if keyword in lower:
            return polo
    # Polo fora do mapa: tira código e prefixo ("9999 - POLO SP_X (Y)" → "X").
    return limpar_polo_display(val) or limpar_nome(val)


def calcular_situacao_final(situacao, data_pagamento):
    if not situacao:
        return situacao
    sit = str(situacao).strip()
    if sit in ("Matriculado", "Reprovado", "0", "Situação", ""):
        return sit
    if data_pagamento and str(data_pagamento).strip() not in ("", "----"):
        return f"{sit} - Boleto Pago"
    return sit


def normalizar_situacao_matriculado(situacao_raw):
    if not situacao_raw:
        return None
    s = str(situacao_raw).strip()
    if s.startswith("0") or "em curso" in s.lower():
        return "Matriculado"
    if s.startswith("5") or "cancelado" in s.lower():
        return "Cancelado"
    if "trancado" in s.lower() or "transferido" in s.lower():
        return "Transferido"
    return s


# ════════════════════════════════════════════════════════════════
#  HEADER-BASED COLUMN MAPPING
# ════════════════════════════════════════════════════════════════

def _build_col_map(header_row):
    """Build a case-insensitive header-name -> index map."""
    col_map = {}
    for idx, val in enumerate(header_row):
        if val is not None:
            col_map[str(val).strip().lower()] = idx
    return col_map


def _get_col(col_map, *aliases):
    """Find column index by trying multiple name aliases (case-insensitive)."""
    for alias in aliases:
        key = alias.strip().lower()
        if key in col_map:
            return col_map[key]
    return None


def _cell(row, idx):
    """Safely get cell value by index."""
    if idx is None or idx >= len(row):
        return None
    return row[idx]


def limpar_data_flex(val):
    """Parse date from datetime objects or various string formats."""
    if val is None:
        return None
    from datetime import date as _date
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, _date):
        return val
    s = str(val).strip()
    if s in ("", "----", "None"):
        return None
    for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(s, fmt).date()
        except ValueError:
            continue
    return None


def limpar_telefone_unico(val):
    """Clean a single phone number value (no DDD+number split)."""
    if not val or str(val).strip() in ("", "----"):
        return None
    try:
        return str(int(float(str(val))))
    except (ValueError, TypeError):
        digits = re.sub(r"\D", "", str(val))
        return digits if digits else None


_STATUS_INSCRITO_MAP = {
    "APROVADOS": "Aprovado", "APROVADO": "Aprovado",
    "MATRICULADO": "Matriculado", "MATRICULADOS": "Matriculado",
    "REPROVADO": "Reprovado", "REPROVADOS": "Reprovado",
    "INSCRITO": "Indefinido", "INSCRITOS": "Indefinido",
    "CANCELADO": "Cancelado", "CANCELADOS": "Cancelado",
    "DESISTENTE": "Desistente", "DESISTENTES": "Desistente",
    "PROVA": "Indefinido",
}


def _normalizar_status_inscrito(val):
    """Normalize inscrito status values to consistent casing."""
    if not val:
        return None
    s = str(val).strip()
    return _STATUS_INSCRITO_MAP.get(s.upper(), s)


def _empresa_permitida(val):
    """Check if the Empresa value prefix is in the allowed set."""
    if not val:
        return False
    s = str(val).strip()
    prefix = s.split(" - ")[0].strip() if " - " in s else s
    return prefix in EMPRESAS_PERMITIDAS


# ════════════════════════════════════════════════════════════════
#  NORMALIZE ROWS  (header-aware)
# ════════════════════════════════════════════════════════════════

def normalizar_inscritos(rows, header=None, tipo="grad"):
    """Normalise candidatos inscritos rows using header-based column mapping."""
    if not header:
        log.error("normalizar_inscritos: header obrigatório para mapeamento de colunas")
        return []

    cm = _build_col_map(header)

    i_nome      = _get_col(cm, "nome", "name")
    i_sexo      = _get_col(cm, "sexo", "sex")
    i_cpf       = _get_col(cm, "cpf")
    i_rg        = _get_col(cm, "rg")
    i_email     = _get_col(cm, "email", "e-mail")
    i_celular   = _get_col(cm, "celular", "fone celular", "telefone")
    i_inscricao = _get_col(cm, "inscrição", "inscricao", "código inscrição")
    i_modalidade = _get_col(cm, "modalidade")
    i_curso     = _get_col(cm, "curso")
    i_instituicao = _get_col(cm, "instituição", "instituicao")
    i_polo      = _get_col(cm, "polo")
    i_status    = _get_col(cm, "status", "situação", "situacao")
    i_data_inscr = _get_col(cm, "data inscrição", "data inscricao")
    i_data_aprov = _get_col(cm, "data aprovação", "data aprovacao")
    i_ciclo     = _get_col(cm, "ciclo vestibular", "ciclo")
    i_regional  = _get_col(cm, "regional")
    i_empresa   = _get_col(cm, "empresa")
    i_arquivo   = _get_col(cm, "arquivo_origem")

    log.info("Col-map inscritos: nome=%s cpf=%s curso=%s polo=%s status=%s empresa=%s",
             i_nome, i_cpf, i_curso, i_polo, i_status, i_empresa)

    dados = []
    skipped = 0
    for row in rows:
        if i_empresa is not None and not _empresa_permitida(_cell(row, i_empresa)):
            skipped += 1
            continue
        curso_raw = _cell(row, i_curso)
        polo_raw  = _cell(row, i_polo)
        polo_curto, marca = normalizar_polo_procvs(polo_raw)
        if not marca:
            inst = _cell(row, i_instituicao)
            if inst:
                marca = str(inst).strip()

        chave = construir_chave_preco(curso_raw)
        info_preco = get_precos().get(chave.upper(), {}) if chave else {}

        status_raw  = limpar_valor(_cell(row, i_status))
        status_norm = _normalizar_status_inscrito(status_raw)

        data_prova_val = limpar_data_flex(_cell(row, i_data_aprov))

        modalidade_val = limpar_valor(_cell(row, i_modalidade))
        if not modalidade_val or modalidade_val.upper() in ("SEM INFORMAÇÃO", "SEM INFORMACAO"):
            modalidade_val = detectar_modalidade(curso_raw)

        dados.append((
            tipo,                                            # tipo
            status_norm,                                     # status
            None,                                            # dt_pag_insc
            limpar_valor(_cell(row, i_inscricao)),           # inscricao
            limpar_nome(_cell(row, i_nome)),                 # nome
            limpar_valor(_cell(row, i_sexo)),                # sexo
            limpar_cpf(_cell(row, i_cpf)),                   # cpf
            limpar_valor(_cell(row, i_rg)),                  # rg
            limpar_valor(curso_raw),                         # curso_raw
            limpar_curso(curso_raw),                         # curso_limpo
            detectar_grau(curso_raw),                        # grau_curso
            modalidade_val,                                  # modalidade
            limpar_valor(polo_raw),                          # polo_raw
            polo_curto,                                      # polo_normalizado
            marca,                                           # marca_instituicao
            limpar_data_flex(_cell(row, i_data_inscr)),      # data_inscr
            data_prova_val,                                  # data_prova
            limpar_telefone_unico(_cell(row, i_celular)),    # telefone
            None,                                            # telefone_res
            None,                                            # telefone_com
            limpar_valor(_cell(row, i_email)),               # email
            None,                                            # cep
            None,                                            # endereco
            None,                                            # bairro
            None,                                            # cidade
            limpar_valor(_cell(row, i_regional)),            # estado
            None,                                            # data_pagamento
            None,                                            # data_matricula
            status_raw,                                      # situacao_raw
            status_norm,                                     # situacao_final
            None,                                            # observacao
            None,                                            # captador
            limpar_valor(_cell(row, i_ciclo)),               # trimestre_ingresso
            chave,                                           # chave_preco
            info_preco.get("preco"),                         # preco_balcao
            info_preco.get("area"),                          # area_curso
            info_preco.get("semestres"),                     # semestres
            limpar_valor(_cell(row, i_arquivo)),             # arquivo_origem
        ))
    if skipped:
        log.info("Inscritos filtrados por Empresa: %d excluídos, %d mantidos", skipped, len(dados))
    return dados


def normalizar_matriculados(rows, header=None, tipo="grad"):
    """Normalise matriculados rows using header-based column mapping."""
    if not header:
        log.error("normalizar_matriculados: header obrigatório para mapeamento de colunas")
        return []

    cm = _build_col_map(header)

    i_ciclo     = _get_col(cm, "ciclo")
    i_nome      = _get_col(cm, "nome", "name")
    i_cpf       = _get_col(cm, "cpf")
    i_rgm       = _get_col(cm, "rgm")
    i_rg        = _get_col(cm, "rg")
    i_sexo      = _get_col(cm, "sexo", "sex")
    i_curso     = _get_col(cm, "curso")
    i_instituicao = _get_col(cm, "instituição", "instituicao")
    i_empresa   = _get_col(cm, "empresa")
    i_polo      = _get_col(cm, "polo")
    i_negocio   = _get_col(cm, "negócio", "negocio")
    i_serie     = _get_col(cm, "série", "serie")
    i_data_nasc = _get_col(cm, "data nascimento")
    i_tipo_mat  = _get_col(cm, "tipo matrícula", "tipo matricula")
    i_data_mat  = _get_col(cm, "data matrícula", "data matricula")
    i_situacao  = _get_col(cm, "situação matrícula", "situacao matricula",
                           "situação", "situacao")
    i_fone_res  = _get_col(cm, "fone residencial")
    i_fone_com  = _get_col(cm, "fone comercial")
    i_fone_cel  = _get_col(cm, "fone celular", "celular")
    i_email     = _get_col(cm, "email", "e-mail")
    i_email_ad  = _get_col(cm, "email acadêmico", "email academico")
    i_endereco  = _get_col(cm, "endereço", "endereco")
    i_bairro    = _get_col(cm, "bairro")
    i_cidade    = _get_col(cm, "cidade")
    i_arquivo   = _get_col(cm, "arquivo_origem")

    log.info("Col-map matriculados: nome=%s cpf=%s curso=%s polo=%s sit=%s tipo_mat=%s empresa=%s",
             i_nome, i_cpf, i_curso, i_polo, i_situacao, i_tipo_mat, i_empresa)

    dados = []
    skipped = 0
    for row in rows:
        if i_empresa is not None and not _empresa_permitida(_cell(row, i_empresa)):
            skipped += 1
            continue
        curso_raw    = _cell(row, i_curso)
        situacao_raw = limpar_valor(_cell(row, i_situacao))
        situacao_norm = normalizar_situacao_matriculado(situacao_raw)

        dn = limpar_data_flex(_cell(row, i_data_nasc))
        dm = limpar_data_flex(_cell(row, i_data_mat))

        dados.append((
            tipo,                                            # tipo
            limpar_nome(_cell(row, i_nome)),                 # nome
            limpar_cpf(_cell(row, i_cpf)),                   # cpf
            limpar_rgm(_cell(row, i_rgm)),                   # rgm
            limpar_valor(_cell(row, i_rg)),                  # rg
            limpar_valor(_cell(row, i_sexo)),                # sexo
            str(dn) if dn else None,                         # data_nasc
            limpar_valor(_cell(row, i_instituicao)),         # polo_captador
            limpar_valor(_cell(row, i_negocio)),             # tipo_polo
            limpar_valor(_cell(row, i_polo)),                # polo_aulas
            limpar_valor(curso_raw),                         # curso_raw
            limpar_curso(curso_raw),                         # curso_limpo
            None,                                            # prouni
            limpar_valor(_cell(row, i_serie)),               # serie
            str(dm) if dm else None,                         # data_matricula
            limpar_valor(_cell(row, i_ciclo)),               # ano_tri_ingresso
            limpar_valor(_cell(row, i_tipo_mat)),            # tipo_matricula
            situacao_raw,                                    # situacao_raw
            situacao_norm,                                   # situacao
            limpar_telefone_unico(_cell(row, i_fone_res)),   # fone_res
            limpar_telefone_unico(_cell(row, i_fone_com)),   # fone_com
            limpar_telefone_unico(_cell(row, i_fone_cel)),   # fone_cel
            limpar_valor(_cell(row, i_email)),               # email
            limpar_valor(_cell(row, i_email_ad)),            # email_ad
            limpar_valor(_cell(row, i_endereco)),            # endereco
            limpar_valor(_cell(row, i_bairro)),              # bairro
            limpar_valor(_cell(row, i_cidade)),              # cidade
            limpar_valor(_cell(row, i_arquivo)),             # arquivo_origem
        ))
    if skipped:
        log.info("Matriculados filtrados por Empresa: %d excluídos, %d mantidos", skipped, len(dados))
    return dados


# ════════════════════════════════════════════════════════════════
#  DATABASE — tables, upload, cruzamento
# ════════════════════════════════════════════════════════════════

CREATE_INSCRITOS_SQL = """
CREATE TABLE IF NOT EXISTS mm_inscritos (
    id SERIAL PRIMARY KEY,
    tipo TEXT, status TEXT, dt_pag_insc TEXT, inscricao TEXT,
    nome TEXT, sexo TEXT, cpf TEXT, rg TEXT,
    curso_raw TEXT, curso_limpo TEXT, grau_curso TEXT, modalidade TEXT,
    polo_raw TEXT, polo_normalizado TEXT, marca_instituicao TEXT,
    data_inscr DATE, data_prova DATE,
    telefone TEXT, telefone_res TEXT, telefone_com TEXT,
    email TEXT, cep TEXT, endereco TEXT, bairro TEXT, cidade TEXT, estado TEXT,
    data_pagamento TEXT, data_matricula TEXT,
    situacao_raw TEXT, situacao_final TEXT,
    observacao TEXT, captador TEXT, trimestre_ingresso TEXT,
    chave_preco TEXT, preco_balcao TEXT, area_curso TEXT, semestres TEXT,
    arquivo_origem TEXT, uploaded_at TIMESTAMP DEFAULT NOW()
);
"""

CREATE_MATRICULADOS_SQL = """
CREATE TABLE IF NOT EXISTS mm_matriculados (
    id SERIAL PRIMARY KEY,
    tipo TEXT, nome TEXT, cpf TEXT, rgm TEXT, rg TEXT, sexo TEXT, data_nasc TEXT,
    polo_captador TEXT, tipo_polo TEXT, polo_aulas TEXT,
    curso_raw TEXT, curso_limpo TEXT,
    prouni TEXT, serie TEXT, data_matricula TEXT, ano_tri_ingresso TEXT,
    tipo_matricula TEXT, situacao_raw TEXT, situacao TEXT,
    fone_res TEXT, fone_com TEXT, fone_cel TEXT, email TEXT, email_ad TEXT,
    endereco TEXT, bairro TEXT, cidade TEXT,
    arquivo_origem TEXT, uploaded_at TIMESTAMP DEFAULT NOW()
);
"""

CREATE_CRUZADO_SQL = """
CREATE TABLE IF NOT EXISTS mm_cruzado (
    id SERIAL PRIMARY KEY,
    inscrito_id INTEGER, matriculado_id INTEGER,
    match_tipo TEXT, match_score REAL,
    nome TEXT, cpf TEXT,
    curso_inscrito TEXT, curso_matriculado TEXT, rgm TEXT,
    situacao_inscrito TEXT, situacao_matriculado TEXT,
    data_matricula TEXT, tipo TEXT,
    uploaded_at TIMESTAMP DEFAULT NOW()
);
"""

INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_mm_insc_cpf ON mm_inscritos(cpf);
CREATE INDEX IF NOT EXISTS idx_mm_insc_tipo ON mm_inscritos(tipo);
CREATE INDEX IF NOT EXISTS idx_mm_mat_cpf ON mm_matriculados(cpf);
CREATE INDEX IF NOT EXISTS idx_mm_mat_tipo ON mm_matriculados(tipo);
CREATE INDEX IF NOT EXISTS idx_mm_cruz_cpf ON mm_cruzado(cpf);
"""


def db_prepare():
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(CREATE_INSCRITOS_SQL)
    cur.execute(CREATE_MATRICULADOS_SQL)
    cur.execute(CREATE_CRUZADO_SQL)
    cur.execute(INDEX_SQL)
    cur.execute("TRUNCATE TABLE mm_cruzado RESTART IDENTITY CASCADE")
    cur.execute("TRUNCATE TABLE mm_inscritos RESTART IDENTITY CASCADE")
    cur.execute("TRUNCATE TABLE mm_matriculados RESTART IDENTITY CASCADE")
    conn.commit()
    cur.close()
    conn.close()
    log.info("Tabelas mm_* criadas e limpas.")


def db_upload_inscritos(dados):
    conn = get_conn()
    cur = conn.cursor()
    sql = """INSERT INTO mm_inscritos (
        tipo, status, dt_pag_insc, inscricao, nome, sexo, cpf, rg,
        curso_raw, curso_limpo, grau_curso, modalidade,
        polo_raw, polo_normalizado, marca_instituicao,
        data_inscr, data_prova, telefone, telefone_res, telefone_com,
        email, cep, endereco, bairro, cidade, estado,
        data_pagamento, data_matricula, situacao_raw, situacao_final,
        observacao, captador, trimestre_ingresso,
        chave_preco, preco_balcao, area_curso, semestres, arquivo_origem
    ) VALUES %s"""
    execute_values(cur, sql, dados, page_size=500)
    conn.commit()
    cur.close()
    conn.close()
    log.info("Upload inscritos: %d registros.", len(dados))
    return len(dados)


def db_upload_matriculados(dados):
    conn = get_conn()
    cur = conn.cursor()
    sql = """INSERT INTO mm_matriculados (
        tipo, nome, cpf, rgm, rg, sexo, data_nasc,
        polo_captador, tipo_polo, polo_aulas,
        curso_raw, curso_limpo, prouni, serie,
        data_matricula, ano_tri_ingresso, tipo_matricula,
        situacao_raw, situacao, fone_res, fone_com, fone_cel,
        email, email_ad, endereco, bairro, cidade, arquivo_origem
    ) VALUES %s"""
    execute_values(cur, sql, dados, page_size=500)
    conn.commit()
    cur.close()
    conn.close()
    log.info("Upload matriculados: %d registros.", len(dados))
    return len(dados)


def db_snapshot_hist(nivel="grad"):
    """Copy current mm_inscritos/mm_matriculados to historical tables."""
    snap_id = datetime.now(BRT).strftime("%Y%m%d_%H%M%S")
    try:
        conn = get_conn()
        cur = conn.cursor()

        cur.execute("SELECT COUNT(*) FROM mm_inscritos")
        n_insc = cur.fetchone()[0] or 0
        cur.execute("SELECT COUNT(*) FROM mm_matriculados")
        n_mat = cur.fetchone()[0] or 0
        cur.execute("SELECT COUNT(*) FROM mm_cruzado")
        n_cruz = cur.fetchone()[0] or 0

        if n_insc > 0:
            cur.execute("""
                INSERT INTO mm_inscritos_hist (
                    snapshot_id, tipo, status, dt_pag_insc, inscricao,
                    nome, sexo, cpf, rg, curso_raw, curso_limpo, grau_curso,
                    modalidade, polo_raw, polo_normalizado, marca_instituicao,
                    data_inscr, data_prova, telefone, telefone_res, telefone_com,
                    email, cep, endereco, bairro, cidade, estado,
                    data_pagamento, data_matricula, situacao_raw, situacao_final,
                    observacao, captador, trimestre_ingresso,
                    chave_preco, preco_balcao, area_curso, semestres, arquivo_origem
                )
                SELECT %s, tipo, status, dt_pag_insc, inscricao,
                    nome, sexo, cpf, rg, curso_raw, curso_limpo, grau_curso,
                    modalidade, polo_raw, polo_normalizado, marca_instituicao,
                    data_inscr, data_prova, telefone, telefone_res, telefone_com,
                    email, cep, endereco, bairro, cidade, estado,
                    data_pagamento, data_matricula, situacao_raw, situacao_final,
                    observacao, captador, trimestre_ingresso,
                    chave_preco, preco_balcao, area_curso, semestres, arquivo_origem
                FROM mm_inscritos
            """, (snap_id,))

        if n_mat > 0:
            cur.execute("""
                INSERT INTO mm_matriculados_hist (
                    snapshot_id, tipo, nome, cpf, rgm, rg, sexo, data_nasc,
                    polo_captador, tipo_polo, polo_aulas, curso_raw, curso_limpo,
                    prouni, serie, data_matricula, ano_tri_ingresso, tipo_matricula,
                    situacao_raw, situacao, fone_res, fone_com, fone_cel,
                    email, email_ad, endereco, bairro, cidade, arquivo_origem
                )
                SELECT %s, tipo, nome, cpf, rgm, rg, sexo, data_nasc,
                    polo_captador, tipo_polo, polo_aulas, curso_raw, curso_limpo,
                    prouni, serie, data_matricula, ano_tri_ingresso, tipo_matricula,
                    situacao_raw, situacao, fone_res, fone_com, fone_cel,
                    email, email_ad, endereco, bairro, cidade, arquivo_origem
                FROM mm_matriculados
            """, (snap_id,))

        cur.execute("""
            INSERT INTO mm_snapshots (snapshot_id, nivel, total_inscritos, total_matriculados, total_cruzados)
            VALUES (%s, %s, %s, %s, %s)
        """, (snap_id, nivel, n_insc, n_mat, n_cruz))

        conn.commit()
        cur.close()
        conn.close()
        log.info("Snapshot %s salvo: %d inscritos, %d matriculados, %d cruzados",
                 snap_id, n_insc, n_mat, n_cruz)
        return snap_id
    except Exception as e:
        log.warning("Erro ao salvar snapshot histórico: %s", e)
        return None


# ════════════════════════════════════════════════════════════════
#  CRUZAMENTO inscritos × matriculados
# ════════════════════════════════════════════════════════════════

def _similaridade_curso(a, b):
    if not a or not b:
        return 0.0
    return SequenceMatcher(None, a.lower(), b.lower()).ratio()


def cruzar():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("""
        SELECT id, cpf, curso_limpo, nome, situacao_final, tipo
        FROM mm_inscritos
        WHERE UPPER(COALESCE(situacao_final,'')) IN ('MATRICULADO')
          AND cpf IS NOT NULL
    """)
    inscritos = cur.fetchall()
    log.info("Inscritos com situação Matriculado: %d", len(inscritos))

    cur.execute("""
        SELECT id, cpf, curso_limpo, rgm, situacao, data_matricula, nome
        FROM mm_matriculados
        WHERE cpf IS NOT NULL
          AND UPPER(COALESCE(tipo_matricula,'')) IN (
              'INGRESSANTE', 'NOVA MATRICULA', 'NOVA MATRÍCULA',
              'RETORNO', 'RECOMPRA'
          )
    """)
    mat_rows = cur.fetchall()
    log.info("Matriculados ingressantes: %d", len(mat_rows))

    mat_by_cpf = {}
    for row in mat_rows:
        mat_by_cpf.setdefault(row[1], []).append(row)

    cruzados = []
    matched = no_match = 0

    for insc in inscritos:
        insc_id, cpf, curso_limpo, nome, sit_final, tipo = insc
        candidatos = mat_by_cpf.get(cpf, [])

        if not candidatos:
            cruzados.append((insc_id, None, "sem_match", 0.0,
                             nome, cpf, curso_limpo, None, None,
                             sit_final, None, None, tipo))
            no_match += 1
            continue

        if len(candidatos) == 1:
            m = candidatos[0]
            score = _similaridade_curso(curso_limpo, m[2])
            cruzados.append((insc_id, m[0], "cpf_unico", score,
                             nome, cpf, curso_limpo, m[2], m[3],
                             sit_final, m[4], m[5], tipo))
            matched += 1
            continue

        best_score, best_mat = 0.0, None
        for m in candidatos:
            score = _similaridade_curso(curso_limpo, m[2])
            if score > best_score:
                best_score, best_mat = score, m

        if best_mat and best_score >= 0.4:
            cruzados.append((insc_id, best_mat[0], "cpf_curso", best_score,
                             nome, cpf, curso_limpo, best_mat[2], best_mat[3],
                             sit_final, best_mat[4], best_mat[5], tipo))
            matched += 1
        else:
            cruzados.append((insc_id, None, "sem_match_curso", best_score,
                             nome, cpf, curso_limpo, None, None,
                             sit_final, None, None, tipo))
            no_match += 1

    log.info("Cruzamento: %d matched, %d sem match", matched, no_match)

    if cruzados:
        cur.execute("TRUNCATE TABLE mm_cruzado RESTART IDENTITY")
        sql = """INSERT INTO mm_cruzado (
            inscrito_id, matriculado_id, match_tipo, match_score,
            nome, cpf, curso_inscrito, curso_matriculado, rgm,
            situacao_inscrito, situacao_matriculado, data_matricula, tipo
        ) VALUES %s"""
        execute_values(cur, sql, cruzados, page_size=500)
        conn.commit()
        log.info("Upload cruzado: %d registros.", len(cruzados))

    cur.close()
    conn.close()
    return {"matched": matched, "no_match": no_match, "total": len(cruzados)}


# ════════════════════════════════════════════════════════════════
#  MATCH SIAA × KOMMO
# ════════════════════════════════════════════════════════════════

_MM_INSCRITOS_COLS_FOR_MATCH = [
    "id", "nome", "cpf", "telefone", "inscricao", "curso_raw", "curso_limpo",
    "situacao_raw", "situacao_final", "polo_normalizado", "email",
    "data_inscr", "marca_instituicao", "modalidade", "grau_curso",
    "chave_preco", "preco_balcao", "semestres",
    "trimestre_ingresso", "cep", "rg",
]

COMPARE_SQL = """
WITH
kommo_cpf AS (
    SELECT lcf.lead_id,
           LPAD(regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g'), 11, '0') AS cpf
    FROM lead_custom_field_values lcf
    JOIN leads l ON l.id = lcf.lead_id
    WHERE lcf.field_name = 'CPF'
      AND length(regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g')) BETWEEN 10 AND 11
    UNION ALL
    SELECT l.id AS lead_id,
           LPAD(regexp_replace(elem->>'value', '[^0-9]', '', 'g'), 11, '0') AS cpf
    FROM leads l
    CROSS JOIN LATERAL jsonb_array_elements(l.custom_fields_json) AS cf
    CROSS JOIN LATERAL jsonb_array_elements(cf->'values') AS elem
    WHERE cf->>'field_name' = 'CPF'
      AND length(regexp_replace(elem->>'value', '[^0-9]', '', 'g')) BETWEEN 10 AND 11
      AND NOT EXISTS (
          SELECT 1 FROM lead_custom_field_values lcf2
          WHERE lcf2.lead_id = l.id AND lcf2.field_name = 'CPF'
      )
),
kommo_cpf_auth AS (
    SELECT lcf.lead_id,
           LPAD(regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g'), 11, '0') AS cpf
    FROM lead_custom_field_values lcf
    JOIN leads l ON l.id = lcf.lead_id
    WHERE lcf.field_name = 'CPF'
      AND length(regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g')) BETWEEN 10 AND 11
),
kommo_telefone AS (
    SELECT DISTINCT lcf.lead_id,
           RIGHT(regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g'), 11) AS telefone
    FROM lead_custom_field_values lcf
    JOIN leads l ON l.id = lcf.lead_id
    WHERE lcf.field_name IN ('Telefone Comercial', 'Telefone Inscricao')
      AND length(regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g')) >= 10
    UNION ALL
    SELECT DISTINCT l.id AS lead_id,
           RIGHT(regexp_replace(elem->>'value', '[^0-9]', '', 'g'), 11) AS telefone
    FROM leads l
    CROSS JOIN LATERAL jsonb_array_elements(l.custom_fields_json) AS cf
    CROSS JOIN LATERAL jsonb_array_elements(cf->'values') AS elem
    WHERE cf->>'field_name' IN ('Telefone Comercial', 'Telefone Inscricao')
      AND length(regexp_replace(elem->>'value', '[^0-9]', '', 'g')) >= 10
      AND NOT EXISTS (
          SELECT 1 FROM lead_custom_field_values lcf2
          WHERE lcf2.lead_id = l.id AND lcf2.field_name IN ('Telefone Comercial', 'Telefone Inscricao')
      )
    UNION ALL
    SELECT DISTINCT l.id AS lead_id,
           RIGHT(regexp_replace(ccf.values_json->0->>'value', '[^0-9]', '', 'g'), 11) AS telefone
    FROM leads l
    CROSS JOIN LATERAL jsonb_array_elements(l.contacts_json) AS cj
    JOIN contact_custom_field_values ccf
         ON ccf.contact_id = (cj->>'id')::int
        AND ccf.field_code = 'PHONE'
        AND length(regexp_replace(ccf.values_json->0->>'value', '[^0-9]', '', 'g')) >= 10
    WHERE l.contacts_json IS NOT NULL
      AND l.contacts_json::text != '[]'
      AND l.contacts_json::text != 'null'
      AND NOT EXISTS (
          SELECT 1 FROM lead_custom_field_values lcf3
          WHERE lcf3.lead_id = l.id
            AND lcf3.field_name IN ('Telefone Comercial', 'Telefone Inscricao')
            AND length(regexp_replace(lcf3.values_json->0->>'value', '[^0-9]', '', 'g')) >= 10
      )
),
kommo_situacao AS (
    SELECT lcf.lead_id,
           lcf.values_json->0->>'value' AS situacao_kommo
    FROM lead_custom_field_values lcf
    WHERE lcf.field_name = 'Situação'
      AND lcf.values_json->0->>'value' IS NOT NULL
    UNION ALL
    SELECT l.id AS lead_id,
           elem->>'value' AS situacao_kommo
    FROM leads l
    CROSS JOIN LATERAL jsonb_array_elements(l.custom_fields_json) AS cf
    CROSS JOIN LATERAL jsonb_array_elements(cf->'values') AS elem
    WHERE cf->>'field_name' = 'Situação'
      AND elem->>'value' IS NOT NULL
      AND NOT EXISTS (
          SELECT 1 FROM lead_custom_field_values lcf2
          WHERE lcf2.lead_id = l.id AND lcf2.field_name = 'Situação'
      )
),
match_cpf AS (
    SELECT DISTINCT ON (s.id)
        s.id AS siaa_id, kc.lead_id, 'cpf' AS match_tipo
    FROM _tmp_mm_inscritos s
    JOIN kommo_cpf kc ON s.cpf IS NOT NULL AND kc.cpf = s.cpf
    JOIN leads l2 ON l2.id = kc.lead_id
    ORDER BY s.id,
             CASE WHEN l2.status_id NOT IN (142, 143) THEN 0 ELSE 1 END,
             kc.lead_id DESC
),
match_telefone AS (
    SELECT DISTINCT ON (s.id)
        s.id AS siaa_id, kt.lead_id, 'telefone' AS match_tipo
    FROM _tmp_mm_inscritos s
    JOIN kommo_telefone kt ON s.telefone IS NOT NULL
        AND RIGHT(s.telefone, 11) = kt.telefone
    JOIN leads l2 ON l2.id = kt.lead_id
    WHERE s.id NOT IN (SELECT siaa_id FROM match_cpf)
    ORDER BY s.id,
             CASE WHEN l2.status_id NOT IN (142, 143) THEN 0 ELSE 1 END,
             kt.lead_id DESC
),
all_matches AS (
    SELECT * FROM match_cpf
    UNION ALL SELECT * FROM match_telefone
),
ganho_por_cpf AS (
    SELECT DISTINCT ON (ka.cpf)
        ka.cpf, ka.lead_id AS ganho_lead_id, l.closed_at AS ganho_closed_at
    FROM kommo_cpf_auth ka
    JOIN leads l ON l.id = ka.lead_id AND l.status_id = 142
    ORDER BY ka.cpf, l.closed_at DESC NULLS LAST
),
duplicados_cpf AS (
    SELECT ka.cpf,
           array_agg(DISTINCT ka.lead_id ORDER BY ka.lead_id) AS all_lead_ids,
           COUNT(DISTINCT ka.lead_id) AS n_leads
    FROM kommo_cpf_auth ka
    GROUP BY ka.cpf
    HAVING COUNT(DISTINCT ka.lead_id) > 1
),
duplicados_telefone AS (
    SELECT kt.telefone,
           array_agg(DISTINCT kt.lead_id ORDER BY kt.lead_id) AS all_lead_ids,
           COUNT(DISTINCT kt.lead_id) AS n_leads
    FROM kommo_telefone kt
    GROUP BY kt.telefone
    HAVING COUNT(DISTINCT kt.lead_id) > 1
),
dup_tel_por_inscrito AS (
    SELECT s.id AS siaa_id, dt.all_lead_ids, dt.n_leads
    FROM _tmp_mm_inscritos s
    JOIN duplicados_telefone dt
      ON s.telefone IS NOT NULL AND RIGHT(s.telefone, 11) = dt.telefone
),
duplicados_rg AS (
    SELECT rg_val, array_agg(DISTINCT lead_id ORDER BY lead_id) AS all_lead_ids,
           COUNT(DISTINCT lead_id) AS n_leads
    FROM (
        SELECT lcf.lead_id,
               regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g') AS rg_val
        FROM lead_custom_field_values lcf
        JOIN leads l ON l.id = lcf.lead_id
        WHERE lcf.field_name = 'RG'
          AND lcf.values_json->0->>'value' IS NOT NULL
          AND length(regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g')) >= 5
    ) sub
    GROUP BY rg_val
    HAVING COUNT(DISTINCT lead_id) > 1
),
dup_combinado AS (
    SELECT s.id AS siaa_id,
           COALESCE(dc.all_lead_ids, '{}') AS cpf_lead_ids,
           COALESCE(dti.all_lead_ids, '{}') AS tel_lead_ids,
           COALESCE(dc.n_leads, 0) AS cpf_dup_count,
           COALESCE(dti.n_leads, 0) AS tel_dup_count
    FROM _tmp_mm_inscritos s
    LEFT JOIN duplicados_cpf dc ON dc.cpf = s.cpf
    LEFT JOIN dup_tel_por_inscrito dti ON dti.siaa_id = s.id
)
SELECT
    s.id AS siaa_id, s.nome, s.cpf, s.telefone, s.inscricao,
    s.curso_raw, s.curso_limpo, s.situacao_final AS siaa_situacao,
    s.polo_normalizado, s.email,
    s.data_inscr, s.marca_instituicao, s.modalidade, s.grau_curso,
    s.chave_preco, s.preco_balcao, s.semestres,
    s.trimestre_ingresso, s.cep, s.rg,
    m.lead_id AS lead_id_match, m.match_tipo,
    ks.situacao_kommo,
    l.name AS lead_name,
    l.status_id AS lead_status_id,
    ps.name AS lead_fase,
    l.pipeline_id AS lead_pipeline_id,
    CASE WHEN m.lead_id IS NOT NULL THEN TRUE ELSE FALSE END AS tem_match,
    CASE WHEN m.lead_id IS NOT NULL AND l.status_id IN (142, 143) THEN TRUE ELSE FALSE END AS lead_fechado,
    gc.ganho_lead_id,
    CASE WHEN l.closed_at IS NOT NULL
         THEN to_char(to_timestamp(l.closed_at), 'YYYY-MM-DD')
         ELSE NULL END AS lead_closed_date,
    dcb.cpf_lead_ids AS dup_lead_ids,
    dcb.tel_lead_ids AS dup_tel_lead_ids,
    GREATEST(dcb.cpf_dup_count, dcb.tel_dup_count) AS dup_count
FROM _tmp_mm_inscritos s
LEFT JOIN all_matches m ON m.siaa_id = s.id
LEFT JOIN kommo_situacao ks ON ks.lead_id = m.lead_id
LEFT JOIN leads l ON l.id = m.lead_id
LEFT JOIN pipeline_statuses ps ON ps.id = l.status_id
LEFT JOIN ganho_por_cpf gc ON gc.cpf = s.cpf
LEFT JOIN dup_combinado dcb ON dcb.siaa_id = s.id
ORDER BY s.id;
"""

_TMP_TABLE_DDL = """
CREATE TEMP TABLE _tmp_mm_inscritos (
    id              INTEGER PRIMARY KEY,
    nome            TEXT,
    cpf             TEXT,
    telefone        TEXT,
    inscricao       TEXT,
    curso_raw       TEXT,
    curso_limpo     TEXT,
    situacao_raw    TEXT,
    situacao_final  TEXT,
    polo_normalizado TEXT,
    email           TEXT,
    data_inscr      TEXT,
    marca_instituicao TEXT,
    modalidade      TEXT,
    grau_curso      TEXT,
    chave_preco     TEXT,
    preco_balcao    TEXT,
    semestres       TEXT,
    trimestre_ingresso TEXT,
    cep             TEXT,
    rg              TEXT
) ON COMMIT DROP;
"""


COMPARE_SQL_MATRICULADOS = """
WITH kommo_rgm AS (
    SELECT lcf.lead_id,
           regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g') AS rgm
    FROM lead_custom_field_values lcf
    JOIN leads l ON l.id = lcf.lead_id AND l.status_id NOT IN (142, 143)
    WHERE lcf.field_name = 'RGM'
      AND lcf.values_json->0->>'value' IS NOT NULL
      AND lcf.values_json->0->>'value' != ''
),
kommo_situacao AS (
    SELECT lcf.lead_id,
           lcf.values_json->0->>'value' AS situacao_kommo
    FROM lead_custom_field_values lcf
    WHERE lcf.field_name = 'Situação'
      AND lcf.values_json->0->>'value' IS NOT NULL
),
match_rgm AS (
    SELECT DISTINCT ON (s.id)
        s.id AS mat_id, kr.lead_id, 'rgm' AS match_tipo
    FROM _tmp_mm_matriculados s
    JOIN kommo_rgm kr ON s.rgm IS NOT NULL AND kr.rgm = s.rgm
    ORDER BY s.id, kr.lead_id DESC
)
SELECT
    s.id AS mat_id, s.nome, s.cpf, s.rgm,
    s.curso_raw, s.curso_limpo,
    s.situacao AS mat_situacao,
    s.polo_aulas, s.data_matricula, s.tipo_matricula,
    m.lead_id AS lead_id_match, m.match_tipo,
    ks.situacao_kommo,
    l.name AS lead_name, l.status_id,
    l.pipeline_id AS lead_pipeline_id,
    CASE WHEN m.lead_id IS NOT NULL THEN TRUE ELSE FALSE END AS tem_match
FROM _tmp_mm_matriculados s
LEFT JOIN match_rgm m ON m.mat_id = s.id
LEFT JOIN kommo_situacao ks ON ks.lead_id = m.lead_id
LEFT JOIN leads l ON l.id = m.lead_id
ORDER BY s.id;
"""

_TMP_TABLE_MATRICULADOS_DDL = """
CREATE TEMP TABLE _tmp_mm_matriculados (
    id              INTEGER PRIMARY KEY,
    nome            TEXT,
    cpf             TEXT,
    rgm             TEXT,
    curso_raw       TEXT,
    curso_limpo     TEXT,
    situacao_raw    TEXT,
    situacao        TEXT,
    polo_aulas      TEXT,
    data_matricula  TEXT,
    tipo_matricula  TEXT
) ON COMMIT DROP;
"""

_MM_MATRICULADOS_COLS_FOR_MATCH = [
    "id", "nome", "cpf", "rgm", "curso_raw", "curso_limpo",
    "situacao_raw", "situacao", "polo_aulas", "data_matricula", "tipo_matricula",
]


SITUACOES_EXCLUIR = {"Reprovado", "0", "Pré-Matriculado Financeiro", ""}

SITUACAO_RANK = {
    "Inscrito": 1,
    "PROVA": 2,
    "Aprovado": 3,
    "Matriculado": 4,
}
_NO_VALUE_SITS = {None, "", "None", "Indefinido", "0"}


def match_kommo():
    """Compare mm_inscritos (dcz_sync) with Kommo leads (kommo_sync)."""
    if use_bwipo_crm():
        from services.bwipo_match import match_inscritos
        return match_inscritos()
    dcz = get_conn()
    dcz_cur = dcz.cursor()
    cols_sql = ", ".join(_MM_INSCRITOS_COLS_FOR_MATCH)
    dcz_cur.execute(f"""
        SELECT {cols_sql} FROM mm_inscritos
        WHERE COALESCE(situacao_final, '') NOT IN ('Reprovado', '0',
              'Pré-Matriculado Financeiro', '')
    """)
    inscritos_rows = dcz_cur.fetchall()
    dcz_cur.close()
    dcz.close()

    if not inscritos_rows:
        return {"total": 0, "com_match": 0, "sem_match": 0,
                "lead_fechado": 0,
                "tipos": {}, "divergencias": {}, "detalhes": []}

    kommo = get_kommo_conn()
    kommo.autocommit = False
    kcur = kommo.cursor()
    kcur.execute(_TMP_TABLE_DDL)

    placeholders = ", ".join(["%s"] * len(_MM_INSCRITOS_COLS_FOR_MATCH))
    insert_sql = f"INSERT INTO _tmp_mm_inscritos ({cols_sql}) VALUES ({placeholders})"
    execute_values(
        kcur,
        f"INSERT INTO _tmp_mm_inscritos ({cols_sql}) VALUES %s",
        inscritos_rows,
    )

    kcur.execute(COMPARE_SQL)
    cols = [desc[0] for desc in kcur.description]
    rows = kcur.fetchall()
    kommo.rollback()
    kcur.close()
    kommo.close()

    total = len(rows)
    com_match = sum(1 for r in rows if r[cols.index("tem_match")])
    sem_match = total - com_match
    n_lead_fechado = sum(1 for r in rows if r[cols.index("lead_fechado")])

    tipos = {}
    for r in rows:
        tipo = r[cols.index("match_tipo")]
        if tipo:
            tipos[tipo] = tipos.get(tipo, 0) + 1

    divergencias = {"atualizar_matriculado": 0, "atualizar_aprovado": 0,
                    "ok": 0, "sem_situacao_kommo": 0, "lead_fechado": n_lead_fechado}
    for r in rows:
        if not r[cols.index("tem_match")]:
            continue
        if r[cols.index("lead_fechado")]:
            continue
        siaa_sit = r[cols.index("siaa_situacao")]
        kommo_sit = r[cols.index("situacao_kommo")]
        if siaa_sit == "Matriculado" and kommo_sit != "Matriculado":
            divergencias["atualizar_matriculado"] += 1
        elif siaa_sit == "Aprovado" and kommo_sit not in ("Aprovado", "Matriculado"):
            divergencias["atualizar_aprovado"] += 1
        elif kommo_sit is None:
            divergencias["sem_situacao_kommo"] += 1
        else:
            divergencias["ok"] += 1

    log.info("Match Inscritos x Kommo: total=%d, match=%d, sem=%d, fechado=%d",
             total, com_match, sem_match, n_lead_fechado)
    log.info("  Tipos: %s", tipos)
    log.info("  Divergencias: %s", divergencias)

    detalhes = [dict(zip(cols, r)) for r in rows]

    return {
        "total": total, "com_match": com_match, "sem_match": sem_match,
        "lead_fechado": n_lead_fechado,
        "tipos": tipos, "divergencias": divergencias, "detalhes": detalhes,
    }


def match_matriculados_kommo():
    """Compare mm_matriculados (dcz_sync) with Kommo leads by RGM (kommo_sync)."""
    if use_bwipo_crm():
        from services.bwipo_match import match_matriculados
        return match_matriculados()
    dcz = get_conn()
    dcz_cur = dcz.cursor()
    cols_sql = ", ".join(_MM_MATRICULADOS_COLS_FOR_MATCH)
    dcz_cur.execute(f"""
        SELECT {cols_sql} FROM mm_matriculados
        WHERE rgm IS NOT NULL AND rgm != ''
          AND UPPER(COALESCE(situacao,'')) = 'MATRICULADO'
    """)
    mat_rows = dcz_cur.fetchall()
    dcz_cur.close()
    dcz.close()

    if not mat_rows:
        return {"total": 0, "com_match": 0, "sem_match": 0,
                "tipos": {}, "detalhes": []}

    kommo = get_kommo_conn()
    kommo.autocommit = False
    kcur = kommo.cursor()
    kcur.execute(_TMP_TABLE_MATRICULADOS_DDL)

    execute_values(
        kcur,
        f"INSERT INTO _tmp_mm_matriculados ({cols_sql}) VALUES %s",
        mat_rows,
    )

    kcur.execute(COMPARE_SQL_MATRICULADOS)
    cols = [desc[0] for desc in kcur.description]
    rows = kcur.fetchall()
    kommo.rollback()
    kcur.close()
    kommo.close()

    total = len(rows)
    com_match = sum(1 for r in rows if r[cols.index("tem_match")])
    sem_match = total - com_match

    tipos = {}
    for r in rows:
        tipo = r[cols.index("match_tipo")]
        if tipo:
            tipos[tipo] = tipos.get(tipo, 0) + 1

    log.info("Match Matriculados x Kommo (RGM): total=%d, match=%d, sem=%d",
             total, com_match, sem_match)

    detalhes = [dict(zip(cols, r)) for r in rows]

    return {
        "total": total, "com_match": com_match, "sem_match": sem_match,
        "tipos": tipos, "detalhes": detalhes,
    }


# ════════════════════════════════════════════════════════════════
#  KOMMO API VERIFICATION FOR NOVO LEADS
# ════════════════════════════════════════════════════════════════

def _verificar_novos_kommo_api(acoes):
    """Query the Kommo API to check if NOVO leads already exist by CPF.

    The local kommo_sync DB may be behind the live Kommo. For each NOVO
    action we query GET /api/v4/leads?query=<cpf> and, if a lead is found,
    convert the action to ATUALIZAR with the real lead_id.
    """
    novos = [a for a in acoes if a["acao"] == "NOVO"]
    if not novos:
        return acoes

    log.info("Verificando %d leads NOVO contra API Kommo...", len(novos))

    try:
        session = requests.Session()
        session.headers.update({
            "Authorization": f"Bearer {KOMMO_TOKEN}",
        })
        base = KOMMO_BASE_URL.rstrip("/")
    except Exception as exc:
        log.warning("Não foi possível inicializar verificação Kommo API: %s", exc)
        return acoes

    converted = 0
    really_new = 0
    errors = 0
    n_restaurar_api = 0

    cpf_cache: dict[str, dict | None] = {}

    for acao in acoes:
        if acao["acao"] != "NOVO":
            continue

        cpf = acao.get("cpf", "")
        if not cpf or len(cpf) != 11:
            really_new += 1
            continue

        if cpf in cpf_cache:
            cached = cpf_cache[cpf]
            if cached:
                data_inscr = acao.get("data_inscr", "")
                if cached["is_perdido"] and data_inscr > cached.get("close_date", ""):
                    acao["acao"] = "RESTAURAR"
                    n_restaurar_api += 1
                else:
                    acao["acao"] = "ATUALIZAR"
                acao["lead_id"] = cached["id"]
                acao["match_tipo"] = "api_cpf"
                converted += 1
            else:
                really_new += 1
            continue

        try:
            time.sleep(0.25)
            url = f"{base}/api/v4/leads"

            cpf_fmt = f"{cpf[:3]}.{cpf[3:6]}.{cpf[6:9]}-{cpf[9:]}"
            all_leads_found = []
            for q in (cpf, cpf_fmt):
                params = {"query": q, "limit": 5, "with": "custom_fields_values"}
                r = session.get(url, params=params, timeout=15)
                if r.status_code == 200 and r.text.strip():
                    batch = r.json().get("_embedded", {}).get("leads", [])
                    seen = {l["id"] for l in all_leads_found}
                    for l in batch:
                        if l["id"] not in seen:
                            all_leads_found.append(l)
                if all_leads_found:
                    break
                time.sleep(0.15)

            if not all_leads_found:
                cpf_cache[cpf] = None
                really_new += 1
                continue

            leads = all_leads_found

            match_lead = None
            for lead in leads:
                cfs = lead.get("custom_fields_values") or []
                for cf in cfs:
                    if cf.get("field_name") == "CPF":
                        val = (cf.get("values") or [{}])[0].get("value", "")
                        lead_cpf_raw = re.sub(r"\D", "", str(val))
                        if lead_cpf_raw.startswith(cpf) or lead_cpf_raw.zfill(11) == cpf:
                            match_lead = lead
                            break
                if match_lead:
                    break

            if match_lead:
                _close_date = ""
                if match_lead.get("closed_at"):
                    try:
                        _close_date = datetime.fromtimestamp(
                            match_lead["closed_at"], tz=timezone.utc
                        ).strftime("%Y-%m-%d")
                    except Exception:
                        pass
                cpf_cache[cpf] = {
                    "id": match_lead["id"],
                    "is_perdido": match_lead.get("status_id") == 143,
                    "close_date": _close_date,
                }
            else:
                cpf_cache[cpf] = None

            if match_lead:
                lead_status = match_lead.get("status_id")
                lead_closed = match_lead.get("closed_at")
                data_inscr = acao.get("data_inscr", "")

                is_perdido = lead_status == 143
                inscr_after_close = False
                if is_perdido and lead_closed and data_inscr:
                    try:
                        close_date = datetime.fromtimestamp(lead_closed, tz=timezone.utc).strftime("%Y-%m-%d")
                        inscr_after_close = data_inscr > close_date
                    except Exception:
                        pass

                if is_perdido and inscr_after_close:
                    acao["acao"] = "RESTAURAR"
                    acao["lead_id"] = match_lead["id"]
                    acao["match_tipo"] = "api_cpf"
                    n_restaurar_api += 1
                else:
                    acao["acao"] = "ATUALIZAR"
                    acao["lead_id"] = match_lead["id"]
                    acao["match_tipo"] = "api_cpf"
                converted += 1
            else:
                really_new += 1

        except Exception as exc:
            errors += 1
            log.warning("Erro ao verificar CPF %s na API: %s", cpf, str(exc)[:120])

    log.info(
        "Verificação API Kommo: %d convertidos (%d ATUALIZAR, %d RESTAURAR), "
        "%d realmente novos, %d erros",
        converted, converted - n_restaurar_api, n_restaurar_api, really_new, errors,
    )
    return acoes


# ════════════════════════════════════════════════════════════════
#  ACTION GENERATION
# ════════════════════════════════════════════════════════════════

_SYSTEM_LEAD_NAMES = {"SIAA", "INDICAÇÃO", "INDICACAO", "INDICAÇÃO ACADEMICO",
                       "INDICACAO ACADEMICO"}
_SYSTEM_LEAD_PREFIXES = ("LEAD #", "LEAD#", "SITE-", "REGRESSO -",
                          "AUTOLEAD:", "RECADASTRO")


def _validar_matches_atualizar(acoes):
    """Cross-check ATUALIZAR matches: verify lead name / CPF belong to the same person."""
    atualizar_ids = [a["lead_id"] for a in acoes
                     if a["acao"] == "ATUALIZAR" and a.get("lead_id")]
    if not atualizar_ids:
        return acoes

    lead_names: dict[int, str] = {}
    lead_cpfs: dict[int, str] = {}
    try:
        kconn = get_kommo_conn()
        with kconn.cursor() as kcur:
            ids_tuple = tuple(set(atualizar_ids))
            kcur.execute("SELECT id, name FROM leads WHERE id IN %s", (ids_tuple,))
            for row in kcur.fetchall():
                lead_names[row[0]] = (row[1] or "").strip()
            kcur.execute("""
                SELECT lead_id,
                       LPAD(regexp_replace(values_json->0->>'value',
                            '[^0-9]', '', 'g'), 11, '0') AS cpf
                FROM lead_custom_field_values
                WHERE lead_id IN %s AND field_name = 'CPF'
            """, (ids_tuple,))
            for row in kcur.fetchall():
                lead_cpfs[row[0]] = row[1]
        kconn.close()
    except Exception as exc:
        log.warning("Validação match ATUALIZAR falhou (DB): %s", exc)
        return acoes

    def _norm(s):
        return re.sub(r"\s+", " ", (s or "").strip().upper())

    def _is_system_name(name):
        n = _norm(name)
        if n in _SYSTEM_LEAD_NAMES:
            return True
        return any(n.startswith(p) for p in _SYSTEM_LEAD_PREFIXES)

    n_invalidated = 0
    for acao in acoes:
        if acao["acao"] != "ATUALIZAR":
            continue
        lid = acao.get("lead_id")
        if not lid or lid not in lead_names:
            continue

        siaa_cpf = acao.get("cpf", "")
        kommo_cpf = lead_cpfs.get(lid, "")
        kommo_name = lead_names.get(lid, "")

        if kommo_cpf and kommo_cpf == siaa_cpf:
            continue

        if kommo_cpf and kommo_cpf != siaa_cpf:
            acao["acao"] = "NOVO"
            acao["lead_id"] = None
            acao["match_tipo"] = None
            n_invalidated += 1
            continue

        if _is_system_name(kommo_name):
            continue

        siaa_name = _norm(acao.get("nome", ""))
        kname = _norm(kommo_name)
        if not siaa_name or not kname:
            continue

        siaa_first = siaa_name.split()[0] if siaa_name else ""
        kommo_first = kname.split()[0] if kname else ""
        ratio = SequenceMatcher(None, siaa_name, kname).ratio()

        if ratio >= 0.4 or siaa_first == kommo_first:
            continue

        acao["acao"] = "NOVO"
        acao["lead_id"] = None
        acao["match_tipo"] = None
        n_invalidated += 1

    log.info("Validação match ATUALIZAR: %d invalidados (convertidos p/ NOVO)", n_invalidated)

    before = len(acoes)
    acoes = [a for a in acoes if not _nome_teste(a.get("nome", ""))]
    n_test_removed = before - len(acoes)
    if n_test_removed:
        log.info("Entradas de teste removidas: %d", n_test_removed)

    return acoes


_TEST_NAME_KEYWORDS = {
    "teste", "testando", "multipla", "redacao", "redação",
    "transferencia", "transferência", "john dole", "erro inscri",
    "caio vinicius", "caio pinto", "marcilio dias ramires",
    "mohamed montgomer",
}


def _nome_teste(nome: str) -> bool:
    if not nome:
        return False
    n = nome.lower().strip()
    return any(kw in n for kw in _TEST_NAME_KEYWORDS)


_CPFS_INVALIDOS_CONHECIDOS = {
    "00000000000", "11111111111", "22222222222", "33333333333",
    "44444444444", "55555555555", "66666666666", "77777777777",
    "88888888888", "99999999999", "12345678909", "01234567890",
}

def _cpf_valido(cpf: str) -> bool:
    if not cpf or len(cpf) != 11:
        return False
    if cpf in _CPFS_INVALIDOS_CONHECIDOS or len(set(cpf)) == 1:
        return False
    digits = [int(d) for d in cpf]
    s1 = sum(digits[i] * (10 - i) for i in range(9))
    r1 = (s1 * 10) % 11 % 10
    if r1 != digits[9]:
        return False
    s2 = sum(digits[i] * (11 - i) for i in range(10))
    r2 = (s2 * 10) % 11 % 10
    if r2 != digits[10]:
        return False
    return True


def _buscar_leads_api(lead_ids):
    """Fetch current pipeline_id, status_id, closed_at, situacao and rgm from the live Kommo API.

    Uses batch GET requests (up to 50 per call) to efficiently verify
    lead state, catching cases where the local DB is stale.
    Returns dict lead_id -> {pipeline_id, status_id, closed_at, situacao, rgm}.
    """
    if not lead_ids or not KOMMO_TOKEN:
        return {}

    result: dict[int, dict] = {}
    ids_list = sorted(set(lead_ids))
    base = KOMMO_BASE_URL.rstrip("/")
    session = requests.Session()
    session.headers["Authorization"] = f"Bearer {KOMMO_TOKEN}"

    batch_size = 50
    for i in range(0, len(ids_list), batch_size):
        batch = ids_list[i : i + batch_size]
        params: list[tuple[str, str]] = [
            ("limit", str(batch_size)),
            ("with", "custom_fields_values"),
        ]
        for lid in batch:
            params.append(("filter[id][]", str(lid)))
        try:
            time.sleep(0.25)
            r = session.get(f"{base}/api/v4/leads", params=params, timeout=15)
            if r.status_code == 200 and r.text.strip():
                leads = r.json().get("_embedded", {}).get("leads", [])
                for lead in leads:
                    closed_str = ""
                    if lead.get("closed_at"):
                        try:
                            closed_str = datetime.fromtimestamp(
                                lead["closed_at"], tz=timezone.utc
                            ).strftime("%Y-%m-%d")
                        except Exception:
                            pass
                    situacao_api = ""
                    rgm_api = ""
                    for cf in (lead.get("custom_fields_values") or []):
                        fname = (cf.get("field_name") or "").lower()
                        vals = cf.get("values") or []
                        val = str(vals[0].get("value", "")).strip() if vals else ""
                        if fname == "situação":
                            situacao_api = val
                        elif fname == "rgm":
                            rgm_api = val
                    result[lead["id"]] = {
                        "pipeline_id": lead.get("pipeline_id"),
                        "status_id": lead.get("status_id"),
                        "closed_at": closed_str,
                        "situacao": situacao_api,
                        "rgm": rgm_api,
                    }
        except Exception as exc:
            log.warning("API lead check batch falhou: %s", str(exc)[:120])

    return result


_SITUACAO_RANK = {
    "indefinido": 1,
    "inscrito": 2,
    "prova": 3,
    "reprovado": 4,
    "aprovado": 5,
    "aprovado - boleto pago": 6,
    "matriculado": 7,
}


def _situacao_ja_atualizada(api_sit: str, siaa_sit: str, api_rgm: str) -> bool:
    """Return True if the Kommo lead already reflects (or exceeds) the SIAA state."""
    api_rank = _SITUACAO_RANK.get(api_sit, 0)
    siaa_rank = _SITUACAO_RANK.get(siaa_sit, 0)
    if api_rank >= siaa_rank and api_rank > 0:
        return True
    if api_rgm and siaa_sit == "matriculado":
        return True
    return False


def _filtrar_por_pipeline(acoes, pipelines_permitidos):
    """Post-processing: remove actions referencing leads outside allowed pipelines.

    Checks both the local DB and the live Kommo API (for leads that appear
    to be in allowed pipelines locally — to catch stale data).
    For UNIFICAR, filters dup_lead_ids to only keep leads in allowed
    pipelines. Removes the UNIFICAR entry entirely if < 2 leads remain.
    """
    all_lead_ids = set()
    for a in acoes:
        lid = a.get("lead_id")
        if lid:
            try:
                all_lead_ids.add(int(lid))
            except (ValueError, TypeError):
                pass
        for did in (a.get("dup_lead_ids") or []):
            try:
                all_lead_ids.add(int(did))
            except (ValueError, TypeError):
                pass

    if not all_lead_ids:
        return acoes

    lead_pipelines: dict[int, int] = {}
    try:
        kconn = get_kommo_conn()
        with kconn.cursor() as kcur:
            kcur.execute(
                "SELECT id, pipeline_id FROM leads WHERE id = ANY(%s)",
                (list(all_lead_ids),),
            )
            for row in kcur.fetchall():
                lead_pipelines[row[0]] = row[1]
        kconn.close()
    except Exception as exc:
        log.warning("Erro ao verificar pipelines dos leads (DB): %s", exc)
        return acoes

    # Collect UNIFICAR dup_lead_ids (to check for deletion)
    # and ATUALIZAR lead_ids (to check if already up-to-date)
    unificar_dup_ids: set[int] = set()
    atualizar_lead_ids: set[int] = set()
    for a in acoes:
        if a.get("acao") == "UNIFICAR":
            for did in (a.get("dup_lead_ids") or []):
                try:
                    unificar_dup_ids.add(int(did))
                except (ValueError, TypeError):
                    pass
        elif a.get("acao") == "ATUALIZAR":
            lid = a.get("lead_id")
            if lid:
                try:
                    atualizar_lead_ids.add(int(lid))
                except (ValueError, TypeError):
                    pass

    # Verify leads via API (pipeline + status + closed_at + situacao + rgm)
    # Include: allowed-pipeline leads + UNIFICAR dups + ALL ATUALIZAR leads
    ids_to_verify = set(
        lid for lid, pipe in lead_pipelines.items()
        if pipe in pipelines_permitidos
    ) | unificar_dup_ids | atualizar_lead_ids
    ids_to_verify = sorted(ids_to_verify)

    lead_api_data: dict[int, dict] = {}
    if ids_to_verify:
        lead_api_data = _buscar_leads_api(ids_to_verify)
        n_api_corrected = 0
        for lid, api_info in lead_api_data.items():
            api_pipe = api_info.get("pipeline_id")
            if api_pipe and api_pipe != lead_pipelines.get(lid):
                log.info(
                    "Pipeline corrigido via API: lead %d  DB=%s -> API=%s",
                    lid, lead_pipelines.get(lid), api_pipe,
                )
                lead_pipelines[lid] = api_pipe
                n_api_corrected += 1
        if n_api_corrected:
            log.info("Pipelines corrigidos via API: %d leads", n_api_corrected)

        # Detect deleted leads (sent to API but not in response)
        n_deleted = sum(1 for lid in unificar_dup_ids if lid not in lead_api_data)
        if n_deleted:
            log.info("Leads deletados detectados via API: %d (de %d UNIFICAR dups)",
                     n_deleted, len(unificar_dup_ids))

    deleted_lead_ids = set()
    if ids_to_verify and lead_api_data is not None:
        for lid in ids_to_verify:
            if lid not in lead_api_data:
                deleted_lead_ids.add(lid)
        if deleted_lead_ids:
            log.info("Leads deletados (API sem resposta): %d — %s",
                     len(deleted_lead_ids), sorted(deleted_lead_ids)[:20])

    def _find_alternative_lead(acao, deleted_lid):
        """If the matched lead was deleted, try to find another valid lead for the same person."""
        alt_ids = set()
        for src in ("dup_lead_ids", "dup_tel_lead_ids"):
            for did in (acao.get(src) or []):
                try:
                    did_int = int(did)
                    if did_int != deleted_lid and did_int not in deleted_lead_ids:
                        alt_ids.add(did_int)
                except (ValueError, TypeError):
                    pass
        for alt_lid in sorted(alt_ids, reverse=True):
            if alt_lid in lead_api_data:
                return alt_lid
        return None

    filtered = []
    n_removed = 0
    n_unificar_trimmed = 0
    n_ja_atendido = 0
    n_ja_atualizado = 0
    n_deleted_skip = 0
    n_deleted_swapped = 0

    for a in acoes:
        tipo = a.get("acao")

        if tipo == "UNIFICAR":
            dup_ids = a.get("dup_lead_ids", [])
            allowed_ids = []
            api_call_happened = bool(lead_api_data) or bool(ids_to_verify)
            for did in dup_ids:
                try:
                    did_int = int(did)
                except (ValueError, TypeError):
                    continue
                # Só remove lead se a API foi chamada E confirmou que não existe.
                # Se a API falhou (lead_api_data vazio), confia no kommo_sync.
                if api_call_happened and did_int in unificar_dup_ids and did_int not in lead_api_data:
                    # Verificar se o lead existe no kommo_sync (fallback)
                    if did_int in lead_pipelines:
                        # Existe no DB local — API pode ter falhado; mantém
                        log.debug("Lead %d não retornado pela API mas existe no kommo_sync — mantendo", did_int)
                    else:
                        # Não existe nem no DB: deletado
                        log.info("Lead %d removido do UNIFICAR (deletado: não está na API nem no kommo_sync)", did_int)
                        continue
                pipe = lead_pipelines.get(did_int)
                # Also check API pipeline if available (more up-to-date)
                api_info = lead_api_data.get(did_int)
                if api_info:
                    pipe = api_info.get("pipeline_id", pipe)
                if pipe is None or pipe in pipelines_permitidos:
                    allowed_ids.append(did)
            if len(allowed_ids) < 2:
                n_removed += 1
                continue
            if len(allowed_ids) != len(dup_ids):
                n_unificar_trimmed += 1
                a["dup_lead_ids"] = allowed_ids
                a["dup_count"] = len(allowed_ids)
                a["lead_id"] = allowed_ids[0]
            filtered.append(a)

        elif tipo == "NOVO":
            filtered.append(a)

        else:
            lid = a.get("lead_id")
            if lid:
                try:
                    lid_int = int(lid)
                except (ValueError, TypeError):
                    lid_int = None

                if lid_int:
                    if lid_int in deleted_lead_ids and tipo in ("ATUALIZAR", "RESTAURAR", "MOVER_PERDIDO"):
                        alt = _find_alternative_lead(a, lid_int)
                        if alt:
                            log.info("Lead %d deletado → usando alternativo %d para %s",
                                     lid_int, alt, tipo)
                            a["lead_id"] = alt
                            lid_int = alt
                            api_alt = lead_api_data.get(alt, {})
                            a["situacao_kommo"] = api_alt.get("situacao")
                            n_deleted_swapped += 1
                        else:
                            log.info("Skip %s lead %d — lead deletado, sem alternativo",
                                     tipo, lid_int)
                            n_deleted_skip += 1
                            continue

                    pipe = lead_pipelines.get(lid_int)
                    if pipe is not None and pipe not in pipelines_permitidos:
                        n_removed += 1
                        continue

                    api_info = lead_api_data.get(lid_int, {})
                    api_status = api_info.get("status_id")
                    api_closed = api_info.get("closed_at", "")

                    if api_status in (142, 143) and tipo in ("ATUALIZAR", "RESTAURAR"):
                        data_inscr = a.get("data_inscr", "")
                        if api_closed and data_inscr and data_inscr <= api_closed:
                            n_ja_atendido += 1
                            continue

                    if tipo == "ATUALIZAR" and api_info:
                        api_sit = (api_info.get("situacao") or "").strip().lower()
                        siaa_sit = (a.get("situacao_siaa") or "").strip().lower()
                        api_rgm = (api_info.get("rgm") or "").strip()
                        if api_sit and siaa_sit and _situacao_ja_atualizada(api_sit, siaa_sit, api_rgm):
                            n_ja_atualizado += 1
                            continue

            filtered.append(a)

    log.info(
        "Filtro pipeline final: %d removidos, %d já atendidos, "
        "%d já atualizados, %d deletados (skip=%d swap=%d), "
        "%d UNIFICAR ajustados, %d restantes",
        n_removed, n_ja_atendido, n_ja_atualizado,
        n_deleted_skip + n_deleted_swapped, n_deleted_skip, n_deleted_swapped,
        n_unificar_trimmed, len(filtered),
    )
    return filtered


def _calcular_data_corte():
    """Return the cutoff date for the pipeline.

    Mon:      D-2 (Saturday — regra padrão)
    Tue-Sun:  D-1 (yesterday)

    Override: DATA_CORTE_OVERRIDE=YYYY-MM-DD (ex.: recuperar sexta após falha de sync).
    """
    from datetime import date as _date, timedelta as _td
    import os as _os
    override = _os.environ.get("DATA_CORTE_OVERRIDE", "").strip()
    if override:
        try:
            return _date.fromisoformat(override)
        except ValueError:
            pass
    hoje = _date.today()
    if hoje.weekday() == 0:  # Monday
        return hoje - _td(days=2)
    return hoje - _td(days=1)


def _data_corte_info() -> dict:
    """Metadados da data de corte (UI e logs)."""
    from datetime import date as _date, timedelta as _td
    import os as _os

    hoje = _date.today()
    override = _os.environ.get("DATA_CORTE_OVERRIDE", "").strip()
    if override:
        try:
            dc = _date.fromisoformat(override)
            regra = f"Override manual ({override}) — inclui inscrições/matriculados desde esta data"
        except ValueError:
            dc = _calcular_data_corte()
            regra = "Override inválido; usando regra automática"
    elif hoje.weekday() == 0:
        dc = hoje - _td(days=2)
        regra = "Segunda-feira: D-2 (sábado) — padrão"
    else:
        dc = hoje - _td(days=1)
        regra = "D-1 (ontem) — padrão"
    return {
        "data_corte": dc.isoformat(),
        "hoje": hoje.isoformat(),
        "dia_semana": ["seg", "ter", "qua", "qui", "sex", "sab", "dom"][hoje.weekday()],
        "regra": regra,
        "override_ativo": bool(override),
    }


PREPOSICOES_TITLE = {"de", "da", "do", "dos", "das", "e", "em", "com", "para", "por", "a", "o", "no", "na", "nos", "nas", "ao", "à"}


def _title_smart(text):
    """Title case preservando preposições em minúsculo."""
    if not text:
        return ""
    words = str(text).split()
    result = []
    for i, w in enumerate(words):
        if i > 0 and w.lower() in PREPOSICOES_TITLE:
            result.append(w.lower())
        else:
            result.append(w.capitalize())
    return " ".join(result)


def limpar_polo_display(polo_raw):
    """Limpa polo para exibição: '50 - POLO SP_BARRA FUNDA' → 'Barra Funda'."""
    if not polo_raw:
        return ""
    s = str(polo_raw).strip()
    lower = s.lower()
    for chave, nome in POLOS_NOVOS_CRM.items():
        if chave in lower:
            return nome
    s = re.sub(r"^\d+\s*-\s*", "", s)
    s = re.sub(r"^POLO\s+", "", s, flags=re.IGNORECASE)
    s = re.sub(r"^SP_", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s*\([^)]*\)\s*$", "", s)
    s = re.sub(r"^TABOÃO DA SERRA_", "Taboão da Serra - ", s, flags=re.IGNORECASE)
    s = re.sub(r"^CAMPINAS_", "Campinas - ", s, flags=re.IGNORECASE)
    s = s.replace("_", " ").strip()
    return _title_smart(s)


def limpar_curso_display(curso_raw):
    """Limpa curso para exibição, removendo prefixos e duração.
    'MBA EM GESTÃO ESTRATÉGICA DE PESSOAS - 9 MESES' → 'Gestão Estratégica de Pessoas'
    'CST EM GESTÃO DA TECNOLOGIA DA INFORMAÇÃO' → 'Gestão da Tecnologia da Informação'
    'ADMINISTRAÇÃO (BACHARELADO)' → 'Administração'
    """
    if not curso_raw:
        return ""
    s = str(curso_raw).strip()
    s = re.sub(r"^MBA\s+EM\s+", "", s, flags=re.IGNORECASE)
    s = re.sub(r"^CST\s+EM\s+", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s*-\s*\d+\s*MESES?\s*$", "", s, flags=re.IGNORECASE)
    s = re.sub(r"\s*\([^)]*\)", "", s)
    s = re.sub(r"\s*\d+\.\d+\w*\s*$", "", s)
    s = " ".join(s.split()).strip()
    if not s:
        return ""
    return _title_smart(s)


def gerar_acoes(inscritos_match, matriculados_match=None):
    """Generate actions from inscritos + matriculados match results.

    Action types:
      NOVO          - inscrito sem match no CRM -> criar lead
      ATUALIZAR     - inscrito com match, lead precisa dados da inscricao
      MOVER_PERDIDO - cancelado/transferido no SIAA com lead ativo -> fechar
      RESTAURAR     - lead perdido (sem lead ganho) cuja inscricao SIAA e mais nova -> reativar
      MATRICULADO   - matriculado com match por RGM -> mover para ganho
      UNIFICAR      - duplicatas por CPF no Kommo -> merge
    """
    PIPELINES_PERMITIDOS = {5481944, 9994596}  # Funil de vendas, Licenciado
    if use_bwipo_crm():
        from services.bwipo_crm import SYNTHETIC_PIPE_VENDAS
        PIPELINES_PERMITIDOS = {SYNTHETIC_PIPE_VENDAS, 5481944, 9994596}

    data_corte = _calcular_data_corte()
    hoje = datetime.now(BRT).date()
    dias_semana = ["seg", "ter", "qua", "qui", "sex", "sab", "dom"]
    log.info("Data de corte: %s (hoje=%s, %s)", data_corte, hoje, dias_semana[hoje.weekday()])

    import os as _os_novo
    _override_novo = _os_novo.environ.get("DATA_CORTE_NOVO_OVERRIDE", "").strip()
    data_corte_novo = data_corte
    # Novo CRM: só a data de corte do dia (D-1/D-2). Override e backfill histórico
    # inflariam Criar com todo mundo que ainda não está no Bwipo.
    if use_bwipo_crm():
        if _override_novo:
            log.info("DATA_CORTE_NOVO_OVERRIDE=%s ignorado no Novo CRM (usa data_corte %s)",
                     _override_novo, data_corte)
    elif _override_novo:
        try:
            from datetime import date as _date_novo
            _dc_novo = _date_novo.fromisoformat(_override_novo)
            if _dc_novo < data_corte:
                data_corte_novo = _dc_novo
                log.info("DATA_CORTE_NOVO_OVERRIDE ativo: NOVO janela estendida para >= %s (data_corte global mantida em %s)",
                         _dc_novo, data_corte)
            else:
                log.info("DATA_CORTE_NOVO_OVERRIDE %s ignorado (mais recente que data_corte %s)", _dc_novo, data_corte)
        except ValueError:
            log.warning("DATA_CORTE_NOVO_OVERRIDE invalido: %r", _override_novo)

    acoes = []
    _perdido_unificar = {}
    cpfs_recentes = set()

    # Load CPFs that are Cancelado/Transferido in SIAA (from mm_cruzado)
    cpfs_cancelado_transferido = set()
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DISTINCT c.cpf FROM mm_cruzado c
                WHERE c.situacao_matriculado IN ('Cancelado', 'Transferido')
                  AND c.cpf IS NOT NULL AND c.cpf != ''
                  AND NOT EXISTS (
                      SELECT 1 FROM mm_matriculados m
                      WHERE m.cpf = c.cpf
                        AND UPPER(COALESCE(m.situacao, '')) = 'MATRICULADO'
                  )
            """)
            cpfs_cancelado_transferido = {r[0] for r in cur.fetchall()}
        conn.close()
    except Exception:
        pass
    log.info("CPFs só Cancelado/Transferido (sem matrícula ativa): %d", len(cpfs_cancelado_transferido))

    # Load CPFs that already have RGM (already matriculated — no need to restore)
    cpfs_com_rgm = set()
    cpf_to_rgm: dict[str, str] = {}  # CPF -> RGM (for MATRICULADO actions)
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT DISTINCT cpf, rgm FROM mm_matriculados
                WHERE rgm IS NOT NULL AND rgm != ''
                  AND UPPER(COALESCE(situacao,'')) = 'MATRICULADO'
                  AND cpf IS NOT NULL AND cpf != ''
            """)
            for r in cur.fetchall():
                cpfs_com_rgm.add(r[0])
                if r[0] not in cpf_to_rgm:
                    cpf_to_rgm[r[0]] = r[1]
            cur.execute("""
                SELECT DISTINCT cpf FROM mm_cruzado
                WHERE rgm IS NOT NULL AND rgm != ''
            """)
            cpfs_com_rgm.update(r[0] for r in cur.fetchall())
        conn.close()
    except Exception:
        pass
    log.info("CPFs com RGM (já matriculados): %d", len(cpfs_com_rgm))

    # RGMs ainda EM CURSO/Matriculado por CPF — para não sobrescrever um 142
    # de outro curso ativo (recompra/nova matrícula paralela).
    cpf_rgms_ativos: dict[str, set[str]] = {}
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT regexp_replace(COALESCE(cpf,''), '[^0-9]', '', 'g'),
                       regexp_replace(COALESCE(rgm,''), '[^0-9]', '', 'g')
                FROM mm_matriculados
                WHERE UPPER(COALESCE(situacao,'')) IN ('MATRICULADO', 'EM CURSO')
                  AND rgm IS NOT NULL AND TRIM(rgm) != ''
                  AND cpf IS NOT NULL AND TRIM(cpf) != ''
            """)
            for _c, _r in cur.fetchall():
                _c = (_c or "").zfill(11)
                if _c and _c != "0" * 11 and _r:
                    cpf_rgms_ativos.setdefault(_c, set()).add(_r)
        conn.close()
    except Exception as exc:
        log.warning("cpf_rgms_ativos: %s", exc)
    log.info("CPFs com RGM ativo (mm_matriculados): %d", len(cpf_rgms_ativos))

    # Lookup CPF -> dados de mm_matriculados (enriquece NOVO de inscrito Matriculado).
    # Janela 60d para cobrir matrículas antigas que ainda não viraram lead.
    # Usado pela Opção A da decisão 2026-06-09: inscrito com siaa_situacao=Matriculado
    # ignora janela de data e cria NOVO direto em Venda ganha.
    cpf_to_mat_data: dict[str, dict] = {}
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT cpf, rgm, email_ad, fone_cel, polo_aulas, polo_captador,
                       data_matricula::text, tipo_matricula, curso_limpo
                FROM mm_matriculados
                WHERE data_matricula::date >= (CURRENT_DATE - INTERVAL '60 days')
                  AND UPPER(COALESCE(situacao,'')) = 'MATRICULADO'
                  AND polo_captador IN (
                      '18 - UNICID - GRADUAÇÃO EAD',
                      '16 - CRUZEIRO DO SUL - GRADUAÇÃO EAD',
                      '41 - CRUZEIRO DO SUL - PÓS-EAD'
                  )
                  AND UPPER(COALESCE(tipo_matricula,'')) IN ('NOVA MATRICULA','RECOMPRA','RETORNO')
                  AND cpf IS NOT NULL AND cpf != ''
                ORDER BY data_matricula DESC
            """)
            for r in cur.fetchall():
                _cpf = r[0]
                if _cpf not in cpf_to_mat_data:
                    cpf_to_mat_data[_cpf] = {
                        "rgm": r[1] or "",
                        "email_ad": (r[2] or "").strip().lower(),
                        "fone_cel": r[3] or "",
                        "polo_aulas": r[4] or "",
                        "polo_captador": r[5] or "",
                        "data_matricula": r[6] or "",
                        "tipo_matricula": r[7] or "",
                        "curso_limpo": r[8] or "",
                    }
        conn.close()
    except Exception as exc:
        log.warning("Falha ao carregar cpf_to_mat_data: %s", exc)
    log.info("Lookup mm_matriculados (60d, polos UNICID/CSED): %d CPFs", len(cpf_to_mat_data))

    # RGM por lead + quais RGMs já estão em Venda ganha (anti-duplicidade).
    lead_rgm_idx: dict = {}
    rgm_to_ganho_lids: dict[str, set] = {}
    try:
        if use_bwipo_crm():
            from services.bwipo_match import rgm_indexes
            lead_rgm_idx, rgm_to_ganho_lids = rgm_indexes()
        else:
            kconn_rgm = get_kommo_conn()
            with kconn_rgm.cursor() as kcur_rgm:
                kcur_rgm.execute("""
                    SELECT lcf.lead_id, TRIM(lcf.values_json->0->>'value') AS rgm
                    FROM lead_custom_field_values lcf
                    JOIN leads l ON l.id = lcf.lead_id AND NOT COALESCE(l.is_deleted, FALSE)
                    WHERE lcf.field_name = 'RGM'
                      AND TRIM(lcf.values_json->0->>'value') IS NOT NULL
                      AND TRIM(lcf.values_json->0->>'value') != ''
                """)
                for lid, rgm in kcur_rgm.fetchall():
                    if lid and rgm:
                        lead_rgm_idx[_as_lead_id(lid)] = str(rgm).strip()
                kcur_rgm.execute("""
                    SELECT l.id, TRIM(lcf.values_json->0->>'value') AS rgm
                    FROM leads l
                    JOIN lead_custom_field_values lcf
                      ON lcf.lead_id = l.id AND lcf.field_name = 'RGM'
                    WHERE l.status_id = 142 AND NOT COALESCE(l.is_deleted, FALSE)
                      AND TRIM(lcf.values_json->0->>'value') != ''
                """)
                for lid, rgm in kcur_rgm.fetchall():
                    if lid and rgm:
                        rgm_to_ganho_lids.setdefault(str(rgm).strip().lower(), set()).add(_as_lead_id(lid))
            kconn_rgm.close()
    except Exception as exc:
        log.warning("Falha ao carregar idx RGM leads: %s", exc)
    log.info("Idx RGM leads: %d | RGMs em Ganho: %d", len(lead_rgm_idx), len(rgm_to_ganho_lids))

    n_ja_existe = 0
    n_mover_perdido = 0
    n_restaurar = 0
    n_cpf_invalido = 0
    n_data_filtrada = 0
    n_matriculado_via_cpf = 0
    n_matriculado_inscrito_aceite = 0
    n_skip_sit_kommo = 0
    n_skip_sit_igual = 0
    n_skip_regressao = 0
    n_ganho_dados_faltantes = 0

    ganho_para_verificar: list[tuple[dict, int]] = []
    for row in inscritos_match.get("detalhes", []):
        siaa_sit = row.get("siaa_situacao")
        if siaa_sit in SITUACOES_EXCLUIR:
            continue

        if not _cpf_valido(row.get("cpf", "")):
            n_cpf_invalido += 1
            continue

        if _nome_teste(row.get("nome", "")):
            n_cpf_invalido += 1
            continue

        lead_pipeline = row.get("lead_pipeline_id")
        if lead_pipeline and lead_pipeline not in PIPELINES_PERMITIDOS:
            continue

        dt_inscr_parsed = limpar_data_flex(row.get("data_inscr"))
        is_recente = dt_inscr_parsed is None or dt_inscr_parsed >= data_corte
        is_recente_novo = dt_inscr_parsed is None or dt_inscr_parsed >= data_corte_novo

        if is_recente:
            cpfs_recentes.add(row.get("cpf", ""))

        lead_id = row.get("lead_id_match")
        lead_fechado = row.get("lead_fechado", False)
        lead_status_id = row.get("lead_status_id")
        kommo_sit = row.get("situacao_kommo")
        ganho_lead_id = row.get("ganho_lead_id")
        lead_closed_date = row.get("lead_closed_date")
        data_inscr = str(row.get("data_inscr") or "")

        _raw_email = (row.get("email") or "").strip()
        base = {
            "siaa_id": row["siaa_id"],
            "nome": row["nome"],
            "cpf": row["cpf"],
            "curso_siaa": row.get("curso_limpo"),
            "curso_generico": row.get("curso_limpo"),
            "polo": row.get("polo_normalizado"),
            "situacao_siaa": siaa_sit,
            "situacao_kommo": kommo_sit,
            "match_tipo": row.get("match_tipo"),
            "telefone": row.get("telefone"),
            "email": _raw_email,
            "email_pessoal": _raw_email.lower(),
            "marca": row.get("marca_instituicao"),
            "inscricao": row.get("inscricao"),
            "nro_inscricao": row.get("inscricao") or "",
            "modalidade": row.get("modalidade"),
            "grau": row.get("grau_curso"),
            "data_inscr": data_inscr,
            "data_inscr_kommo": f"{data_inscr}T00:00:00-03:00" if data_inscr and len(data_inscr) == 10 else "",
            "lead_fase": row.get("lead_fase") or "",
            "lead_pipeline_id": row.get("lead_pipeline_id"),
            "chave_siaa": row.get("chave_preco") or "",
            "preco_siaa": row.get("preco_balcao") or "",
            "duracao_siaa": row.get("semestres") or "",
            "turma_ingresso": row.get("trimestre_ingresso") or "",
            "cep": row.get("cep") or "",
            "rg": row.get("rg") or "",
            "origem": "SIAA",
        }

        if lead_id and lead_fechado:
            if lead_status_id == 142:
                ganho_para_verificar.append((base.copy(), lead_id))
                continue
            if not is_recente:
                n_data_filtrada += 1
                continue
            already_matriculated = base["cpf"] in cpfs_com_rgm
            should_restore = (
                lead_status_id == 143
                and not ganho_lead_id
                and not already_matriculated
                and data_inscr
                and lead_closed_date
                and data_inscr > lead_closed_date
            )
            if should_restore:
                n_restaurar += 1
                acoes.append({**base, "acao": "RESTAURAR", "lead_id": lead_id})
            else:
                n_ja_existe += 1
            continue

        if lead_id:
            cpf_val = base["cpf"]
            is_cancelado_transferido = cpf_val in cpfs_cancelado_transferido
            already_matriculated = cpf_val in cpfs_com_rgm
            row_dup_count = row.get("dup_count") or 0
            has_duplicates = row_dup_count > 1

            if is_cancelado_transferido and not has_duplicates:
                if not is_recente:
                    n_data_filtrada += 1
                    continue
                n_mover_perdido += 1
                acoes.append({**base, "acao": "MOVER_PERDIDO", "lead_id": lead_id})
            elif is_cancelado_transferido and has_duplicates:
                if not is_recente:
                    n_data_filtrada += 1
                    continue
                dup_ids = set()
                dup_ids.add(_as_lead_id(lead_id))
                dup_lead_ids = row.get("dup_lead_ids")
                if dup_lead_ids:
                    for did in (dup_lead_ids if isinstance(dup_lead_ids, list) else []):
                        _did = _as_lead_id(did)
                        if _did is not None:
                            dup_ids.add(_did)
                if cpf_val not in _perdido_unificar:
                    _perdido_unificar[cpf_val] = {
                        "nome": base["nome"],
                        "lead_ids": set(),
                    }
                _perdido_unificar[cpf_val]["lead_ids"].update(dup_ids)
            elif ganho_lead_id and lead_status_id != ACEITE_STATUS_ID:
                dup_ids = set()
                dup_ids.add(_as_lead_id(lead_id))
                _gid = _as_lead_id(ganho_lead_id)
                if _gid is not None:
                    dup_ids.add(_gid)
                if cpf_val not in _perdido_unificar:
                    _perdido_unificar[cpf_val] = {
                        "nome": base["nome"],
                        "lead_ids": set(),
                    }
                _perdido_unificar[cpf_val]["lead_ids"].update(dup_ids)
            else:
                cpf_val = base["cpf"]

                if cpf_val not in cpfs_com_rgm:
                    _kommo_s = (kommo_sit or "").strip()
                    _siaa_s = (siaa_sit or "").strip()

                    if _siaa_s.upper() == "MATRICULADO":
                        # Fallback: inscrito Matriculado no SIAA, lead em Aceite com RGM
                        # preenchido no Kommo, mas ainda sem linha em mm_matriculados.
                        _lid = _as_lead_id(lead_id)
                        _lead_rgm = (lead_rgm_idx.get(_lid) or "").strip()
                        if lead_status_id == ACEITE_STATUS_ID and _lead_rgm:
                            _ganho_rgm = rgm_to_ganho_lids.get(_lead_rgm.lower(), set())
                            if _ganho_rgm:
                                n_skip_sit_kommo += 1
                            else:
                                _mat_extra = cpf_to_mat_data.get(cpf_val) or {}
                                acoes.append({
                                    "acao": "MATRICULADO",
                                    "lead_id": _lid,
                                    "nome": base["nome"],
                                    "cpf": cpf_val,
                                    "rgm": _lead_rgm,
                                    "curso_siaa": base.get("curso_siaa") or _mat_extra.get("curso_limpo") or "",
                                    "polo": base.get("polo") or _mat_extra.get("polo_aulas") or "",
                                    "situacao_siaa": "Matriculado",
                                    "situacao_kommo": kommo_sit or "",
                                    "match_tipo": "inscrito_aceite_rgm",
                                    "data_matricula": _mat_extra.get("data_matricula") or data_inscr,
                                    "tipo_matricula": _mat_extra.get("tipo_matricula") or "",
                                    "email_ad": _mat_extra.get("email_ad") or "",
                                    "email_pessoal": base.get("email_pessoal") or "",
                                    "telefone": base.get("telefone") or "",
                                })
                                n_matriculado_inscrito_aceite += 1
                        else:
                            n_skip_sit_kommo += 1
                    elif _kommo_s.upper() in ("MATRICULADO", "CANCELADO"):
                        n_skip_sit_kommo += 1
                    elif _kommo_s.upper() == _siaa_s.upper() and _kommo_s:
                        n_skip_sit_igual += 1
                    elif _SITUACAO_RANK.get(_kommo_s.lower(), 0) > _SITUACAO_RANK.get(_siaa_s.lower(), 0):
                        n_skip_regressao += 1
                    else:
                        acoes.append({**base, "acao": "ATUALIZAR", "lead_id": lead_id})
        else:
            # Opção A (decisão 2026-06-09): no Kommo, inscrito SIAA "Matriculado"
            # sem lead ignora a janela e cria NOVO em Venda ganha.
            # No Novo CRM isso vira dezenas de milhares (o histórico não está lá);
            # a regra diária é só data de corte (D-1/D-2).
            _siaa_sit_upper = (siaa_sit or "").strip().upper()
            _is_matriculado_inscrito = _siaa_sit_upper == "MATRICULADO"
            _ignora_janela_matriculado = _is_matriculado_inscrito and not use_bwipo_crm()

            if not _ignora_janela_matriculado and not is_recente_novo:
                n_data_filtrada += 1
                continue

            _novo_acao = {**base, "acao": "NOVO", "lead_id": None}
            if _is_matriculado_inscrito:
                _mat_data = cpf_to_mat_data.get(base["cpf"])
                if _mat_data:
                    _novo_acao["novo_matriculado"] = True
                    _novo_acao["rgm"] = _mat_data.get("rgm", "")
                    _novo_acao["data_matricula"] = _mat_data.get("data_matricula", "")
                    if _mat_data.get("email_ad"):
                        _novo_acao["email_ad"] = _mat_data["email_ad"]
                    _novo_acao["situacao_siaa"] = "Matriculado"
            acoes.append(_novo_acao)

    # --- VENDA GANHA: leads já em Fechado Ganho → contar como JÁ EXISTE ---
    if ganho_para_verificar:
        n_ja_existe += len(ganho_para_verificar)
        n_ganho_dados_faltantes = 0
        log.info("Venda ganha (Fechado Ganho): %d leads contados como JÁ EXISTE",
                 len(ganho_para_verificar))

    log.info("Filtro data_inscr (>= %s): %d inscritos excluídos", data_corte, n_data_filtrada)
    log.info("ATUALIZAR skip: Kommo=Matriculado/Cancelado=%d, Situação igual=%d, Regressão=%d",
             n_skip_sit_kommo, n_skip_sit_igual, n_skip_regressao)
    log.info("MATRICULADO via CPF (lead ativo + RGM no SIAA): %d", n_matriculado_via_cpf)
    log.info("MATRICULADO inscrito Aceite c/ RGM (sem mm_matriculados): %d",
             n_matriculado_inscrito_aceite)

    # --- UNIFICAR: 1 acao por CPF com leads duplicados no Kommo ---
    # Detecção por CPF + Telefone + RG (dados sensíveis, sem usar nome)
    cpfs_unificar = {}
    for row in inscritos_match.get("detalhes", []):
        cpf = row.get("cpf")
        if not cpf or cpf in cpfs_unificar or cpf not in cpfs_recentes:
            continue
        if not _cpf_valido(cpf) or _nome_teste(row.get("nome", "")):
            continue

        all_ids = set()
        for field in ("dup_lead_ids", "dup_tel_lead_ids"):
            raw = row.get(field)
            if raw:
                items = raw if isinstance(raw, list) else list(raw or [])
                for x in items:
                    _xid = _as_lead_id(x)
                    if _xid is not None:
                        all_ids.add(_xid)

        if len(all_ids) < 2:
            continue

        ids_list = sorted(all_ids)
        cpfs_unificar[cpf] = {
            "acao": "UNIFICAR",
            "nome": row["nome"],
            "cpf": cpf,
            "dup_lead_ids": ids_list,
            "dup_count": len(ids_list),
            "lead_id": ids_list[0],
        }
    # --- Duplicatas extras por RG ---
    n_rg_dups = 0
    if not use_bwipo_crm():
        try:
            kconn = get_kommo_conn()
            with kconn.cursor() as kcur:
                kcur.execute("""
                    SELECT rg_val, array_agg(DISTINCT lead_id ORDER BY lead_id)
                    FROM (
                        SELECT lcf.lead_id,
                               regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g') AS rg_val
                        FROM lead_custom_field_values lcf
                        WHERE lcf.field_name = 'RG'
                          AND lcf.values_json->0->>'value' IS NOT NULL
                          AND length(regexp_replace(lcf.values_json->0->>'value', '[^0-9]', '', 'g')) >= 5
                    ) sub
                    GROUP BY rg_val
                    HAVING COUNT(DISTINCT lead_id) > 1
                """)
                rg_dup_groups = {row[0]: [int(x) for x in row[1]] for row in kcur.fetchall()}

                if rg_dup_groups:
                    all_dup_rg_ids = set()
                    for ids in rg_dup_groups.values():
                        all_dup_rg_ids.update(ids)
                    kcur.execute("""
                        SELECT lead_id,
                               LPAD(regexp_replace(values_json->0->>'value', '[^0-9]', '', 'g'), 11, '0') AS cpf
                        FROM lead_custom_field_values
                        WHERE lead_id = ANY(%s) AND field_name = 'CPF'
                          AND length(regexp_replace(values_json->0->>'value', '[^0-9]', '', 'g')) BETWEEN 10 AND 11
                    """, (list(all_dup_rg_ids),))
                    lid_to_cpf = {row[0]: row[1] for row in kcur.fetchall()}

                    for rg_val, lead_ids in rg_dup_groups.items():
                        cpfs_for_group = {lid_to_cpf[lid] for lid in lead_ids if lid in lid_to_cpf}
                        for cpf in cpfs_for_group:
                            if cpf not in cpfs_recentes or cpf in cpfs_unificar:
                                continue
                            if not _cpf_valido(cpf):
                                continue
                            ids_sorted = sorted(lead_ids)
                            cpfs_unificar[cpf] = {
                                "acao": "UNIFICAR",
                                "nome": "",
                                "cpf": cpf,
                                "dup_lead_ids": ids_sorted,
                                "dup_count": len(ids_sorted),
                                "lead_id": ids_sorted[0],
                            }
                            n_rg_dups += 1
                            break
            kconn.close()
        except Exception as exc:
            log.warning("Erro ao detectar duplicatas por RG: %s", exc)
    if n_rg_dups:
        log.info("Duplicatas extras detectadas por RG: %d", n_rg_dups)

    # Merge MOVER_PERDIDO leads into UNIFICAR
    n_perdido_merged = 0
    n_perdido_new_unificar = 0
    for cpf, info in _perdido_unificar.items():
        if cpf in cpfs_unificar:
            existing = cpfs_unificar[cpf]
            old_ids = set(existing["dup_lead_ids"])
            old_ids.update(info["lead_ids"])
            existing["dup_lead_ids"] = sorted(old_ids)
            existing["dup_count"] = len(existing["dup_lead_ids"])
            n_perdido_merged += 1
        else:
            ids_sorted = sorted(info["lead_ids"])
            cpfs_unificar[cpf] = {
                "acao": "UNIFICAR",
                "nome": info["nome"],
                "cpf": cpf,
                "dup_lead_ids": ids_sorted,
                "dup_count": len(ids_sorted),
                "lead_id": ids_sorted[0] if ids_sorted else None,
            }
            n_perdido_new_unificar += 1

    log.info("MOVER_PERDIDO -> UNIFICAR: %d merged, %d novos UNIFICAR",
             n_perdido_merged, n_perdido_new_unificar)

    # Filter out multi-RGM CPFs from UNIFICAR (different courses = legitimate separate leads)
    multi_rgm_cpfs_kommo = set()
    if not use_bwipo_crm():
        try:
            kconn = get_kommo_conn()
            with kconn.cursor() as kcur:
                kcur.execute("""
                SELECT cpf FROM (
                    SELECT LPAD(regexp_replace(cpf_cf.values_json->0->>'value',
                                '[^0-9]', '', 'g'), 11, '0') AS cpf
                    FROM lead_custom_field_values cpf_cf
                    JOIN lead_custom_field_values rgm_cf
                        ON rgm_cf.lead_id = cpf_cf.lead_id
                        AND rgm_cf.field_name = 'RGM'
                    WHERE cpf_cf.field_name = 'CPF'
                      AND length(regexp_replace(cpf_cf.values_json->0->>'value',
                                  '[^0-9]', '', 'g')) BETWEEN 10 AND 11
                      AND rgm_cf.values_json->0->>'value' IS NOT NULL
                      AND rgm_cf.values_json->0->>'value' != ''
                    GROUP BY cpf, rgm_cf.values_json->0->>'value'
                ) sub
                GROUP BY cpf
                HAVING COUNT(*) > 1
            """)
                multi_rgm_cpfs_kommo = {r[0] for r in kcur.fetchall()}
            kconn.close()
        except Exception as exc:
            log.warning("Erro ao buscar multi-RGM no Kommo: %s", exc)

    # Also add multi-RGM from mm_cruzado
    try:
        dconn = get_conn()
        with dconn.cursor() as dcur:
            dcur.execute("""
                SELECT cpf FROM mm_cruzado
                WHERE rgm IS NOT NULL AND rgm != ''
                GROUP BY cpf
                HAVING COUNT(DISTINCT rgm) > 1
            """)
            multi_rgm_cpfs_kommo.update(r[0] for r in dcur.fetchall())
        dconn.close()
    except Exception:
        pass

    n_before_filter = len(cpfs_unificar)
    cpfs_unificar = {
        cpf: info for cpf, info in cpfs_unificar.items()
        if cpf not in multi_rgm_cpfs_kommo
    }
    n_removed = n_before_filter - len(cpfs_unificar)
    log.info("UNIFICAR: %d removidos por multi-RGM (cursos diferentes), %d restantes",
             n_removed, len(cpfs_unificar))

    for info in cpfs_unificar.values():
        acoes.append(info)

    # ── MATRICULADO: matriculados de D-1 cruzados com kommo_sync ──────────
    # Kommo: janela de 7 dias até data_corte (reconcilia Aceite atrasado;
    # quem já está em 142 some do card). Novo CRM: só >= data_corte
    # (D-1 / D-2 na segunda) — a janela de 7d puxaria o backlog de Aceite.
    acoes_lead_ids = {a["lead_id"] for a in acoes if a.get("lead_id")}
    n_mat_d1 = 0
    n_dup_perdido = 0  # duplicatas ativas fechadas por já haver 142 com mesmo RGM
    try:
        dconn_mat = get_conn()
        with dconn_mat.cursor() as dcur_mat:
            _mat_from = (
                "%s::date" if use_bwipo_crm()
                else "(%s::date - INTERVAL '7 days')"
            )
            dcur_mat.execute(f"""
                SELECT nome, cpf, rgm, email, fone_cel, curso_limpo,
                       polo_aulas, situacao, data_matricula, tipo_matricula, tipo,
                       email_ad
                FROM mm_matriculados
                WHERE data_matricula::date >= {_mat_from}
                  AND UPPER(COALESCE(tipo_matricula, '')) IN (
                      'NOVA MATRICULA', 'RECOMPRA', 'RETORNO'
                  )
                  AND polo_captador IN (
                      '18 - UNICID - GRADUAÇÃO EAD',
                      '16 - CRUZEIRO DO SUL - GRADUAÇÃO EAD',
                      '41 - CRUZEIRO DO SUL - PÓS-EAD'
                  )
            """, (str(data_corte),))
            mat_d1 = dcur_mat.fetchall()
        dconn_mat.close()
        if use_bwipo_crm():
            log.info("Matriculados (D-1/D-2 desde %s): %d pessoas", data_corte, len(mat_d1))
        else:
            log.info("Matriculados (janela 7d ate %s): %d pessoas", data_corte, len(mat_d1))

        if mat_d1:
            if use_bwipo_crm():
                from services.bwipo_match import load_d1_indexes
                _ix = load_d1_indexes()
                idx_cpf = _ix["idx_cpf"]
                idx_email = _ix["idx_email"]
                idx_tel = _ix["idx_tel"]
                idx_rgm = _ix["idx_rgm"]
                lid_cpf = _ix["lid_cpf"]
                lead_pipe = _ix["lead_pipe"]
                lead_deleted = _ix["lead_deleted"]
            else:
                kconn_mat = get_kommo_conn()
                with kconn_mat.cursor() as kcur_mat:
                    # Índices para cruzamento rápido: lead_id → {CPF, Email, Tel, RGM}
                    # Buscar todos os campos relevantes de uma vez
                    kcur_mat.execute("""
                    SELECT lead_id, field_name,
                           LOWER(TRIM(values_json->0->>'value')) AS val
                    FROM lead_custom_field_values
                    WHERE field_name IN (
                        'CPF', 'E-mail', 'Telefone Comercial',
                        'Telefone Inscricao', 'RGM'
                    ) AND values_json->0->>'value' IS NOT NULL
                      AND TRIM(values_json->0->>'value') != ''
                """)
                    # Índices reversos: valor normalizado → set de lead_ids
                    idx_cpf: dict[str, set] = {}
                    idx_email: dict[str, set] = {}
                    idx_tel: dict[str, set] = {}
                    idx_rgm: dict[str, set] = {}
                    lid_cpf: dict = {}
                    for lid, fname, val in kcur_mat.fetchall():
                        if fname == "CPF":
                            cpf_norm = re.sub(r"[^0-9]", "", val).zfill(11)
                            lid_cpf[lid] = cpf_norm
                            # CPF lixo (00000000009 etc.) agrupa milhares de leads
                            # alheios — não pode ser chave de match.
                            if _cpf_valido(cpf_norm):
                                idx_cpf.setdefault(cpf_norm, set()).add(lid)
                        elif fname == "E-mail":
                            idx_email.setdefault(val.strip(), set()).add(lid)
                        elif fname in ("Telefone Comercial", "Telefone Inscricao"):
                            tel_norm = re.sub(r"[^0-9]", "", val)
                            if len(tel_norm) >= 10:
                                idx_tel.setdefault(tel_norm[-11:], set()).add(lid)
                                idx_tel.setdefault(tel_norm[-10:], set()).add(lid)
                        elif fname == "RGM":
                            idx_rgm.setdefault(val.strip(), set()).add(lid)

                    # Lead pipelines + sort do status para priorizar fase mais quente
                    lead_pipe: dict = {}
                    lead_deleted: set = set()
                    all_candidate_ids = set()
                    for idx in (idx_cpf, idx_email, idx_tel, idx_rgm):
                        for s in idx.values():
                            all_candidate_ids.update(s)
                    if all_candidate_ids:
                        kcur_mat.execute("""
                        SELECT l.id, l.pipeline_id, l.status_id,
                               COALESCE(ps.sort, 0) AS status_sort,
                               COALESCE(l.is_deleted, FALSE) AS is_deleted
                        FROM leads l
                        LEFT JOIN pipeline_statuses ps ON ps.id = l.status_id
                        WHERE l.id = ANY(%s)
                    """, (sorted(all_candidate_ids),))
                        for lid, pip, st, st_sort, _deleted in kcur_mat.fetchall():
                            lead_pipe[lid] = (pip, st, st_sort)
                            if _deleted:
                                lead_deleted.add(lid)

                kconn_mat.close()

            # Aluno com 2 matrículas no mesmo dia (2 cursos, 2 negócios): cada
            # RGM tem de ir para o seu negócio. Sem isso as duas caíam no mesmo
            # (desempate pela ordem de um set) e a última sobrescrevia a outra
            # (caso Giulia Bonfante, 27/11/2026).
            rgm_do_lead: dict = {}
            for _rk, _lids in idx_rgm.items():
                _rd = re.sub(r"[^0-9]", "", _rk or "")
                if _rd:
                    for _l in _lids:
                        rgm_do_lead[_l] = _rd
            rgm_dado_no_run: dict = {}  # lead → RGM já mandado nesta execução

            for row in mat_d1:
                nome, cpf, rgm, email, fone_cel = row[0], row[1], row[2], row[3], row[4]
                curso, polo, sit, dt_mat, tipo_mat, nivel = row[5], row[6], row[7], row[8], row[9], row[10]
                email_ad = row[11] if len(row) > 11 else ""

                # Buscar leads candidatos por todos os critérios
                candidates: set[int] = set()
                match_by: dict[int, str] = {}

                cpf_clean = re.sub(r"[^0-9]", "", cpf or "").zfill(11)
                if _cpf_valido(cpf_clean):
                    for lid in idx_cpf.get(cpf_clean, set()):
                        candidates.add(lid)
                        match_by[lid] = "cpf"

                email_lower = (email or "").strip().lower()
                if email_lower:
                    for lid in idx_email.get(email_lower, set()):
                        candidates.add(lid)
                        match_by.setdefault(lid, "email")

                tel_clean = re.sub(r"[^0-9]", "", fone_cel or "")
                if len(tel_clean) >= 10:
                    for key in (tel_clean[-11:], tel_clean[-10:]):
                        for lid in idx_tel.get(key, set()):
                            candidates.add(lid)
                            match_by.setdefault(lid, "telefone")

                rgm_clean = (rgm or "").strip()
                if rgm_clean:
                    for lid in idx_rgm.get(rgm_clean.lower(), set()):
                        candidates.add(lid)
                        match_by.setdefault(lid, "rgm")

                # Filtrar: só pipelines permitidos, e não já em Venda ganha (142)
                # Se a pessoa JÁ possui qualquer lead em 142 => não gerar MATRICULADO
                # Selecionar apenas 1 lead por pessoa: prioridade = fase mais quente (sort maior)
                # Fases frias (perdida, robô) recebem prioridade mínima
                _STATUS_FRIOS = {
                    143,       # Venda perdida
                    53917599,  # ROBÔ (Funil de vendas)
                    76715668,  # Robo (Licenciado)
                }
                # Se a pessoa ja tem lead em 142 COM O MESMO RGM e CPF válido,
                # a venda ja esta atribuida. Fecha as duplicatas ativas
                # (Aceite etc.) como "Duplicado - Ja Matriculado".
                # 142 com o RGM mas CPF inválido (00000000009) NÃO conta —
                # é lixo de match anterior; fecha esse 142 e segue para
                # MATRICULADO no Aceite real.
                if rgm_clean:
                    rgm_lids = idx_rgm.get(rgm_clean.lower(), set())
                    ganho_lids = {lid for lid in candidates
                                  if lead_pipe.get(lid, (None, None, None))[1] == 142}
                    same_rgm_142 = ganho_lids & rgm_lids
                    trusted_142 = {
                        lid for lid in same_rgm_142
                        if _cpf_valido(lid_cpf.get(lid, ""))
                    }
                    junk_142 = same_rgm_142 - trusted_142
                    if trusted_142:
                        for dup_lid in (rgm_lids | candidates):
                            if dup_lid in trusted_142 or dup_lid in lead_deleted:
                                continue
                            info = lead_pipe.get(dup_lid)
                            if not info:
                                continue
                            pip_d, st_d, _ = info
                            if pip_d not in PIPELINES_PERMITIDOS:
                                continue
                            if st_d in (142, 143):
                                continue
                            if dup_lid in acoes_lead_ids:
                                acoes = [a for a in acoes
                                         if not (a.get("lead_id") == dup_lid
                                                 and a["acao"] in ("ATUALIZAR", "NOVO", "RESTAURAR"))]
                            acoes.append({
                                "acao": "MOVER_PERDIDO",
                                "lead_id": dup_lid,
                                "nome": nome,
                                "cpf": cpf_clean,
                                "rgm": rgm_clean,
                                "lead_pipeline_id": pip_d,
                                "situacao_siaa": sit or "Matriculado",
                                "match_tipo": "dup_ja_matriculado",
                            })
                            acoes_lead_ids.add(dup_lid)
                            n_dup_perdido += 1
                        continue
                    for dup_lid in junk_142:
                        if dup_lid in lead_deleted:
                            continue
                        info = lead_pipe.get(dup_lid)
                        if not info:
                            continue
                        pip_d, st_d, _ = info
                        if pip_d not in PIPELINES_PERMITIDOS:
                            continue
                        if dup_lid in acoes_lead_ids:
                            acoes = [a for a in acoes
                                     if not (a.get("lead_id") == dup_lid
                                             and a["acao"] in (
                                                 "ATUALIZAR", "NOVO",
                                                 "RESTAURAR", "MATRICULADO"))]
                        acoes.append({
                            "acao": "MOVER_PERDIDO",
                            "lead_id": dup_lid,
                            "nome": nome,
                            "cpf": cpf_clean,
                            "rgm": rgm_clean,
                            "lead_pipeline_id": pip_d,
                            "situacao_siaa": sit or "Matriculado",
                            "match_tipo": "dup_rgm_cpf_invalido",
                        })
                        acoes_lead_ids.add(dup_lid)
                        n_dup_perdido += 1

                # Lead já em 142 com OUTRO RGM (aluno fez nova matrícula/retorno
                # e o ganho ficou com o RGM antigo). Só aceita 142 com CPF
                # válido da mesma pessoa — senão um 00000000009 alheio
                # "roubava" o Aceite (ganho_perm + continue).
                # Atualiza o 142 se o RGM antigo não estiver mais ativo;
                # se estiver (2 cursos) e houver Aceite/ativo, move ESSE
                # lead em vez de criar NOVO (senão o Aceite fica parado).
                ganho_perm = [
                    lid for lid in candidates
                    if lead_pipe.get(lid)
                    and lead_pipe[lid][0] in PIPELINES_PERMITIDOS
                    and lead_pipe[lid][1] == 142
                    and lid not in lead_deleted
                    and _cpf_valido(lid_cpf.get(lid, ""))
                    and (not _cpf_valido(cpf_clean) or lid_cpf.get(lid) == cpf_clean)
                ]
                if ganho_perm:
                    target_142 = max(ganho_perm)
                    old_rgm_digits = ""
                    for _rk, _lids in idx_rgm.items():
                        if target_142 in _lids:
                            old_rgm_digits = re.sub(r"[^0-9]", "", _rk or "")
                            break
                    new_rgm_digits = re.sub(r"[^0-9]", "", rgm_clean)
                    _ativos = cpf_rgms_ativos.get(cpf_clean, set()) if _cpf_valido(cpf_clean) else set()
                    _outro_curso_ativo = (
                        bool(old_rgm_digits)
                        and old_rgm_digits != new_rgm_digits
                        and old_rgm_digits in _ativos
                    )
                    if _outro_curso_ativo:
                        best_2curso = None
                        best_2_sort = -1
                        for lid in candidates:
                            info = lead_pipe.get(lid)
                            if not info or lid in lead_deleted:
                                continue
                            pip, status, st_sort = info
                            if pip not in PIPELINES_PERMITIDOS:
                                continue
                            if status in (142, 143) or status in _STATUS_FRIOS:
                                continue
                            if best_2curso is None or st_sort > best_2_sort:
                                best_2curso = lid
                                best_2_sort = st_sort
                        if best_2curso is not None:
                            if best_2curso in acoes_lead_ids:
                                acoes = [a for a in acoes if not (
                                    a.get("lead_id") == best_2curso
                                    and a["acao"] in ("ATUALIZAR", "NOVO", "RESTAURAR")
                                )]
                            acoes.append({
                                "acao": "MATRICULADO",
                                "lead_id": best_2curso,
                                "nome": nome,
                                "cpf": cpf_clean,
                                "rgm": rgm_clean,
                                "curso_siaa": curso or "",
                                "polo": polo or "",
                                "situacao_siaa": sit or "Matriculado",
                                "situacao_kommo": "",
                                "match_tipo": "d1_segundo_curso",
                                "data_matricula": str(dt_mat or ""),
                                "tipo_matricula": tipo_mat or "",
                                "email_ad": (email_ad or "").strip().lower(),
                                "email_pessoal": (email or "").strip().lower(),
                                "telefone": fone_cel or "",
                            })
                            acoes_lead_ids.add(best_2curso)
                            n_mat_d1 += 1
                        else:
                            acoes.append({
                                "acao": "NOVO",
                                "lead_id": None,
                                "novo_matriculado": True,
                                "nome": nome,
                                "cpf": cpf_clean,
                                "rgm": rgm_clean,
                                "curso_siaa": curso or "",
                                "polo": polo or "",
                                "situacao_siaa": sit or "Matriculado",
                                "match_tipo": "d1_novo_curso",
                                "data_matricula": str(dt_mat or ""),
                                "tipo_matricula": tipo_mat or "",
                                "email_ad": (email_ad or "").strip().lower(),
                                "email_pessoal": (email or "").strip().lower(),
                                "telefone": fone_cel or "",
                                "origem": "SIAA",
                            })
                    else:
                        if target_142 in acoes_lead_ids:
                            acoes = [a for a in acoes if not (
                                a.get("lead_id") == target_142
                                and a["acao"] in ("ATUALIZAR", "NOVO", "RESTAURAR")
                            )]
                        acoes.append({
                            "acao": "MATRICULADO",
                            "lead_id": target_142,
                            "nome": nome,
                            "cpf": cpf_clean,
                            "rgm": rgm_clean,
                            "curso_siaa": curso or "",
                            "polo": polo or "",
                            "situacao_siaa": sit or "Matriculado",
                            "situacao_kommo": "",
                            "match_tipo": "d1_update_ganho",
                            "data_matricula": str(dt_mat or ""),
                            "tipo_matricula": tipo_mat or "",
                            "email_ad": (email_ad or "").strip().lower(),
                            "email_pessoal": (email or "").strip().lower(),
                            "telefone": fone_cel or "",
                        })
                        acoes_lead_ids.add(target_142)
                        n_mat_d1 += 1
                        for dup_lid in candidates:
                            if dup_lid == target_142 or dup_lid in lead_deleted:
                                continue
                            info = lead_pipe.get(dup_lid)
                            if not info:
                                continue
                            pip_d, st_d, _ = info
                            if pip_d not in PIPELINES_PERMITIDOS:
                                continue
                            if st_d in (142, 143) or st_d in _STATUS_FRIOS:
                                continue
                            if dup_lid in acoes_lead_ids:
                                acoes = [a for a in acoes if not (
                                    a.get("lead_id") == dup_lid
                                    and a["acao"] in ("ATUALIZAR", "NOVO", "RESTAURAR")
                                )]
                            acoes.append({
                                "acao": "MOVER_PERDIDO",
                                "lead_id": dup_lid,
                                "nome": nome,
                                "cpf": cpf_clean,
                                "rgm": rgm_clean,
                                "lead_pipeline_id": pip_d,
                                "situacao_siaa": sit or "Matriculado",
                                "match_tipo": "dup_update_ganho",
                            })
                            acoes_lead_ids.add(dup_lid)
                            n_dup_perdido += 1
                    continue

                # Escolha do negócio: 1º o que já tem ESTE RGM; depois a fase
                # mais quente. Negócio que já recebeu outro RGM nesta execução,
                # ou que tem o RGM de outra matrícula ativa da mesma pessoa,
                # é de outro curso e fica de fora. Desempate fixo pelo id.
                rgm_d = re.sub(r"[^0-9]", "", rgm_clean)
                _ativos_cpf = (
                    cpf_rgms_ativos.get(cpf_clean, set())
                    if _cpf_valido(cpf_clean) else set()
                )
                best_lid = None
                best_key = None
                n_outro_curso = 0
                for lid in candidates:
                    pipe_info = lead_pipe.get(lid)
                    if not pipe_info:
                        continue
                    pip, status, st_sort = pipe_info
                    if pip not in PIPELINES_PERMITIDOS:
                        continue
                    if status == 142:
                        continue
                    _dado = rgm_dado_no_run.get(lid)
                    _proprio = rgm_do_lead.get(lid, "")
                    if rgm_d and (
                        (_dado and _dado != rgm_d)
                        or (_proprio and _proprio != rgm_d and _proprio in _ativos_cpf)
                    ):
                        n_outro_curso += 1
                        continue
                    effective_sort = 0 if status in _STATUS_FRIOS else st_sort
                    key = (
                        1 if rgm_d and _proprio == rgm_d else 0,
                        effective_sort or 0,
                        str(lid),
                    )
                    if best_key is None or key > best_key:
                        best_lid = lid
                        best_key = key

                if best_lid is None and n_outro_curso:
                    log.warning(
                        "MATRICULADO D-1 sem negócio livre: CPF %s RGM %s (%s) — "
                        "os negócios abertos já são de outro curso",
                        cpf_clean, rgm_clean, curso,
                    )

                if best_lid is not None:
                    if rgm_d:
                        rgm_dado_no_run[best_lid] = rgm_d
                    if best_lid in acoes_lead_ids:
                        acoes = [a for a in acoes if not (
                            a.get("lead_id") == best_lid
                            and a["acao"] in ("ATUALIZAR", "NOVO", "RESTAURAR", "MOVER_PERDIDO")
                        )]
                    acoes.append({
                        "acao": "MATRICULADO",
                        "lead_id": best_lid,
                        "nome": nome,
                        "cpf": cpf_clean,
                        "rgm": rgm_clean,
                        "curso_siaa": curso or "",
                        "polo": polo or "",
                        "situacao_siaa": sit or "Matriculado",
                        "situacao_kommo": "",
                        "match_tipo": f"d1_{match_by.get(best_lid, 'multi')}",
                        "data_matricula": str(dt_mat or ""),
                        "tipo_matricula": tipo_mat or "",
                        "email_ad": (email_ad or "").strip().lower(),
                        "email_pessoal": (email or "").strip().lower(),
                        "telefone": fone_cel or "",
                    })
                    acoes_lead_ids.add(best_lid)
                    n_mat_d1 += 1
        log.info("MATRICULADO (%s) cruzado com CRM: %d",
                 "D-1/D-2" if use_bwipo_crm() else "janela 7d", n_mat_d1)
        log.info("Duplicatas ativas fechadas (RGM já em Venda Ganha): %d", n_dup_perdido)
    except Exception as exc:
        log.warning("Erro na geração de MATRICULADO D-1: %s", exc, exc_info=True)

    if use_bwipo_crm():
        try:
            from services.bwipo_match import aceite_presos
            extras = aceite_presos(acoes_lead_ids)
            acoes.extend(extras)
            n_ag = sum(1 for a in extras if a["acao"] == "MATRICULADO")
            n_ap = sum(1 for a in extras if a["acao"] == "MOVER_PERDIDO")
            log.info(
                "Aceite preso (matrícula anterior a hoje, 14d): %d Ganho, %d Perdido",
                n_ag, n_ap,
            )
        except Exception as exc:
            log.warning("Erro no acerto de Aceite preso: %s", exc, exc_info=True)

    _n_mat_pre_dedup = sum(1 for a in acoes if a["acao"] == "MATRICULADO")
    log.info("MATRICULADO ANTES do dedup: %d (D-1=%d)", _n_mat_pre_dedup, n_mat_d1)

    # ── NOVO MATRICULADO ÓRFÃO (Opção B - decisão 2026-06-09) ──────────
    # Para matriculados na janela 60d que NÃO têm NENHUM lead no Kommo
    # (nem por CPF, email, telefone ou RGM), gera NOVO direto em Venda ganha
    # (novo_matriculado=True). Cobre o caso de matrícula direta no SIAA sem
    # inscrição prévia online (e também os que não foram pegos pela Opção A
    # porque não estavam em mm_inscritos).
    # O guard search_lead_by_cpf em executar_acoes funciona como anti-duplicata
    # final, garantindo que nada é criado em duplicidade contra o Kommo real.
    n_orf_novo = 0
    try:
        if use_bwipo_crm():
            log.info("NOVO matriculado órfão (janela 60d) ignorado no Novo CRM — só data de corte")
            mat_full = []
            idx_cpf_orf: dict[str, set] = {}
            idx_email_orf: dict[str, set] = {}
            idx_tel_orf: dict[str, set] = {}
            idx_rgm_orf: dict[str, set] = {}
            _orf_deals = None
        else:
            kconn_orf = get_kommo_conn()
            idx_cpf_orf: dict[str, set] = {}
            idx_email_orf: dict[str, set] = {}
            idx_tel_orf: dict[str, set] = {}
            idx_rgm_orf: dict[str, set] = {}
            _orf_deals = None
            with kconn_orf.cursor() as kcur_orf:
                kcur_orf.execute("""
                SELECT lead_id, field_name,
                       LOWER(TRIM(values_json->0->>'value')) AS val
                FROM lead_custom_field_values
                WHERE field_name IN (
                    'CPF','E-mail','Email Acadêmico',
                    'Telefone Comercial','Telefone Inscricao','RGM'
                ) AND values_json->0->>'value' IS NOT NULL
                  AND TRIM(values_json->0->>'value') != ''
            """)
                for lid, fname, val in kcur_orf.fetchall():
                    if fname == "CPF":
                        _orf_cpf = re.sub(r"[^0-9]", "", val).zfill(11)
                        if _cpf_valido(_orf_cpf):
                            idx_cpf_orf.setdefault(_orf_cpf, set()).add(lid)
                    elif fname in ("E-mail", "Email Acadêmico"):
                        idx_email_orf.setdefault(val.strip(), set()).add(lid)
                    elif fname in ("Telefone Comercial", "Telefone Inscricao"):
                        tc = re.sub(r"[^0-9]", "", val)
                        if len(tc) >= 10:
                            idx_tel_orf.setdefault(tc[-11:], set()).add(lid)
                            idx_tel_orf.setdefault(tc[-10:], set()).add(lid)
                    elif fname == "RGM":
                        idx_rgm_orf.setdefault(val.strip(), set()).add(lid)
            kconn_orf.close()

            dconn_orf = get_conn()
            with dconn_orf.cursor() as dcur_orf:
                dcur_orf.execute("""
                    SELECT cpf, rgm, email, email_ad, fone_cel, nome,
                           data_matricula::text, tipo_matricula,
                           polo_captador, polo_aulas, curso_limpo, rg
                    FROM mm_matriculados
                    WHERE data_matricula::date >= (CURRENT_DATE - INTERVAL '60 days')
                      AND UPPER(COALESCE(tipo_matricula,'')) IN ('NOVA MATRICULA','RECOMPRA','RETORNO')
                      AND UPPER(COALESCE(situacao,'')) = 'MATRICULADO'
                      AND polo_captador IN (
                          '18 - UNICID - GRADUAÇÃO EAD',
                          '16 - CRUZEIRO DO SUL - GRADUAÇÃO EAD',
                          '41 - CRUZEIRO DO SUL - PÓS-EAD'
                      )
                      AND cpf IS NOT NULL AND cpf != ''
                """)
                mat_full = dcur_orf.fetchall()
            dconn_orf.close()

        acoes_cpfs_atuais = {a.get("cpf") for a in acoes if a.get("cpf")}

        for row_orf in mat_full:
            (cpf_o, rgm_o, email_o, email_ad_o, fone_o, nome_o,
             dt_mat_o, tipo_mat_o, polo_capt_o, polo_aulas_o,
             curso_o, rg_o) = row_orf
            cpf_clean_o = re.sub(r"[^0-9]", "", str(cpf_o or "")).zfill(11)
            if cpf_clean_o == "0" * 11 or not _cpf_valido(cpf_clean_o):
                continue
            if cpf_clean_o in acoes_cpfs_atuais:
                continue  # já tem ação para essa pessoa (NOVO/ATUALIZAR/MATRICULADO)

            rgm_norm_o = (str(rgm_o or "")).strip().lower()
            rgm_digits_o = re.sub(r"[^0-9]", "", str(rgm_o or ""))
            email_o_l = (email_o or "").strip().lower()
            email_ad_o_l = (email_ad_o or "").strip().lower()

            # Este RGM já tem lead → não é órfão (atribuição já existe).
            if rgm_norm_o and idx_rgm_orf.get(rgm_norm_o):
                continue

            # Pessoa tem lead (CPF/email/tel) mas o RGM novo não está no Kommo:
            # ou atualiza o 142 existente, ou cria NOVO se o 142 ainda carrega
            # outro curso ativo / se o lead só existe em pipeline arquivado.
            cand_orf: set[int] = set()
            cand_orf |= idx_cpf_orf.get(cpf_clean_o, set())
            if email_o_l:
                cand_orf |= idx_email_orf.get(email_o_l, set())
            if email_ad_o_l:
                cand_orf |= idx_email_orf.get(email_ad_o_l, set())
            if fone_o:
                tc_o = re.sub(r"[^0-9]", "", str(fone_o))
                if len(tc_o) >= 10:
                    cand_orf |= idx_tel_orf.get(tc_o[-11:], set())
                    cand_orf |= idx_tel_orf.get(tc_o[-10:], set())

            if cand_orf:
                try:
                    if use_bwipo_crm() and _orf_deals is not None:
                        pick_rows = []
                        for _plid in cand_orf:
                            _pd = _orf_deals.get(_plid)
                            if not _pd:
                                continue
                            pick_rows.append((
                                _plid,
                                _pd["pipeline_id"],
                                _pd["status_id"],
                                False,
                                re.sub(r"[^0-9]", "", _pd.get("rgm") or ""),
                            ))
                    else:
                        kconn_pick = get_kommo_conn()
                        with kconn_pick.cursor() as kcur_pick:
                            kcur_pick.execute("""
                            SELECT l.id, l.pipeline_id, l.status_id,
                                   COALESCE(l.is_deleted, FALSE),
                                   (SELECT regexp_replace(COALESCE(f.values_json->0->>'value',''),
                                           '[^0-9]', '', 'g')
                                    FROM lead_custom_field_values f
                                    WHERE f.lead_id = l.id AND f.field_name = 'RGM'
                                    LIMIT 1)
                            FROM leads l WHERE l.id = ANY(%s)
                        """, (list(cand_orf),))
                            pick_rows = kcur_pick.fetchall()
                        kconn_pick.close()
                except Exception as exc_pick:
                    log.warning("orfao pick leads: %s", exc_pick)
                    pick_rows = []
                ganho_ok = [
                    r for r in pick_rows
                    if (not r[3]) and r[1] in PIPELINES_PERMITIDOS and r[2] == 142
                ]
                if ganho_ok:
                    ganho_ok.sort(key=lambda r: str(r[0]), reverse=True)
                    _lid, _pip, _st, _del, _old = ganho_ok[0]
                    _ativos = cpf_rgms_ativos.get(cpf_clean_o, set())
                    if _old and _old != rgm_digits_o and _old in _ativos:
                        pass  # cai no NOVO abaixo (2º curso)
                    else:
                        acoes.append({
                            "acao": "MATRICULADO",
                            "lead_id": _as_lead_id(_lid),
                            "nome": nome_o,
                            "cpf": cpf_clean_o,
                            "rgm": str(rgm_o or ""),
                            "curso_siaa": curso_o or "",
                            "polo": polo_aulas_o or "",
                            "situacao_siaa": "Matriculado",
                            "situacao_kommo": "",
                            "match_tipo": "orfao_update_ganho",
                            "data_matricula": str(dt_mat_o or ""),
                            "tipo_matricula": tipo_mat_o or "",
                            "email_ad": email_ad_o_l,
                            "email_pessoal": email_o_l,
                            "telefone": str(fone_o or "").strip(),
                        })
                        acoes_cpfs_atuais.add(cpf_clean_o)
                        n_orf_novo += 1
                        continue
                # lead só em Backup/perdido/outro funil → trata como sem lead comercial
            # sem lead comercial utilizável → NOVO (segue o bloco abaixo)

            # Sem match em lugar nenhum → enriquece com mm_inscritos quando disponível
            d_insc_o = polo_norm_o = marca_o = modalidade_o = grau_o = ""
            inscricao_o = cep_o = chave_o = preco_o = sem_o = turma_o = ""
            try:
                dconn_orf2 = get_conn()
                with dconn_orf2.cursor() as cur_orf2:
                    cur_orf2.execute("""
                        SELECT data_inscr::text, polo_normalizado, marca_instituicao,
                               modalidade, grau_curso, inscricao, cep, chave_preco,
                               preco_balcao, semestres, trimestre_ingresso
                        FROM mm_inscritos
                        WHERE cpf = %s ORDER BY data_inscr DESC LIMIT 1
                    """, (cpf_o,))
                    row_insc_o = cur_orf2.fetchone()
                    if row_insc_o:
                        d_insc_o = row_insc_o[0] or ""
                        polo_norm_o = row_insc_o[1] or ""
                        marca_o = row_insc_o[2] or ""
                        modalidade_o = row_insc_o[3] or ""
                        grau_o = row_insc_o[4] or ""
                        inscricao_o = row_insc_o[5] or ""
                        cep_o = row_insc_o[6] or ""
                        chave_o = row_insc_o[7] or ""
                        preco_o = row_insc_o[8] or ""
                        sem_o = row_insc_o[9] or ""
                        turma_o = row_insc_o[10] or ""
                dconn_orf2.close()
            except Exception:
                pass

            polo_lead_o = polo_norm_o or ""
            marca_lead_o = marca_o or polo_capt_o or ""
            modalidade_lead_o = modalidade_o or ("EAD" if "EAD" in (polo_capt_o or "").upper() else "")
            d_insc_iso_o = f"{d_insc_o}T00:00:00-03:00" if d_insc_o and len(d_insc_o) == 10 else ""
            d_mat_iso_o = f"{dt_mat_o}T00:00:00-03:00" if dt_mat_o and len(dt_mat_o) == 10 else ""

            acoes.append({
                "acao": "NOVO",
                "lead_id": None,
                "novo_matriculado": True,
                "nome": nome_o,
                "cpf": cpf_clean_o,
                "rgm": str(rgm_o or ""),
                "rg": rg_o or "",
                "curso_siaa": curso_o or "",
                "curso_generico": curso_o or "",
                "polo": polo_lead_o,
                "marca": marca_lead_o,
                "telefone": str(fone_o or "").strip(),
                "email": (email_o or "").strip(),
                "email_pessoal": email_o_l,
                "email_ad": email_ad_o_l,
                "modalidade": modalidade_lead_o,
                "grau": grau_o,
                "situacao_siaa": "Matriculado",
                "situacao_kommo": "",
                "match_tipo": "orfao_matriculado",
                "chave_siaa": chave_o,
                "preco_siaa": str(preco_o or ""),
                "duracao_siaa": str(sem_o or ""),
                "nro_inscricao": str(inscricao_o or ""),
                "turma_ingresso": turma_o,
                "cep": cep_o,
                "origem": "SIAA",
                "data_inscr": d_insc_o,
                "data_inscr_kommo": d_insc_iso_o,
                "data_matricula": d_mat_iso_o,
                "tipo_matricula": tipo_mat_o or "",
            })
            acoes_cpfs_atuais.add(cpf_clean_o)
            n_orf_novo += 1
        log.info("NOVO matriculado órfão (sem nenhum lead Kommo, janela 60d): %d", n_orf_novo)
    except Exception as exc:
        log.warning("Erro na geração de NOVO matriculado órfão: %s", exc, exc_info=True)

    # ── ENRIQUECER MATRICULADO com dados dos inscritos ─────────────────────
    # Busca dados do inscrito por CPF para preencher campos adicionais.
    # Campos: Nome, CPF, Data Nascimento, Email, Celular, Inscrição,
    #         Modalidade, Curso, Polo, Ciclo vestibular, Status, Data Inscrição
    mat_cpfs = {a["cpf"] for a in acoes if a["acao"] == "MATRICULADO" and a.get("cpf")}
    if mat_cpfs:
        try:
            dconn_enr = get_conn()
            with dconn_enr.cursor() as dcur_enr:
                dcur_enr.execute("""
                    SELECT cpf, nome, email, telefone, inscricao, modalidade,
                           curso_raw, polo_normalizado,
                           situacao_final, data_inscr
                    FROM mm_inscritos
                    WHERE cpf = ANY(%s)
                """, (sorted(mat_cpfs),))
                # Todas as inscrições do CPF: com 2 cursos, a matrícula pega a
                # inscrição do MESMO curso (antes ia a primeira do CPF).
                insc_list_by_cpf: dict[str, list] = {}
                for r in dcur_enr.fetchall():
                    insc_list_by_cpf.setdefault(r[0], []).append({
                        "nome": r[1], "email": r[2], "telefone": r[3],
                        "inscricao": r[4], "modalidade": r[5],
                        "curso_raw": r[6], "polo_normalizado": r[7],
                        "status": r[8], "data_inscr": r[9],
                    })

                def _insc_do_curso(cpf_k, curso):
                    lst = insc_list_by_cpf.get(cpf_k) or []
                    if len(lst) <= 1 or not curso:
                        return lst[0] if lst else None
                    return max(lst, key=lambda i: (
                        _similaridade_curso(limpar_curso_display(i.get("curso_raw") or ""), curso),
                        (i.get("status") or "").upper() == "MATRICULADO",
                    ))

                # Data nascimento e email acadêmico vêm de mm_matriculados
                dcur_enr.execute("""
                    SELECT cpf, data_nasc, email_ad FROM mm_matriculados
                    WHERE cpf = ANY(%s)
                      AND (data_nasc IS NOT NULL OR email_ad IS NOT NULL)
                """, (sorted(mat_cpfs),))
                nasc_by_cpf = {}
                email_ad_by_cpf: dict[str, str] = {}
                for r in dcur_enr.fetchall():
                    if r[0] not in nasc_by_cpf and r[1]:
                        nasc_by_cpf[r[0]] = r[1]
                    if r[0] not in email_ad_by_cpf and r[2]:
                        email_ad_by_cpf[r[0]] = r[2].strip().lower()
            dconn_enr.close()

            _sem_info = {"", "SEM INFORMAÇÃO", "SEM INFORMACAO", "SEM INFO", "SEM INFOS",
                         "SEM INFORMAÇAO", "----", "-", "None", "0", "N/A", "NA"}
            def _val(v):
                """Retorna string limpa ou vazio se sem informação."""
                s = str(v).strip() if v else ""
                return "" if s.upper() in _sem_info or not s else s

            n_enriched = 0
            for a in acoes:
                if a["acao"] != "MATRICULADO":
                    continue
                cpf_k = a.get("cpf", "")
                insc = _insc_do_curso(cpf_k, limpar_curso_display(a.get("curso_siaa", "")))

                # Polo: prioridade mm_matriculados (polo_aulas), depois mm_inscritos
                polo_mat = a.get("polo", "")
                polo_clean = limpar_polo_display(polo_mat)
                if not polo_clean and insc:
                    polo_clean = _title_smart(insc.get("polo_normalizado", ""))
                a["polo"] = polo_clean

                # Curso: limpar
                curso_mat = a.get("curso_siaa", "")
                curso_clean = limpar_curso_display(curso_mat)
                if not curso_clean and insc:
                    curso_clean = limpar_curso_display(insc.get("curso_raw", ""))
                a["curso_siaa"] = curso_clean

                # Situação sempre Matriculado
                a["situacao_siaa"] = "Matriculado"

                # Nome em title case
                a["nome"] = _title_smart(_val(a.get("nome", "")))

                # Data nascimento
                dn = _val(nasc_by_cpf.get(cpf_k, ""))
                a["data_nascimento"] = dn

                # Email acadêmico do mm_matriculados
                ea = email_ad_by_cpf.get(cpf_k, "")
                if ea:
                    a["email_ad"] = ea
                elif not a.get("email_ad"):
                    a["email_ad"] = ""

                # Email pessoal (lowercase)
                if not a.get("email_pessoal"):
                    a["email_pessoal"] = (a.get("email", "") or "").lower()

                if insc:
                    a["email"] = _val(insc.get("email", "")).lower()
                    a["telefone"] = _val(insc.get("telefone", ""))
                    a["inscricao"] = _val(insc.get("inscricao", ""))
                    a["modalidade"] = _title_smart(_val(insc.get("modalidade", "")))
                    a["status"] = _title_smart(_val(insc.get("status", "")))
                    a["data_inscr"] = str(insc.get("data_inscr", "") or "")
                    n_enriched += 1
                else:
                    for k in ("email", "telefone", "inscricao", "modalidade",
                              "status", "data_inscr"):
                        a.setdefault(k, "")

            log.info("MATRICULADO enriquecidos com dados de inscritos: %d/%d", n_enriched, _n_mat_pre_dedup)
        except Exception as exc:
            log.warning("Erro ao enriquecer MATRICULADO: %s", exc, exc_info=True)

    # ── ENRIQUECER NOVO com situação Matriculado ────────────────────────
    # Se o NOVO tem situacao_siaa="Matriculado", buscar dados do mm_matriculados
    # (RGM, data_matricula, polo, email_ad) para criar direto em Fechado Ganho.
    novo_mat_cpfs = {
        a["cpf"] for a in acoes
        if a["acao"] == "NOVO" and a.get("cpf")
        and (a.get("situacao_siaa") or "").upper() == "MATRICULADO"
    }
    if novo_mat_cpfs:
        try:
            dconn_nm = get_conn()
            with dconn_nm.cursor() as dcur_nm:
                dcur_nm.execute("""
                    SELECT cpf, rgm, data_matricula, polo_aulas, curso_limpo,
                           email_ad, email, fone_cel, tipo_matricula
                    FROM mm_matriculados
                    WHERE cpf = ANY(%s)
                      AND UPPER(COALESCE(situacao,'')) = 'MATRICULADO'
                """, (sorted(novo_mat_cpfs),))
                nm_by_cpf: dict[str, dict] = {}
                for r in dcur_nm.fetchall():
                    if r[0] not in nm_by_cpf:
                        nm_by_cpf[r[0]] = {
                            "rgm": r[1], "data_matricula": str(r[2] or ""),
                            "polo_aulas": r[3], "curso_limpo": r[4],
                            "email_ad": (r[5] or "").strip().lower(),
                            "email": (r[6] or "").strip().lower(),
                            "fone_cel": r[7], "tipo_matricula": r[8],
                        }
            dconn_nm.close()

            n_novo_mat = 0
            for a in acoes:
                if a["acao"] != "NOVO":
                    continue
                if (a.get("situacao_siaa") or "").upper() != "MATRICULADO":
                    continue
                cpf_k = a.get("cpf", "")
                mat = nm_by_cpf.get(cpf_k)
                if mat:
                    a["novo_matriculado"] = True
                    a["rgm"] = mat["rgm"] or ""
                    a["data_matricula"] = mat["data_matricula"]
                    a["email_ad"] = mat["email_ad"]
                    polo_raw = mat["polo_aulas"] or a.get("polo", "")
                    a["polo"] = limpar_polo_display(polo_raw)
                    curso_raw = mat["curso_limpo"] or a.get("curso_siaa", "")
                    a["curso_siaa"] = limpar_curso_display(curso_raw) if curso_raw else ""
                    a["situacao_siaa"] = "Matriculado"
                    n_novo_mat += 1
                else:
                    a["novo_matriculado"] = True
            log.info("NOVO com situação Matriculado enriquecidos: %d/%d", n_novo_mat, len(novo_mat_cpfs))
        except Exception as exc:
            log.warning("Erro ao enriquecer NOVO matriculados: %s", exc, exc_info=True)

    # --- DEDUP: remover duplicatas por CPF+lead+acao (manter multi-RGM) ---
    multi_rgm_cpfs = set()
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute("""
                SELECT cpf FROM mm_cruzado
                WHERE rgm IS NOT NULL AND rgm != ''
                GROUP BY cpf HAVING COUNT(DISTINCT rgm) > 1
            """)
            multi_rgm_cpfs = {r[0] for r in cur.fetchall()}
        conn.close()
    except Exception:
        pass

    deduped = []
    seen = set()
    before = len(acoes)
    for a in acoes:
        tipo = a.get("acao")
        cpf = a.get("cpf") or ""
        lead_id = a.get("lead_id")

        if tipo == "UNIFICAR":
            deduped.append(a)
            continue

        if cpf in multi_rgm_cpfs:
            key = (cpf, lead_id, tipo, a.get("curso_siaa", ""))
        else:
            key = (cpf, lead_id, tipo)

        if key not in seen:
            seen.add(key)
            deduped.append(a)

    acoes = deduped
    log.info("Dedup: %d -> %d (multi-RGM preservados: %d CPFs)", before, len(acoes), len(multi_rgm_cpfs))

    # --- Validate ATUALIZAR matches (name + CPF cross-check) ---
    acoes = _validar_matches_atualizar(acoes)

    # --- VERIFICAÇÃO API: checar leads NOVO contra o CRM real ---
    if use_bwipo_crm():
        from services.bwipo_match import verificar_novos
        acoes = verificar_novos(acoes)
    else:
        acoes = _verificar_novos_kommo_api(acoes)

    # --- FILTRO FINAL DE PIPELINE: garantir que só leads de pipelines permitidos ---
    if use_bwipo_crm():
        acoes = [a for a in acoes if not a.get("lead_pipeline_id") or a.get("lead_pipeline_id") in PIPELINES_PERMITIDOS or a.get("acao") in ("NOVO", "UNIFICAR")]
    else:
        acoes = _filtrar_por_pipeline(acoes, PIPELINES_PERMITIDOS)

    # --- ATUALIZAR + UNIFICAR coexistem para o mesmo CPF ---
    # Quando um CPF tem duplicatas (UNIFICAR), o lead na fase mais quente
    # recebe ATUALIZAR normalmente; os demais ficam em UNIFICAR.
    cpfs_com_unificar = {a["cpf"] for a in acoes if a.get("acao") == "UNIFICAR" and a.get("cpf")}
    if cpfs_com_unificar:
        n_coexist = sum(1 for a in acoes if a.get("acao") == "ATUALIZAR" and a.get("cpf") in cpfs_com_unificar)
        if n_coexist:
            log.info("ATUALIZAR coexistindo com UNIFICAR (mesmo CPF): %d", n_coexist)

    n_novo = sum(1 for a in acoes if a["acao"] == "NOVO")
    n_atualizar = sum(1 for a in acoes if a["acao"] == "ATUALIZAR")
    n_matriculado = sum(1 for a in acoes if a["acao"] == "MATRICULADO")
    _mat_tipos = {}
    for a in acoes:
        if a["acao"] == "MATRICULADO":
            _mat_tipos.setdefault(a.get("match_tipo", "?"), []).append(a.get("lead_id"))
    log.info("MATRICULADO FINAL: %d | por tipo: %s", n_matriculado, {k: len(v) for k, v in _mat_tipos.items()})
    n_unificar = len([a for a in acoes if a["acao"] == "UNIFICAR"])
    log.info("CPFs invalidos/teste ignorados: %d", n_cpf_invalido)
    log.info("Acoes: %d total (NOVO=%d, ATUALIZAR=%d, MATRICULADO=%d, "
             "MOVER_PERDIDO=%d, RESTAURAR=%d, UNIFICAR=%d, JA_EXISTE=%d)",
             len(acoes), n_novo, n_atualizar, n_matriculado,
             n_mover_perdido, n_restaurar, n_unificar, n_ja_existe)
    return acoes


# ════════════════════════════════════════════════════════════════
#  ENRICH UNIFICAR — auto-decision rules
# ════════════════════════════════════════════════════════════════

def enriquecer_unificar(acoes):
    """Enrich UNIFICAR actions with auto-decision based on lead status and data."""
    if use_bwipo_crm():
        return acoes
    unificar = [a for a in acoes if a["acao"] == "UNIFICAR"]
    if not unificar:
        return acoes

    all_ids = []
    for a in unificar:
        all_ids.extend(a.get("dup_lead_ids", []))
    all_ids = list(set(all_ids))

    if not all_ids:
        return acoes

    leads_info = {}
    try:
        conn = get_kommo_conn()
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT id, status_id, custom_fields_json, created_at
                FROM leads WHERE id = ANY(%s)
            """, (all_ids,))
            for row in cur.fetchall():
                leads_info[row["id"]] = row
        conn.close()
    except Exception as e:
        log.warning("enriquecer_unificar: falha ao buscar leads: %s", e)
        return acoes

    n_auto = 0
    for a in unificar:
        ids = a.get("dup_lead_ids", [])
        if len(ids) != 2:
            a.update({"auto_decided": False, "auto_keep_id": None,
                       "auto_remove_id": None, "auto_reason": None})
            continue

        l1 = leads_info.get(ids[0], {})
        l2 = leads_info.get(ids[1], {})
        s1 = l1.get("status_id")
        s2 = l2.get("status_id")

        keep_id, remove_id, reason = _auto_decide(ids[0], s1, l1, ids[1], s2, l2)

        if keep_id:
            a.update({"auto_decided": True, "auto_keep_id": keep_id,
                       "auto_remove_id": remove_id, "auto_reason": reason})
            n_auto += 1
        else:
            a.update({"auto_decided": False, "auto_keep_id": None,
                       "auto_remove_id": None, "auto_reason": None})

    n_manual = len(unificar) - n_auto
    log.info("UNIFICAR enriquecido: %d auto, %d manual (total %d)",
             n_auto, n_manual, len(unificar))
    return acoes


def _auto_decide(id1, s1, lead1, id2, s2, lead2):
    """Apply auto-decision rules. Returns (keep_id, remove_id, reason) or (None, None, None)."""
    GANHO = 142
    PERDIDO = 143

    if s1 == GANHO and s2 == PERDIDO:
        return id1, id2, "Ganho vs Perdido"
    if s2 == GANHO and s1 == PERDIDO:
        return id2, id1, "Ganho vs Perdido"

    if s1 == GANHO and s2 == GANHO:
        return None, None, None
    if s1 not in (GANHO, PERDIDO) and s2 == PERDIDO:
        return id1, id2, "Ativo vs Perdido"
    if s2 not in (GANHO, PERDIDO) and s1 == PERDIDO:
        return id2, id1, "Ativo vs Perdido"

    if s1 not in (GANHO, PERDIDO) and s2 not in (GANHO, PERDIDO):
        return None, None, None

    if s1 == PERDIDO and s2 == PERDIDO:
        cf1 = _count_filled_fields(lead1.get("custom_fields_json"))
        cf2 = _count_filled_fields(lead2.get("custom_fields_json"))
        if cf1 > cf2:
            return id1, id2, "Mais informações"
        if cf2 > cf1:
            return id2, id1, "Mais informações"

        dt1 = _extract_inscricao_date(lead1.get("custom_fields_json"))
        dt2 = _extract_inscricao_date(lead2.get("custom_fields_json"))
        if dt1 and dt2 and dt1 > dt2:
            return id1, id2, "Inscrição mais recente"
        if dt1 and dt2 and dt2 > dt1:
            return id2, id1, "Inscrição mais recente"

    return None, None, None


def _count_filled_fields(cf_json):
    """Count non-empty custom field values from JSON."""
    if not cf_json:
        return 0
    import json as _json
    try:
        cf_list = _json.loads(cf_json) if isinstance(cf_json, str) else cf_json
        if not isinstance(cf_list, list):
            return 0
        count = 0
        for cf in cf_list:
            vals = cf.get("values", [])
            for v in vals:
                val = v.get("value")
                if val is not None and str(val).strip():
                    count += 1
        return count
    except Exception:
        return 0


def _extract_inscricao_date(cf_json):
    """Extract 'Inscrição' date from custom_fields_json. Returns string for comparison."""
    if not cf_json:
        return None
    import json as _json
    try:
        cf_list = _json.loads(cf_json) if isinstance(cf_json, str) else cf_json
        if not isinstance(cf_list, list):
            return None
        for cf in cf_list:
            name = (cf.get("field_name") or "").lower()
            if "inscri" in name:
                vals = cf.get("values", [])
                if vals:
                    raw = str(vals[0].get("value", "")).strip()
                    if not raw:
                        return None
                    if "/" in raw:
                        parts = raw.split("/")
                        if len(parts) == 3:
                            return f"{parts[2]}-{parts[1].zfill(2)}-{parts[0].zfill(2)}"
                    return raw
    except Exception:
        pass
    return None


# ════════════════════════════════════════════════════════════════
#  KOMMO API CLIENT (for updates)
# ════════════════════════════════════════════════════════════════

class KommoApiClient:
    """Minimal Kommo API v4 client for PATCH operations."""

    def __init__(self, base_url=None, token=None, rate_per_sec=5):
        self.base_url = (base_url or KOMMO_BASE_URL).rstrip("/")
        self.token = token or KOMMO_TOKEN
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {self.token}",
            "Content-Type": "application/json",
        })
        self._min_interval = 1.0 / rate_per_sec
        self._last_req = 0.0
        self.total_calls = 0
        self.errors = 0

    def _throttle(self):
        elapsed = time.monotonic() - self._last_req
        if elapsed < self._min_interval:
            time.sleep(self._min_interval - elapsed)

    def _request(self, method, path, payload=None):
        url = f"{self.base_url}{path}"
        for attempt in range(4):
            self._throttle()
            self._last_req = time.monotonic()
            self.total_calls += 1
            try:
                r = self.session.request(method, url, json=payload, timeout=30)
            except (requests.exceptions.ReadTimeout,
                    requests.exceptions.ConnectionError) as exc:
                wait = min(5 * (2 ** attempt), 60)
                log.warning("Timeout/conexão (tentativa %d/4): %s", attempt + 1, str(exc)[:120])
                time.sleep(wait)
                continue

            if r.status_code == 429:
                retry = int(r.headers.get("Retry-After", 5))
                log.warning("429 — Retry-After %ds (tentativa %d/4)", retry, attempt + 1)
                time.sleep(retry + 1)
                continue

            if r.status_code >= 400:
                self.errors += 1
                return {"ok": False, "status": r.status_code, "body": r.text[:500]}

            body = r.json() if r.text.strip() else {}
            return {"ok": True, "status": r.status_code, "body": body}

        self.errors += 1
        return {"ok": False, "status": 0, "body": "Falha após 4 tentativas"}

    def patch_lead(self, lead_id, payload):
        return self._request("PATCH", f"/api/v4/leads/{lead_id}", payload)

    def create_lead(self, payload):
        """POST /api/v4/leads — create one or more leads."""
        return self._request("POST", "/api/v4/leads", payload)

    def create_contact(self, payload):
        """POST /api/v4/contacts — create one or more contacts."""
        return self._request("POST", "/api/v4/contacts", payload)

    def link_contact_to_lead(self, lead_id, contact_id):
        """POST /api/v4/leads/{id}/link — link contact to lead."""
        return self._request("POST", f"/api/v4/leads/{lead_id}/link",
                             [{"to_entity_id": contact_id, "to_entity_type": "contacts"}])

    def search_lead_by_cpf(self, cpf: str) -> dict | None:
        """Search Kommo API for a lead with the given CPF (11 digits).

        Returns the first matching lead dict, or None if not found.
        Tries both raw digits and formatted (XXX.XXX.XXX-XX) forms.
        Used as a last-mile guard before creating a NOVO lead.
        """
        if not cpf or len(cpf) != 11:
            return None
        cpf_fmt = f"{cpf[:3]}.{cpf[3:6]}.{cpf[6:9]}-{cpf[9:]}"
        base = KOMMO_BASE_URL.rstrip("/")
        for q in (cpf, cpf_fmt):
            try:
                time.sleep(0.2)
                r = self.session.get(
                    f"{base}/api/v4/leads",
                    params={"query": q, "limit": 5, "with": "custom_fields_values"},
                    timeout=15,
                )
                if r.status_code != 200 or not r.text.strip():
                    continue
                leads = r.json().get("_embedded", {}).get("leads", [])
                for lead in leads:
                    cfs = lead.get("custom_fields_values") or []
                    for cf in cfs:
                        if cf.get("field_name") == "CPF":
                            val = (cf.get("values") or [{}])[0].get("value", "")
                            cpf_raw = re.sub(r"\D", "", str(val))
                            if cpf_raw.zfill(11) == cpf:
                                return lead
                if leads:
                    break
            except Exception as exc:
                log.warning("search_lead_by_cpf erro CPF %s: %s", cpf, exc)
                break
        return None

    def get_custom_field_ids(self, field_names):
        """Lookup numeric field_id for given field names from the kommo_sync database."""
        conn = get_kommo_conn()
        cur = conn.cursor()
        placeholders = ",".join(["%s"] * len(field_names))
        cur.execute(f"""
            SELECT DISTINCT field_name, field_id
            FROM lead_custom_field_values
            WHERE field_name IN ({placeholders})
        """, field_names)
        result = {row[0]: row[1] for row in cur.fetchall()}
        cur.close()
        conn.close()
        return result

    def get_pipeline_stages(self):
        """Load pipeline stages from kommo_sync database."""
        conn = get_kommo_conn()
        cur = conn.cursor(cursor_factory=RealDictCursor)
        cur.execute("""
            SELECT id, pipeline_id, name
            FROM pipeline_statuses
            ORDER BY pipeline_id, sort NULLS LAST
        """)
        stages = cur.fetchall()
        cur.close()
        conn.close()
        return stages

    def get_or_create_loss_reason(self, name="Duplicado - Já Matriculado"):
        """Get existing loss reason by name, or create it via Kommo API."""
        resp = self._request("GET", "/api/v4/leads/loss_reasons")
        if resp["ok"]:
            reasons = resp["body"]
            if isinstance(reasons, dict):
                reasons = reasons.get("_embedded", {}).get("loss_reasons", [])
            for r in reasons:
                if r.get("name", "").strip().lower() == name.strip().lower():
                    log.info("Loss reason encontrado: %s (id=%s)", name, r["id"])
                    return r["id"]

        create_resp = self._request("POST", "/api/v4/leads/loss_reasons", [{"name": name}])
        if create_resp["ok"]:
            body = create_resp["body"]
            items = body if isinstance(body, list) else body.get("_embedded", {}).get("loss_reasons", [body])
            if items:
                rid = items[0].get("id")
                log.info("Loss reason criado: %s (id=%s)", name, rid)
                return rid

        log.warning("Nao conseguiu obter/criar loss reason '%s': %s", name, create_resp)
        return None


# ════════════════════════════════════════════════════════════════
#  EXECUTE ACTIONS
# ════════════════════════════════════════════════════════════════

_FIELD_NAMES_FOR_UPDATE = [
    "Situação", "Curso_SIAA", "Modalidade_SIAA", "Grau_SIAA",
    "Polo", "Marca", "CPF", "Telefone Inscricao",
    "Chave_SIAA", "Email Acadêmico", "E-mail",
    "Modalidade", "Grau", "Preço_SIAA", "Duração_SIAA",
    "Nro. da Inscrição", "Turma de Ingresso", "Nome", "Curso",
    "CEP", "RG", "Origem",
]

_FIELD_NAMES_FOR_MATRICULA = [
    "Situação", "RGM", "Matrícula", "Inscrição",
]


def _find_stage_id(stages, name_fragment):
    """Find a pipeline stage by name fragment (case-insensitive)."""
    frag = name_fragment.lower()
    for s in stages:
        if frag in (s.get("name") or s.get("nome") or "").lower():
            return s["id"], s["pipeline_id"]
    return None, None


def _build_custom_fields(field_ids, acao, fields_map):
    """Build custom_fields_values array for Kommo API payload."""
    cf = []
    for field_name, acao_key in fields_map.items():
        fid = field_ids.get(field_name)
        val = acao.get(acao_key)
        if fid and val:
            cf.append({"field_id": fid, "values": [{"value": str(val)}]})
    return cf


def executar_acoes(acoes, limit=None, log_callback=None):
    """Execute updates/creates for the given actions (Kommo ou Bwipo)."""
    if use_bwipo_crm():
        from services.bwipo_match import executar_acoes_bwipo
        return executar_acoes_bwipo(acoes, limit=limit, log_callback=log_callback)
    api = KommoApiClient()

    all_fields = list(set(_FIELD_NAMES_FOR_UPDATE + _FIELD_NAMES_FOR_MATRICULA))
    field_ids = api.get_custom_field_ids(all_fields)
    stages = api.get_pipeline_stages()

    aprovado_stage, aprovado_pipe = _find_stage_id(stages, "aprovad")
    processo_seletivo_stage, processo_seletivo_pipe = _find_stage_id(stages, "processo seletivo")
    matriculado_stage, matriculado_pipe = _find_stage_id(stages, "venda ganha")
    if not matriculado_stage:
        matriculado_stage, matriculado_pipe = _find_stage_id(stages, "matriculado")

    has_perdido = any(a["acao"] in ("MOVER_PERDIDO",) for a in acoes)
    loss_reason_id = api.get_or_create_loss_reason() if has_perdido else None

    log.info("Stages: Aprovado=%s (pipe=%s), Matriculado=%s (pipe=%s), LossReason=%s",
             aprovado_stage, aprovado_pipe, matriculado_stage, matriculado_pipe, loss_reason_id)
    log.info("Fields: %s", field_ids)

    to_process = acoes[:limit] if limit else acoes
    results = {"ok": 0, "erro": 0, "skip": 0, "novo_ok": 0,
               "perdido_ok": 0, "restaurar_ok": 0}

    update_fields_map = {
        "Situação": "situacao_siaa",
        "Curso_SIAA": "curso_siaa",
        "Curso": "curso_generico",
        "Modalidade_SIAA": "modalidade",
        "Grau_SIAA": "grau",
        "Polo": "polo",
        "Marca": "marca",
        "CPF": "cpf",
        "Telefone Inscricao": "telefone",
        "Chave_SIAA": "chave_siaa",
        "E-mail": "email_pessoal",
        "Modalidade": "modalidade",
        "Grau": "grau",
        "Preço_SIAA": "preco_siaa",
        "Duração_SIAA": "duracao_siaa",
        "Nro. da Inscrição": "nro_inscricao",
        "Turma de Ingresso": "turma_ingresso",
        "Nome": "nome",
        "CEP": "cep",
        "RG": "rg",
        "Inscrição": "data_inscr_kommo",
    }
    # Origem (SIAA) só deve ser preenchida em leads NOVO. ATUALIZAR / MATRICULADO /
    # RESTAURAR nunca tocam na origem, para preservar a origem original do lead
    # (e manter vazia quando já estava vazia).
    novo_fields_map = {**update_fields_map, "Origem": "origem"}

    for i, acao in enumerate(to_process):
        tipo = acao["acao"]
        lead_id = acao.get("lead_id")

        if tipo == "ATUALIZAR" and lead_id:
            check = api._request("GET", f"/api/v4/leads/{lead_id}")
            if not check["ok"] or check.get("status") == 204:
                log.warning("ATUALIZAR skip: lead %s não existe mais (deletado)", lead_id)
                results["skip"] += 1
                if log_callback:
                    log_callback(f"[{i+1}/{len(to_process)}] SKIP ATUALIZAR lead={lead_id} — lead deletado")
                continue
            cf = _build_custom_fields(field_ids, acao, update_fields_map)
            payload = {}
            if cf:
                payload["custom_fields_values"] = cf
            if not acao.get("somente_dados"):
                if aprovado_stage and acao.get("situacao_siaa") == "Aprovado":
                    payload["pipeline_id"] = aprovado_pipe
                    payload["status_id"] = aprovado_stage
            if not payload:
                results["skip"] += 1
                continue
            resp = api.patch_lead(lead_id, payload)

        elif tipo == "MATRICULADO" and lead_id:
            check = api._request("GET", f"/api/v4/leads/{lead_id}")
            if not check["ok"] or check.get("status") == 204:
                log.warning("MATRICULADO skip: lead %s não existe mais (deletado)", lead_id)
                results["skip"] += 1
                if log_callback:
                    log_callback(f"[{i+1}/{len(to_process)}] SKIP MATRICULADO lead={lead_id} — lead deletado")
                continue
            _current_status = check.get("body", {}).get("status_id")
            _ja_ganho = (_current_status == 142)
            _mat_map = {
                "Situação": "situacao_siaa",
                "RGM": "rgm",
                "Matrícula": "data_matricula",
                "Polo": "polo",
                "Curso_SIAA": "curso_siaa",
                "Curso": "curso_siaa",
                "E-mail": "email_pessoal",
                "Email Acadêmico": "email_ad",
                "Marca": "marca",
                "Nro. da Inscrição": "inscricao",
                "Turma de Ingresso": "turma_ingresso",
                "Nome": "nome",
                "Modalidade": "modalidade",
                "Grau": "grau",
                "CPF": "cpf",
                "Telefone Inscricao": "telefone",
                "Inscrição": "data_inscr_kommo",
            }
            _dt_mat = str(acao.get("data_matricula", "") or "").strip()
            if _dt_mat and len(_dt_mat) == 10:
                acao["data_matricula"] = f"{_dt_mat}T00:00:00-03:00"
            _dt_inscr = str(acao.get("data_inscr", "") or "").strip()
            if _dt_inscr and len(_dt_inscr) == 10:
                acao["data_inscr_kommo"] = f"{_dt_inscr}T00:00:00-03:00"
            elif not acao.get("data_inscr_kommo"):
                acao["data_inscr_kommo"] = ""
            cf = _build_custom_fields(field_ids, acao, _mat_map)
            if not cf:
                cf = [{
                    "field_id": field_ids.get("Situação"),
                    "values": [{"value": "Matriculado"}],
                }]
            payload = {"custom_fields_values": cf}
            if not _ja_ganho:
                payload["status_id"] = 142
            else:
                log.info(
                    "MATRICULADO update-in-place: lead %s já em Fechado Ganho — atualiza RGM/data/curso sem mudar status",
                    lead_id,
                )
                if log_callback:
                    log_callback(
                        f"[{i+1}/{len(to_process)}] MATRICULADO (já ganho) lead={lead_id} "
                        f"{acao.get('nome','')} rgm={acao.get('rgm','')}"
                    )
            resp = api.patch_lead(lead_id, payload)

        elif tipo == "MOVER_PERDIDO" and lead_id:
            pipe = acao.get("lead_pipeline_id")
            payload = {"status_id": 143}
            if pipe:
                payload["pipeline_id"] = pipe
            if loss_reason_id:
                payload["loss_reason_id"] = loss_reason_id
            resp = api.patch_lead(lead_id, payload)
            if resp["ok"]:
                results["perdido_ok"] += 1

        elif tipo == "RESTAURAR" and lead_id:
            cf = _build_custom_fields(field_ids, acao, update_fields_map)
            payload = {}
            if cf:
                payload["custom_fields_values"] = cf
            if aprovado_stage:
                payload["pipeline_id"] = aprovado_pipe
                payload["status_id"] = aprovado_stage
            resp = api.patch_lead(lead_id, payload)
            if resp["ok"]:
                results["restaurar_ok"] += 1

        elif tipo == "NOVO":
            # ── Guard final: checar na API se o CPF já existe antes de criar ──
            # O kommo_sync pode estar desatualizado; isso evita duplicatas quando
            # as ações NOVO são executadas em momentos diferentes ou repetidamente.
            cpf_novo = acao.get("cpf", "")
            if cpf_novo and len(cpf_novo) == 11:
                existing = api.search_lead_by_cpf(cpf_novo)
                if existing:
                    _ex_pipe = existing.get("pipeline_id")
                    _ex_status = existing.get("status_id")
                    _ex_usable = (
                        _ex_pipe in (5481944, 9994596)
                        and _ex_status not in (143,)
                    )
                    # novo_matriculado sobre lead só em Backup/Perdido: cria o 142
                    # comercial. Lead utilizável no funil (ativo/ganho) continua
                    # bloqueado para não duplicar.
                    if _ex_usable or not acao.get("novo_matriculado"):
                        log.warning(
                            "NOVO bloqueado (duplicata): CPF %s já existe no Kommo "
                            "como L%s (%s). Ação ignorada.",
                            cpf_novo, existing.get("id"), existing.get("name", ""),
                        )
                        results["skip"] += 1
                        if log_callback:
                            log_callback(
                                f"[{i+1}/{len(to_process)}] SKIP NOVO {acao.get('nome','')} "
                                f"— CPF já existe no Kommo (L{existing.get('id')})"
                            )
                        continue
                    log.info(
                        "NOVO matriculado permitido: CPF %s tem L%s em pipe=%s status=%s "
                        "(fora do funil comercial) — cria 142 novo",
                        cpf_novo, existing.get("id"), _ex_pipe, _ex_status,
                    )

            _is_novo_mat = acao.get("novo_matriculado", False)
            if _is_novo_mat:
                _dt_mat = str(acao.get("data_matricula", "") or "").strip()
                if _dt_mat and len(_dt_mat) == 10:
                    acao["data_matricula"] = f"{_dt_mat}T00:00:00-03:00"
                _dt_inscr = str(acao.get("data_inscr", "") or "").strip()
                if _dt_inscr and len(_dt_inscr) == 10:
                    acao["data_inscr_kommo"] = f"{_dt_inscr}T00:00:00-03:00"
                _novo_mat_map = dict(novo_fields_map)
                _novo_mat_map.update({
                    "RGM": "rgm",
                    "Matrícula": "data_matricula",
                    "Email Acadêmico": "email_ad",
                })
                cf = _build_custom_fields(field_ids, acao, _novo_mat_map)
            else:
                cf = _build_custom_fields(field_ids, acao, novo_fields_map)

            nome = acao.get("nome") or "Lead SIAA"
            _sit_novo = (acao.get("situacao_siaa") or "").strip().lower()
            lead_payload = [{"name": nome, "responsible_user_id": NOVO_RESPONSIBLE_USER_ID}]
            if _is_novo_mat:
                lead_payload[0]["status_id"] = 142
            elif _sit_novo == "indefinido" and processo_seletivo_stage:
                lead_payload[0]["pipeline_id"] = processo_seletivo_pipe
                lead_payload[0]["status_id"] = processo_seletivo_stage
            elif aprovado_stage:
                lead_payload[0]["pipeline_id"] = aprovado_pipe
                lead_payload[0]["status_id"] = aprovado_stage
            if cf:
                lead_payload[0]["custom_fields_values"] = cf

            resp = api.create_lead(lead_payload)
            if resp["ok"]:
                results["novo_ok"] += 1
                new_lead_id = None
                try:
                    _embedded = resp.get("body", {}).get("_embedded", {})
                    _leads = _embedded.get("leads", [])
                    if _leads:
                        new_lead_id = _leads[0].get("id")
                except Exception:
                    pass

                if new_lead_id:
                    contact_cfs = []
                    _tel = acao.get("telefone", "")
                    if _tel:
                        _tel_fmt = _tel if _tel.startswith("+") else f"+55{re.sub(r'[^0-9]', '', _tel)}"
                        contact_cfs.append({
                            "field_code": "PHONE",
                            "values": [{"value": _tel_fmt, "enum_code": "MOB"}],
                        })
                    _email = acao.get("email_pessoal", "")
                    if _email:
                        contact_cfs.append({
                            "field_code": "EMAIL",
                            "values": [{"value": _email, "enum_code": "PRIV"}],
                        })
                    if contact_cfs:
                        c_resp = api.create_contact([{
                            "first_name": nome,
                            "custom_fields_values": contact_cfs,
                        }])
                        if c_resp["ok"]:
                            try:
                                c_id = c_resp["body"]["_embedded"]["contacts"][0]["id"]
                                api.link_contact_to_lead(new_lead_id, c_id)
                            except Exception as exc:
                                log.warning("Erro ao vincular contato ao lead %s: %s", new_lead_id, exc)

        elif tipo == "UNIFICAR":
            results["skip"] += 1
            continue

        else:
            results["skip"] += 1
            continue

        if resp["ok"]:
            results["ok"] += 1
            msg = f"[{i+1}/{len(to_process)}] OK {tipo} lead={lead_id or 'NOVO'} {acao.get('nome','')}"
        else:
            results["erro"] += 1
            msg = f"[{i+1}/{len(to_process)}] ERRO {tipo} lead={lead_id or 'NOVO'} (HTTP {resp.get('status','')}): {resp.get('body','')[:200]}"

        log.info(msg)
        if log_callback:
            log_callback(msg)

    log.info("Execucao: ok=%d, erro=%d, skip=%d, novos=%d, perdido=%d, restaurar=%d, API calls=%d",
             results["ok"], results["erro"], results["skip"],
             results["novo_ok"], results["perdido_ok"], results["restaurar_ok"],
             api.total_calls)
    return results


# ════════════════════════════════════════════════════════════════
#  FULL PIPELINE
# ════════════════════════════════════════════════════════════════

def run_pipeline(candidatos_files, matriculados_files, nivel="grad", log_callback=None):
    """
    Full pipeline: merge -> normalize -> db upload -> cruzamento -> match Kommo.
    Returns result dict with stats and actions preview.
    """
    def _log(msg):
        log.info(msg)
        if log_callback:
            log_callback(msg)

    start = datetime.now(BRT)
    _log(f"Pipeline iniciado: {start.strftime('%H:%M:%S')}")
    _log(f"Nível: {nivel} | Candidatos: {len(candidatos_files)} | Matriculados: {len(matriculados_files)}")

    # 1. Merge
    _log(">>> ETAPA 1: MERGE")
    insc_rows = merge_uploaded_files(candidatos_files, f"inscritos-{nivel}")
    mat_rows = merge_uploaded_files(matriculados_files, f"matriculados-{nivel}")

    insc_header = insc_rows[0] if insc_rows else []
    mat_header = mat_rows[0] if mat_rows else []
    insc_data = insc_rows[1:] if len(insc_rows) > 1 else []
    mat_data = mat_rows[1:] if len(mat_rows) > 1 else []

    _log(f"  Inscritos: {len(insc_data)} linhas (cols: {len(insc_header)})")
    _log(f"  Matriculados: {len(mat_data)} linhas (cols: {len(mat_header)})")

    if not insc_data and not mat_data:
        _log("ERRO: Nenhum dado para processar.")
        return {"error": "Nenhum dado encontrado nos arquivos."}

    # 2. Normalize
    _log(">>> ETAPA 2: NORMALIZAÇÃO")
    tipo = nivel  # "grad" or "pos"
    inscritos_norm = normalizar_inscritos(insc_data, header=insc_header, tipo=tipo) if insc_data else []
    matriculados_norm = normalizar_matriculados(mat_data, header=mat_header, tipo=tipo) if mat_data else []
    _log(f"  Inscritos normalizados: {len(inscritos_norm)}")
    _log(f"  Matriculados normalizados: {len(matriculados_norm)}")

    # 3. DB upload
    _log(">>> ETAPA 3: UPLOAD BANCO")
    db_prepare()
    n_insc = db_upload_inscritos(inscritos_norm) if inscritos_norm else 0
    n_mat = db_upload_matriculados(matriculados_norm) if matriculados_norm else 0
    _log(f"  Banco: {n_insc} inscritos + {n_mat} matriculados")

    # 3b. Snapshot histórico
    _log(">>> ETAPA 3b: SNAPSHOT HISTÓRICO")
    snap_id = db_snapshot_hist(nivel=nivel)
    _log(f"  Snapshot: {snap_id or 'falha'}")

    # 4. Cruzamento inscritos x matriculados
    _log(">>> ETAPA 4: CRUZAMENTO INSCRITOS x MATRICULADOS")
    cruz_result = cruzar()
    _log(f"  Cruzados: {cruz_result['total']} (match={cruz_result['matched']}, sem={cruz_result['no_match']})")

    _crm_label = "BWIPO" if use_bwipo_crm() else "KOMMO"
    # 5. Match Inscritos x CRM (CPF + Telefone)
    _log(f">>> ETAPA 5: MATCH INSCRITOS x {_crm_label} (CPF + Telefone)")
    if use_bwipo_crm():
        from services import bwipo_crm as _bwipo_crm
        _bwipo_crm.set_index_progress(_log)
        _log("Carregando negócios do Novo CRM (a base é grande; uma página lenta é tentada de novo).")
    try:
        inscritos_match = match_kommo()
    finally:
        if use_bwipo_crm():
            _bwipo_crm.set_index_progress(None)
    _log(f"  Total: {inscritos_match['total']} | Match: {inscritos_match['com_match']} | Sem: {inscritos_match['sem_match']} | Lead Fechado: {inscritos_match.get('lead_fechado', 0)}")
    _log(f"  Tipos: {inscritos_match['tipos']}")

    # 6. Match Matriculados x CRM (RGM)
    _log(f">>> ETAPA 6: MATCH MATRICULADOS x {_crm_label} (RGM)")
    matriculados_match = match_matriculados_kommo()
    _log(f"  Total: {matriculados_match['total']} | Match: {matriculados_match['com_match']} | Sem: {matriculados_match['sem_match']}")

    # 7. Generate actions
    _log(">>> ETAPA 7: GERAR ACOES")
    _dc_info = _data_corte_info()
    _log(f"  Data de corte: {_dc_info['data_corte']} — {_dc_info['regra']}")
    acoes = gerar_acoes(inscritos_match, matriculados_match)

    # 7b. Enrich UNIFICAR with auto-decision
    _log(">>> ETAPA 7b: AUTO-DECISAO UNIFICAR")
    acoes = enriquecer_unificar(acoes)
    n_unificar_auto = sum(1 for a in acoes if a["acao"] == "UNIFICAR" and a.get("auto_decided"))
    n_unificar_manual = sum(1 for a in acoes if a["acao"] == "UNIFICAR" and not a.get("auto_decided"))
    _log(f"  UNIFICAR: {n_unificar_auto} auto, {n_unificar_manual} manual")

    n_novo = sum(1 for a in acoes if a["acao"] == "NOVO")
    n_atualizar = sum(1 for a in acoes if a["acao"] == "ATUALIZAR")
    n_matriculado = sum(1 for a in acoes if a["acao"] == "MATRICULADO")
    n_mover_perdido = sum(1 for a in acoes if a["acao"] == "MOVER_PERDIDO")
    n_restaurar = sum(1 for a in acoes if a["acao"] == "RESTAURAR")

    elapsed = (datetime.now(BRT) - start).total_seconds()
    _log(f"Pipeline concluido em {elapsed:.0f}s.")
    _log(f"  NOVO={n_novo} | ATUALIZAR={n_atualizar} | MATRICULADO={n_matriculado} "
         f"| MOVER_PERDIDO={n_mover_perdido} | RESTAURAR={n_restaurar} "
         f"| UNIFICAR={n_unificar_auto + n_unificar_manual} (auto={n_unificar_auto}) | Total={len(acoes)}")

    return {
        "inscritos": n_insc,
        "matriculados": n_mat,
        "cruzamento": cruz_result,
        "match": {
            "total": inscritos_match["total"],
            "com_match": inscritos_match["com_match"],
            "sem_match": inscritos_match["sem_match"],
            "lead_fechado": inscritos_match.get("lead_fechado", 0),
            "tipos": inscritos_match["tipos"],
            "divergencias": inscritos_match.get("divergencias", {}),
        },
        "match_matriculados": {
            "total": matriculados_match["total"],
            "com_match": matriculados_match["com_match"],
            "sem_match": matriculados_match["sem_match"],
        },
        "acoes": acoes,
        "elapsed": elapsed,
        "data_corte": _dc_info,
    }
