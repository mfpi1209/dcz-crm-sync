"""
Match & Merge SIAA — Engine.

Pipeline completo:
1. Lê arquivos .xlsm/.xlsx (candidatos inscritos / matriculados por polo)
2. Merge em consolidado por tipo
3. Normalização (curso, polo, CPF, situação, modalidade, grau, preço)
4. Cruzamento inscritos × matriculados por CPF + similaridade de curso
5. Match SIAA × Bwipo por CPF/telefone + curso (services/bwipo_match.py)
6. Geração de ações (APROVADO, MATRICULADO, NOVO)
7. Execução de updates no Bwipo (services/bwipo_match.executar_acoes_bwipo)
"""

import io
import os
import re
import json
import time
import logging
import zipfile
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from difflib import SequenceMatcher
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values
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

ACEITE_STATUS_ID = 48566207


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
#  MATCH SIAA × BWIPO
# ════════════════════════════════════════════════════════════════

_MM_INSCRITOS_COLS_FOR_MATCH = [
    "id", "nome", "cpf", "telefone", "inscricao", "curso_raw", "curso_limpo",
    "situacao_raw", "situacao_final", "polo_normalizado", "email",
    "data_inscr", "marca_instituicao", "modalidade", "grau_curso",
    "chave_preco", "preco_balcao", "semestres",
    "trimestre_ingresso", "cep", "rg",
]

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


# ════════════════════════════════════════════════════════════════
#  ACTION GENERATION
# ════════════════════════════════════════════════════════════════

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


_SITUACAO_RANK = {
    "indefinido": 1,
    "inscrito": 2,
    "prova": 3,
    "reprovado": 4,
    "aprovado": 5,
    "aprovado - boleto pago": 6,
    "matriculado": 7,
}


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
      UNIFICAR      - duplicatas por CPF no Bwipo (só aviso: a execução não unifica)
    """
    from services.bwipo_crm import SYNTHETIC_PIPE_VENDAS
    PIPELINES_PERMITIDOS = {SYNTHETIC_PIPE_VENDAS}  # só o Pipeline Principal

    data_corte = _calcular_data_corte()
    hoje = datetime.now(BRT).date()
    dias_semana = ["seg", "ter", "qua", "qui", "sex", "sab", "dom"]
    log.info("Data de corte: %s (hoje=%s, %s)", data_corte, hoje, dias_semana[hoje.weekday()])

    # Bwipo: só a data de corte do dia (D-1/D-2). Backfill histórico inflaria o
    # Criar com todo mundo que ainda não está no Bwipo.
    data_corte_novo = data_corte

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
        from services.bwipo_match import rgm_indexes
        lead_rgm_idx, rgm_to_ganho_lids = rgm_indexes()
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
    n_skip_sit_bwipo = 0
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
        bwipo_sit = row.get("situacao_bwipo")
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
            "situacao_bwipo": bwipo_sit,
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
            "data_inscr_iso": f"{data_inscr}T00:00:00-03:00" if data_inscr and len(data_inscr) == 10 else "",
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
                    _bwipo_s = (bwipo_sit or "").strip()
                    _siaa_s = (siaa_sit or "").strip()

                    if _siaa_s.upper() == "MATRICULADO":
                        # Fallback: inscrito Matriculado no SIAA, lead em Aceite com RGM
                        # preenchido no Bwipo, mas ainda sem linha em mm_matriculados.
                        _lid = _as_lead_id(lead_id)
                        _lead_rgm = (lead_rgm_idx.get(_lid) or "").strip()
                        if lead_status_id == ACEITE_STATUS_ID and _lead_rgm:
                            _ganho_rgm = rgm_to_ganho_lids.get(_lead_rgm.lower(), set())
                            if _ganho_rgm:
                                n_skip_sit_bwipo += 1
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
                                    "situacao_bwipo": bwipo_sit or "",
                                    "match_tipo": "inscrito_aceite_rgm",
                                    "data_matricula": _mat_extra.get("data_matricula") or data_inscr,
                                    "tipo_matricula": _mat_extra.get("tipo_matricula") or "",
                                    "email_ad": _mat_extra.get("email_ad") or "",
                                    "email_pessoal": base.get("email_pessoal") or "",
                                    "telefone": base.get("telefone") or "",
                                })
                                n_matriculado_inscrito_aceite += 1
                        else:
                            n_skip_sit_bwipo += 1
                    elif _bwipo_s.upper() in ("MATRICULADO", "CANCELADO"):
                        n_skip_sit_bwipo += 1
                    elif _bwipo_s.upper() == _siaa_s.upper() and _bwipo_s:
                        n_skip_sit_igual += 1
                    elif _SITUACAO_RANK.get(_bwipo_s.lower(), 0) > _SITUACAO_RANK.get(_siaa_s.lower(), 0):
                        n_skip_regressao += 1
                    else:
                        acoes.append({**base, "acao": "ATUALIZAR", "lead_id": lead_id})
        else:
            # Matriculado sem negócio no Bwipo não ignora a janela: o histórico não
            # está lá e viraria dezenas de milhares; a regra diária é só a data de
            # corte (D-1/D-2).
            _siaa_sit_upper = (siaa_sit or "").strip().upper()
            _is_matriculado_inscrito = _siaa_sit_upper == "MATRICULADO"

            if not is_recente_novo:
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
    log.info("ATUALIZAR skip: Bwipo=Matriculado/Cancelado=%d, Situação igual=%d, Regressão=%d",
             n_skip_sit_bwipo, n_skip_sit_igual, n_skip_regressao)
    log.info("MATRICULADO via CPF (lead ativo + RGM no SIAA): %d", n_matriculado_via_cpf)
    log.info("MATRICULADO inscrito Aceite c/ RGM (sem mm_matriculados): %d",
             n_matriculado_inscrito_aceite)

    # --- UNIFICAR: 1 acao por CPF com negócios duplicados no Bwipo ---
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
    multi_rgm_cpfs_unif = set()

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
            multi_rgm_cpfs_unif.update(r[0] for r in dcur.fetchall())
        dconn.close()
    except Exception:
        pass

    n_before_filter = len(cpfs_unificar)
    cpfs_unificar = {
        cpf: info for cpf, info in cpfs_unificar.items()
        if cpf not in multi_rgm_cpfs_unif
    }
    n_removed = n_before_filter - len(cpfs_unificar)
    log.info("UNIFICAR: %d removidos por multi-RGM (cursos diferentes), %d restantes",
             n_removed, len(cpfs_unificar))

    for info in cpfs_unificar.values():
        acoes.append(info)

    # ── MATRICULADO: matriculados de D-1 cruzados com o Bwipo ──────────────
    # Só >= data_corte (D-1 / D-2 na segunda): uma janela de 7 dias puxaria o
    # backlog de Aceite.
    acoes_lead_ids = {a["lead_id"] for a in acoes if a.get("lead_id")}
    n_mat_d1 = 0
    n_dup_perdido = 0  # duplicatas ativas fechadas por já haver 142 com mesmo RGM
    try:
        dconn_mat = get_conn()
        with dconn_mat.cursor() as dcur_mat:
            dcur_mat.execute("""
                SELECT nome, cpf, rgm, email, fone_cel, curso_limpo,
                       polo_aulas, situacao, data_matricula, tipo_matricula, tipo,
                       email_ad
                FROM mm_matriculados
                WHERE data_matricula::date >= %s::date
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
        log.info("Matriculados (D-1/D-2 desde %s): %d pessoas", data_corte, len(mat_d1))

        if mat_d1:
            from services.bwipo_match import load_d1_indexes
            _ix = load_d1_indexes()
            idx_cpf = _ix["idx_cpf"]
            idx_email = _ix["idx_email"]
            idx_tel = _ix["idx_tel"]
            idx_rgm = _ix["idx_rgm"]
            lid_cpf = _ix["lid_cpf"]
            lead_pipe = _ix["lead_pipe"]
            lead_deleted = _ix["lead_deleted"]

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
                                "situacao_bwipo": "",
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
                            "situacao_bwipo": "",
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
                        "situacao_bwipo": "",
                        "match_tipo": f"d1_{match_by.get(best_lid, 'multi')}",
                        "data_matricula": str(dt_mat or ""),
                        "tipo_matricula": tipo_mat or "",
                        "email_ad": (email_ad or "").strip().lower(),
                        "email_pessoal": (email or "").strip().lower(),
                        "telefone": fone_cel or "",
                    })
                    acoes_lead_ids.add(best_lid)
                    n_mat_d1 += 1
        log.info("MATRICULADO (D-1/D-2) cruzado com o Bwipo: %d", n_mat_d1)
        log.info("Duplicatas ativas fechadas (RGM já em Venda Ganha): %d", n_dup_perdido)
    except Exception as exc:
        log.warning("Erro na geração de MATRICULADO D-1: %s", exc, exc_info=True)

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

    # --- Entradas de teste fora ---
    before = len(acoes)
    acoes = [a for a in acoes if not _nome_teste(a.get("nome", ""))]
    if before - len(acoes):
        log.info("Entradas de teste removidas: %d", before - len(acoes))

    # --- VERIFICAÇÃO API: checar leads NOVO contra o Bwipo real ---
    from services.bwipo_match import verificar_novos
    acoes = verificar_novos(acoes)

    # --- FILTRO FINAL DE PIPELINE: só o Pipeline Principal ---
    acoes = [a for a in acoes if not a.get("lead_pipeline_id") or a.get("lead_pipeline_id") in PIPELINES_PERMITIDOS or a.get("acao") in ("NOVO", "UNIFICAR")]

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
#  EXECUTE ACTIONS
# ════════════════════════════════════════════════════════════════

def executar_acoes(acoes, limit=None, log_callback=None):
    """Grava as ações no Bwipo (CRM comercial). Ver services/bwipo_match.executar_acoes_bwipo."""
    from services.bwipo_match import executar_acoes_bwipo
    return executar_acoes_bwipo(acoes, limit=limit, log_callback=log_callback)


# ════════════════════════════════════════════════════════════════
#  FULL PIPELINE
# ════════════════════════════════════════════════════════════════

def run_pipeline(candidatos_files, matriculados_files, nivel="grad", log_callback=None):
    """
    Full pipeline: merge -> normalize -> db upload -> cruzamento -> match Bwipo.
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

    from services import bwipo_crm as _bwipo_crm
    from services.bwipo_match import match_inscritos, match_matriculados
    # 5. Match Inscritos x Bwipo (CPF + Telefone)
    _log(">>> ETAPA 5: MATCH INSCRITOS x BWIPO (CPF + Telefone)")
    _bwipo_crm.set_index_progress(_log)
    _log("Carregando negócios do Bwipo (a base é grande; uma página lenta é tentada de novo).")
    try:
        inscritos_match = match_inscritos()
    finally:
        _bwipo_crm.set_index_progress(None)
    _log(f"  Total: {inscritos_match['total']} | Match: {inscritos_match['com_match']} | Sem: {inscritos_match['sem_match']} | Lead Fechado: {inscritos_match.get('lead_fechado', 0)}")
    _log(f"  Tipos: {inscritos_match['tipos']}")

    # 6. Match Matriculados x Bwipo (RGM)
    _log(">>> ETAPA 6: MATCH MATRICULADOS x BWIPO (RGM)")
    matriculados_match = match_matriculados()
    _log(f"  Total: {matriculados_match['total']} | Match: {matriculados_match['com_match']} | Sem: {matriculados_match['sem_match']}")

    # 7. Generate actions
    _log(">>> ETAPA 7: GERAR ACOES")
    _dc_info = _data_corte_info()
    _log(f"  Data de corte: {_dc_info['data_corte']} — {_dc_info['regra']}")
    acoes = gerar_acoes(inscritos_match, matriculados_match)

    n_novo = sum(1 for a in acoes if a["acao"] == "NOVO")
    n_atualizar = sum(1 for a in acoes if a["acao"] == "ATUALIZAR")
    n_matriculado = sum(1 for a in acoes if a["acao"] == "MATRICULADO")
    n_mover_perdido = sum(1 for a in acoes if a["acao"] == "MOVER_PERDIDO")
    n_restaurar = sum(1 for a in acoes if a["acao"] == "RESTAURAR")
    n_unificar = sum(1 for a in acoes if a["acao"] == "UNIFICAR")

    elapsed = (datetime.now(BRT) - start).total_seconds()
    _log(f"Pipeline concluido em {elapsed:.0f}s.")
    _log(f"  NOVO={n_novo} | ATUALIZAR={n_atualizar} | MATRICULADO={n_matriculado} "
         f"| MOVER_PERDIDO={n_mover_perdido} | RESTAURAR={n_restaurar} "
         f"| UNIFICAR (só aviso, não executa)={n_unificar} | Total={len(acoes)}")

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
