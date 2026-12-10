"""Normalização de valores brasileiros, datas e textos. Nulo continua nulo."""
from __future__ import annotations

import re
import unicodedata
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

_EXCEL_EPOCH = date(1899, 12, 30)


def sem_acento(s) -> str:
    s = unicodedata.normalize("NFKD", str(s or ""))
    return "".join(c for c in s if not unicodedata.combining(c))


def chave_texto(s) -> str:
    """Comparação de textos: sem acento, maiúsculo, espaços colapsados."""
    return re.sub(r"\s+", " ", sem_acento(s).upper()).strip()


def texto(v) -> str | None:
    if v is None:
        return None
    s = re.sub(r"\s+", " ", str(v)).strip()
    return s or None


def so_digitos(v) -> str:
    if v is None:
        return ""
    if isinstance(v, float) and v.is_integer():
        v = int(v)
    return re.sub(r"\D", "", str(v))


def valor_centavos(v) -> int | None:
    """'1.234,56', 'R$ 352,45', 352.45, '352.45' → centavos. Vazio → None (não zero)."""
    if v is None:
        return None
    if isinstance(v, bool):
        raise ValueError("valor booleano")
    if isinstance(v, (int, float, Decimal)):
        d = Decimal(str(v))
    else:
        s = str(v).strip().replace("R$", "").replace(" ", "").replace(" ", "")
        if not s or s in {"-", "--"}:
            return None
        neg = s.startswith("-") or (s.startswith("(") and s.endswith(")"))
        s = s.strip("()-")
        if "," in s:
            s = s.replace(".", "").replace(",", ".")
        elif s.count(".") > 1 or re.fullmatch(r"\d{1,3}(\.\d{3})+", s):
            s = s.replace(".", "")
        try:
            d = Decimal(s)
        except InvalidOperation as e:
            raise ValueError(f"valor inválido: {v!r}") from e
        if neg:
            d = -d
    return int((d * 100).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def data_br(v) -> date | None:
    """Data financeira sem deslocamento de fuso.

    Serial do Excel vem às vezes como 46265.875 (meia-noite UTC exibida em BRT,
    21h do dia anterior). Arredonda para o dia mais próximo: 46265.875 → 46266.
    """
    if v is None or v == "":
        return None
    if isinstance(v, datetime):
        if v.hour >= 21:  # mesmo efeito do serial .875
            return (v + timedelta(hours=3)).date()
        return v.date()
    if isinstance(v, date):
        return v
    if isinstance(v, (int, float, Decimal)):
        dias = int(Decimal(str(v)).quantize(Decimal("1"), rounding=ROUND_HALF_UP))
        return _EXCEL_EPOCH + timedelta(days=dias)
    s = str(v).strip()
    if not s:
        return None
    for fmt in ("%d/%m/%Y", "%Y-%m-%d", "%d/%m/%y", "%d-%m-%Y", "%d/%m/%Y %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(s[:19], fmt).date()
        except ValueError:
            continue
    if re.fullmatch(r"\d+(\.\d+)?", s):
        return data_br(Decimal(s))
    raise ValueError(f"data inválida: {v!r}")


def mes(d: date | None) -> date | None:
    return d.replace(day=1) if d else None


def mes_str(s: str | None) -> date | None:
    """'2026-09' ou '09/2026' → date(2026, 9, 1)."""
    if not s:
        return None
    s = str(s).strip()
    m = re.fullmatch(r"(\d{4})-(\d{1,2})(-\d{1,2})?", s) or None
    if m:
        return date(int(m.group(1)), int(m.group(2)), 1)
    m = re.fullmatch(r"(\d{1,2})/(\d{4})", s)
    if m:
        return date(int(m.group(2)), int(m.group(1)), 1)
    raise ValueError(f"mês inválido: {s!r}")


def soma_meses(d: date, n: int) -> date:
    t = d.year * 12 + (d.month - 1) + n
    return date(t // 12, t % 12 + 1, 1)


def rotulo_ciclo(nome: str | None) -> str:
    """Nome do ciclo num formato só: '26.1', '2026.1', '26/1', '2026-1' → '2026/1'. Outro formato fica como veio."""
    t = (nome or "").strip()
    m = re.fullmatch(r"(\d{2}|\d{4})\s*[./-]\s*([12])", t)
    if not m:
        return t
    ano = m.group(1) if len(m.group(1)) == 4 else f"20{m.group(1)}"
    return f"{ano}/{m.group(2)}"


def meses_entre(m0: date, m1: date) -> int:
    return (m1.year - m0.year) * 12 + (m1.month - m0.month)


def mascara_cpf(cpf) -> str | None:
    d = so_digitos(cpf)
    if len(d) != 11:
        return None
    return f"***.{d[3:6]}.{d[6:9]}-**"


def centavos_str(c: int | None) -> str | None:
    if c is None:
        return None
    return f"{Decimal(c) / 100:.2f}"
