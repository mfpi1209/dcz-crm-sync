"""Nomes de coluna, detecção de colunas sensíveis, hash dos identificadores e máscara de dados pessoais.

`hash_pii` segue a MESMA normalização de `services/assistente_referencias.py` do painel (testes com os mesmos
vetores): é isso que permite cruzar a planilha com as referências sem expor CPF, telefone ou e-mail.
"""
from __future__ import annotations

import hashlib
import hmac
import re
import unicodedata

_NAO_ALFANUM = re.compile(r"[^a-z0-9]+")


def _sem_acento(t: str) -> str:
    return "".join(c for c in unicodedata.normalize("NFKD", t) if not unicodedata.combining(c))


def nome_coluna(original: str, usados: set[str]) -> str:
    """Nome de coluna seguro para SQL: sem acento, minúsculas, `_`. Vazio vira `coluna_<n>` (n = posição);
    repetido ganha `_2`, `_3`… O nome escolhido entra em `usados`."""
    base = _NAO_ALFANUM.sub("_", _sem_acento(str(original or "")).lower()).strip("_")
    if not base:
        base = f"coluna_{len(usados) + 1}"
    elif base[0].isdigit():
        base = "c_" + base
    nome, n = base, 2
    while nome in usados:
        nome = f"{base}_{n}"
        n += 1
    usados.add(nome)
    return nome


def coluna_sensivel(nome: str) -> str | None:
    """Tipo de dado pessoal pelo nome da coluna: cpf, telefone, email, rg, endereco, nascimento ou None.
    Bairro e cidade não são sensíveis."""
    base = _NAO_ALFANUM.sub("_", _sem_acento(str(nome or "")).lower()).strip("_")
    partes = [p for p in base.split("_") if p]
    junto = "".join(partes)
    if "cpf" in partes:
        return "cpf"
    if "email" in junto or "e_mail" in base:
        return "email"
    if any(p.startswith(("telefone", "fone", "celular", "whats", "phone")) for p in partes):
        return "telefone"
    if "rg" in partes:
        return "rg"
    if any(p in ("endereco", "logradouro", "cep") for p in partes):
        return "endereco"
    if any(p.startswith("nascimento") for p in partes):
        return "nascimento"
    return None


# ── hash dos identificadores (igual ao painel) ─────────────────────────────
def _texto(valor) -> str:
    if valor is None or isinstance(valor, bool):
        return ""
    if isinstance(valor, float) and valor.is_integer():
        valor = int(valor)
    return str(valor).strip()


def _normalizar(tipo: str, valor) -> str:
    t = _texto(valor)
    if tipo == "email":
        return t.lower()
    d = re.sub(r"\D", "", t)
    if not d:
        return ""
    if tipo == "cpf":
        return d.zfill(11)
    if tipo == "telefone":
        if d.startswith("55") and len(d) in (12, 13):
            d = d[2:]
        return d
    raise ValueError(f"tipo de identificador desconhecido: {tipo}")


def hash_pii(tipo: str, valor, chave: bytes) -> str | None:
    n = _normalizar(tipo, valor)
    if not n:
        return None
    return hmac.new(chave, n.encode("utf-8"), "sha256").hexdigest()


def impressao_chave(chave: bytes) -> str:
    """Impressão digital da chave do HMAC, igual à do painel (`chave_versao()`, sufixo `|xxxxxxxx` da versão das
    referências com hash): diz se os dois lados usam a mesma chave sem expor a chave. Vazia = sem chave."""
    return hashlib.sha256(b"ref:" + chave).hexdigest()[:8] if chave else ""


# ── máscara ────────────────────────────────────────────────────────────────
_CPF_FORMATADO = re.compile(r"(?<!\d)(\d{3})\.(\d{3})\.(\d{3})-(\d{2})(?!\d)")
_ONZE_DIGITOS = re.compile(r"(?<!\d)\d{11}(?!\d)")
# Partes com tamanho máximo (64 antes do @, rótulos de até 63): custo linear mesmo em textos enormes sem @
# (com `+` sem limite, uma sequência longa de letras custava tempo quadrático).
_EMAIL = re.compile(r"[A-Za-z0-9._%+\-]{1,64}@[A-Za-z0-9\-]{1,63}(?:\.[A-Za-z0-9\-]{1,63}){1,8}")
_TELEFONE = re.compile(r"(?<![\d.])(?:\+?55[\s-]?)?\(?\d{2}\)?[\s-]?9?\d{4}[\s-]?\d{4}(?!\d)")


def _cpf_valido(d: str) -> bool:
    if len(d) != 11 or d == d[0] * 11:
        return False
    for n in (9, 10):
        soma = sum(int(d[i]) * (n + 1 - i) for i in range(n))
        if (soma * 10 % 11) % 10 != int(d[n]):
            return False
    return True


def _mask_cpf(d: str) -> str:
    d = d.zfill(11)
    return f"***.{d[3:6]}.{d[6:9]}-**"


def _mask_tel(d: str) -> str:
    if d.startswith("55") and len(d) in (12, 13):
        d = d[2:]
    return ("(**) *****-" if len(d) >= 11 else "(**) ****-") + d[-4:]


def _mask_email(e: str) -> str:
    usuario, _, dominio = e.partition("@")
    return f"{usuario[:1]}***@{dominio}"


_TOKEN_COM_ARROBA = re.compile(r"""[^\s;,/<>()\[\]"']*@[^\s;,/<>()\[\]"']*""")


def _mask_token_email(m: re.Match) -> str:
    t = m.group()
    return _mask_email(t) if _EMAIL.fullmatch(t) else "****"


def _mask_texto(t: str) -> str:
    t = _CPF_FORMATADO.sub(lambda m: _mask_cpf("".join(m.groups())), t)
    t = _ONZE_DIGITOS.sub(lambda m: _mask_cpf(m.group()) if _cpf_valido(m.group()) else m.group(), t)
    if "@" in t:
        t = _EMAIL.sub(lambda m: _mask_email(m.group()), t)
    return _TELEFONE.sub(lambda m: _mask_tel(re.sub(r"\D", "", m.group())), t)


def mascarar(valor, tipo: str | None = None):
    """Esconde dado pessoal. Com `tipo` (a coluna é sensível) o valor inteiro é mascarado pelo tipo; sem `tipo`,
    procura CPF, telefone e e-mail dentro de textos e em números de 10 a 11 dígitos. Outros valores passam."""
    if valor is None or isinstance(valor, bool):
        return valor
    if isinstance(valor, float) and valor.is_integer():
        valor = int(valor)
    if isinstance(valor, (int, float)):
        d = str(abs(valor)) if isinstance(valor, int) else ""
        if tipo == "cpf" and d:
            return _mask_cpf(d)
        if tipo == "telefone" and d:
            return _mask_tel(d)
        if tipo is not None:
            return "****"
        if len(d) == 11 and _cpf_valido(d):
            return _mask_cpf(d)
        if len(d) in (10, 11) or (len(d) in (12, 13) and d.startswith("55")):
            return _mask_tel(d)
        return valor
    if not isinstance(valor, str):
        return valor
    if not valor.strip():
        return valor
    if tipo == "cpf":
        d = re.sub(r"\D", "", valor)
        return _mask_cpf(d) if d else "****"
    if tipo == "telefone":
        d = re.sub(r"\D", "", valor)
        return _mask_tel(d) if d else "****"
    if tipo == "email":
        # a célula pode ter vários endereços ("a@x.com; b@y.com"): cada pedaço com @ é mascarado; o que não for
        # um e-mail reconhecível (sem domínio, com acento, "mailto:…") some inteiro
        return _TOKEN_COM_ARROBA.sub(_mask_token_email, valor) if "@" in valor else "****"
    if tipo is not None:
        return "****"
    return _mask_texto(valor)
