"""Camada central de proteção de dados (LGPD) de todas as ferramentas do MCP.

Aplicada a TUDO o que sai do servidor: resultados (inclusive objetos aninhados e textos livres),
mensagens de erro, parâmetros guardados na auditoria e logs. O painel já faz uma primeira camada
(tira CPF/telefone/e-mail e segredos); esta é a segunda, configurável, e vale mesmo que o painel mude.

Categorias e regra fixa (o administrador não passa do teto):
- segredo (senha, token, chave, cookie, credencial): **sempre removido**;
- documento (CPF, RG, CNH...): no máximo **mascarado** (CPF ***.456.789-**);
- bancario (banco, agência, conta, PIX, cartão): no máximo **mascarado**;
- sensivel (saúde, deficiência, religião, origem racial, biometria...): **bloqueado** por padrão;
- nome, telefone, email, rgm, academico, financeiro: conforme a política.
Contato completo (telefone, e-mail) só quando a ferramenta precisa (`precisa_contato`) **e** a
política libera; nas demais ferramentas sai mascarado (minimização).

Política: regras em `mcp_privacy_rules` por alvo, da mais específica para a mais geral:
`cliente:<id>` > `plataforma:<p>` > `recurso:<r>` > `global` > padrão do código.
Mascarar não é conformidade integral com a LGPD: base legal, finalidade e retenção continuam
sendo decisões da organização (ver docs/mcp-externo/README.md).
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

MODOS = ("completo", "mascarado", "bloqueado")
_ORDEM = {"completo": 0, "mascarado": 1, "bloqueado": 2}
CATEGORIAS = {
    "nome": "Nome de pessoas",
    "telefone": "Telefone",
    "email": "E-mail",
    "documento": "CPF, RG e documentos",
    "rgm": "RGM",
    "academico": "Notas e histórico acadêmico",
    "financeiro": "Valores financeiros",
    "bancario": "Dados bancários e cartão",
    "sensivel": "Dados sensíveis (saúde, religião, origem racial...)",
}
PADRAO = {"nome": "completo", "telefone": "mascarado", "email": "mascarado", "documento": "mascarado",
          "rgm": "completo", "academico": "completo", "financeiro": "completo", "bancario": "mascarado",
          "sensivel": "bloqueado"}
TETO = {"documento": "mascarado", "bancario": "mascarado"}  # nunca "completo"

# Ordem importa: a primeira categoria que casar com o nome do campo vence.
_CHAVES: list[tuple[str, re.Pattern]] = [
    ("segredo", re.compile(r"(senha|password|passwd|pw_hash|token|secret|segredo|api[_-]?key|authorization|"
                           r"cookie|credencial|credential|client_secret|refresh|assinatura|signature|chave_privada)", re.I)),
    ("sensivel", re.compile(r"(saude|saúde|doenca|doença|deficien|\bcid\b|religi|\braca\b|raça|etnia|orientacao|"
                            r"orientação|biometr|genetic|genétic|sindica|filiacao_politica|laudo|gestante|hiv)", re.I)),
    ("bancario", re.compile(r"(^banco$|banco_|agencia|agência|conta_corrente|conta_bancaria|numero_conta|^pix$|_pix$|"
                            r"cartao|cartão|card_number|iban|chave_pix)", re.I)),
    ("documento", re.compile(r"((^|_)cpf|^rg$|^rg_|_rg$|rg_doc|documento|passaporte|(^|_)cnh(_|$)|titulo_eleitor|"
                             r"(^|_)nis(_|$)|(^|_)pis(_|$))", re.I)),
    ("telefone", re.compile(r"(telefone|fone|phone|celular|whats)", re.I)),
    ("email", re.compile(r"(e-?mail)", re.I)),
    ("rgm", re.compile(r"^rgm(s)?$|_rgm$|^rgm_", re.I)),
    ("academico", re.compile(r"(\bnota|frequencia|frequência|boletim|historico_escolar|media_final|disciplina_nota)", re.I)),
    ("financeiro", re.compile(r"(valor|repasse|mensalidade|divida|dívida|debito|débito|saldo|ticket|inadimpl)", re.I)),
    ("nome", re.compile(r"^(nome|name|aluno|aluno_nome|nome_aluno|nome_completo|solicitante|contato_nome|"
                        r"student_name|full_name)$", re.I)),
]
# Identificadores técnicos: o texto deles não passa pela varredura de telefone (evita mascarar ids).
_ID = re.compile(r"(^id$|_id$|^id_|numero|number|protocolo|^rgm|^posicao$|^pagina$|^total$|^versao$|^doc_id$)", re.I)

_RX_SEGREDO_TXT = [
    re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}"),
    re.compile(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}"),
    re.compile(r"\b(?:sk|pk|rk)-[A-Za-z0-9_-]{10,}"),
    re.compile(r"\bmcp(?:at|rt|n8n)_[A-Za-z0-9_-]{10,}"),
    re.compile(r"(?i)\b(?:postgres(?:ql)?|redis|mysql|mongodb)://[^\s\"']+"),
    re.compile(r"(?i)((?:api[_-]?key|token|secret|senha|password|authorization)[\"']?\s*[:=]\s*[\"']?)[^\s\"',}]{4,}"),
]
_RX_CPF = re.compile(r"(?<![\d*])(\d{3})\.?(\d{3})\.?(\d{3})-?(\d{2})(?![\d*])")
_RX_CPF_FORMATADO = re.compile(r"(?<![\d*])(\d{3})\.(\d{3})\.(\d{3})-(\d{2})(?![\d*])")
_RX_DOC_MASCARADO = re.compile(r"^\*\*\*\.\d{3}\.\d{3}-\*\*$")
_RX_EMAIL = re.compile(r"\b([A-Za-z0-9._%+-])[A-Za-z0-9._%+-]*@([A-Za-z0-9-])[A-Za-z0-9.-]*\.([A-Za-z]{2,})\b")
_RX_FONE = re.compile(r"(?<![\d*])(?:\+?55[\s.-]?)?\(?\d{2}\)?[\s.-]?9?\d{4}[\s.-]?(\d{4})(?![\d*])")
_RX_CARTAO = re.compile(r"(?<!\d)(?:\d[ -]?){12,18}(\d{4})(?!\d)")


@dataclass
class Politica:
    """Modos efetivos por categoria para uma chamada (cliente/plataforma/recurso já resolvidos)."""
    modos: dict[str, str] = field(default_factory=lambda: dict(PADRAO))
    precisa_contato: bool = False

    def modo(self, categoria: str) -> str:
        if categoria == "segredo":
            return "bloqueado"
        m = self.modos.get(categoria) or PADRAO.get(categoria, "bloqueado")
        if m not in _ORDEM:
            m = "bloqueado"
        teto = TETO.get(categoria)
        if teto and _ORDEM[m] < _ORDEM[teto]:
            m = teto
        if categoria in ("telefone", "email") and m == "completo" and not self.precisa_contato:
            m = "mascarado"  # minimização: contato completo só onde a ferramenta precisa
        return m


def resolver(regras: dict[str, dict[str, str]], *, cliente: str | None, plataforma: str | None,
             recurso: str | None, precisa_contato: bool = False) -> Politica:
    """`regras` = {alvo: {categoria: modo}}. Mais específica vence; o teto vale sempre."""
    modos = dict(PADRAO)
    for alvo in ("global", f"recurso:{recurso}" if recurso else None, f"plataforma:{plataforma}" if plataforma else None,
                 f"cliente:{cliente}" if cliente else None):
        if alvo and alvo in regras:
            for cat, m in regras[alvo].items():
                if cat in CATEGORIAS and m in _ORDEM:
                    modos[cat] = m
    return Politica(modos=modos, precisa_contato=precisa_contato)


def categoria_da_chave(chave: str) -> str | None:
    for cat, rx in _CHAVES:
        if rx.search(chave or ""):
            return cat
    return None


# ── máscaras ─────────────────────────────────────────────────────────────
def mascarar_cpf_txt(d: str) -> str:
    d = re.sub(r"\D", "", d)
    return f"***.{d[3:6]}.{d[6:9]}-**" if len(d) == 11 else "***"


def mascarar(categoria: str, valor: Any) -> Any:
    if valor is None or valor == "" or isinstance(valor, bool):
        return valor
    if isinstance(valor, (dict, list)):
        return "[oculto]"
    s = str(valor)
    if categoria == "documento":
        if _RX_DOC_MASCARADO.match(s):
            return s
        d = re.sub(r"\D", "", s)
        return mascarar_cpf_txt(d) if len(d) == 11 else ("*" * max(0, len(s) - 2) + s[-2:] if len(s) > 2 else "**")
    if categoria == "telefone":
        d = re.sub(r"\D", "", s)
        return f"(**) *****-{d[-4:]}" if len(d) >= 8 else "****"
    if categoria == "email":
        m = re.match(r"([^@]+)@([^.]+)\.(.+)", s)
        return f"{m.group(1)[:1]}***@{m.group(2)[:1]}***.{m.group(3)}" if m else "***@***"
    if categoria == "nome":
        partes = s.split()
        return " ".join([partes[0]] + [p[:1] + "." for p in partes[1:]]) if partes else s
    if categoria == "rgm":
        return "****" + s[-4:] if len(s) > 4 else "****"
    if categoria == "bancario":
        d = re.sub(r"\D", "", s)
        return "****" + d[-4:] if len(d) >= 4 else "****"
    return "***"


def _sem_segredos(s: str) -> str:
    for rx in _RX_SEGREDO_TXT:
        s = rx.sub(lambda m: (m.group(1) if m.lastindex else "") + "[REMOVIDO]", s)
    return s


def limpar_texto(texto: str, pol: Politica, *, pular: str | None = None, tecnico: bool = False) -> str:
    """Varredura de texto livre: segredos sempre saem; CPF, e-mail, telefone e cartão conforme a política.

    `pular`: a categoria do próprio campo, já liberada (um telefone liberado não é mascarado como "CPF").
    `tecnico`: campo de identificador (id, número, protocolo): só segredos, e-mail e CPF formatado, para
    não confundir um número de negócio com telefone.
    """
    s = _sem_segredos(texto)
    m_doc = pol.modo("documento")
    if pular != "documento":
        rx_cpf = _RX_CPF_FORMATADO if tecnico or pular == "telefone" else _RX_CPF
        s = rx_cpf.sub(lambda m: "[oculto]" if m_doc == "bloqueado" else f"***.{m.group(2)}.{m.group(3)}-**", s)
    m_mail = pol.modo("email")
    if m_mail != "completo" and pular != "email":
        s = _RX_EMAIL.sub(lambda m: "[oculto]" if m_mail == "bloqueado" else f"{m.group(1)}***@{m.group(2)}***.{m.group(3)}", s)
    if tecnico:
        return s
    m_ban = pol.modo("bancario")
    if pular != "bancario":
        s = _RX_CARTAO.sub(lambda m: "[oculto]" if m_ban == "bloqueado" else "****" + m.group(1), s)
    m_tel = pol.modo("telefone")
    if m_tel != "completo" and pular != "telefone":
        s = _RX_FONE.sub(lambda m: "[oculto]" if m_tel == "bloqueado" else f"(**) *****-{m.group(1)}", s)
    return s


def aplicar(obj: Any, pol: Politica, *, _chave: str = "", _prof: int = 0) -> Any:
    """Aplica a política em qualquer estrutura (dict, lista, texto). Nunca devolve segredo."""
    if _prof > 30:
        return "[estrutura profunda demais]"
    if isinstance(obj, dict):
        out = {}
        for k, v in obj.items():
            ks = str(k)
            cat = categoria_da_chave(ks)
            if cat == "segredo":
                continue
            if cat:
                m = pol.modo(cat)
                if m == "bloqueado":
                    continue
                if m == "mascarado":
                    if isinstance(v, (dict, list)):
                        out[ks] = aplicar(v, pol, _chave=ks, _prof=_prof + 1)
                    else:
                        out[ks] = mascarar(cat, v)
                    continue
                if isinstance(v, str):
                    # categoria liberada: a varredura das OUTRAS categorias continua (um "nome" pode trazer CPF)
                    out[ks] = limpar_texto(v, pol, pular=cat, tecnico=bool(_ID.search(ks)))
                    continue
            out[ks] = aplicar(v, pol, _chave=ks, _prof=_prof + 1)
        return out
    if isinstance(obj, (list, tuple)):
        cat = categoria_da_chave(_chave)
        if cat and cat != "segredo" and pol.modo(cat) == "mascarado":
            return [mascarar(cat, v) if not isinstance(v, (dict, list)) else aplicar(v, pol, _prof=_prof + 1) for v in obj]
        return [aplicar(v, pol, _chave=_chave, _prof=_prof + 1) for v in obj]
    if isinstance(obj, str):
        return limpar_texto(obj, pol, tecnico=bool(_ID.search(_chave or "")))
    return obj


RESTRITA = Politica(modos={c: ("bloqueado" if c in ("sensivel",) else "mascarado") for c in CATEGORIAS})


def sanitizar_parametros(args: Any, limite: int = 2000) -> Any:
    """Parâmetros para a auditoria: política mais restrita (tudo pessoal mascarado) e tamanho limitado."""
    limpo = aplicar(args, RESTRITA)
    texto = repr(limpo)
    if len(texto) > limite:
        return {"_resumo": texto[:limite] + "…"}
    return limpo


def limpar_erro(msg: Any, pol: Politica | None = None) -> str:
    return limpar_texto(str(msg or ""), pol or RESTRITA)[:1000]
