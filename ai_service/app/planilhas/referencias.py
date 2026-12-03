"""Referências do painel no worker: catálogo, acesso por escopo, download com cache em disco e filtro por dono.

As referências (alunos, vendas, Bwipo) vêm do painel em CSV gzip, sem CPF/telefone/e-mail em claro (só hashes).
O worker guarda uma cópia local por versão e a entrega ao DuckDB como `TabelaFonte(formato="csv_gz")`.

- Acesso: "total" no recurso da referência vê tudo; "equipe"/"proprio" só as linhas do dono (coluna de dono);
  "bloqueado" não vê. Referências sem coluna de dono (acadêmicas e de envios) exigem "total".
- Filtro: montado AQUI como SQL confiável; os ids são validados (`[A-Za-z0-9_:\\-.]`, até 100 caracteres) e
  entram como literais entre aspas simples. Id fora do padrão recusa a consulta; nada é interpolado cru.
- Cache: a versão é consultada no máximo a cada 60 s por referência; arquivo gravado de forma atômica; acima de
  `ref_cache_mb` os mais antigos saem (a versão corrente de cada referência fica). Um lock por referência evita
  dois downloads iguais no mesmo processo. Painel fora do ar: usa a cópia local, se houver.
"""
from __future__ import annotations

import asyncio
import csv
import gzip
import hashlib
import io
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .. import painel, perm
from ..config import get_config
from . import normalizar as nz
from .consulta import ErroConsulta, TabelaFonte

log = logging.getLogger("ai.planilhas.refs")

REVERIFICAR_S = 60
_ID_OK = re.compile(r"[A-Za-z0-9_:\-.]{1,100}")   # sempre com fullmatch ("$" aceitaria um \n no fim)


@dataclass(frozen=True)
class Coluna:
    nome: str
    tipo: str          # tipo SQL na carga (identificadores sempre VARCHAR, como na planilha)
    descricao: str


@dataclass(frozen=True)
class RefDef:
    nome: str
    recurso: str
    total_obrigatorio: bool
    coluna_dono: str | None
    descricao: str
    colunas: tuple[Coluna, ...] = ()

    @property
    def tem_hash(self) -> bool:
        return any(c.nome.endswith("_hash") for c in self.colunas)


def _c(nome: str, tipo: str, descricao: str) -> Coluna:
    return Coluna(nome, tipo, descricao)


_HASH = "HMAC em hex (igual ao `_hash` da planilha)"
_CPF = _c("cpf_hash", "VARCHAR", f"CPF como {_HASH}")
_EMAIL = _c("email_hash", "VARCHAR", f"e-mail como {_HASH}")
_TEL_UM = ("telefone como {h}: só o 1º telefone não vazio ({ordem}); na planilha cada coluna de telefone tem o "
           "próprio `_hash`, então compare com cada uma")
_ENVIO = (
    _c("envio_id", "VARCHAR", "id do envio (liga com ref_envios.envio_id)"),
    _c("nivel", "VARCHAR", "nível do envio (vazio = graduação)"),
    _c("enviado_em", "TIMESTAMP", "data e hora do envio (Brasília)"),
    _c("rgm", "VARCHAR", "RGM do aluno (texto, 8 dígitos)"),
    _c("nome", "VARCHAR", "nome do aluno (números longos e e-mails mascarados)"),
    _c("situacao", "VARCHAR", "situação no relatório"),
    _c("polo", "VARCHAR", "polo"),
    _c("curso", "VARCHAR", "curso"),
    _c("ciclo", "VARCHAR", "ciclo"),
    _CPF,
    _c("telefone_hash", "VARCHAR", _TEL_UM.format(h=_HASH, ordem="celular, residencial ou comercial")),
    _EMAIL,
)
_EXTRAS = " Pode ter mais colunas do relatório (variam por envio; veja `colunas` depois do primeiro uso)."


def _acad(nome: str, descricao: str, recurso: str = "academico", colunas: tuple[Coluna, ...] = _ENVIO) -> RefDef:
    return RefDef(nome, recurso, True, None, descricao, colunas)


CATALOGO: dict[str, RefDef] = {r.nome: r for r in (
    _acad("ref_envios", "Relatórios enviados ao painel (um por tipo, nível e envio).", colunas=(
        _c("envio_id", "VARCHAR", "id do envio"),
        _c("tipo", "VARCHAR", "tipo do relatório (matriculados, inadimplentes, acesso_ava, …)"),
        _c("nivel", "VARCHAR", "nível (vazio = graduação)"),
        _c("arquivo", "VARCHAR", "nome do arquivo enviado"),
        _c("linhas", "BIGINT", "linhas do arquivo"),
        _c("enviado_em", "TIMESTAMP", "data e hora do envio (Brasília)"))),
    _acad("ref_envio_matriculados", "Último envio de Matriculados de cada nível (alunos matriculados)." + _EXTRAS),
    _acad("ref_envio_inadimplentes", "Último envio de Inadimplentes de cada nível." + _EXTRAS, "financeiro"),
    _acad("ref_envio_acesso_ava", "Último envio de Acesso ao AVA de cada nível." + _EXTRAS),
    _acad("ref_envio_sem_rematricula", "Último envio de Sem rematrícula de cada nível." + _EXTRAS),
    _acad("ref_envio_concluintes", "Último envio de Concluintes de cada nível." + _EXTRAS),
    _acad("ref_envio_lista_alunos", "Último envio da Lista de alunos de cada nível." + _EXTRAS),
    _acad("ref_disparador_matriculados", "Matriculados do Disparador (último upload).", colunas=(
        _c("rgm", "VARCHAR", "RGM do aluno (texto)"),
        _c("nome", "VARCHAR", "nome do aluno (números longos e e-mails mascarados)"),
        _c("situacao", "VARCHAR", "situação da matrícula"),
        _c("polo", "VARCHAR", "polo"),
        _c("curso", "VARCHAR", "curso"),
        _CPF,
        _c("telefone_hash", "VARCHAR", _TEL_UM.format(
            h=_HASH, ordem="celular, residencial, comercial ou telefone")),
        _EMAIL,
        _c("enviado_em", "TIMESTAMP", "data e hora do upload (Brasília)"),
        _c("ciclo", "VARCHAR", "ciclo"),
        _c("tipo_matricula", "VARCHAR", "tipo de matrícula"),
        _c("data_matricula", "VARCHAR", "data da matrícula como veio no arquivo (texto; às vezes serial do Excel)"),
        _c("serie", "VARCHAR", "série"),
        _c("instituicao", "VARCHAR", "instituição"),
        _c("negocio", "VARCHAR", "negócio"))),
    RefDef("ref_vendas", "vendas", False, "dono_key",
           "Vendas (matrículas SIAA) com o dono de cada venda; `dono_key` é o id do consultor no Kommo; "
           "vendas cujo dono no Bwipo não tem cadastro no Kommo só aparecem para quem tem acesso total.", (
               _c("rgm", "VARCHAR", "RGM (texto)"),
               _c("nome", "VARCHAR", "nome do aluno"),
               _c("situacao", "VARCHAR", "situação no último relatório (sumido = TRANSFERIDO)"),
               _c("data_matricula", "DATE", "data da matrícula"),
               _c("polo", "VARCHAR", "polo"),
               _c("nivel", "VARCHAR", "nível"),
               _c("ciclo", "VARCHAR", "ciclo"),
               _c("tipo_matricula", "VARCHAR", "tipo de matrícula"),
               _c("dono_key", "VARCHAR", "id do consultor no Kommo (ou `bw:<nome>`)"),
               _c("dono_nome", "VARCHAR", "nome do consultor dono da venda"),
               _c("fonte", "VARCHAR", "de onde veio o dono: manual, bwipo, kommo ou sem_dono"))),
    RefDef("ref_bwipo_negocios", "crm_leitura", False, "dono_bwipo_id",
           "Negócios do Pipeline Principal do Bwipo (telefone só como hash).", (
               _c("numero", "VARCHAR", "número do card"),
               _c("titulo", "VARCHAR", "título (números longos e e-mails mascarados)"),
               _c("etapa", "VARCHAR", "etapa"),
               _c("ganho", "BOOLEAN", "true se a etapa é de ganho"),
               _c("dono_bwipo_id", "VARCHAR", "id do dono no Bwipo"),
               _c("dono_nome", "VARCHAR", "nome do dono"),
               _c("rgm", "VARCHAR", "RGM do card (texto)"),
               _c("telefone_hash", "VARCHAR", f"telefone do card como {_HASH}"),
               _c("criado_em", "TIMESTAMP", "criação (Brasília)"),
               _c("atualizado_em", "TIMESTAMP", "última atualização (Brasília)"))),
    RefDef("ref_bwipo_contatos", "crm_leitura", False, "responsavel_bwipo_id",
           "Contatos do Bwipo (CPF, telefone e e-mail só como hash).", (
               _c("numero", "VARCHAR", "número do contato"),
               _c("nome", "VARCHAR", "nome (números longos e e-mails mascarados)"),
               _c("responsavel_bwipo_id", "VARCHAR", "id do responsável no Bwipo"),
               _c("responsavel_nome", "VARCHAR", "nome do responsável"),
               _c("rgm", "VARCHAR", "RGM (texto)"),
               _CPF,
               _c("telefone_hash", "VARCHAR", f"telefone do contato como {_HASH}"),
               _EMAIL,
               _c("criado_em", "TIMESTAMP", "criação (Brasília)"))),
)}

# Colunas de `dono` que guardam o id do Kommo (texto) em vez do id do Bwipo.
_DONO_KOMMO = {"ref_vendas"}

_checado: dict[str, float] = {}
_locks: dict[str, asyncio.Lock] = {}


def reset_estado() -> None:
    _checado.clear()
    _locks.clear()


# ── filtro seguro ─────────────────────────────────────────────────────────
def literal_ids(ids) -> str:
    """`('a','b')` com cada id validado. Qualquer id fora do padrão recusa (nunca vira SQL)."""
    limpos = []
    for i in ids:
        s = str(i)
        if not _ID_OK.fullmatch(s):
            raise ErroConsulta("Há um identificador de equipe inválido no seu escopo; a consulta foi recusada.")
        limpos.append("'" + s + "'")
    return "(" + ",".join(limpos) + ")"


def _filtro(ref: RefDef, esc: perm.Escopo) -> str | None:
    if esc.nivel == "total":
        return None
    ids = [str(k) for k in esc.kommo_uids] if ref.nome in _DONO_KOMMO else [str(b) for b in esc.bwipo_ids]
    if not ids:
        return "FALSE"
    return f"{ref.coluna_dono} IN {literal_ids(sorted(set(ids)))}"


# ── acesso ────────────────────────────────────────────────────────────────
async def _acesso(u, ref: RefDef) -> tuple[perm.Escopo, str | None]:
    esc = await perm.escopo(u, ref.recurso)
    rotulo = perm.RECURSOS[ref.recurso]["rotulo"]
    if esc.nivel == "bloqueado":
        return esc, f"Sem acesso a {rotulo}."
    if (ref.total_obrigatorio or not ref.coluna_dono) and esc.nivel != "total":
        return esc, f"Exige acesso total a {rotulo}."
    return esc, None


# ── cache em disco ────────────────────────────────────────────────────────
def _dir() -> Path:
    d = Path(get_config().planilhas_dir) / "refs"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _meta_path(nome: str) -> Path:
    return _dir() / f"{nome}.meta.json"


def _ler_meta(nome: str) -> dict | None:
    try:
        meta = json.loads(_meta_path(nome).read_text(encoding="utf-8"))
        if (_dir() / meta["arquivo"]).exists():
            return meta
    except (OSError, ValueError, KeyError):
        pass
    return None


def _nome_arquivo(nome: str, versao: str) -> str:
    seguro = re.sub(r"[^A-Za-z0-9_.-]", "_", versao)[:40]
    return f"{nome}-{seguro}-{hashlib.sha1(versao.encode('utf-8')).hexdigest()[:8]}.csv.gz"


def _cabecalho(conteudo: bytes) -> list[str]:
    try:
        with gzip.open(io.BytesIO(conteudo), "rt", encoding="utf-8", newline="") as f:
            return next(csv.reader(f), [])
    except (OSError, EOFError):
        return []


def _gravar(nome: str, versao: str, linhas: int, conteudo: bytes) -> dict:
    d = _dir()
    arquivo = _nome_arquivo(nome, versao)
    pid = os.getpid()
    tmp = d / f".{arquivo}.{pid}.tmp"
    tmp.write_bytes(conteudo)
    os.replace(tmp, d / arquivo)
    meta = {"versao": versao, "arquivo": arquivo, "linhas": linhas, "colunas": _cabecalho(conteudo),
            "atualizado_em": datetime.now(timezone.utc).isoformat()}
    tmp_m = d / f".{nome}.meta.{pid}.tmp"
    tmp_m.write_text(json.dumps(meta), encoding="utf-8")
    os.replace(tmp_m, _meta_path(nome))
    _limpar(protegidos={arquivo})
    return meta


def _limpar(protegidos: set[str]) -> None:
    """Acima de `ref_cache_mb`, apaga os arquivos mais antigos; a versão corrente de cada referência fica."""
    d = _dir()
    for nome in CATALOGO:
        try:
            protegidos.add(json.loads(_meta_path(nome).read_text(encoding="utf-8"))["arquivo"])
        except (OSError, ValueError, KeyError):
            pass
    limite = get_config().ref_cache_mb * 1024 * 1024
    arquivos = []
    for f in d.glob("*.csv.gz"):
        try:
            st = f.stat()
            arquivos.append((st.st_mtime, st.st_size, f))
        except OSError:
            pass
    total = sum(a[1] for a in arquivos)
    for _, tam, f in sorted(arquivos):
        if total <= limite:
            break
        if f.name in protegidos:
            continue
        try:
            f.unlink()
            total -= tam
        except OSError:
            pass


async def _garantir(u, nome: str) -> dict:
    lock = _locks.setdefault(nome, asyncio.Lock())
    async with lock:
        meta = await asyncio.to_thread(_ler_meta, nome)
        agora = time.monotonic()
        if meta and agora - _checado.get(nome, float("-inf")) < REVERIFICAR_S:
            return meta
        try:
            res = await painel.referencia(u.id, nome, meta["versao"] if meta else None)
        except Exception as e:  # noqa: BLE001
            if meta:
                log.warning("painel indisponível para %s (%s); usando a cópia local", nome, type(e).__name__)
                _checado[nome] = time.monotonic()
                return meta
            log.warning("referência %s indisponível: %s", nome, e)
            raise ErroConsulta(f"A referência {nome} não está disponível agora.") from e
        _checado[nome] = time.monotonic()
        if res is None:
            if meta:
                return meta
            raise ErroConsulta(f"A referência {nome} não está disponível agora.")
        versao, linhas, conteudo = res
        return await asyncio.to_thread(_gravar, nome, versao, linhas, conteudo)


# ── API ───────────────────────────────────────────────────────────────────
def _colunas(ref: RefDef, meta: dict | None) -> tuple[list[str], list[str]]:
    """(colunas descritas "nome TIPO — descrição", colunas a mais do arquivo baixado). Sem cópia local, as
    declaradas no catálogo; com cópia, as do arquivo (as não declaradas têm o tipo detectado na carga)."""
    declaradas = [f"{c.nome} {c.tipo} — {c.descricao}" for c in ref.colunas]
    if not meta:
        return declaradas, []
    conhecidas = {c.nome for c in ref.colunas}
    return declaradas, [c for c in meta.get("colunas") or [] if c not in conhecidas]


def tipos(ref: RefDef) -> dict[str, str]:
    return {c.nome: c.tipo for c in ref.colunas}


AVISO_HASH = ("chave de hash diferente do painel: as colunas *_hash desta referência não casam com as da planilha "
              "(não use; cruze por rgm)")


def hash_ok(ref: RefDef, meta: dict | None) -> bool | None:
    """A chave do HMAC é a mesma do painel? O painel põe a impressão da chave no fim da versão (`…|xxxxxxxx`).
    Sem colunas de hash: True. Chave vazia aqui: False. Sem cópia local ainda: None (não dá para saber)."""
    if not ref.tem_hash:
        return True
    atual = nz.impressao_chave(get_config().ref_hash_key)
    if not atual:
        return False
    if not meta:
        return None
    return str(meta.get("versao") or "").rsplit("|", 1)[-1] == atual


async def disponiveis(u) -> list[dict]:
    """Referências com acesso, colunas (do catálogo, mais as extras do arquivo já baixado) e, quando já baixadas,
    linhas e atualização. Não baixa nada."""
    out = []
    for ref in CATALOGO.values():
        _, motivo = await _acesso(u, ref)
        meta = await asyncio.to_thread(_ler_meta, ref.nome)
        colunas, extras = _colunas(ref, meta)
        out.append({
            "nome": ref.nome, "descricao": ref.descricao,
            "colunas": colunas, "colunas_extras": extras,
            "linhas": meta["linhas"] if meta else None,
            "atualizado_em": meta["atualizado_em"] if meta else None,
            "acesso": motivo is None, "motivo": motivo,
            "hash": AVISO_HASH if hash_ok(ref, meta) is False else None,
        })
    return out


async def montar(u, nomes: set[str]) -> dict[str, TabelaFonte]:
    """Tabelas prontas para o DuckDB, já com o filtro de escopo. Recusa referência desconhecida ou sem acesso."""
    plano: list[tuple[RefDef, str | None]] = []
    for nome in sorted(nomes):
        ref = CATALOGO.get(nome)
        if ref is None:
            raise ErroConsulta(f"A referência {nome} não existe.")
        esc, motivo = await _acesso(u, ref)
        if motivo:
            raise ErroConsulta(f"Você não tem acesso à referência {nome}.")
        plano.append((ref, _filtro(ref, esc)))
    out: dict[str, TabelaFonte] = {}
    for ref, filtro in plano:
        meta = await _garantir(u, ref.nome)
        ok = hash_ok(ref, meta)
        if not ok:
            log.warning("referência %s: chave de hash diferente da do painel (ou vazia); colunas *_hash bloqueadas",
                        ref.nome)
        out[ref.nome] = TabelaFonte(caminho=_dir() / meta["arquivo"], formato="csv_gz", filtro_sql=filtro,
                                    tipos=tipos(ref), hash_bloqueado=not ok)
    return out
