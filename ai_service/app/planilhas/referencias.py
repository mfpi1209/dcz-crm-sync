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
from .consulta import ErroConsulta, TabelaFonte

log = logging.getLogger("ai.planilhas.refs")

REVERIFICAR_S = 60
_ID_OK = re.compile(r"^[A-Za-z0-9_:\-.]{1,100}$")


@dataclass(frozen=True)
class RefDef:
    nome: str
    recurso: str
    total_obrigatorio: bool
    coluna_dono: str | None
    descricao: str


def _acad(nome: str, descricao: str, recurso: str = "academico") -> RefDef:
    return RefDef(nome, recurso, True, None, descricao)


CATALOGO: dict[str, RefDef] = {r.nome: r for r in (
    _acad("ref_envios", "Relatórios enviados ao painel (um por tipo, nível e envio)."),
    _acad("ref_envio_matriculados", "Último envio de Matriculados de cada nível (alunos matriculados)."),
    _acad("ref_envio_inadimplentes", "Último envio de Inadimplentes de cada nível.", "financeiro"),
    _acad("ref_envio_acesso_ava", "Último envio de Acesso ao AVA de cada nível."),
    _acad("ref_envio_sem_rematricula", "Último envio de Sem rematrícula de cada nível."),
    _acad("ref_envio_concluintes", "Último envio de Concluintes de cada nível."),
    _acad("ref_envio_lista_alunos", "Último envio da Lista de alunos de cada nível."),
    _acad("ref_disparador_matriculados", "Matriculados do Disparador (último upload)."),
    RefDef("ref_vendas", "vendas", False, "dono_key",
           "Vendas (matrículas SIAA) com o dono de cada venda; `dono_key` é o id do consultor no Kommo; "
           "vendas cujo dono no Bwipo não tem cadastro no Kommo só aparecem para quem tem acesso total."),
    RefDef("ref_bwipo_negocios", "crm_leitura", False, "dono_bwipo_id",
           "Negócios do Pipeline Principal do Bwipo (telefone só como hash)."),
    RefDef("ref_bwipo_contatos", "crm_leitura", False, "responsavel_bwipo_id",
           "Contatos do Bwipo (CPF, telefone e e-mail só como hash)."),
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
        if not _ID_OK.match(s):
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
async def disponiveis(u) -> list[dict]:
    """Referências com acesso e, quando já baixadas, colunas e linhas. Não baixa nada."""
    out = []
    for ref in CATALOGO.values():
        _, motivo = await _acesso(u, ref)
        meta = await asyncio.to_thread(_ler_meta, ref.nome)
        out.append({
            "nome": ref.nome, "descricao": ref.descricao,
            "colunas": list(meta["colunas"]) if meta else [],
            "linhas": meta["linhas"] if meta else None,
            "atualizado_em": meta["atualizado_em"] if meta else None,
            "acesso": motivo is None, "motivo": motivo,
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
        out[ref.nome] = TabelaFonte(caminho=_dir() / meta["arquivo"], formato="csv_gz", filtro_sql=filtro)
    return out
