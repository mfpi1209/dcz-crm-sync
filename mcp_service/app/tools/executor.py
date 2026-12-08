"""Execução de uma ferramenta, na ordem (cada passo nega na dúvida):

serviço ativo → limites (global, cliente, usuário) → usuário (painel + liberação) → autorização
(ferramenta, recurso, ação, nível, perfil, cliente externo, escopo OAuth, credencial) → validação dos
argumentos (campos extras recusados) → vaga do usuário → cache isolado (usuário + escopo + versão das
permissões + política) → origem (painel, base de conhecimento ou local) → proteção de dados →
corte de tamanho → auditoria.

Escrita: risco sensível/destrutivo/privilégio vira ação pendente (confirmação no painel); escrita
operacional roda direto, com proteção contra repetição (mesmo pedido em 60 s devolve o mesmo resultado).
"""
from __future__ import annotations

import hashlib
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any

from pydantic import ValidationError

from .. import actions, audit, kb, limits, painel, perm, privacy
from ..config import get_config
from ..oauth.sessoes import Identidade, senha_conferida, tocar
from ..redis_client import chave, redis
from . import locais
from .catalogo import CATALOGO, Ferramenta

log = logging.getLogger("mcp.executor")


@dataclass
class Resultado:
    ok: bool
    dados: Any = None
    erro: str | None = None
    codigo: str = ""
    fonte: str = ""
    link: str | None = None
    escopo: str = ""
    extras: dict = field(default_factory=dict)

    def corpo(self) -> dict:
        if not self.ok:
            return {"erro": self.erro, "codigo": self.codigo}
        out = {"dados": self.dados, "fonte": self.fonte, "escopo": self.escopo}
        if self.link:
            out["link"] = self.link
        out.update(self.extras)
        return out


class Negado(Exception):
    def __init__(self, msg: str, codigo: str = "negado"):
        super().__init__(msg)
        self.msg = msg
        self.codigo = codigo


async def autorizar(u: perm.Usuario, ident: Identidade, f: Ferramenta, c: dict) -> perm.Escopo | None:
    """Levanta Negado com o motivo. Devolve o escopo (None para ferramentas locais sem recurso)."""
    if f.so_admin and not u.is_admin:
        raise Negado("Ferramenta só para administradores.")
    if ident.tipo == "automacao":
        if not perm.pode_automacao(u):
            raise Negado("Credencial de automação sem dono autorizado (ADMIN da equipe de TI).")
        if f.nome not in (ident.ferramentas or []):
            raise Negado("Esta credencial de automação não inclui esta ferramenta.")
    if f.acao == "escrita" and perm.ESCOPO_ESCRITA not in ident.escopos:
        raise Negado("Esta conexão foi autorizada só para leitura. Conecte de novo pedindo ações.", "escopo")
    individual = perm.ferramenta_do_usuario(c, u.id, f.nome)
    # A personalização individual só restringe: desligada no catálogo = desligada para todos.
    ligada = perm.ferramenta_ligada(c, f.nome, f.padrao_ligada) and individual is not False
    if not ligada:
        raise Negado("Ferramenta desligada pelo administrador.", "desligada")
    if f.recurso is None:
        return None
    if not perm.cliente_permite(c, client_id=ident.client_id, plataforma=ident.plataforma, recurso=f.recurso,
                                acao=f.acao):
        raise Negado("O administrador não liberou este recurso para este aplicativo.", "cliente")
    esc = await perm.escopo(u, f.recurso, f.acao)
    if esc.nivel == "bloqueado":
        raise Negado("Sem permissão para este recurso no MCP.")
    if perm.comparar(esc.nivel, f.nivel_minimo) < 0:
        raise Negado("Esta informação exige acesso total ao recurso.")
    return esc


def _hash(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()


def politica_para(c: dict, ident: Identidade, f: Ferramenta) -> privacy.Politica:
    return privacy.resolver(c["privacidade"], cliente=ident.client_id, plataforma=ident.plataforma,
                            recurso=f.recurso, precisa_contato=f.precisa_contato)


def _cortar(dados: Any) -> tuple[Any, bool]:
    limite = get_config().max_resposta_chars
    texto = json.dumps(dados, ensure_ascii=False, default=str)
    if len(texto) <= limite:
        return dados, False
    if isinstance(dados, dict):
        # corta as listas maiores até caber
        d = dict(dados)
        for k in sorted(d, key=lambda k: -len(json.dumps(d[k], ensure_ascii=False, default=str))):
            if isinstance(d[k], list) and len(d[k]) > 1:
                while len(d[k]) > 1 and len(json.dumps(d, ensure_ascii=False, default=str)) > limite:
                    d[k] = d[k][: max(1, len(d[k]) // 2)]
            if len(json.dumps(d, ensure_ascii=False, default=str)) <= limite:
                return d, True
    return {"resumo": texto[:limite]}, True


def _contar(dados: Any) -> dict:
    meta = {"bytes": len(json.dumps(dados, ensure_ascii=False, default=str))}
    if isinstance(dados, dict):
        meta["itens"] = {k: len(v) for k, v in dados.items() if isinstance(v, list)}
    return meta


async def executar(ident: Identidade, nome: str, args: Any) -> Resultado:
    t0 = time.monotonic()
    cfg = get_config()
    f = CATALOGO.get(nome)
    base_audit = {"user_id": ident.user_id, "client_id": ident.client_id, "plataforma": ident.plataforma,
                  "session_id": ident.session_id, "ferramenta": nome}

    async def fim(res: Resultado, status: str, motivo: str | None = None, parametros: Any = None) -> Resultado:
        await audit.registrar("ferramenta", status, parametros=parametros if parametros is not None else args,
                              escopo=res.escopo or None, motivo=motivo,
                              duracao_ms=int((time.monotonic() - t0) * 1000),
                              resultado_meta=_contar(res.dados) if res.ok else None, **base_audit)
        return res

    if f is None:
        return await fim(Resultado(False, erro="Ferramenta desconhecida.", codigo="desconhecida"), "negado",
                         "ferramenta desconhecida")
    if not isinstance(args, dict):
        args = {}
    if not await perm.servico_ativo():
        return await fim(Resultado(False, erro="O acesso externo ao painel está desligado.", codigo="desligado"),
                         "negado", "serviço desligado")
    for nome_lim, ident_lim, lim in (("global", "-", cfg.rate_global_min),
                                     ("cliente", ident.client_id, cfg.rate_cliente_min),
                                     ("usuario", str(ident.user_id), cfg.rate_usuario_min)):
        if not await limits.taxa(nome_lim, ident_lim, lim):
            return await fim(Resultado(False, erro="Muitos pedidos por minuto. Espere um pouco.", codigo="limite"),
                             "limitado", f"limite {nome_lim}")
    try:
        u = await perm.carregar_usuario(ident.user_id, fresca=f.so_admin)  # admin rebaixado vale na hora
        if not await senha_conferida(ident, u):
            raise perm.SemAcesso("Sua senha do painel mudou: conecte o aplicativo de novo.", "senha")
        c = await perm.carregar()
        esc = await autorizar(u, ident, f, c)
    except perm.SemAcesso as e:
        return await fim(Resultado(False, erro=e.msg, codigo=e.codigo), "negado", e.msg)
    except Negado as e:
        return await fim(Resultado(False, erro=e.msg, codigo=e.codigo), "negado", e.msg)
    except painel.PainelErro as e:
        return await fim(Resultado(False, erro=e.msg, codigo="painel"), "erro", e.msg)
    try:
        validos = f.args(**args).model_dump(exclude_none=True)
    except ValidationError as e:
        campos = sorted({".".join(str(p) for p in err.get("loc", [])) or "?" for err in e.errors()})
        return await fim(Resultado(False, erro="Parâmetros inválidos: " + ", ".join(campos), codigo="parametros"),
                         "invalido", "parâmetros inválidos")
    pol = politica_para(c, ident, f)
    escopo_tag = esc.tag() if esc else "mcp"
    await tocar(ident)
    try:
        async with limits.vaga(f"usuario:{u.id}", cfg.concorrencia_usuario, ttl_s=f.timeout_s + 10, espera_s=2):
            if f.acao == "escrita" and (f.confirmacao or perm.exige_confirmacao_extra(c, f.nome)):
                pend = await actions.propor(u, ident, f, validos, esc, pol)
                return await fim(Resultado(True, dados=pend, fonte=f.fonte, escopo=escopo_tag), "pendente",
                                 parametros=validos)
            res = await _rodar(u, ident, f, validos, esc, pol, c)
            res.escopo = escopo_tag
    except limits.Ocupado as e:
        return await fim(Resultado(False, erro=e.msg, codigo="ocupado", escopo=escopo_tag), "limitado", e.msg)
    except Negado as e:
        return await fim(Resultado(False, erro=e.msg, codigo=e.codigo, escopo=escopo_tag), "negado", e.msg)
    except painel.PainelErro as e:
        status = "negado" if e.status in (401, 403) else "erro"
        return await fim(Resultado(False, erro=privacy.limpar_erro(e.msg, pol), codigo="painel", escopo=escopo_tag),
                         status, e.msg, parametros=validos)
    except kb.KbErro as e:
        return await fim(Resultado(False, erro=e.msg, codigo="conhecimento", escopo=escopo_tag), "erro", e.msg)
    except Exception:  # noqa: BLE001
        log.exception("ferramenta %s", nome)
        return await fim(Resultado(False, erro="Erro interno ao executar a ferramenta.", codigo="interno",
                                   escopo=escopo_tag), "erro", "erro interno", parametros=validos)
    res.dados = privacy.aplicar(res.dados, pol)
    res.dados, cortado = _cortar(res.dados)
    if cortado:
        res.extras["aviso"] = "Resposta grande demais: listas cortadas. Use filtros ou a paginação."
    return await fim(res, "ok", parametros=validos)


async def _rodar(u, ident: Identidade, f: Ferramenta, args: dict, esc, pol, c) -> Resultado:
    cfg = get_config()
    if f.origem == "local":
        dados = await locais.executar(f.nome, u, ident, args, c)
        return Resultado(True, dados=dados, fonte=f.fonte)
    if f.origem == "conhecimento":
        if f.nome == "conhecimento_buscar":
            dados = await kb.buscar(u.id, args["pergunta"], args.get("k", 4), c["kb"])
        else:
            dados = await kb.ler(u.id, args["doc_id"], args.get("inicio", 0), args.get("limite", 3000), c["kb"])
        return Resultado(True, dados=dados, fonte=f.fonte)
    pii = ["contato"] if f.precisa_contato and pol.modo("telefone") == "completo" else []
    if f.acao == "escrita":
        chave_rep = chave("rep", u.id, f.nome, _hash(args))
        anterior = await redis().get(chave_rep)
        if anterior:
            d = json.loads(anterior)
            return Resultado(True, dados=d, fonte=f.fonte, extras={"aviso": "Pedido igual há menos de 60 s: "
                                                                    "nada foi executado de novo."})
        if not await redis().set(chave_rep + ":trava", "1", ex=60, nx=True):
            raise Negado("Este mesmo pedido já está em execução.", "duplicado")
        try:
            r = await painel.ferramenta(u.id, f.nome, args, esc.para_token(), pii, rota="acoes", acao="escrita")
        except Exception:
            await redis().delete(chave_rep + ":trava")
            raise
        dados = r.get("dados")
        await redis().set(chave_rep, json.dumps(dados, default=str), ex=60)
        return Resultado(True, dados=dados, fonte=r.get("fonte") or f.fonte, link=_link(r.get("link")))
    k = None
    if f.cache and cfg.cache_ttl_s > 0:
        versao = await perm.versao_atual()
        k = chave("cache", u.id, f.nome, _hash([args, esc.chave_cache(), versao, pol.modos, pii]))
        em_cache = await redis().get(k)
        if em_cache:
            r = json.loads(em_cache)
            return Resultado(True, dados=r.get("dados"), fonte=r.get("fonte") or f.fonte, link=_link(r.get("link")),
                             extras={"cache": True})
    r = await painel.ferramenta(u.id, f.nome, args, esc.para_token(), pii)
    if k:
        await redis().set(k, json.dumps({"dados": r.get("dados"), "fonte": r.get("fonte"), "link": r.get("link")},
                                        default=str), ex=cfg.cache_ttl_s)
    return Resultado(True, dados=r.get("dados"), fonte=r.get("fonte") or f.fonte, link=_link(r.get("link")))


def _link(caminho: str | None) -> str | None:
    base = get_config().painel_public_url
    if not caminho or not base:
        return None
    return base + caminho if caminho.startswith("/") else None


async def visiveis(ident: Identidade) -> list[Ferramenta]:
    """Ferramentas que este usuário pode chamar por esta conexão (a lista é recalculada a cada pedido)."""
    try:
        u = await perm.carregar_usuario(ident.user_id)
        if not await senha_conferida(ident, u):
            return []
        c = await perm.carregar()
    except Exception:  # noqa: BLE001
        return []
    out = []
    for f in CATALOGO.values():
        if f.origem == "conhecimento" and not kb.disponivel():
            continue
        try:
            await autorizar(u, ident, f, c)
        except (Negado, painel.PainelErro, perm.SemAcesso):
            continue
        out.append(f)
    return out
