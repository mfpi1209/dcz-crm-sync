"""Fila das consultas de planilha: a API pede pelo Redis e o worker atende (DuckDB, Parquet e referências ficam só
no worker).

- API (`pedir`): LPUSH em `planilhas:consultas` com `{"id", "tipo", "dados", "prazo"}` e espera a resposta em
  `planilhas:resp:<id>` com BRPOP de 2 s (abaixo do socket_timeout de 5 s do cliente Redis) até `espera_s`.
- Worker (`atender`): tira os pedidos da fila e atende cada um numa tarefa; a consulta no DuckDB respeita o
  semáforo (`AI_PLANILHAS_CONCORRENCIA`). Pedido vencido (a API já desistiu) é descartado; a resposta tem EXPIRE de
  120 s, então resposta que ninguém lê some sozinha. Erro num pedido nunca derruba o atendimento.
- O worker não confia em escopo vindo do pedido: só no `user_id`, com o qual remonta o usuário (painel + matriz de
  permissões) como a API faz, e confere que a conversa é dele.
- Tempos dentro do worker: espera do preparo até `planilhas_preparo_s`, consulta até `planilhas_timeout_s` e
  exportação até `planilhas_export_s` (só com `exportar`), tudo dentro do prazo do pedido. Se o que resta não cabe,
  a resposta é um erro em português (a API nunca desiste calada).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import math
import time
import uuid
from contextlib import ExitStack

from .. import db, painel, perm
from ..config import get_config
from ..knowledge.extract import ConteudoInvalido
from ..redis_client import chave, redis
from . import consulta, ingestao, referencias
from . import normalizar as nz
from .consulta import ErroConsulta, TabelaFonte

log = logging.getLogger("ai.planilhas.fila")

MSG_SEM_RESPOSTA = "O processador de planilhas não respondeu. Tente de novo em instantes."
RESPOSTA_TTL_S = 120
_MARGEM_S = 3            # tempo para a resposta voltar à API antes de ela desistir
_MIN_CONSULTA_S = 3      # menos que isso não vale rodar a consulta
_MIN_EXPORTAR_S = 5
_ESPERA_TRANCA_S = 5     # a troca do diretório (preparo refeito) é rápida
_MAX_EM_ANDAMENTO = 8    # pedidos atendidos ao mesmo tempo (a consulta em si ainda passa pelo semáforo)
LIMITE_LINHAS = 200
LIMITE_CHARS = 30000


def _fila() -> str:
    return chave("planilhas", "consultas")


def _resp(pid: str) -> str:
    return chave("planilhas", "resp", pid)


# ── lado da API ─────────────────────────────────────────────────────────────
async def pedir(tipo: str, dados: dict, espera_s: float) -> dict:
    """Põe o pedido na fila do worker e espera a resposta até `espera_s`. Erro do worker ou falta de resposta
    viram `ErroConsulta` (mensagem em português, pode ir ao modelo)."""
    pid = uuid.uuid4().hex
    r = redis()
    pedido = {"id": pid, "tipo": tipo, "dados": dados, "prazo": time.time() + espera_s}
    try:
        await r.lpush(_fila(), json.dumps(pedido, ensure_ascii=False))
        await r.expire(_fila(), int(espera_s) + 60)
    except Exception as e:  # noqa: BLE001
        log.warning("fila de planilhas indisponível: %s", type(e).__name__)
        raise ErroConsulta(MSG_SEM_RESPOSTA) from None
    fim = time.monotonic() + espera_s
    while (restante := fim - time.monotonic()) > 0:
        try:
            item = await r.brpop(_resp(pid), timeout=max(1, min(2, math.ceil(restante))))
        except Exception:  # noqa: BLE001
            await asyncio.sleep(min(1.0, max(0.0, restante)))
            continue
        if not item:
            continue
        with contextlib.suppress(Exception):
            await r.delete(_resp(pid))
        resposta = json.loads(item[1])
        if resposta.get("erro"):
            raise ErroConsulta(str(resposta["erro"]))
        return resposta.get("dados") or {}
    raise ErroConsulta(MSG_SEM_RESPOSTA)


# ── nomes das tabelas ───────────────────────────────────────────────────────
async def planilhas_da_conversa(conn, conversa_id: int, user_id: int) -> list:
    """TODAS as planilhas em análise da conversa (qualquer estado, inclusive com erro, vencidas ou apagadas), na
    ordem de envio: a posição (1, 2, …) é o número da tabela `p<n>` e nunca muda (uma planilha que falha ou vence
    não renumera as outras, e "p2" numa resposta antiga continua sendo a mesma planilha). Só as prontas e vivas
    são carregadas; citar as outras dá um erro claro (`tabelas_da_conversa`). Anexos gerados ficam de fora.
    A mesma função numera o cartão (contexto do modelo) e a consulta (worker)."""
    return await conn.fetch(
        """SELECT id, nome, analise, analise_erro, perfil,
                  (apagado_em IS NOT NULL OR expira_em < NOW()) AS vencida
           FROM ai_attachments
           WHERE conversation_id = $1 AND user_id = $2 AND origem = 'usuario' AND analise IS NOT NULL
           ORDER BY criado_em, id""", conversa_id, user_id)


def pronta(a) -> bool:
    return a["analise"] == "pronta" and not a["vencida"]


def _aguardando(a) -> bool:
    return a["analise"] in ("pendente", "preparando") and not a["vencida"]


def motivo_indisponivel(n: int, a) -> str:
    """Por que a planilha `p<n>` não pode ser consultada (vencida/apagada, com erro ou ainda em preparo)."""
    if a["vencida"]:
        return f"A planilha p{n} ({a['nome']}) expirou ou foi apagada."
    if a["analise"] == "erro":
        motivo = str(a["analise_erro"] or "erro desconhecido").rstrip(". ")
        return f"A planilha p{n} ({a['nome']}) não pôde ser preparada: {motivo}."
    return f"A planilha p{n} ({a['nome']}) ainda está sendo preparada; tente de novo em instantes."


def nomes_do_anexo(n: int, perfil: dict | None) -> list[tuple[str, dict]]:
    """(nome da tabela, aba) de uma planilha: `p<n>` é a primeira aba; com várias abas, `p<n>_<aba>` para cada uma."""
    abas = (perfil or {}).get("abas") or []
    if not abas:
        return []
    out = [(f"p{n}", abas[0])]
    if len(abas) > 1:
        vistos = {f"p{n}"}
        for aba in abas:
            nome = f"p{n}_{aba['slug']}"[:63]
            if nome not in vistos:
                vistos.add(nome)
                out.append((nome, aba))
    return out


def tabelas_da_conversa(todas: list) -> tuple[dict[str, tuple[str, dict]], dict[str, str], int | None]:
    """(nome → (id do anexo, aba) das prontas, nome → motivo das que não podem ser lidas, número da `planilha`).
    `todas` vem de `planilhas_da_conversa` (a posição é o número). `planilha` é a primeira aba da mais recente
    PRONTA; se depois dela ainda há uma planilha em preparo, citar `planilha` diz isso (não lê a antiga calada)."""
    mapa: dict[str, tuple[str, dict]] = {}
    fora: dict[str, str] = {}
    recente: int | None = None
    for n, a in enumerate(todas, start=1):
        nomes = nomes_do_anexo(n, a["perfil"]) or [(f"p{n}", {})]
        if pronta(a) and a["perfil"] and a["perfil"].get("abas"):
            for nome, aba in nomes:
                mapa[nome] = (str(a["id"]), aba)
            recente = n
        else:
            for nome, _ in nomes:
                fora[nome] = motivo_indisponivel(n, a)
    if recente is not None:
        mapa["planilha"] = mapa[f"p{recente}"]
    aguardando = [n for n, a in enumerate(todas, start=1) if _aguardando(a) and (recente is None or n > recente)]
    if aguardando:
        fora["planilha"] = motivo_indisponivel(aguardando[-1], todas[aguardando[-1] - 1])
        mapa.pop("planilha", None)
        recente = None
    elif recente is None:
        fora["planilha"] = "Nenhuma planilha desta conversa está pronta para análise."
    return mapa, fora, recente


# ── lado do worker ──────────────────────────────────────────────────────────
async def _usuario(dados: dict) -> perm.Usuario:
    """Usuário remontado como na API (identidade do painel + matriz de permissões). Nada de escopo do pedido."""
    u = await perm.carregar_usuario(int(dados["user_id"]))
    if not u.pode_assistente:
        raise ErroConsulta("Você não tem acesso ao Assistente IA.")
    if await perm.nivel(u, "planilhas") == "bloqueado":
        raise ErroConsulta("Você não tem permissão para analisar planilhas.")
    return u


async def _esperar_preparo(conversa_id: int, user_id: int, limite: float) -> list:
    """Todas as planilhas da conversa (numeradas); se alguma viva ainda está pendente/preparando, espera até
    `limite` (epoch). Passado o limite, devolve como estiver: citar a que não ficou pronta dá o motivo."""
    while True:
        async with db.pool().acquire() as conn:
            linhas = await planilhas_da_conversa(conn, conversa_id, user_id)
        if not any(_aguardando(a) for a in linhas) or time.time() >= limite:
            return linhas
        await asyncio.sleep(max(0.05, min(0.5, limite - time.time())))


async def _repreparar_chave_trocada(conversa_id: int, user_id: int) -> None:
    """Planilha pronta cujos `_hash` foram feitos com outra chave (ou sem chave) volta a `pendente`: o preparo
    refeito usa a chave atual. A espera do preparo (`_esperar_preparo`) cobre o tempo do refazer."""
    from ..anexos import servico  # import tardio (ver `consultar`)

    atual = nz.impressao_chave(get_config().ref_hash_key)
    async with db.pool().acquire() as conn:
        todas = await planilhas_da_conversa(conn, conversa_id, user_id)
        velhas = [str(a["id"]) for a in todas if pronta(a) and (a["perfil"] or {}).get("hash_chave") != atual]
        if not velhas:
            return
        await conn.execute(
            """UPDATE ai_attachments SET analise = 'pendente', analise_em = NOW()
               WHERE id = ANY($1::uuid[]) AND analise = 'pronta'""", velhas)
    log.warning("planilhas %s preparadas com outra chave de hash; preparando de novo", ", ".join(velhas))
    for aid in velhas:
        await servico.avisar_worker(aid)


def _tempos(prazo: float, exportar: bool) -> tuple[int, float]:
    """(timeout da consulta, prazo da exportação) com o que resta até `prazo`."""
    cfg = get_config()
    restante = prazo - time.time()
    if restante < _MIN_CONSULTA_S:
        raise ErroConsulta("Não sobrou tempo para a consulta (a planilha demorou para ficar pronta). "
                           "Tente de novo em instantes.")
    timeout = max(1, int(min(cfg.planilhas_timeout_s, restante)))
    if not exportar:
        return timeout, cfg.planilhas_export_s
    export_s = min(cfg.planilhas_export_s, restante - timeout)
    if export_s < _MIN_EXPORTAR_S:
        raise ErroConsulta("Não sobrou tempo para consultar e exportar agora. Tente de novo em instantes "
                           "(ou consulte sem exportar).")
    return timeout, export_s


async def consultar(dados: dict, prazo: float, sem: asyncio.Semaphore) -> dict:
    from ..anexos import servico  # import tardio: o serviço de anexos importa rotas (FastAPI)

    cfg = get_config()
    u = await _usuario(dados)
    conversa_id, msg_id = int(dados["conversation_id"]), int(dados["message_id"])
    sql = str(dados.get("sql") or "")
    exportar = bool(dados.get("exportar"))
    citadas = await asyncio.to_thread(consulta.tabelas_citadas, sql)
    async with db.pool().acquire() as conn:
        dono = await conn.fetchval(
            "SELECT user_id FROM ai_conversations WHERE id = $1 AND deleted_at IS NULL", conversa_id)
    if dono != u.id:
        raise ErroConsulta("Conversa não encontrada.")
    await _repreparar_chave_trocada(conversa_id, u.id)
    todas = await _esperar_preparo(conversa_id, u.id, min(time.time() + cfg.planilhas_preparo_s, prazo))
    mapa, fora, recente = tabelas_da_conversa(todas)
    for nome in sorted(citadas):
        if nome in fora:
            raise ErroConsulta(fora[nome])
    refs = {c for c in citadas if c.startswith("ref_")}
    desconhecidas = sorted(citadas - set(mapa) - refs)
    if desconhecidas:
        nomes = sorted(mapa) + ["ref_* (veja planilha_referencias)"]
        raise ErroConsulta(f"A tabela {desconhecidas[0]} não existe nesta análise. Tabelas: {', '.join(nomes)}.")

    usadas = {n: mapa[n] for n in citadas if n in mapa}
    ids = sorted({aid for aid, _ in usadas.values()})
    for aid in ids:
        await ingestao.garantir_parquet(aid)
    tabelas: dict[str, TabelaFonte] = {}
    sensiveis: set[str] = set()
    for nome, (aid, aba) in usadas.items():
        tabelas[nome] = TabelaFonte(caminho=ingestao.dir_anexo(aid) / f"{aba['slug']}.parquet", formato="parquet")
        sensiveis |= {c["nome"] for c in aba.get("colunas") or [] if c.get("sensivel")}
    if refs:
        tabelas.update(await referencias.montar(u, refs))

    async with sem:
        timeout, export_s = _tempos(prazo, exportar)

        def rodar() -> consulta.ResultadoConsulta:
            # a tranca do anexo fica presa durante a leitura: um preparo refeito não troca o diretório no meio
            with ExitStack() as pilha:
                for aid in ids:
                    try:
                        pilha.enter_context(ingestao.tranca_disco(aid, espera_s=_ESPERA_TRANCA_S))
                    except TimeoutError:
                        raise ErroConsulta("A planilha está sendo atualizada; tente de novo em instantes.") from None
                    if not ingestao.tem_parquet(aid):
                        raise ErroConsulta("A planilha foi atualizada durante a consulta; tente de novo em instantes.")
                return consulta.executar(
                    sql, tabelas, timeout_s=timeout, memoria_mb=cfg.planilhas_memoria_mb, limite=LIMITE_LINHAS,
                    max_chars=LIMITE_CHARS, exportar=exportar, export_max=cfg.planilhas_export_max,
                    sensiveis_planilha=sensiveis, export_s=export_s, temp_mb=cfg.planilhas_temp_mb)

        res = await asyncio.to_thread(rodar)

    usadas_nomes = [f"planilha (p{recente})" if t == "planilha" else t for t in sorted(tabelas)]
    saida = {"tabelas_usadas": usadas_nomes, "colunas": res.colunas, "linhas": res.linhas, "total": res.total,
             "truncado": res.truncado, "ms": res.ms, "anexos": ids}
    if exportar and res.xlsx is not None:
        try:
            arq = await servico.gravar_gerado(u, conversa_id, msg_id, servico.nome_resultado(), res.xlsx,
                                              linhas=min(res.total, cfg.planilhas_export_max))
        except ValueError:
            raise ErroConsulta("Não foi possível anexar o resultado à resposta.") from None
        saida["arquivo"] = {"id": arq["id"], "nome": arq["nome"]}
    return saida


async def listar_referencias(dados: dict) -> dict:
    u = await _usuario(dados)
    return {"referencias": await referencias.disponiveis(u),
            "aviso": "Referência com acesso=false está SEM ACESSO para este usuário: não conclua que um dado "
                     "não existe no painel a partir dela."}


async def _atender_um(bruto: str, sem: asyncio.Semaphore) -> None:
    try:
        pedido = json.loads(bruto)
        pid, tipo = str(pedido["id"]), str(pedido["tipo"])
        dados = dict(pedido.get("dados") or {})
        prazo = float(pedido["prazo"])
    except Exception:  # noqa: BLE001
        log.warning("pedido inválido na fila de planilhas; descartado")
        return
    if time.time() > prazo:
        log.info("pedido %s de planilha vencido (a API já desistiu); descartado", pid)
        return
    inicio = time.monotonic()
    try:
        if tipo == "consultar":
            resposta = {"dados": await consultar(dados, prazo - _MARGEM_S, sem)}
        elif tipo == "referencias":
            resposta = {"dados": await listar_referencias(dados)}
        else:
            resposta = {"erro": "Pedido desconhecido."}
    except (ErroConsulta, ConteudoInvalido) as e:
        resposta = {"erro": str(e)}
    except painel.PainelErro:
        resposta = {"erro": "Não foi possível confirmar seu acesso no painel agora."}
    except Exception:  # noqa: BLE001
        log.exception("pedido %s de planilha (%s)", pid, tipo)
        resposta = {"erro": "Falha inesperada ao consultar a planilha."}
    log.info("pedido %s de planilha (%s) em %.1fs", pid, tipo, time.monotonic() - inicio)
    try:
        r = redis()
        await r.lpush(_resp(pid), json.dumps(resposta, ensure_ascii=False, default=str))
        await r.expire(_resp(pid), RESPOSTA_TTL_S)
    except Exception:  # noqa: BLE001
        log.warning("falha ao responder o pedido %s de planilha", pid)


async def atender(parar: asyncio.Event, sem: asyncio.Semaphore) -> None:
    """Laço do worker: BRPOP de 2 s na fila; cada pedido vira uma tarefa. Nunca morre por erro de um pedido."""
    tarefas: set[asyncio.Task] = set()
    try:
        while not parar.is_set():
            if len(tarefas) >= _MAX_EM_ANDAMENTO:
                await asyncio.wait(tarefas, timeout=2, return_when=asyncio.FIRST_COMPLETED)
                continue
            try:
                item = await redis().brpop(_fila(), timeout=2)
            except Exception:  # noqa: BLE001
                await asyncio.sleep(2)   # Redis fora: não gira à toa
                continue
            if not item:
                continue
            t = asyncio.create_task(_atender_um(item[1], sem))
            tarefas.add(t)
            t.add_done_callback(tarefas.discard)
    finally:
        if tarefas:
            await asyncio.wait(tarefas, timeout=5)
        for t in tarefas:
            t.cancel()
