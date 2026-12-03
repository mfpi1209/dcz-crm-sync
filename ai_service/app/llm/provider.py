"""Acesso ao modelo: OpenAI Responses API (produção) e um provedor simulado (testes e carga).

O resto do serviço só vê eventos simples:
- ("texto", str): pedaço da resposta;
- ("ferramenta", {"call_id", "name", "arguments"}): o modelo pediu uma ferramenta;
- ("fim", {"usage": Uso, "output": [itens para devolver na próxima rodada]}).

`store=False`: a OpenAI não guarda as conversas. Com modelo de raciocínio, o raciocínio volta
cifrado (`reasoning.encrypted_content`) só para a próxima rodada; nunca é mostrado ao usuário.
"""
from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass, field
from typing import Any, AsyncIterator

from ..config import get_config


@dataclass
class Uso:
    input_tokens: int = 0
    cached_input_tokens: int = 0
    output_tokens: int = 0
    reasoning_tokens: int = 0

    def somar(self, o: "Uso") -> None:
        self.input_tokens += o.input_tokens
        self.cached_input_tokens += o.cached_input_tokens
        self.output_tokens += o.output_tokens
        self.reasoning_tokens += o.reasoning_tokens


@dataclass
class Pedido:
    model: str
    instructions: str
    input: list[dict]
    tools: list[dict] = field(default_factory=list)
    max_output_tokens: int = 2000
    temperature: float | None = None
    reasoning_effort: str = ""
    verbosity: str = ""
    user_hash: str = ""


class ErroModelo(Exception):
    def __init__(self, mensagem: str, temporario: bool = True):
        super().__init__(mensagem)
        self.mensagem = mensagem
        self.temporario = temporario


MSG_SEM_IMAGEM = "O modelo configurado não lê imagens. Escolha outro em Gestão → Geral."
MSG_IMAGEM_INVALIDA = "A imagem não pôde ser lida pelo modelo. Tente outro print."


def _tem_imagem(entrada: list) -> bool:
    return any(isinstance(p, dict) and p.get("type") == "input_image"
               for i in entrada or [] if isinstance(i, dict) and isinstance(i.get("content"), list)
               for p in i["content"])


def _recusa_de_imagem(e: Exception, entrada: list) -> str | None:
    """Mensagem própria para `BadRequestError` causado pela imagem do pedido, ou None (erro genérico).
    Só vale se o pedido levou `input_image` e o erro (mensagem, parâmetro ou código) fala de imagem:
    "não suporta imagem" vira MSG_SEM_IMAGEM; imagem inválida ou grande demais, MSG_IMAGEM_INVALIDA."""
    if not _tem_imagem(entrada):
        return None
    texto = " ".join(str(x or "") for x in (getattr(e, "message", None) or str(e), getattr(e, "param", None),
                                            getattr(e, "code", None))).lower()
    if not re.search(r"image|input_image", texto):
        return None
    # só frases de falta de suporte ("maximum supported size" é imagem grande demais, não modelo sem imagem)
    if re.search(r"does not support|not supported|unsupported|only supported by", texto):
        return MSG_SEM_IMAGEM
    return MSG_IMAGEM_INVALIDA


def _sem_imagens(item: dict) -> tuple[dict, int]:
    """O item sem as partes `input_image` e quantas eram (para contar imagem por valor fixo, não pelo base64)."""
    c = item.get("content")
    if not isinstance(c, list):
        return item, 0
    fica = [x for x in c if not (isinstance(x, dict) and x.get("type") == "input_image")]
    return {**item, "content": fica}, len(c) - len(fica)


def _uso_de(usage: Any) -> Uso:
    if usage is None:
        return Uso()
    g = (lambda o, k: getattr(o, k, None) if not isinstance(o, dict) else o.get(k))
    det_in = g(usage, "input_tokens_details") or {}
    det_out = g(usage, "output_tokens_details") or {}
    return Uso(
        input_tokens=int(g(usage, "input_tokens") or 0),
        cached_input_tokens=int(g(det_in, "cached_tokens") or 0),
        output_tokens=int(g(usage, "output_tokens") or 0),
        reasoning_tokens=int(g(det_out, "reasoning_tokens") or 0),
    )


class ProvedorOpenAI:
    def __init__(self):
        from openai import AsyncOpenAI

        cfg = get_config()
        self.cli = AsyncOpenAI(
            api_key=cfg.openai_api_key or "sem-chave",
            base_url=cfg.openai_base_url or None,
            timeout=cfg.openai_timeout_s,
            max_retries=1,
        )

    def _kwargs(self, p: Pedido) -> dict:
        kw: dict[str, Any] = {
            "model": p.model, "instructions": p.instructions, "input": p.input,
            "max_output_tokens": p.max_output_tokens, "store": False,
        }
        if p.tools:
            kw["tools"] = p.tools
            kw["parallel_tool_calls"] = False
        if p.temperature is not None:
            kw["temperature"] = p.temperature
        if p.reasoning_effort:
            kw["reasoning"] = {"effort": p.reasoning_effort}
            kw["include"] = ["reasoning.encrypted_content"]
        if p.verbosity:
            kw["text"] = {"verbosity": p.verbosity}
        if p.user_hash:
            kw["safety_identifier"] = p.user_hash
        return kw

    async def gerar(self, p: Pedido) -> AsyncIterator[tuple[str, Any]]:
        import openai

        try:
            stream = await self.cli.responses.create(stream=True, **self._kwargs(p))
            async for ev in stream:
                t = getattr(ev, "type", "")
                if t == "response.output_text.delta":
                    yield "texto", ev.delta
                elif t == "response.output_item.done":
                    item = ev.item
                    if getattr(item, "type", "") == "function_call":
                        yield "ferramenta", {"call_id": item.call_id, "name": item.name,
                                             "arguments": item.arguments or "{}"}
                elif t in ("response.completed", "response.incomplete"):
                    resp = ev.response
                    saida = [o.model_dump(exclude_none=True) for o in (resp.output or [])]
                    yield "fim", {"usage": _uso_de(resp.usage), "output": saida,
                                  "incompleto": t == "response.incomplete"}
                elif t == "response.failed":
                    err = getattr(ev.response, "error", None)
                    raise ErroModelo(f"A OpenAI não concluiu a resposta ({getattr(err, 'code', 'erro')}).")
                elif t == "error":
                    raise ErroModelo(f"A OpenAI devolveu erro ({getattr(ev, 'code', '') or 'sem código'}).")
        except openai.AuthenticationError as e:
            raise ErroModelo("Credencial da OpenAI recusada. Avise o administrador.", temporario=False) from e
        except openai.PermissionDeniedError as e:
            raise ErroModelo("A conta da OpenAI não tem acesso a este modelo.", temporario=False) from e
        except openai.NotFoundError as e:
            raise ErroModelo("Modelo não encontrado na conta da OpenAI. Avise o administrador.", temporario=False) from e
        except openai.BadRequestError as e:
            motivo = _recusa_de_imagem(e, p.input)
            if motivo:
                raise ErroModelo(motivo, temporario=False) from e
            raise ErroModelo(f"A OpenAI recusou o pedido: {getattr(e, 'code', None) or 'parâmetro inválido'}.",
                             temporario=False) from e
        except openai.RateLimitError as e:
            raise ErroModelo("Limite da OpenAI atingido agora. Tente em instantes.") from e
        except (openai.APITimeoutError, openai.APIConnectionError) as e:
            raise ErroModelo("A OpenAI não respondeu. Tente de novo.") from e
        except openai.APIStatusError as e:
            raise ErroModelo(f"A OpenAI está instável (HTTP {e.status_code}). Tente de novo.") from e

    async def completar(self, p: Pedido) -> tuple[str, Uso]:
        texto = []
        uso = Uso()
        async for tipo, dado in self.gerar(p):
            if tipo == "texto":
                texto.append(dado)
            elif tipo == "fim":
                uso = dado["usage"]
        return "".join(texto), uso

    async def embeddings(self, model: str, textos: list[str], dims: int) -> tuple[list[list[float]], int]:
        import openai

        try:
            r = await self.cli.embeddings.create(model=model, input=textos, dimensions=dims)
        except openai.APIError as e:
            raise ErroModelo("Não foi possível gerar embeddings agora.") from e
        return [d.embedding for d in r.data], int(getattr(r.usage, "prompt_tokens", 0) or 0)

    async def modelos(self) -> list[dict]:
        import openai

        try:
            r = await self.cli.models.list()
        except openai.AuthenticationError as e:
            raise ErroModelo("Credencial da OpenAI recusada.", temporario=False) from e
        except openai.APIError as e:
            raise ErroModelo("Não foi possível listar os modelos da conta.") from e
        out = []
        async for m in r:
            out.append({"id": m.id, "owned_by": getattr(m, "owned_by", ""), "created": getattr(m, "created", None)})
        return sorted(out, key=lambda x: x["id"])


class ProvedorSimulado:
    """Respostas determinísticas, sem rede e sem custo. Usado nos testes e no teste de carga.

    Roteiro por pergunta: se o texto do usuário tiver `[ferramenta:<nome> <json>]`, a primeira
    rodada pede essa ferramenta; depois responde com um texto que cita o resultado.
    `atraso_s` simula a latência do modelo (por pedaço).
    """

    def __init__(self, atraso_s: float = 0.0, pedacos: int = 5, falhar: str | None = None):
        self.atraso_s = atraso_s
        self.pedacos = pedacos
        self.falhar = falhar
        self.chamadas = 0

    async def gerar(self, p: Pedido) -> AsyncIterator[tuple[str, Any]]:
        self.chamadas += 1
        if self.falhar:
            raise ErroModelo(self.falhar)
        ultimo_usuario = ""
        tem_resultado = False
        for item in p.input:
            if item.get("role") == "user":
                c = item.get("content")
                ultimo_usuario = c if isinstance(c, str) else "\n".join(
                    x.get("text", "") for x in c if isinstance(x, dict) and x.get("type") == "input_text")
            if item.get("type") == "function_call_output":
                tem_resultado = True
        import re

        m = re.search(r"\[ferramenta:([\w.:-]+)\s*(\{.*?\})?\]", ultimo_usuario)
        sem = [_sem_imagens(i) for i in p.input]
        uso = Uso(input_tokens=sum(len(json.dumps(i, ensure_ascii=False)) for i, _ in sem) // 4 + 50
                  + sum(n for _, n in sem) * get_config().attach_image_tokens,
                  output_tokens=40)
        if m and not tem_resultado and p.tools:
            chamada = {"call_id": f"call_{self.chamadas}", "name": m.group(1), "arguments": m.group(2) or "{}"}
            yield "ferramenta", chamada
            yield "fim", {"usage": uso, "output": [{"type": "function_call", **chamada}]}
            return
        resposta = f"Resposta simulada para: {ultimo_usuario[:80]}"
        if tem_resultado:
            ult = [i for i in p.input if i.get("type") == "function_call_output"][-1]
            resposta += f"\n\nResultado da ferramenta: {str(ult.get('output'))[:4000]}"
        tamanho = max(1, len(resposta) // self.pedacos)
        for i in range(0, len(resposta), tamanho):
            if self.atraso_s:
                await asyncio.sleep(self.atraso_s)
            yield "texto", resposta[i:i + tamanho]
        yield "fim", {"usage": uso, "output": [{"type": "message", "role": "assistant",
                                                "content": [{"type": "output_text", "text": resposta}]}]}

    async def completar(self, p: Pedido) -> tuple[str, Uso]:
        return "Resumo simulado da conversa.", Uso(input_tokens=100, output_tokens=20)

    async def embeddings(self, model: str, textos: list[str], dims: int) -> tuple[list[list[float]], int]:
        import hashlib
        import math

        vetores = []
        for t in textos:
            v = [0.0] * dims
            for palavra in t.lower().split():
                h = int(hashlib.md5(palavra.encode()).hexdigest(), 16)
                v[h % dims] += 1.0
            n = math.sqrt(sum(x * x for x in v)) or 1.0
            vetores.append([x / n for x in v])
        return vetores, sum(len(t) // 4 for t in textos)

    async def modelos(self) -> list[dict]:
        return [{"id": "simulado-1", "owned_by": "teste", "created": None}]


_provedor: Any = None


def provedor():
    global _provedor
    if _provedor is None:
        if get_config().llm_provider == "fake":
            import os

            # teste de carga: latência simulada por pedaço (sem custo, sem rede)
            _provedor = ProvedorSimulado(atraso_s=float(os.environ.get("AI_FAKE_DELAY_S") or 0),
                                         pedacos=int(os.environ.get("AI_FAKE_CHUNKS") or 5))
        else:
            _provedor = ProvedorOpenAI()
    return _provedor


def set_provedor(p) -> None:
    global _provedor
    _provedor = p
