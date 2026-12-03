"""Ingestão de anexos do chat: valida (assinatura, tamanho, pixels) e prepara imagem ou arquivo.

- Imagem: tipo pela assinatura (não pela extensão), até `attach_image_max_mb`, limite de pixels
  (bomba de descompressão), recodificada com Pillow: lado maior 2048, sem EXIF, JPEG (PNG com transparência).
- Arquivo: `extract.tipo_por_nome` + `extract.extrair` (limite `upload_max_mb`); nada é executado.
"""
from __future__ import annotations

import hashlib
import io
import re
import warnings
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from PIL import Image, ImageOps

from ..config import get_config
from ..knowledge.extract import ConteudoInvalido, extrair, tipo_por_nome

MAX_PIXELS = 40_000_000
LADO_MAXIMO = 2048
Image.MAX_IMAGE_PIXELS = MAX_PIXELS

EXT_IMAGEM = {".png", ".jpg", ".jpeg", ".webp", ".heic", ".heif", ".gif", ".bmp", ".tif", ".tiff"}
MIME_POR_FORMATO = {"PNG": "image/png", "JPEG": "image/jpeg", "WEBP": "image/webp"}
EXT_POR_MIME = {"image/png": ".png", "image/jpeg": ".jpg", "image/webp": ".webp", "application/pdf": ".pdf"}
MIME_ARQUIVO = {
    "pdf": "application/pdf",
    "docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "apresentacao": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "planilha": "application/octet-stream",
    "txt": "text/plain", "markdown": "text/markdown", "dados": "application/json",
}
NOMES_GENERICOS = {"image", "imagem", "blob", "unnamed", "untitled"}
MSG_NAO_IMAGEM = "O arquivo não é uma imagem PNG, JPG ou WEBP."


@dataclass
class Preparado:
    tipo: Literal["imagem", "arquivo"]
    nome: str
    mime: str
    formato: str
    original: bytes
    para_modelo: bytes | None
    texto: str | None
    linhas: int | None
    largura: int | None
    altura: int | None
    sha256: str


def _formato_pela_assinatura(d: bytes) -> str | None:
    if d.startswith(b"\x89PNG\r\n\x1a\n"):
        return "PNG"
    if d.startswith(b"\xff\xd8\xff"):
        return "JPEG"
    if d[:4] == b"RIFF" and d[8:12] == b"WEBP":
        return "WEBP"
    return None


def _imagem(nome: str, dados: bytes) -> Preparado:
    limite_mb = get_config().attach_image_max_mb
    if len(dados) > limite_mb * 1024 * 1024:
        raise ConteudoInvalido(f"Imagem maior que {limite_mb} MB.")
    formato = _formato_pela_assinatura(dados)
    if formato is None:
        raise ConteudoInvalido(MSG_NAO_IMAGEM)
    msg_pixels = f"Imagem com pixels demais (máximo {MAX_PIXELS // 1_000_000} milhões)."
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", Image.DecompressionBombWarning)
            im = Image.open(io.BytesIO(dados))
            if im.width * im.height > MAX_PIXELS:
                raise ConteudoInvalido(msg_pixels)
            im.verify()
            im = Image.open(io.BytesIO(dados))
            im.load()
            im = ImageOps.exif_transpose(im)
    except ConteudoInvalido:
        raise
    except (Image.DecompressionBombError, Image.DecompressionBombWarning) as e:
        raise ConteudoInvalido(msg_pixels) from e
    except Exception as e:  # noqa: BLE001
        raise ConteudoInvalido("Não foi possível ler a imagem (arquivo corrompido).") from e
    largura, altura = im.size
    tem_alfa = im.mode in ("RGBA", "LA", "PA") or (im.mode == "P" and "transparency" in im.info)
    saida = im.convert("RGBA" if tem_alfa else "RGB")
    saida.thumbnail((LADO_MAXIMO, LADO_MAXIMO))
    buf = io.BytesIO()
    if tem_alfa:
        saida.save(buf, "PNG", optimize=True)
    else:
        saida.save(buf, "JPEG", quality=85, optimize=True)
    return Preparado(
        tipo="imagem", nome=nome_seguro(nome, MIME_POR_FORMATO[formato]), mime=MIME_POR_FORMATO[formato],
        formato=formato.lower(), original=dados, para_modelo=buf.getvalue(), texto=None, linhas=None,
        largura=largura, altura=altura, sha256=hashlib.sha256(dados).hexdigest(),
    )


def _arquivo(nome: str, dados: bytes) -> Preparado:
    tipo = tipo_por_nome(nome)
    try:
        texto = extrair(tipo, dados)
    except ConteudoInvalido as e:
        if tipo == "pdf" and str(e).startswith("Nenhum texto"):
            raise ConteudoInvalido("PDF sem texto (escaneado?). Mande as páginas como imagem.") from e
        raise
    linhas = None
    if tipo == "planilha":
        linhas = sum(1 for ln in texto.split("\n") if ln.strip() and not ln.startswith("## Aba:"))
    mime = MIME_ARQUIVO.get(tipo, "application/octet-stream")
    if tipo == "planilha":
        mime = "text/csv" if nome.lower().endswith(".csv") else (
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    return Preparado(
        tipo="arquivo", nome=nome_seguro(nome, mime), mime=mime, formato=tipo, original=dados,
        para_modelo=None, texto=texto, linhas=linhas, largura=None, altura=None,
        sha256=hashlib.sha256(dados).hexdigest(),
    )


def preparar(nome: str, dados: bytes) -> Preparado:
    ext = "." + (nome or "").lower().rsplit(".", 1)[-1] if "." in (nome or "") else ""
    if ext in EXT_IMAGEM:
        return _imagem(nome, dados)
    return _arquivo(nome, dados)


def nome_seguro(nome: str, mime: str) -> str:
    n = re.sub(r"[\x00-\x1f\x7f]", "", nome or "")
    n = re.split(r"[\\/]", n)[-1].strip()
    base, ponto, ext = n.rpartition(".")
    if not ponto:
        base, ext = n, ""
    if not base.strip() or base.strip().lower() in NOMES_GENERICOS:
        ext = ext.lower() or EXT_POR_MIME.get(mime, ".bin").lstrip(".")
        return f"print-{datetime.now():%Y%m%d-%H%M%S}.{ext}"
    if ext:
        return base[: max(1, 119 - len(ext))] + "." + ext[:20] if len(n) > 120 else n
    return n[:120]
