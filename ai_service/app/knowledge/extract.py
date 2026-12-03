"""Extração de texto dos conteúdos da base (arquivo, link, texto). Nada é executado:
- tamanho máximo por arquivo e por link; tipo conferido pela assinatura do arquivo, não só pela extensão;
- PDF: só texto (sem JavaScript, sem anexos); DOCX/XLSX: zip com limite de descompactação (zip bomb);
- planilhas: só valores (fórmulas não são calculadas nem executadas), linhas e colunas limitadas;
- links: https público (proteção SSRF), sem redirecionamento, só text/html e text/plain.
"""
from __future__ import annotations

import csv
import html
import io
import json
import re
import zipfile
from html.parser import HTMLParser

import httpx

from ..config import get_config
from ..security import ssrf

MAX_TEXTO = 2_000_000
MAX_DESCOMPACTADO = 80 * 1024 * 1024
TIPOS_ARQUIVO = {
    ".pdf": "pdf", ".docx": "docx", ".xlsx": "planilha", ".csv": "planilha",
    ".pptx": "apresentacao", ".txt": "txt", ".md": "markdown", ".markdown": "markdown", ".json": "dados",
}


class ConteudoInvalido(Exception):
    pass


def tipo_por_nome(nome: str) -> str:
    n = (nome or "").lower()
    for ext, tipo in TIPOS_ARQUIVO.items():
        if n.endswith(ext):
            return tipo
    raise ConteudoInvalido("Tipo de arquivo não aceito. Use PDF, DOCX, XLSX, CSV, TXT, MD ou JSON.")


def _zip_seguro(dados: bytes) -> None:
    try:
        z = zipfile.ZipFile(io.BytesIO(dados))
    except zipfile.BadZipFile as e:
        raise ConteudoInvalido("Arquivo corrompido ou não é do tipo informado.") from e
    total = 0
    for info in z.infolist():
        total += info.file_size
        if total > MAX_DESCOMPACTADO or (info.compress_size and info.file_size / info.compress_size > 200):
            raise ConteudoInvalido("Arquivo compactado suspeito (descompactado grande demais).")
        if info.filename.startswith("/") or ".." in info.filename:
            raise ConteudoInvalido("Arquivo com caminho interno inválido.")


def _texto(dados: bytes) -> str:
    for cod in ("utf-8-sig", "latin-1"):
        try:
            return dados.decode(cod)
        except UnicodeDecodeError:
            continue
    raise ConteudoInvalido("Texto com codificação desconhecida.")


def extrair(tipo: str, dados: bytes) -> str:
    if len(dados) > get_config().upload_max_mb * 1024 * 1024:
        raise ConteudoInvalido(f"Arquivo maior que {get_config().upload_max_mb} MB.")
    if tipo == "pdf":
        if not dados.startswith(b"%PDF"):
            raise ConteudoInvalido("O arquivo não é um PDF.")
        from pypdf import PdfReader

        try:
            leitor = PdfReader(io.BytesIO(dados))
            if leitor.is_encrypted:
                raise ConteudoInvalido("PDF protegido por senha não é aceito.")
            partes = []
            for i, pag in enumerate(leitor.pages):
                if i >= 500:
                    break
                partes.append(pag.extract_text() or "")
            texto = "\n\n".join(partes)
        except ConteudoInvalido:
            raise
        except Exception as e:  # noqa: BLE001
            raise ConteudoInvalido("Não foi possível ler o PDF.") from e
    elif tipo == "docx":
        if not dados.startswith(b"PK"):
            raise ConteudoInvalido("O arquivo não é um DOCX.")
        _zip_seguro(dados)
        import docx

        try:
            d = docx.Document(io.BytesIO(dados))
        except Exception as e:  # noqa: BLE001
            raise ConteudoInvalido("Não foi possível ler o DOCX.") from e
        partes = [p.text for p in d.paragraphs]
        for tabela in d.tables[:50]:
            for linha in tabela.rows[:500]:
                partes.append(" | ".join(c.text.strip() for c in linha.cells))
        texto = "\n".join(partes)
    elif tipo == "apresentacao":
        if not dados.startswith(b"PK"):
            raise ConteudoInvalido("O arquivo não é um PPTX.")
        _zip_seguro(dados)
        texto = _apresentacao(dados)
    elif tipo == "planilha":
        texto = _planilha(dados)
    elif tipo == "dados":
        try:
            obj = json.loads(_texto(dados))
        except ValueError as e:
            raise ConteudoInvalido("JSON inválido.") from e
        texto = json.dumps(obj, ensure_ascii=False, indent=1)
    elif tipo in ("txt", "markdown", "texto"):
        if b"\x00" in dados[:4096]:
            raise ConteudoInvalido("O arquivo não parece texto.")
        texto = _texto(dados)
    else:
        raise ConteudoInvalido("Tipo não suportado.")
    texto = re.sub(r"[ \t]+", " ", texto).strip()
    if not texto:
        raise ConteudoInvalido("Nenhum texto encontrado no conteúdo (arquivo escaneado sem texto?).")
    return texto[:MAX_TEXTO]


def _texto_formas(formas) -> list[str]:
    saida: list[str] = []
    for f in formas:
        if getattr(f, "has_text_frame", False) and f.has_text_frame:
            t = f.text_frame.text.strip()
            if t:
                saida.append(t)
        if getattr(f, "has_table", False) and f.has_table:
            for linha in f.table.rows:
                saida.append(" | ".join(c.text.strip() for c in linha.cells))
        if getattr(f, "shapes", None) is not None and f.shape_type == 6:  # grupo
            saida.extend(_texto_formas(f.shapes))
    return saida


def _apresentacao(dados: bytes) -> str:
    from pptx import Presentation

    try:
        prs = Presentation(io.BytesIO(dados))
        partes: list[str] = []
        for i, slide in enumerate(prs.slides, start=1):
            if i > 300:
                break
            blocos = _texto_formas(slide.shapes)
            if slide.has_notes_slide:
                nota = slide.notes_slide.notes_text_frame.text.strip() if slide.notes_slide.notes_text_frame else ""
                if nota:
                    blocos.append(f"Anotações: {nota}")
            partes.append(f"Slide {i}:\n" + "\n".join(blocos))
    except Exception as e:  # noqa: BLE001
        raise ConteudoInvalido("Não foi possível ler o PPTX.") from e
    return "\n\n".join(partes)


def _planilha(dados: bytes) -> str:
    linhas: list[str] = []
    if dados.startswith(b"PK"):
        _zip_seguro(dados)
        import openpyxl

        try:
            wb = openpyxl.load_workbook(io.BytesIO(dados), read_only=True, data_only=True)
        except Exception as e:  # noqa: BLE001
            raise ConteudoInvalido("Não foi possível ler a planilha.") from e
        for ws in wb.worksheets[:20]:
            linhas.append(f"## Aba: {ws.title}")
            for i, row in enumerate(ws.iter_rows(values_only=True)):
                if i >= 5000:
                    break
                vals = ["" if v is None else str(v) for v in row[:40]]
                if any(vals):
                    linhas.append(" | ".join(vals))
        wb.close()
    else:
        leitor = csv.reader(io.StringIO(_texto(dados)))
        for i, row in enumerate(leitor):
            if i >= 20000:
                break
            linhas.append(" | ".join(row[:40]))
    return "\n".join(linhas)


class _Html(HTMLParser):
    IGNORAR = {"script", "style", "noscript", "template", "svg", "iframe", "object"}

    def __init__(self):
        super().__init__()
        self.partes: list[str] = []
        self.pular = 0

    def handle_starttag(self, tag, attrs):
        if tag in self.IGNORAR:
            self.pular += 1
        elif tag in ("p", "br", "li", "h1", "h2", "h3", "h4", "tr", "div"):
            self.partes.append("\n")

    def handle_endtag(self, tag):
        if tag in self.IGNORAR and self.pular:
            self.pular -= 1

    def handle_data(self, data):
        if not self.pular:
            self.partes.append(data)


async def baixar_link(url: str) -> tuple[str, str]:
    """(texto, tipo do conteúdo). Proteção SSRF e tamanho máximo."""
    maximo = get_config().link_max_mb * 1024 * 1024
    async with httpx.AsyncClient(timeout=20, follow_redirects=False, trust_env=False) as cli:
        try:
            resp = await ssrf.requisicao_segura(cli, "GET", url, headers={"User-Agent": "eduit-assistente/1.0",
                                                                         "Accept": "text/html,text/plain"},
                                                stream=True)
        except ssrf.UrlBloqueada as e:
            raise ConteudoInvalido(f"Link recusado: {e}") from e
        except httpx.HTTPError as e:
            raise ConteudoInvalido("Não foi possível baixar o link.") from e
        if resp.status_code != 200:
            await resp.aclose()
            raise ConteudoInvalido(f"O link respondeu HTTP {resp.status_code}.")
        tipo = (resp.headers.get("content-type") or "").split(";")[0].strip().lower()
        if tipo not in ("text/html", "text/plain", "text/markdown"):
            await resp.aclose()
            raise ConteudoInvalido("O link não é uma página de texto (HTML ou texto).")
        corpo = bytearray()
        async for p in resp.aiter_bytes():
            corpo += p
            if len(corpo) > maximo:
                await resp.aclose()
                raise ConteudoInvalido(f"Página maior que {get_config().link_max_mb} MB.")
    texto = _texto(bytes(corpo))
    if tipo == "text/html":
        p = _Html()
        p.feed(texto)
        texto = html.unescape("".join(p.partes))
    texto = re.sub(r"\n\s*\n+", "\n\n", re.sub(r"[ \t]+", " ", texto)).strip()
    if not texto:
        raise ConteudoInvalido("A página não tem texto.")
    return texto[:MAX_TEXTO], tipo
