"""Anexos do chat: migration, configuração e (nas próximas tarefas) o pipeline."""
from __future__ import annotations

from app import settings_store
from app.config import get_config


async def test_migration_e_configuracao_de_anexos(ambiente):
    async with ambiente["pool"].acquire() as c:
        for t in ("ai_attachments", "ai_attachment_blobs", "ai_message_attachments"):
            assert await c.fetchval("SELECT to_regclass($1)", t) is not None
    s = await settings_store.todas()
    assert s["attachments_enabled"] is False
    assert s["attachments_retention_days"] == 90
    assert s["max_input_tokens"] == 40000
    assert get_config().attach_image_max_mb == 16


# ---------------------------------------------------------------- ingestão
import io
import re

import pytest
from PIL import Image

from app.anexos import ingestao
from app.knowledge.extract import ConteudoInvalido


def test_imagem_png_recodificada_sem_exif():
    im = Image.new("RGB", (3000, 1500), (10, 120, 200))
    exif = Image.Exif()
    exif[0x010F] = "CameraMarca"
    buf = io.BytesIO()
    im.save(buf, "JPEG", exif=exif)
    p = ingestao.preparar("foto.jpg", buf.getvalue())
    assert p.tipo == "imagem" and p.largura == 3000 and p.altura == 1500
    saida = Image.open(io.BytesIO(p.para_modelo))
    assert max(saida.size) == 2048
    assert len(saida.getexif()) == 0
    assert len(Image.open(io.BytesIO(p.original)).getexif()) > 0
    assert len(p.sha256) == 64


def test_imagem_acima_de_16mb_recusada():
    dados = b"\xff\xd8\xff" + b"0" * (16 * 1024 * 1024 - 2)
    assert len(dados) == 16 * 1024 * 1024 + 1
    with pytest.raises(ConteudoInvalido, match="16 MB"):
        ingestao.preparar("grande.jpg", dados)


def test_bomba_de_pixels_recusada():
    buf = io.BytesIO()
    antigo = Image.MAX_IMAGE_PIXELS
    Image.MAX_IMAGE_PIXELS = None
    try:
        Image.new("L", (20000, 20000), 0).save(buf, "PNG")
    finally:
        Image.MAX_IMAGE_PIXELS = antigo
    with pytest.raises(ConteudoInvalido, match="pixels"):
        ingestao.preparar("bomba.png", buf.getvalue())


def test_extensao_trocada_recusada():
    with pytest.raises(ConteudoInvalido, match="não é uma imagem PNG, JPG ou WEBP"):
        ingestao.preparar("foto.png", b"MZ\x90\x00" + b"\x00" * 100)
    with pytest.raises(ConteudoInvalido):
        ingestao.preparar("dados.xlsx", b"PK\x03\x04" + b"\x00" * 100)
    with pytest.raises(ConteudoInvalido):
        ingestao.preparar("foto.jpg", b"\x00\x00\x00\x18ftypheic" + b"\x00" * 100)


def test_pptx_texto_dos_slides():
    from pptx import Presentation

    prs = Presentation()
    for titulo, nota in (("Matrículas 2026", "Falar da meta"), ("Evasão", "Citar o caso")):
        s = prs.slides.add_slide(prs.slide_layouts[5])
        s.shapes.title.text = titulo
        s.notes_slide.notes_text_frame.text = nota
    buf = io.BytesIO()
    prs.save(buf)
    p = ingestao.preparar("apresentacao.pptx", buf.getvalue())
    assert p.tipo == "arquivo" and p.formato == "apresentacao"
    assert "Slide 1:" in p.texto and "Slide 2:" in p.texto
    assert "Matrículas 2026" in p.texto and "Falar da meta" in p.texto


def test_planilha_linhas():
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Nome", "Valor"])
    for i in range(29):
        ws.append([f"Aluno {i}", i])
    buf = io.BytesIO()
    wb.save(buf)
    p = ingestao.preparar("alunos.xlsx", buf.getvalue())
    assert p.linhas == 30
    assert "Nome | Valor" in p.texto


def test_pdf_sem_texto_mensagem_propria():
    from pypdf import PdfWriter

    w = PdfWriter()
    w.add_blank_page(width=100, height=100)
    buf = io.BytesIO()
    w.write(buf)
    pdf = buf.getvalue()
    with pytest.raises(ConteudoInvalido, match="Mande as páginas como imagem"):
        ingestao.preparar("scan.pdf", pdf)


def test_nome_de_print_colado():
    assert re.match(r"^print-\d{8}-\d{6}\.png$", ingestao.nome_seguro("image.png", "image/png"))
    assert re.match(r"^print-\d{8}-\d{6}\.png$", ingestao.nome_seguro("", "image/png"))
    assert ingestao.nome_seguro("../../etc/relatorio\x00.xlsx", "") == "relatorio.xlsx"
    assert len(ingestao.nome_seguro("a" * 300 + ".pdf", "application/pdf")) <= 120
