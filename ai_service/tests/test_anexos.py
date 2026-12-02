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
