"""Configuração do servidor MCP externo (tudo por variável de ambiente; nenhum segredo tem valor padrão).

Os limites daqui são o teto de infraestrutura. O administrador ajusta o resto pela tela
Gerenciamento MCP (tabela `mcp_settings`).
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from urllib.parse import urlparse


def _int(nome: str, padrao: int) -> int:
    try:
        return int(os.environ.get(nome, "").strip() or padrao)
    except ValueError:
        return padrao


def _bool(nome: str, padrao: bool) -> bool:
    v = os.environ.get(nome, "").strip().lower()
    if not v:
        return padrao
    return v in ("1", "true", "sim", "yes", "on")


def _str(nome: str, padrao: str = "") -> str:
    v = os.environ.get(nome, "").strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
        v = v[1:-1].strip()  # aspas coladas junto no painel do EasyPanel
    return v or padrao


def _lista(nome: str) -> list[str]:
    return [p.strip() for p in os.environ.get(nome, "").split(",") if p.strip()]


@dataclass
class Config:
    # Feature flag do serviço (a do painel é MCP_ENABLED, no Flask). Desligado: /mcp responde 503.
    enabled: bool = field(default_factory=lambda: _bool("MCP_SERVICE_ENABLED", False))
    database_url: str = field(default_factory=lambda: _str("MCP_DATABASE_URL"))
    redis_url: str = field(default_factory=lambda: _str("MCP_REDIS_URL"))
    redis_prefix: str = field(default_factory=lambda: _str("MCP_REDIS_PREFIX", "dczmcp:"))

    # Endereço público HTTPS do servidor (emissor do OAuth). O recurso MCP é <public_url>/mcp.
    public_url: str = field(default_factory=lambda: _str("MCP_PUBLIC_URL").rstrip("/"))
    # Painel: público (tela de login do OAuth) e interno (gateway).
    painel_public_url: str = field(default_factory=lambda: _str("PAINEL_PUBLIC_URL").rstrip("/"))
    painel_internal_url: str = field(
        default_factory=lambda: _str("PAINEL_INTERNAL_URL", "http://127.0.0.1:5001").rstrip("/"))
    # Serviço → painel (gateway e pedido de login) e painel → serviço (atestado e token da gestão).
    gateway_secret: str = field(default_factory=lambda: _str("MCP_GATEWAY_SECRET"))
    panel_token_secret: str = field(default_factory=lambda: _str("MCP_PANEL_TOKEN_SECRET"))

    # Base de conhecimento (Assistente IA). Sem URL ou segredo, as ferramentas de conhecimento ficam fora.
    ai_service_url: str = field(default_factory=lambda: _str("MCP_AI_SERVICE_URL").rstrip("/"))
    kb_secret: str = field(default_factory=lambda: _str("MCP_KB_SECRET"))
    # Só para "importar do Assistente IA" (leitura). Opcional.
    ai_database_url: str = field(default_factory=lambda: _str("MCP_AI_DATABASE_URL"))

    # Origens do painel que chamam a API de gestão (CORS) e hosts extras aceitos no /mcp.
    admin_origins: list[str] = field(default_factory=lambda: _lista("MCP_ADMIN_ORIGINS"))
    extra_hosts: list[str] = field(default_factory=lambda: _lista("MCP_ALLOWED_HOSTS"))

    # OAuth
    access_ttl_s: int = field(default_factory=lambda: _int("MCP_ACCESS_TTL_S", 3600))
    refresh_ttl_dias: int = field(default_factory=lambda: _int("MCP_REFRESH_TTL_DIAS", 30))
    code_ttl_s: int = field(default_factory=lambda: _int("MCP_CODE_TTL_S", 300))
    pedido_ttl_s: int = field(default_factory=lambda: _int("MCP_PEDIDO_TTL_S", 600))
    dcr_enabled: bool = field(default_factory=lambda: _bool("MCP_DCR_ENABLED", True))
    cimd_enabled: bool = field(default_factory=lambda: _bool("MCP_CIMD_ENABLED", True))
    max_clientes_dcr_dia: int = field(default_factory=lambda: _int("MCP_DCR_MAX_DIA", 200))
    # Por IP e por hora. As plataformas registram a partir de poucos IPs de saída: não deixar baixo demais.
    max_clientes_dcr_ip_hora: int = field(default_factory=lambda: _int("MCP_DCR_MAX_IP_HORA", 60))

    # Automação (n8n): só ADMIN da equipe de TI (categoria contém um destes termos).
    automacao_categorias: list[str] = field(default_factory=lambda: _lista("MCP_AUTOMACAO_CATEGORIAS") or ["TI"])
    automacao_max_dias: int = field(default_factory=lambda: _int("MCP_AUTOMACAO_MAX_DIAS", 180))
    n8n_hosts: list[str] = field(default_factory=lambda: _lista("MCP_N8N_HOSTS"))

    # Limites (proteção do painel: 1 worker, 4 threads)
    rate_usuario_min: int = field(default_factory=lambda: _int("MCP_RATE_USUARIO_MIN", 30))
    rate_cliente_min: int = field(default_factory=lambda: _int("MCP_RATE_CLIENTE_MIN", 120))
    rate_global_min: int = field(default_factory=lambda: _int("MCP_RATE_GLOBAL_MIN", 600))
    concorrencia_usuario: int = field(default_factory=lambda: _int("MCP_CONCORRENCIA_USUARIO", 2))
    max_painel_calls: int = field(default_factory=lambda: _int("MCP_MAX_PAINEL_CALLS", 2))
    painel_timeout_s: int = field(default_factory=lambda: _int("MCP_PAINEL_TIMEOUT_S", 25))
    painel_espera_s: int = field(default_factory=lambda: _int("MCP_PAINEL_ESPERA_S", 8))
    cache_ttl_s: int = field(default_factory=lambda: _int("MCP_CACHE_TTL_S", 60))
    confirmacao_ttl_s: int = field(default_factory=lambda: _int("MCP_CONFIRMACAO_TTL_S", 900))
    max_resposta_chars: int = field(default_factory=lambda: _int("MCP_MAX_RESPOSTA_CHARS", 60000))
    audit_dias: int = field(default_factory=lambda: _int("MCP_AUDITORIA_DIAS", 180))

    db_pool_max: int = field(default_factory=lambda: _int("MCP_DB_POOL_MAX", 3))
    db_timeout_s: int = field(default_factory=lambda: _int("MCP_DB_TIMEOUT_S", 10))
    # Testes locais com http://localhost: libera http no emissor e nos redirecionamentos (nunca em produção).
    dev_inseguro: bool = field(default_factory=lambda: _bool("MCP_DEV_INSEGURO", False))

    @property
    def resource_url(self) -> str:
        return f"{self.public_url}/mcp"

    @property
    def issuer(self) -> str:
        return self.public_url

    def hosts_permitidos(self) -> list[str]:
        hosts = []
        if self.public_url:
            h = urlparse(self.public_url).netloc
            hosts += [h, h + ":*"] if ":" not in h else [h]
        return hosts + self.extra_hosts

    def problemas(self) -> list[str]:
        faltam = []
        if not self.database_url:
            faltam.append("MCP_DATABASE_URL")
        if not self.redis_url:
            faltam.append("MCP_REDIS_URL")
        elif not self.redis_url.startswith(("redis://", "rediss://", "unix://")):
            faltam.append("MCP_REDIS_URL precisa começar com redis:// (copie a URL de ligação interna do Redis)")
        if self.database_url and not self.database_url.startswith(("postgres://", "postgresql://")):
            faltam.append("MCP_DATABASE_URL precisa começar com postgresql://")
        if not self.public_url:
            faltam.append("MCP_PUBLIC_URL")
        elif not self.public_url.startswith("https://") and not self.dev_inseguro:
            faltam.append("MCP_PUBLIC_URL precisa ser https://")
        if not self.painel_public_url:
            faltam.append("PAINEL_PUBLIC_URL")
        if len(self.gateway_secret) < 32:
            faltam.append("MCP_GATEWAY_SECRET (mín. 32 caracteres)")
        if len(self.panel_token_secret) < 32:
            faltam.append("MCP_PANEL_TOKEN_SECRET (mín. 32 caracteres)")
        if self.gateway_secret and self.gateway_secret == self.panel_token_secret:
            faltam.append("MCP_GATEWAY_SECRET e MCP_PANEL_TOKEN_SECRET precisam ser diferentes")
        return faltam


_cfg: Config | None = None


def get_config() -> Config:
    global _cfg
    if _cfg is None:
        _cfg = Config()
    return _cfg


def set_config(c: Config | None) -> None:
    """Testes."""
    global _cfg
    _cfg = c
