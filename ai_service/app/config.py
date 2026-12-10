"""Configuração do serviço do Assistente IA (tudo por variável de ambiente).

Os limites operacionais daqui são o teto de infraestrutura. O administrador ajusta
os limites de negócio (orçamento, tokens, ferramentas) pela tela, em `ai_settings`.
Nenhum segredo tem valor padrão.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _int(nome: str, padrao: int) -> int:
    try:
        return int(os.environ.get(nome, "").strip() or padrao)
    except ValueError:
        return padrao


def _float(nome: str, padrao: float) -> float:
    try:
        return float(os.environ.get(nome, "").strip() or padrao)
    except ValueError:
        return padrao


def _bool(nome: str, padrao: bool) -> bool:
    v = os.environ.get(nome, "").strip().lower()
    if not v:
        return padrao
    return v in ("1", "true", "sim", "yes", "on")


def _str(nome: str, padrao: str = "") -> str:
    return os.environ.get(nome, "").strip() or padrao


@dataclass
class Config:
    # Liga/desliga global do serviço (a flag do painel é ASSISTENTE_IA_ENABLED, no Flask).
    enabled: bool = field(default_factory=lambda: _bool("AI_SERVICE_ENABLED", True))
    database_url: str = field(default_factory=lambda: _str("AI_DATABASE_URL"))
    redis_url: str = field(default_factory=lambda: _str("AI_REDIS_URL"))
    # Prefixo de todas as chaves do assistente no Redis compartilhado.
    redis_prefix: str = field(default_factory=lambda: _str("AI_REDIS_PREFIX", "dczai:"))

    # Painel → serviço (token curto do navegador) e serviço → painel (gateway interno).
    token_secret: str = field(default_factory=lambda: _str("ASSISTENTE_IA_TOKEN_SECRET"))
    gateway_secret: str = field(default_factory=lambda: _str("ASSISTENTE_IA_GATEWAY_SECRET"))
    painel_internal_url: str = field(
        default_factory=lambda: _str("PAINEL_INTERNAL_URL", "http://127.0.0.1:5001").rstrip("/")
    )
    # Chave Fernet das credenciais dos MCPs. Fica fora do banco.
    credentials_key: str = field(default_factory=lambda: _str("AI_CREDENTIALS_KEY"))
    # MCP externo (mcp_service/) → busca na base de conhecimento (08/12/2026). Vazia = rota desligada (404).
    mcp_kb_secret: str = field(default_factory=lambda: _str("AI_MCP_KB_SECRET"))

    openai_api_key: str = field(default_factory=lambda: _str("OPENAI_API_KEY"))
    openai_base_url: str = field(default_factory=lambda: _str("OPENAI_BASE_URL"))
    # "openai" em produção; "fake" só em teste/carga (respostas simuladas, sem custo).
    llm_provider: str = field(default_factory=lambda: _str("AI_LLM_PROVIDER", "openai"))

    cors_origins: list[str] = field(
        default_factory=lambda: [o.strip() for o in _str("AI_CORS_ORIGINS").split(",") if o.strip()]
    )

    # Capacidade (configuração inicial do pedido; todos ajustáveis).
    max_sessions: int = field(default_factory=lambda: _int("AI_MAX_SESSIONS", 30))
    max_generations: int = field(default_factory=lambda: _int("AI_MAX_GENERATIONS", 20))
    max_generations_per_user: int = field(default_factory=lambda: _int("AI_MAX_GENERATIONS_PER_USER", 1))
    max_mcp_calls: int = field(default_factory=lambda: _int("AI_MAX_MCP_CALLS", 5))
    # O painel tem 4 threads no Gunicorn: o assistente nunca ocupa mais que isto delas.
    max_painel_calls: int = field(default_factory=lambda: _int("AI_MAX_PAINEL_CALLS", 2))
    # Conexões ao Postgres do assistente POR PROCESSO. Soma dos processos <= 5.
    db_pool_max: int = field(default_factory=lambda: _int("AI_DB_POOL_MAX", 2))
    db_timeout_s: float = field(default_factory=lambda: _float("AI_DB_TIMEOUT_S", 10))
    mcp_timeout_s: float = field(default_factory=lambda: _float("AI_MCP_TIMEOUT_S", 30))
    painel_timeout_s: float = field(default_factory=lambda: _float("AI_PAINEL_TIMEOUT_S", 30))
    run_timeout_s: float = field(default_factory=lambda: _float("AI_RUN_TIMEOUT_S", 120))
    openai_timeout_s: float = field(default_factory=lambda: _float("AI_OPENAI_TIMEOUT_S", 90))
    # Fila de espera por uma vaga de geração (backpressure).
    queue_max: int = field(default_factory=lambda: _int("AI_QUEUE_MAX", 10))
    queue_wait_s: float = field(default_factory=lambda: _float("AI_QUEUE_WAIT_S", 20))
    # Vida das vagas no Redis: processo que morre libera a vaga sozinho.
    slot_ttl_s: int = field(default_factory=lambda: _int("AI_SLOT_TTL_S", 60))
    rate_per_minute: int = field(default_factory=lambda: _int("AI_RATE_PER_MINUTE", 12))
    # Indexação (processo separado).
    index_concurrency: int = field(default_factory=lambda: _int("AI_INDEX_CONCURRENCY", 1))
    index_queue_max: int = field(default_factory=lambda: _int("AI_INDEX_QUEUE_MAX", 200))
    upload_max_mb: int = field(default_factory=lambda: _int("AI_UPLOAD_MAX_MB", 15))
    link_max_mb: int = field(default_factory=lambda: _int("AI_LINK_MAX_MB", 5))
    embedding_model: str = field(default_factory=lambda: _str("AI_EMBEDDING_MODEL", "text-embedding-3-small"))
    embedding_dims: int = field(default_factory=lambda: _int("AI_EMBEDDING_DIMS", 1536))

    # Anexos do chat (limites de infraestrutura; liga/desliga e retenção ficam em ai_settings).
    attach_image_max_mb: int = field(default_factory=lambda: _int("AI_ATTACH_IMAGE_MAX_MB", 16))
    attach_max_images: int = field(default_factory=lambda: _int("AI_ATTACH_MAX_IMAGES", 4))
    attach_max_files: int = field(default_factory=lambda: _int("AI_ATTACH_MAX_FILES", 3))
    attach_max_per_msg: int = field(default_factory=lambda: _int("AI_ATTACH_MAX_PER_MSG", 5))
    attach_file_text_chars: int = field(default_factory=lambda: _int("AI_ATTACH_FILE_TEXT_CHARS", 40000))
    attach_history_file_chars: int = field(default_factory=lambda: _int("AI_ATTACH_HISTORY_FILE_CHARS", 8000))
    attach_image_tokens: int = field(default_factory=lambda: _int("AI_ATTACH_IMAGE_TOKENS", 1500))
    # Cota de envio por usuário (os bytes vão para o Postgres compartilhado com o painel).
    attach_uploads_per_min: int = field(default_factory=lambda: _int("AI_ATTACH_UPLOADS_PER_MIN", 20))
    attach_max_loose: int = field(default_factory=lambda: _int("AI_ATTACH_MAX_LOOSE", 10))
    attach_max_mb_day: int = field(default_factory=lambda: _int("AI_ATTACH_MAX_MB_DAY", 100))

    # Análise de planilhas grandes (tudo roda no worker; a API só repassa pela fila do Redis).
    planilhas_dir: str = field(default_factory=lambda: _str("AI_PLANILHAS_DIR", "/tmp/dczai-planilhas"))
    planilhas_min_linhas: int = field(default_factory=lambda: _int("AI_PLANILHAS_MIN_LINHAS", 300))
    planilhas_max_linhas: int = field(default_factory=lambda: _int("AI_PLANILHAS_MAX_LINHAS", 200000))
    planilhas_concorrencia: int = field(default_factory=lambda: _int("AI_PLANILHAS_CONCORRENCIA", 2))
    planilhas_timeout_s: float = field(default_factory=lambda: _float("AI_PLANILHAS_TIMEOUT_S", 20))
    planilhas_memoria_mb: int = field(default_factory=lambda: _int("AI_PLANILHAS_MEMORIA_MB", 512))
    # Teto do disco temporário de UMA consulta (o que não cabe na memória); sem ele o DuckDB usa até 90% do disco.
    planilhas_temp_mb: int = field(default_factory=lambda: _int("AI_PLANILHAS_TEMP_MB", 1024))
    planilhas_espera_s: float = field(default_factory=lambda: _float("AI_PLANILHAS_ESPERA_S", 90))
    planilhas_preparo_s: float = field(default_factory=lambda: _float("AI_PLANILHAS_PREPARO_S", 45))
    planilhas_export_max: int = field(default_factory=lambda: _int("AI_PLANILHAS_EXPORT_MAX", 100000))
    # Prazo da exportação (XLSX), à parte da consulta; consulta + exportação cabem na espera da API.
    planilhas_export_s: float = field(default_factory=lambda: _float("AI_PLANILHAS_EXPORT_S", 60))
    # Chave do HMAC dos identificadores (cpf/telefone/email). Igual à do painel; fica fora do banco.
    ref_hash_key: bytes = field(default_factory=lambda: _str("ASSISTENTE_IA_REF_HASH_KEY").encode("utf-8"))
    # Teto do cache local das referências do painel (Parquet) no worker.
    ref_cache_mb: int = field(default_factory=lambda: _int("AI_REF_CACHE_MB", 1024))

    # Endereço público do CRM comercial, para os links dos negócios.
    bwipo_web_url: str = field(
        default_factory=lambda: _str("BWIPO_COMERCIAL_WEB_URL", "https://comercialcruzeiro.bwipo.com").rstrip("/")
    )
    # Só em teste local: permite MCP em localhost (nunca em produção).
    allow_private_mcp: bool = field(default_factory=lambda: _bool("AI_ALLOW_PRIVATE_URLS", False))

    def problemas(self) -> list[str]:
        """O que falta para o serviço operar (mostrado na Saúde, sem valores)."""
        faltam = []
        if not self.database_url:
            faltam.append("AI_DATABASE_URL")
        if not self.redis_url:
            faltam.append("AI_REDIS_URL")
        if len(self.token_secret) < 32:
            faltam.append("ASSISTENTE_IA_TOKEN_SECRET (mín. 32 caracteres)")
        if len(self.gateway_secret) < 32:
            faltam.append("ASSISTENTE_IA_GATEWAY_SECRET (mín. 32 caracteres)")
        if not self.credentials_key:
            faltam.append("AI_CREDENTIALS_KEY")
        if self.llm_provider == "openai" and not self.openai_api_key:
            faltam.append("OPENAI_API_KEY")
        if not self.ref_hash_key:
            faltam.append("ASSISTENTE_IA_REF_HASH_KEY (igual à do painel; sem ela a planilha não cruza CPF, "
                          "telefone e e-mail com as referências)")
        return faltam


_config: Config | None = None


def get_config() -> Config:
    global _config
    if _config is None:
        _config = Config()
    return _config


def set_config(cfg: Config) -> None:
    """Testes: troca a configuração do processo."""
    global _config
    _config = cfg
