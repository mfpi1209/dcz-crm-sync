# Serviço do Assistente IA: imagem própria, deploy e ciclo de vida independentes do painel.
# Build (contexto = esta pasta):  docker build -t dcz-ai ai_service
# Papel do container (AI_ROLE): web (padrão, FastAPI) ou worker (indexação e monitoramento).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /srv

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY migrations ./migrations
COPY iniciar.sh .
RUN tr -d '\r' < iniciar.sh > /tmp/iniciar.sh && mv /tmp/iniciar.sh iniciar.sh && chmod +x iniciar.sh \
    && useradd --system --uid 10001 --no-create-home assistente
USER assistente

EXPOSE 8090
# Saúde conforme o papel: API = GET /health; worker (sem porta) = batimento recente (app/healthcheck.py).
HEALTHCHECK --interval=30s --timeout=5s --start-period=60s --retries=3 \
    CMD python -m app.healthcheck || exit 1

CMD ["./iniciar.sh"]
