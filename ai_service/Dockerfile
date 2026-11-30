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
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8090/health', timeout=4).status == 200 else 1)" || exit 1

CMD ["./iniciar.sh"]
