#!/bin/sh
# Comando do container do Assistente IA. A mesma imagem serve aos dois serviços do EasyPanel:
#   AI_ROLE=worker -> processo de fundo (indexação da base e monitoramento dos MCPs), sem porta
#   qualquer outro -> API (uvicorn), com AI_WEB_WORKERS processos (padrão 2)
set -e
if [ "$AI_ROLE" = "worker" ]; then
    exec python -m app.worker
fi
exec uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8090}" \
    --workers "${AI_WEB_WORKERS:-2}" --proxy-headers --forwarded-allow-ips "${AI_FORWARDED_IPS:-*}" \
    --timeout-keep-alive 75 --no-server-header
