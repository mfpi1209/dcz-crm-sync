#!/bin/sh
# Comando do container do servidor MCP externo (uvicorn, sem estado: pode ter vários processos).
set -e
exec uvicorn app.main:app --host 0.0.0.0 --port "${PORT:-8095}" \
    --workers "${MCP_WEB_WORKERS:-2}" --proxy-headers --forwarded-allow-ips "${MCP_FORWARDED_IPS:-127.0.0.1}" \
    --timeout-keep-alive 75 --no-server-header
