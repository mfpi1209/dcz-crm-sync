# Roda o painel em http://127.0.0.1:5001 para conferir telas antes do commit.
# Usa o .env de sempre (banco de produção, pedido de 09/12/2026), mas:
#   - AGENDADOR=nenhum: nenhum job (Kommo, Bwipo, e-mails...) roda nesta máquina;
#   - DEV_SKIP_AUTH=1: entra como admin "dev" sem senha (só local).
# Nunca ligue INAD_HIST_PERMITIR_DATA aqui: com o banco de produção, criaria rodadas com data falsa.
# Sem segredos neste arquivo.
$ErrorActionPreference = "Stop"
$raiz = Split-Path -Parent $PSScriptRoot
$env:AGENDADOR = "nenhum"
$env:DEV_SKIP_AUTH = "1"
Remove-Item Env:INAD_HIST_PERMITIR_DATA -ErrorAction SilentlyContinue
Set-Location $raiz
python app.py
