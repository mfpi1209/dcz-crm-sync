# Roda o painel em http://127.0.0.1:5001 para conferir telas antes do commit.
# Usa o .env do checkout principal (banco de produção, pedido de 09/12/2026), sem copiá-lo, e:
#   - AGENDADOR=nenhum: nenhum job (Kommo, Bwipo, e-mails...) roda nesta máquina;
#   - DEV_SKIP_AUTH=1: entra como admin "dev" sem senha (só local).
# Nunca ligue INAD_HIST_PERMITIR_DATA aqui: com o banco de produção, criaria rodadas com data falsa.
# O front precisa do build: cd frontend; npm run build.
# Sem segredos neste arquivo.
param([string]$Python = "python")
$ErrorActionPreference = "Stop"
$raiz = Split-Path -Parent $PSScriptRoot
$envArquivo = Join-Path $raiz ".env"
if (-not (Test-Path $envArquivo)) {
    $comum = (git -C $raiz rev-parse --git-common-dir)
    $envArquivo = Join-Path (Split-Path -Parent $comum) ".env"
}
$env:AGENDADOR = "nenhum"
$env:DEV_SKIP_AUTH = "1"
$env:PAINEL_ENV_ARQUIVO = $envArquivo
Remove-Item Env:INAD_HIST_PERMITIR_DATA -ErrorAction SilentlyContinue
Set-Location $raiz
& $Python -c "import os, runpy; from dotenv import load_dotenv; load_dotenv(os.environ['PAINEL_ENV_ARQUIVO']); runpy.run_path('app.py', run_name='__main__')"
