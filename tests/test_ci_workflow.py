"""Fase 2 (26/11): o workflow de deploy roda o pytest antes do build.

Leitura de texto do YAML (sem PyYAML): confere só o que garante a regra
"teste falhou = sem imagem e sem deploy".
"""

from __future__ import annotations

import re
from pathlib import Path

WF = Path(__file__).resolve().parents[1] / ".github" / "workflows" / "deploy-easypanel.yml"
TEXTO = WF.read_text(encoding="utf-8")


def _job(nome: str) -> str:
    """Bloco do job `nome` (até o próximo job de 2 espaços de recuo ou o fim)."""
    m = re.search(rf"^  {nome}:\n(.*?)(?=^  [A-Za-z0-9_-]+:\n|\Z)", TEXTO, re.S | re.M)
    assert m, f"job {nome} não encontrado"
    return m.group(1)


def test_roda_em_push_e_em_pr_para_master():
    gatilhos = TEXTO.split("\nenv:", 1)[0]
    assert re.search(r"push:\n\s+branches: \[master\]", gatilhos)
    assert re.search(r"pull_request:\n\s+branches: \[master\]", gatilhos)


def test_job_de_testes_roda_pytest_na_versao_do_dockerfile():
    job = _job("testes")
    assert "python -m pytest tests" in job
    assert "pip install -r requirements.txt pytest" in job
    docker = (WF.parents[2] / "Dockerfile").read_text(encoding="utf-8")
    versao = re.search(r"FROM python:(\d+\.\d+)", docker).group(1)
    assert f'python-version: "{versao}"' in job


def test_job_de_testes_nao_usa_segredo_nem_postgres():
    job = _job("testes")
    assert "secrets." not in job
    assert "services:" not in job
    assert "_TEST_DSN" not in job


def test_job_do_pool_usa_so_postgres_descartavel():
    # Fase 2 (27/11): Postgres criado no próprio job (service container), sem segredo.
    job = _job("testes-pg")
    assert "secrets." not in job
    assert "image: postgres:" in job
    assert "host=localhost" in job
    assert "python -m pytest tests/test_db_pool.py" in job
    # referências do Assistente IA: só rodam com Postgres; no job "testes" pulam
    assert "python -m pytest tests/test_assistente_referencias.py" in job
    assert "REF_TEST_DSN" in job


def test_build_e_deploy_dependem_dos_testes_e_nao_rodam_em_pr():
    job = _job("build-and-deploy")
    assert re.search(r"^    needs: \[testes, testes-pg, front\]$", job, re.M)
    assert "if: github.event_name != 'pull_request'" in job
    # build, push e webhook continuam dentro do job que depende dos testes
    assert "docker/build-push-action" in job
    assert "secrets.PAINEL_EDUIT_TOKEN" in job
    # 30/11: o Assistente IA tem imagem própria (job ai-servico-deploy). São 2 build-push no
    # arquivo, cada um só no job que depende dos testes do próprio serviço.
    # 08/12: o MCP externo também (job mcp-servico-deploy): 3 build-push no arquivo.
    assert TEXTO.count("docker/build-push-action") == 3
    assert "docker/build-push-action" in _job("ai-servico-deploy")
    assert "docker/build-push-action" in _job("mcp-servico-deploy")
    assert TEXTO.count("secrets.PAINEL_EDUIT_TOKEN") == 1


def test_assistente_ia_tem_ci_proprio_e_nao_trava_o_painel():
    testes = _job("ai-servico-testes")
    deploy = _job("ai-servico-deploy")
    assert "pgvector/pgvector:pg17" in testes and "secrets." not in testes
    assert re.search(r"^    needs: \[ai-servico-testes\]$", deploy, re.M)
    assert "if: github.event_name != 'pull_request'" in deploy
    assert "context: ai_service" in deploy and "group: deploy-assistente-ia" in deploy
    # o deploy do painel não depende do assistente
    assert "ai-servico" not in _job("build-and-deploy")


def test_fila_de_deploy_so_no_job_de_deploy():
    # Concorrência no nível do workflow faria um PR substituir um deploy pendente.
    cabecalho = TEXTO.split("\njobs:", 1)[0]
    assert "concurrency:" not in cabecalho
    assert "group: deploy-easypanel" in _job("build-and-deploy")


def test_deploy_tambem_atualiza_o_worker_quando_configurado():
    # Fase 3 (27/11): o worker é outro serviço do EasyPanel com a mesma imagem.
    job = _job("build-and-deploy")
    assert "secrets.PAINEL_WORKER_DEPLOY_HOOK" in job
    passo = job.split("Call EasyPanel deploy webhook (worker)", 1)[1]
    sem_segredo = passo.split("\n          fi\n", 1)[0]
    assert "exit 0" in sem_segredo   # sem segredo: só aviso, não falha o deploy
    assert "secrets.PAINEL_WORKER_DEPLOY_HOOK" not in _job("testes")


def test_front_novo_testado_antes_do_deploy():
    # Fase 4 (27/11): tipos, testes e build do frontend/ no CI; o deploy depende deles.
    job = _job("front")
    assert "npm ci" in job and "npm run typecheck" in job and "npm test" in job and "npm run build" in job
    assert "secrets." not in job


def test_imagem_montada_no_pr_sem_publicar():
    job = _job("imagem-pr")
    assert "if: github.event_name == 'pull_request'" in job
    assert "docker build" in job
    assert "push" not in job and "secrets." not in job

def test_mcp_externo_tem_ci_proprio_e_nao_trava_o_painel():
    testes = _job("mcp-servico-testes")
    deploy = _job("mcp-servico-deploy")
    assert "image: postgres:" in testes and "secrets." not in testes
    assert "MCP_TEST_DATABASE_URL" in testes
    assert re.search(r"^    needs: \[mcp-servico-testes\]$", deploy, re.M)
    assert "if: github.event_name != 'pull_request'" in deploy
    assert "context: mcp_service" in deploy and "group: deploy-mcp-externo" in deploy
    assert "secrets.MCP_SERVICE_DEPLOY_HOOK" in deploy
    assert "mcp-servico" not in _job("build-and-deploy")
