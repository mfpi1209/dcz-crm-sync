"""Ferramentas de dados do painel (só leitura). Cada uma chama o gateway interno do Flask,
que roda a MESMA rota do dashboard com a sessão do usuário e aplica o escopo antes de
devolver. Nenhuma faz cálculo comercial aqui: os números são os do painel.
"""
from __future__ import annotations

from .. import painel
from .base import DATA, ErroFerramenta, Ferramenta, Resultado


def _obj(props: dict, required: list[str] | None = None) -> dict:
    return {"type": "object", "properties": props, "required": required or [], "additionalProperties": False}


PAGINA = {"type": "integer", "minimum": 1, "maximum": 200, "description": "Página (50 itens por página)"}
NIVEL = {"type": "string", "enum": ["Graduação", "Pós-Graduação"]}

# nome -> (recurso, rótulo de status, descrição, parâmetros, pesada)
CATALOGO: dict[str, tuple[str, str, str, dict, bool]] = {
    "painel_vendas_resumo": (
        "vendas", "Consultando indicadores",
        "Matrículas (vendas) do Dashboard Comercial Bwipo no período: totais, em curso, evasão, conversão, "
        "ticket, comparativos e ranking por consultor, já limitados ao que o usuário pode ver. "
        "Mesma regra do dashboard (venda = matrícula no SIAA).",
        _obj({"dt_ini": DATA, "dt_fim": DATA, "polo": {"type": "string", "maxLength": 120}, "nivel": NIVEL},
             ["dt_ini", "dt_fim"]),
        False,
    ),
    "painel_vendas_matriculas": (
        "vendas", "Consultando matrículas",
        "Lista de matrículas (RGM, aluno, situação, data, polo, nível, curso, consultor) do Dashboard Comercial "
        "Bwipo no período, paginada. Sem CPF, telefone ou e-mail.",
        _obj({"dt_ini": DATA, "dt_fim": DATA, "consultor": {"type": "string", "maxLength": 120},
              "situacao": {"type": "string", "maxLength": 40}, "pagina": PAGINA}, ["dt_ini", "dt_fim"]),
        False,
    ),
    "painel_consultar_rgm": (
        "vendas", "Consultando matrícula",
        "Quem fica com a venda de um RGM (8 dígitos) e por qual regra, como no 'Consultar RGM' do dashboard.",
        _obj({"rgm": {"type": "string", "pattern": r"\d{8}"}}, ["rgm"]),
        False,
    ),
    "painel_performance": (
        "performance", "Consultando performance",
        "Minha Performance de um consultor na campanha: matrículas, meta, nível atingido, projeção, PIX, "
        "premiação e posição. Consultor só vê a própria; coordenador, a da equipe. Sem kommo_uid = o próprio usuário.",
        _obj({"kommo_uid": {"type": "integer", "minimum": 1}, "campanha_id": {"type": "integer", "minimum": 1}}),
        False,
    ),
    "painel_metas": (
        "metas", "Consultando metas",
        "Metas (meta, intermediária, supermeta) dos consultores no período, limitadas ao escopo do usuário.",
        _obj({"dt_ini": DATA, "dt_fim": DATA}, ["dt_ini", "dt_fim"]),
        False,
    ),
    "painel_campanhas": (
        "premiacoes", "Consultando campanhas",
        "Campanhas de premiação (nome, período, se está ativa).",
        _obj({}),
        False,
    ),
    "painel_precos": (
        "precos", "Consultando preços",
        "Preços dos cursos de graduação por canal (base, desconto, final, variação), da tela Preços Bwipo. "
        "Use 'busca' com parte do nome do curso.",
        _obj({"canal": {"type": "string", "maxLength": 60}, "busca": {"type": "string", "maxLength": 80},
              "pagina": PAGINA}),
        False,
    ),
    "painel_polos_filtros": (
        "polos_cursos", "Consultando polos",
        "Polos, níveis e ciclos usados nos filtros do comercial.",
        _obj({}),
        False,
    ),
    "painel_academico_resumo": (
        "academico", "Consultando dados acadêmicos",
        "Resumo acadêmico do último upload de Matriculados (totais por situação, nível, polo, tipo). "
        "Pode demorar quando o filtro não está em cache.",
        _obj({"ciclo": {"type": "string", "maxLength": 20}, "nivel": NIVEL}),
        True,
    ),
    "painel_inadimplencia": (
        "financeiro", "Consultando inadimplência",
        "Indicadores de inadimplência do último snapshot (taxa, inadimplentes, em curso). Dado agregado da empresa.",
        _obj({}),
        False,
    ),
    "painel_repasse": (
        "financeiro", "Consultando repasse",
        "Repasse do consultor no ciclo (alunos e valor de repasse), como na tela Repasse. "
        "Consultor só vê o próprio.",
        _obj({"kommo_uid": {"type": "integer", "minimum": 1}, "ciclo": {"type": "string", "maxLength": 20},
              "tipo": {"type": "string", "maxLength": 40}}),
        False,
    ),
    "painel_inscricoes_resumo": (
        "inscricoes", "Consultando inscrições",
        "Indicadores das inscrições no período (totais, tipo, departamento, erros), sem dados pessoais.",
        _obj({"de": DATA, "ate": DATA}),
        False,
    ),
    "painel_meus_chamados": (
        "operacional", "Consultando chamados",
        "Chamados de TI/Marketing abertos pelo próprio usuário (status, título, datas).",
        _obj({"status": {"type": "string", "maxLength": 40}}),
        False,
    ),
}


def ferramentas() -> list[Ferramenta]:
    out = []
    for nome, (recurso, rotulo, desc, params, pesada) in CATALOGO.items():
        out.append(Ferramenta(
            nome=nome, descricao=desc, parametros=params, recurso=recurso, origem="painel",
            classificacao="leitura", rotulo_status=rotulo, executar=_executor(nome, pesada),
            extra={"pesada": pesada},
        ))
    return out


def _executor(nome: str, pesada: bool):
    async def executar(ctx, args: dict, escopo, f=None) -> Resultado:
        try:
            r = await painel.ferramenta(ctx.usuario.id, nome, args, escopo.para_token(), pesada=pesada)
        except painel.PainelErro as e:
            status = "negado" if e.status == 403 else ("timeout" if e.status == 504 else "erro")
            raise ErroFerramenta(e.mensagem, status) from e
        return Resultado(
            dados=r.get("dados"),
            fontes=[{"tipo": "painel", "titulo": r.get("fonte") or nome, "link": r.get("link")}],
            escopos=[escopo.tag()] + list(r.get("escopos") or []),
            sem_resultado=bool(r.get("vazio")),
        )
    return executar
