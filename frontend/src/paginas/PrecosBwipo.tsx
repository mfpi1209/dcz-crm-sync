import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useRef, useState } from "react";
import { api } from "../api";
import { Indicador } from "./precos-bwipo/comum";
import { CartaoDuplicatas } from "./precos-bwipo/Duplicatas";
import { CartaoGraduacao, CursosPlanilha, ResumoPlanilha, useGraduacao } from "./precos-bwipo/Graduacao";
import { Historico } from "./precos-bwipo/Historico";
import { CartaoCorporativa, CartaoIaPos } from "./precos-bwipo/IaPos";
import { Log, useLog } from "./precos-bwipo/Log";
import { CartaoPos } from "./precos-bwipo/Pos";
import { ehBase, num, opcoesHistorico } from "./precos-bwipo/regras";
import type { Painel } from "./precos-bwipo/tipos";

/**
 * Preços dos cursos / Bwipo (página `precos_bwipo`). Mesmas rotas e mesmas regras da
 * tela antiga (templates/partials/_precos_bwipo.html + static/js/precos_bwipo.js);
 * as contas e a permissão ficam em routes/bwipo_precos.py e routes/atualizar_preco_app.py.
 * Não há modo admin: quem tem a página vê tudo (o servidor confere).
 *
 * Leitura automática só do painel (histórico e indicadores). Tudo que grava (CRM, sites,
 * IA, histórico, Pós, duplicatas) só sai por clique, com a mesma confirmação da antiga.
 */
export function PrecosBwipo() {
  const [linhasLog, logar] = useLog();
  // "" = sem ?canal (o servidor usa o Balcão Estratégico), como a primeira busca da antiga.
  const [canal, setCanal] = useState("");

  const painelQ = useQuery({
    queryKey: ["precos-bwipo", "painel", canal],
    queryFn: ({ signal }) =>
      api<Painel>("/api/bwipo-precos/painel" + (canal ? "?canal=" + encodeURIComponent(canal) : ""), { signal }),
  });
  // Sem dados da cota anterior enquanto a nova carrega (indicadores em "—" e "Carregando…");
  // só as opções do seletor ficam, para ele não esvaziar.
  const painel = painelQ.isError ? undefined : painelQ.data;
  const ultimosCanais = useRef<Painel["canais"]>([]);
  if (painel) ultimosCanais.current = painel.canais ?? [];
  const opcoes = opcoesHistorico(ultimosCanais.current);
  const canalVisto =
    canal && opcoes.some((o) => o.canal === canal) ? canal : (opcoes.find((o) => ehBase(o.canal)) ?? opcoes[0])?.canal ?? canal;

  const cliente = useQueryClient();
  // Depois de gravar, relê com ?canal=<cota do seletor> (o bpPainel lia sel.value).
  const g = useGraduacao(logar, () => {
    if (canalVisto !== canal) setCanal(canalVisto);
    void cliente.invalidateQueries({ queryKey: ["precos-bwipo", "painel", canalVisto], exact: true });
  });

  const kpi = (n: number | undefined) => (n == null ? "—" : num(n));

  return (
    <div className="flex flex-col gap-5 max-w-6xl">
      <p className="text-sm max-w-2xl -mb-1" style={{ color: "var(--text-muted)" }}>
        Graduação atualiza o CRM, os sites, a IA e o histórico. Pós-Graduação atualiza o CRM e os sites Wix.
        A IA da Pós (base e Salesbot) e a Educação Corporativa têm o próprio cartão, como na antiga Atualizar Preço.
      </p>

      <div className="grid grid-cols-3 gap-3">
        <Indicador rotulo="Mais barato" valor={kpi(painel?.caiu)} cor="var(--positivo)" />
        <Indicador rotulo="Mais caro" valor={kpi(painel?.subiu)} cor="var(--negativo)" />
        <Indicador rotulo="Igual ao anterior" valor={kpi(painel?.igual)} />
      </div>

      <CartaoGraduacao g={g} />
      <CartaoPos logar={logar} />
      <CartaoIaPos logar={logar} />
      <CartaoCorporativa logar={logar} />
      <Log linhas={linhasLog} />
      <ResumoPlanilha g={g} canalHistorico={canalVisto} historico={painel?.linhas ?? []} />
      <CursosPlanilha g={g} />
      <CartaoDuplicatas logar={logar} />
      <Historico canais={ultimosCanais.current} painel={painel} erro={painelQ.error} carregando={painelQ.isFetching} canal={canalVisto} onCanal={setCanal} />
    </div>
  );
}
