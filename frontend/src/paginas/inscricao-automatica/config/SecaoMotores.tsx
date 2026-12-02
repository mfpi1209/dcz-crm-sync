import { NOME_MOTOR } from "../ui/formato";
import { Bloco, CfCheck, CfEscolha, CfTexto, Grade } from "./campos";
import { useCfg } from "./contexto";

/** Seção 1: ordem dos motores, contingência, estratégia, ritmo, fila e desligamento automático. */
export function SecaoMotores() {
  const { cfg, mudar } = useCfg();
  const motores = (cfg.motores ?? {}) as { ordem?: string[]; habilitados?: string[] };
  const ordem = motores.ordem ?? [];
  const habilitados = motores.habilitados ?? [];

  function mover(i: number, d: number) {
    const o = [...ordem];
    [o[i], o[i + d]] = [o[i + d], o[i]];
    mudar("motores.ordem", o);
  }
  function ativar(n: string, on: boolean) {
    mudar("motores.habilitados", on ? [...new Set([...habilitados, n])] : habilitados.filter((x) => x !== n));
  }

  return (
    <div className="flex flex-col gap-4">
      <Bloco titulo="Ordem de execução" descricao="Quem tenta primeiro e quem assume se ele falhar por erro técnico. Regra de negócio (ex.: CPF já inscrito) não passa para o outro motor.">
        <ol className="list-none p-0 m-0 flex flex-col gap-2" aria-label="Ordem dos motores">
          {ordem.map((n, i) => (
            <li key={n} className="flex items-center gap-3 flex-wrap rounded-[10px] px-3 py-2" style={{ border: "1px solid var(--border)" }}>
              <span className="font-bold" style={{ color: "var(--primary)" }}>{i + 1}</span>
              <span className="flex-1 min-w-[10rem]">
                <strong style={{ color: "var(--text-primary)" }}>{NOME_MOTOR[n] ?? n}</strong>
                <span className="block text-[0.72rem]" style={{ color: "var(--text-muted)" }}>
                  {n === "api" ? "Chamadas diretas, cerca de 2 min" : "Navegador simulando a tela, cerca de 6 min"}
                </span>
              </span>
              <label className="inline-flex items-center gap-1.5 text-sm cursor-pointer">
                <input type="checkbox" checked={habilitados.includes(n)} onChange={(e) => ativar(n, e.target.checked)} aria-label={`${NOME_MOTOR[n] ?? n} ativo`} />
                Ativo
              </label>
              <button type="button" className="controle" disabled={i === 0} onClick={() => mover(i, -1)} aria-label={`Subir ${NOME_MOTOR[n] ?? n}`}>
                <span className="material-symbols-outlined" aria-hidden>arrow_upward</span>
              </button>
              <button type="button" className="controle" disabled={i === ordem.length - 1} onClick={() => mover(i, 1)} aria-label={`Descer ${NOME_MOTOR[n] ?? n}`}>
                <span className="material-symbols-outlined" aria-hidden>arrow_downward</span>
              </button>
            </li>
          ))}
        </ol>
        <Grade>
          <CfCheck rotulo="Usar o segundo motor como contingência" caminho="motores.fallback" ajuda="Desmarcado, a inscrição para no primeiro motor." />
          <CfEscolha rotulo="Como escolher o primeiro" caminho="motores.estrategia" opcoes={[["ordem", "Sempre a ordem acima"], ["auto", "O que tiver acertado mais nas últimas 20"]]} />
        </Grade>
      </Bloco>

      <Bloco titulo="Ritmo da inscrição" descricao="Pausas entre as etapas. Mais lento parece mais humano e sobrecarrega menos a loja; o lote validado usou 19 s no HTTP.">
        <Grade>
          <CfTexto rotulo="Pausa entre etapas no HTTP" caminho="timer.passoMsApi" tipo="seg" min={0} max={120} sufixo="segundos" ajuda="5 pausas por inscrição." />
          <CfTexto rotulo="Ritmo do Playwright" caminho="timer.ritmoBrowser" tipo="num" min={0.1} max={5} passo={0.1} sufixo="× as esperas" ajuda="1 é o normal; 2 deixa tudo duas vezes mais lento." />
          <CfTexto rotulo="Atraso entre ações no Playwright" caminho="timer.slowMoBrowserMs" tipo="num" min={0} max={5000} sufixo="ms" />
        </Grade>
      </Bloco>

      <Bloco titulo="Fila" descricao="Quantas inscrições rodam ao mesmo tempo. Todas usam o mesmo login de atendente; comece com 1 e suba aos poucos.">
        <Grade>
          <CfTexto rotulo="Inscrições ao mesmo tempo" caminho="fila.concorrencia" tipo="num" min={1} max={10} />
          <CfTexto rotulo="Limite da fila" caminho="fila.maxFila" tipo="num" min={1} max={100000} ajuda="Acima disso o CRM Bwipo recebe 'fila cheia' e tenta de novo." />
        </Grade>
      </Bloco>

      <Bloco titulo="Desligamento automático" descricao="Quando a inscrição começa a falhar, a automação desliga sozinha, os leads voltam para o processo manual e os gestores são avisados. Religar é sempre manual.">
        <Grade>
          <CfCheck rotulo="Desligar automaticamente" caminho="turnOff.ativo" />
          <CfTexto rotulo="Falhas seguidas para desligar" caminho="turnOff.falhasSeguidas" tipo="num" min={1} max={100} ajuda="Conta só quando todos os motores falharam." />
          <CfTexto rotulo="Ou taxa de falha acima de" caminho="turnOff.taxaMax" tipo="pct" min={1} max={100} sufixo="%" />
          <CfTexto rotulo="Nas últimas" caminho="turnOff.janela" tipo="num" min={1} max={500} sufixo="inscrições" />
          <CfTexto rotulo="Mínimo de inscrições para avaliar a taxa" caminho="turnOff.minAmostras" tipo="num" min={1} max={500} />
          <CfCheck rotulo="Pedido sem SIAA conta como falha" caminho="turnOff.contarRevisao" ajuda="Recomendado: é o sinal de que o vínculo quebrou." />
          <CfCheck rotulo="Desativar a regra no CRM Bwipo ao desligar" caminho="turnOff.desativarRegraCrm" />
          <CfCheck rotulo="Avisar os gestores ao desligar e religar" caminho="turnOff.alertarGestores" />
        </Grade>
      </Bloco>
    </div>
  );
}
