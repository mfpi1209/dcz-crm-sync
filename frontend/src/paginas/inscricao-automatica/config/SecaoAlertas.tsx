import { useState } from "react";
import { Selo } from "../Selo";
import { CLASSE_CAMPO } from "../ui/Campo";
import { Bloco, CfCheck, CfTexto, Grade, SubTitulo } from "./campos";
import { useCfg } from "./contexto";

const CAMPUS: [string, string][] = [["18", "18, UNICID EAD"], ["16", "16, Cruzeiro do Sul EAD"]];

/** Seção 4: aviso aos gestores, conferência no SIAA (polos e campus) e agente de manutenção. */
export function SecaoAlertas() {
  const { cfg, segredos, mudar } = useCfg();
  const alertas = (cfg.alertas ?? {}) as { roles?: string[] };
  const roles = alertas.roles ?? [];
  const campusPorPolo = (((cfg.siaa ?? {}) as { campusPorPolo?: Record<string, string> }).campusPorPolo ?? {}) as Record<string, string>;
  const [novoPolo, setNovoPolo] = useState("");
  const [novoCampus, setNovoCampus] = useState("18");
  const [erroPolo, setErroPolo] = useState("");

  const papel = (r: string, rotulo: string) => (
    <label key={r} className="inline-flex items-center gap-2 text-sm cursor-pointer">
      <input type="checkbox" checked={roles.includes(r)} onChange={(e) => mudar("alertas.roles", e.target.checked ? [...new Set([...roles, r])] : roles.filter((x) => x !== r))} />
      {rotulo} do CRM Bwipo
    </label>
  );

  function adicionar() {
    const polo = novoPolo.trim();
    if (!/^\d+$/.test(polo)) return setErroPolo("O id do polo tem só números.");
    setErroPolo("");
    mudar("siaa.campusPorPolo", { ...campusPorPolo, [polo]: novoCampus });
    setNovoPolo("");
  }

  return (
    <div className="flex flex-col gap-4">
      <Bloco
        titulo="Aviso aos gestores"
        descricao="Mensagem de WhatsApp com template aprovado na Meta, enviada pelo CRM Bwipo aos perfis escolhidos."
        selos={
          <Selo tom={segredos.alertaGestores ? "ok" : "atencao"} title="Envio controlado por ALERTA_GESTORES no servidor. Travado, o aviso aparece só em Eventos.">
            {segredos.alertaGestores ? "Envio liberado no servidor" : "Envio travado no servidor"}
          </Selo>
        }
      >
        <Grade>
          <CfTexto rotulo="Template" caminho="alertas.template" ajuda="Variáveis: o que aconteceu, motivo, quando, link do painel." />
          <CfTexto rotulo="Idioma do template" caminho="alertas.idioma" />
          <fieldset className="flex flex-col gap-1.5 border-0 p-0 m-0">
            <legend className="text-[11px] font-semibold uppercase tracking-wide p-0 mb-1" style={{ color: "var(--text-secondary)" }}>Quem recebe</legend>
            {papel("ADMIN", "Administradores")}
            {papel("MANAGER", "Gestores")}
          </fieldset>
          <CfTexto rotulo="Ou só estes usuários" caminho="alertas.userIds" tipo="lista" placeholder="ids do CRM Bwipo, separados por vírgula" />
        </Grade>
      </Bloco>

      <Bloco titulo="Conferência no SIAA" descricao="Confere se cada inscrição feita aparece no SIAA (relatório SVREL28), polo a polo.">
        <Grade>
          <CfTexto rotulo="Processo seletivo" caminho="siaa.processoSeletivo" ajuda="626 = 1º semestre de 2027." />
          <CfTexto rotulo="Conferir sozinho a cada" caminho="siaa.conferirACadaMin" tipo="num" min={0} max={1440} sufixo="min" ajuda="0 = só pelo botão." />
          <CfTexto rotulo="Conferir inscrições dos últimos" caminho="siaa.diasConferencia" tipo="num" min={1} max={90} sufixo="dias" />
        </Grade>
        <SubTitulo>Polos conferidos e campus no SIAA</SubTitulo>
        <div className="overflow-x-auto max-w-xl">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-left text-[11px] uppercase" style={{ color: "var(--text-secondary)" }}>
                <th className="py-1 pr-3">Polo (id)</th>
                <th className="py-1 pr-3">Campus</th>
                <th className="py-1"><span className="sr-only">Ações</span></th>
              </tr>
            </thead>
            <tbody>
              {Object.entries(campusPorPolo).map(([polo, campus]) => {
                const opcoes = [...CAMPUS];
                if (!["16", "18"].includes(String(campus))) opcoes.push([String(campus), String(campus)]);
                return (
                  <tr key={polo}>
                    <td className="py-1 pr-3 tabular-nums">{polo}</td>
                    <td className="py-1 pr-3">
                      <select className={CLASSE_CAMPO} aria-label={`Campus do polo ${polo}`} value={String(campus)} onChange={(e) => mudar("siaa.campusPorPolo", { ...campusPorPolo, [polo]: e.target.value })}>
                        {opcoes.map(([v, t]) => <option key={v} value={v}>{t}</option>)}
                      </select>
                    </td>
                    <td className="py-1">
                      <button
                        type="button"
                        className="controle"
                        aria-label={`Remover polo ${polo}`}
                        onClick={() => {
                          const resto = { ...campusPorPolo };
                          delete resto[polo];
                          mudar("siaa.campusPorPolo", resto);
                        }}
                      >
                        Remover
                      </button>
                    </td>
                  </tr>
                );
              })}
              {!Object.keys(campusPorPolo).length && (
                <tr><td colSpan={3} className="py-2 text-xs" style={{ color: "var(--text-muted)" }}>Nenhum polo na conferência.</td></tr>
              )}
            </tbody>
          </table>
        </div>
        <div className="flex items-end gap-2 flex-wrap">
          <input className={`${CLASSE_CAMPO} !w-32`} type="text" inputMode="numeric" placeholder="id do polo" aria-label="Id do polo" autoComplete="off" value={novoPolo} onChange={(e) => setNovoPolo(e.target.value)} />
          <select className={`${CLASSE_CAMPO} !w-auto`} aria-label="Campus" value={novoCampus} onChange={(e) => setNovoCampus(e.target.value)}>
            {CAMPUS.map(([v, t]) => <option key={v} value={v}>{t}</option>)}
          </select>
          <button type="button" className="controle" onClick={adicionar}>Adicionar polo</button>
        </div>
        {erroPolo && <p role="alert" className="text-xs font-semibold m-0" style={{ color: "var(--insa-err)" }}>{erroPolo}</p>}
      </Bloco>

      <Bloco titulo="Agente de manutenção" descricao="Verificação de mudanças na loja e nas telas, sem criar nada na VTEX ou no SIAA. A correção roda num branch separado e passa pelos testes antes de chegar a uma pessoa.">
        <Grade>
          <CfTexto rotulo="Verificar sozinho a cada" caminho="agente.verificarACadaMin" tipo="num" min={0} max={1440} sufixo="min" ajuda="0 = só pelo botão." />
          <CfCheck rotulo="Preparar a correção sozinho quando achar mudança" caminho="agente.corrigirSozinho" ajuda="Usa o Claude Code; tem custo por correção." />
          <CfTexto rotulo="Gasto máximo por correção" caminho="agente.orcamentoUsd" tipo="num" min={0.5} max={100} passo={0.5} sufixo="US$" />
        </Grade>
      </Bloco>
    </div>
  );
}
