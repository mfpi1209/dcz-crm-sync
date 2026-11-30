import { useQuery } from "@tanstack/react-query";
import { useState } from "react";
import { chamar } from "../api";
import { RAIZ } from "../chaves";
import { Selo, type Tom } from "../Selo";
import { Alerta } from "../ui/Alerta";
import { Campo, CLASSE_CAMPO } from "../ui/Campo";
import { quando } from "../ui/formatoNova";

const TIPOS: Record<string, string> = {
  "": "Todos",
  automacao_desligada: "Desligamentos",
  automacao_ligada: "Religamentos",
  alerta: "Avisos aos gestores",
  crm1: "CRM Bwipo",
  job: "Inscrições",
  conferencia: "Conferência SIAA",
  config_alterada: "Configuração",
  agente: "Agente",
};
const NIVEL: Record<string, { tom: Tom; rotulo: string }> = {
  erro: { tom: "erro", rotulo: "Erro" },
  aviso: { tom: "atencao", rotulo: "Atenção" },
  info: { tom: "neutro", rotulo: "Info" },
};

interface Evento {
  em?: string;
  nivel?: string;
  mensagem?: string;
  dados?: { ultimosErros?: { code?: string; engine?: string }[] };
}

export function Eventos() {
  const [tipo, setTipo] = useState("");
  const [nivel, setNivel] = useState("");
  const qs = new URLSearchParams(Object.entries({ tipo, nivel, limite: "200" }).filter(([, v]) => v)).toString();
  const q = useQuery({
    queryKey: [RAIZ, "manutencao", "eventos", qs],
    queryFn: () => chamar<{ eventos?: Evento[] }>(`orq/eventos?${qs}`),
    refetchInterval: 10_000,
  });
  const itens = q.data?.eventos ?? [];

  return (
    <div className="flex flex-col gap-3">
      <form className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3" aria-label="Filtros" onSubmit={(e) => e.preventDefault()}>
        <Campo rotulo="Tipo">
          <select className={CLASSE_CAMPO} value={tipo} onChange={(e) => setTipo(e.target.value)}>
            {Object.entries(TIPOS).map(([v, t]) => <option key={v} value={v}>{t}</option>)}
          </select>
        </Campo>
        <Campo rotulo="Gravidade">
          <select className={CLASSE_CAMPO} value={nivel} onChange={(e) => setNivel(e.target.value)}>
            <option value="">Todas</option>
            <option value="erro">Erros</option>
            <option value="aviso">Atenção</option>
            <option value="info">Informativos</option>
          </select>
        </Campo>
      </form>
      {q.error && <Alerta tom="erro">Não consegui carregar os eventos ({q.error.message}).</Alerta>}
      <ul className="list-none p-0 m-0" aria-label="Eventos">
        {!q.isLoading && itens.length === 0 && !q.error && (
          <li className="text-xs py-2" style={{ color: "var(--text-muted)" }}>Nada registrado com esse filtro.</li>
        )}
        {itens.map((e, i) => {
          const n = NIVEL[e.nivel ?? ""] ?? NIVEL.info;
          const ue = e.dados?.ultimosErros;
          const borda = e.nivel === "erro" ? "var(--insa-err)" : e.nivel === "aviso" ? "var(--insa-warn)" : undefined;
          return (
            <li
              key={i}
              className="grid gap-2 py-2 text-[13px]"
              style={{ gridTemplateColumns: "120px minmax(0, 1fr)", borderBottom: "1px solid var(--border-subtle)", color: "var(--text-primary)", borderLeft: borda ? `3px solid ${borda}` : undefined, paddingLeft: borda ? 8 : undefined }}
            >
              <time className="text-xs" style={{ color: "var(--text-muted)" }} dateTime={e.em}>{quando(e.em)}</time>
              <div>
                {e.nivel && e.nivel !== "info" && <><Selo tom={n.tom}>{n.rotulo}</Selo>{" "}</>}
                {e.mensagem}
                {ue && ue.length > 0 && (
                  <small className="block text-[11px]" style={{ color: "var(--text-muted)" }}>
                    {`Últimos erros: ${ue.map((x) => `${x.code || "?"} (${x.engine || "?"})`).join(", ")}`}
                  </small>
                )}
              </div>
            </li>
          );
        })}
      </ul>
    </div>
  );
}
