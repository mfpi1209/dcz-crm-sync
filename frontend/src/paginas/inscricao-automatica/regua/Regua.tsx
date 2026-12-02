import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { NavLink, Route, Routes } from "react-router-dom";
import { Alerta } from "../ui/Alerta";
import { Selo } from "../Selo";
import { chamar } from "../api";
import { usarAviso } from "../ui/usarAviso";
import { chavesRegua, RAIZ_REGUA } from "./dados";
import { Followups } from "./Followups";
import { Regras } from "./Regras";
import { Simulador } from "./Simulador";
import type { RespostaRegua } from "./tipos";

const MODOS = [
  { rota: RAIZ_REGUA, nome: "Regras e mensagens", fim: true },
  { rota: `${RAIZ_REGUA}/followups`, nome: "Follow-ups", fim: false },
  { rota: `${RAIZ_REGUA}/simulador`, nome: "Simulador de jornada", fim: false },
] as const;

/** Régua: seletor segmentado que reflete a URL (`/regua` = regras, `/regua/simulador`). */
export function Regua() {
  const cliente = useQueryClient();
  const { mostrar, toast } = usarAviso();
  const consulta = useQuery({
    queryKey: chavesRegua.regua,
    queryFn: () => chamar<RespostaRegua>("orq/regua"),
  });
  const reler = useMutation({
    mutationFn: () => chamar<RespostaRegua>("orq/regua?renovar=1"),
    onSuccess: (r) => {
      cliente.setQueryData(chavesRegua.regua, r);
      mostrar("sucesso", "CRM Bwipo relido.");
    },
    onError: (e: Error) => mostrar("erro", e.message),
  });
  const regua = consulta.data?.regua;
  const crm = regua?.crm1;

  return (
    <section className="cartao p-5 flex flex-col gap-4" aria-label="Régua">
      <div className="flex items-center justify-between gap-3 flex-wrap">
        <nav aria-label="Modos da régua" className="overflow-x-auto">
          <ul className="insa-seg">
            {MODOS.map((m) => (
              <li key={m.rota}>
                <NavLink
                  to={m.rota}
                  end={m.fim}
                  className="insa-seg-item"
                >
                  {m.nome}
                </NavLink>
              </li>
            ))}
          </ul>
        </nav>
        <div className="flex items-center gap-2 flex-wrap">
          {regua && (
            <Selo tom={crm?.ok ? "ok" : "atencao"} title={crm?.ok ? `Lido em ${new Date(regua.geradoEm ?? "").toLocaleString("pt-BR")}` : (crm?.motivo ?? "")}>
              {crm?.ok ? "CRM Bwipo lido" : "CRM Bwipo sem leitura"}
            </Selo>
          )}
          <button type="button" className="controle" aria-busy={reler.isPending} disabled={reler.isPending} onClick={() => reler.mutate()}>
            <span className="material-symbols-outlined" aria-hidden>sync</span>
            Reler o CRM Bwipo
          </button>
        </div>
      </div>

      {consulta.isPending ? (
        <p role="status" className="text-sm">Carregando…</p>
      ) : consulta.isError || !regua ? (
        <Alerta tom="erro">
          {String((consulta.error as Error | null)?.message ?? "").includes("404")
            ? "O serviço de inscrição ainda não tem a régua (atualize o serviço)."
            : `Não consegui ler a régua: ${(consulta.error as Error | null)?.message ?? "resposta vazia"}.`}
        </Alerta>
      ) : (
        <Routes>
          <Route index element={<Regras regua={regua} onSalva={(t) => mostrar("sucesso", t)} />} />
          <Route path="followups" element={<Followups regua={regua} onAviso={(t) => mostrar("sucesso", t)} />} />
          <Route path="simulador" element={<Simulador regua={regua} />} />
          <Route path="*" element={<Regras regua={regua} onSalva={(t) => mostrar("sucesso", t)} />} />
        </Routes>
      )}
      {toast}
    </section>
  );
}
