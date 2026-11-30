import { Navigate, NavLink, Route, Routes } from "react-router-dom";
import { Agente } from "./Agente";
import { ChaveIA } from "./ChaveIA";
import { RAIZ_MANUTENCAO } from "./dados";
import { DiagnosticoIA } from "./DiagnosticoIA";
import { Eventos } from "./Eventos";
import { Problemas } from "./Problemas";

export const SUBABAS = [
  { rota: "problemas", nome: "Problemas" },
  { rota: "diagnostico-ia", nome: "Diagnóstico IA" },
  { rota: "chave-ia", nome: "Chave da IA" },
  { rota: "agente", nome: "Agente" },
  { rota: "eventos", nome: "Eventos" },
] as const;

/** Manutenção: seletor segmentado que reflete a URL (`/manutencao/<sub>`); o índice cai em `problemas`. */
export function Manutencao() {
  return (
    <section className="cartao p-5 flex flex-col gap-4" aria-label="Manutenção">
      <nav aria-label="Seções da manutenção" className="overflow-x-auto">
        <ul
          className="inline-flex items-center gap-0.5 list-none p-[0.2rem] m-0 rounded-[10px]"
          style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}
        >
          {SUBABAS.map((s) => (
            <li key={s.rota}>
              <NavLink
                to={`${RAIZ_MANUTENCAO}/${s.rota}`}
                className="inline-flex items-center h-8 px-3 rounded-[7px] text-[13px] font-semibold whitespace-nowrap"
                style={({ isActive }) => ({
                  background: isActive ? "var(--primary)" : "transparent",
                  color: isActive ? "var(--bg-card)" : "var(--text-secondary)",
                })}
              >
                {s.nome}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>
      <Routes>
        <Route index element={<Navigate to={`${RAIZ_MANUTENCAO}/problemas`} replace />} />
        <Route path="problemas" element={<Problemas />} />
        <Route path="diagnostico-ia" element={<DiagnosticoIA />} />
        <Route path="chave-ia" element={<ChaveIA />} />
        <Route path="agente" element={<Agente />} />
        <Route path="eventos" element={<Eventos />} />
        <Route path="*" element={<Navigate to={`${RAIZ_MANUTENCAO}/problemas`} replace />} />
      </Routes>
    </section>
  );
}
