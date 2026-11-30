import { Navigate, NavLink, Route, Routes } from "react-router-dom";
import { ConferenciaSiaa } from "./ConferenciaSiaa";
import { Inscricoes } from "./Inscricoes";

/** Caminhos absolutos: dentro de rota com splat o link relativo herdaria a sub-rota atual. */
const BASE = "/inscricao_automatica/relatorios";

const SUBS = [
  { rota: "inscricoes", nome: "Inscrições", icone: "list_alt" },
  { rota: "conferencia-siaa", nome: "Conferência SIAA", icone: "fact_check" },
] as const;

export function Relatorios() {
  return (
    <div className="flex flex-col gap-4">
      <nav aria-label="Relatórios">
        <ul className="inline-flex gap-1.5 list-none p-0 m-0">
          {SUBS.map((s) => (
            <li key={s.rota}>
              <NavLink
                to={`${BASE}/${s.rota}`}
                className={({ isActive }) => `controle whitespace-nowrap ${isActive ? "controle-primario" : ""}`}
              >
                <span className="material-symbols-outlined" aria-hidden>{s.icone}</span>
                {s.nome}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>
      <Routes>
        <Route index element={<Navigate to={`${BASE}/inscricoes`} replace />} />
        <Route path="inscricoes" element={<Inscricoes />} />
        <Route path="conferencia-siaa" element={<ConferenciaSiaa />} />
        <Route path="*" element={<Navigate to={`${BASE}/inscricoes`} replace />} />
      </Routes>
    </div>
  );
}
