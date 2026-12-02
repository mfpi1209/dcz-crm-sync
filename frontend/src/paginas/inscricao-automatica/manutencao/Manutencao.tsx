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
        <ul className="insa-seg">
          {SUBABAS.map((s) => (
            <li key={s.rota}>
              <NavLink
                to={`${RAIZ_MANUTENCAO}/${s.rota}`}
                className="insa-seg-item"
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
