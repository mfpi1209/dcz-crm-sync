import type { ReactNode } from "react";
import { type Campanha, type LinhaFaixa, linhaFaixa, rotuloCampanha } from "./base";

/** Peças repetidas nos blocos da tela Premiação. */

export function Campo({ rotulo, children }: { rotulo: string; children: ReactNode }) {
  return (
    <label className="rotulo">
      <span className="block mb-1">{rotulo}</span>
      {children}
    </label>
  );
}

export function Erro({ texto }: { texto: string | null | undefined }) {
  if (!texto) return null;
  return (
    <p role="alert" className="caixa-aviso mb-3" data-tom="bad">
      {texto}
    </p>
  );
}

export function SeletorCampanha({
  rotulo = "Campanha",
  valor,
  campanhas,
  onChange,
  vazio = "Selecionar campanha...",
}: {
  rotulo?: string;
  valor: string;
  campanhas: Campanha[];
  onChange: (v: string) => void;
  vazio?: string;
}) {
  return (
    <Campo rotulo={rotulo}>
      <select className="controle" style={{ minWidth: 200 }} aria-label={rotulo} value={valor} onChange={(e) => onChange(e.target.value)}>
        <option value="">{vazio}</option>
        {campanhas.map((c) => (
          <option key={c.id} value={String(c.id)}>
            {rotuloCampanha(c)}
          </option>
        ))}
      </select>
    </Campo>
  );
}

/**
 * Faixas de PIX (matrículas do dia → valor). Remover não apaga a última linha (como a antiga);
 * "+ faixa" acrescenta uma linha vazia.
 */
export function Faixas({
  contexto,
  titulo,
  linhas,
  onChange,
}: {
  /** Entra só no nome acessível dos campos (quem é o dono da tabela). */
  contexto: string;
  titulo: string;
  linhas: LinhaFaixa[];
  onChange: (l: LinhaFaixa[]) => void;
}) {
  const mudar = (id: number, campo: "min" | "valor", v: string) =>
    onChange(linhas.map((l) => (l.id === id ? { ...l, [campo]: v } : l)));
  return (
    <div className="mb-3">
      <div className="flex items-center justify-between mb-1">
        <span className="rotulo">{titulo}</span>
        <button type="button" className="botao-texto" aria-label={`${contexto}, ${titulo}: adicionar faixa`} onClick={() => onChange([...linhas, linhaFaixa()])}>
          + faixa
        </button>
      </div>
      <table className="tabela-cartao text-left">
        <thead>
          <tr>
            <th className="text-left">Matrículas</th>
            <th className="text-left">PIX R$</th>
            <th aria-label="Remover" />
          </tr>
        </thead>
        <tbody>
          {linhas.map((l, i) => (
            <tr key={l.id}>
              <td>
                <input
                  type="number"
                  min={1}
                  className="controle w-full"
                  aria-label={`${contexto}, ${titulo}: matrículas, linha ${i + 1}`}
                  value={l.min}
                  onChange={(e) => mudar(l.id, "min", e.target.value)}
                />
              </td>
              <td>
                <input
                  type="number"
                  min={0}
                  step={0.01}
                  className="controle w-full"
                  aria-label={`${contexto}, ${titulo}: PIX, linha ${i + 1}`}
                  value={l.valor}
                  onChange={(e) => mudar(l.id, "valor", e.target.value)}
                />
              </td>
              <td className="w-10">
                <button
                  type="button"
                  className="botao-icone"
                  title="Remover"
                  aria-label={`${contexto}, ${titulo}: remover linha ${i + 1}`}
                  onClick={() => linhas.length > 1 && onChange(linhas.filter((x) => x.id !== l.id))}
                >
                  <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--negativo)" }}>close</span>
                </button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
