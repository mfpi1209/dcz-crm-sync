import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { chamarBruto, erroDe } from "../bruto";
import { Sub } from "../ui/Tabela";
import { chavesRegua } from "./dados";

interface Teste {
  rodando: boolean;
  terminadoEm?: string | null;
  resultado?: { ok: boolean; motivo?: string; ano?: number; media?: number; notas?: Record<string, number>; anexos: { quando?: string | null; tipo?: string | null; resultado: string }[] } | null;
}

const AREA: Record<string, string> = { linguagens: "Linguagens", humanas: "Humanas", natureza: "Natureza", matematica: "Matemática", redacao: "Redação" };

/** Lê a foto do boletim do ENEM do negócio do bloqueio e mostra as notas. Não inscreve e não grava nada. */
export function TesteBoletim({ negocio }: { negocio: string }) {
  const cliente = useQueryClient();
  const [erro, setErro] = useState("");
  const chave = [...chavesRegua.regua, "boletim-teste"];
  const q = useQuery({
    queryKey: chave,
    queryFn: () => chamarBruto<{ teste?: Teste | null }>("orq/regua/boletim-teste"),
    refetchInterval: (x) => (x.state.data?.teste?.rodando ? 3000 : false),
  });
  // serviço antigo: sem o teste
  if (!q.data?.ok) return null;
  const t = q.data.teste;
  const r = t?.rodando ? null : t?.resultado;

  async function testar() {
    setErro("");
    const x = await chamarBruto("orq/regua/boletim-teste", { method: "POST", corpo: {} });
    if (!x.ok) setErro(erroDe(x));
    void cliente.invalidateQueries({ queryKey: chave });
  }

  return (
    <div role="group" aria-label="Teste do boletim do ENEM" className="flex flex-col gap-2">
      <div className="flex items-center gap-2 flex-wrap">
        <button type="button" className="controle" disabled={t?.rodando} onClick={() => void testar()}>{t?.rodando ? "Lendo…" : "Testar leitura do boletim"}</button>
        <Sub>Lê a foto do negócio {negocio}. Não inscreve e não muda o card.</Sub>
      </div>
      {erro && <span role="alert" className="text-xs" style={{ color: "var(--insa-err)" }}>{erro}</span>}
      {r && (
        <div role="status" className="text-xs flex flex-col gap-1">
          {r.ok ? (
            <>
              <b>Boletim lido: ENEM {r.ano}, média {r.media}</b>
              <span>{Object.entries(r.notas ?? {}).map(([k, v]) => `${AREA[k] ?? k} ${v}`).join(" · ")}</span>
              <span>O CPF não é conferido neste teste.</span>
            </>
          ) : (
            <b>Não deu: {r.motivo}</b>
          )}
          {r.anexos.map((a, i) => (
            <span key={i}>{a.quando ? new Date(a.quando).toLocaleString("pt-BR", { timeZone: "America/Sao_Paulo" }) : "sem data"} · {a.tipo === "application/pdf" ? "PDF" : "foto"}: {a.resultado}</span>
          ))}
        </div>
      )}
    </div>
  );
}
