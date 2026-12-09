import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../../api";
import { ERRO_LEITURA, Zona, copiar, mensagemDe } from "./Zona";

/**
 * Card "Inadimplentes – Histórico" (09/12/2026): planilhas "Alunos com mensalidade em aberto"
 * atualizadas, uma ou mais competências por envio. Cada envio do dia vira (ou completa) a rodada
 * do dia, que alimenta a aba Histórico da tela Inadimplência. Não mexe no card Inadimplentes.
 */
interface Rodada {
  id: number;
  data: string;
}
interface Arquivo {
  nome: string;
  competencia?: string;
  titulos?: number;
  pagaram?: number;
  sairam?: number;
  erro?: string;
}

const COR = "var(--grafico-recompra)";
const MESES = ["", "Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho", "Julho", "Agosto", "Setembro", "Outubro",
  "Novembro", "Dezembro"];
const competencia = (c: string) => {
  const [a, m] = c.split("-");
  return MESES[Number(m)] ? `${MESES[Number(m)]}/${a}` : c;
};
const dataBr = (iso: string) => iso.split("-").reverse().join("/");
const n = (v: number) => v.toLocaleString("pt-BR");

export function CartaoInadHistorico() {
  const cliente = useQueryClient();
  const rodadas = useQuery({
    queryKey: ["inad-historico-rodadas"],
    queryFn: () => api<{ rodadas: Rodada[] }>("/api/inadimplencia/historico/rodadas"),
  });
  const [enviando, setEnviando] = useState(false);
  const [erro, setErro] = useState("");
  const [resultado, setResultado] = useState<Arquivo[]>([]);

  async function enviar(arquivos: File[]) {
    setErro("");
    setResultado([]);
    if (arquivos.some((f) => !/\.(xlsx|xlsm)$/i.test(f.name))) {
      setErro("Aceitos: .xlsx ou .xlsm");
      return;
    }
    const form = new FormData();
    try {
      for (const f of arquivos) form.append("files", await copiar(f), f.name);
    } catch (e) {
      setErro(ERRO_LEITURA(e));
      return;
    }
    setEnviando(true);
    try {
      const d = await api<{ arquivos: Arquivo[] }>("/api/inadimplencia/historico/upload", { method: "POST", body: form });
      setResultado(d.arquivos ?? []);
      void cliente.invalidateQueries({ queryKey: ["inad-historico-rodadas"] });
      void cliente.invalidateQueries({ queryKey: ["inad-historico"] });
    } catch (e) {
      setErro(mensagemDe(e));
    } finally {
      setEnviando(false);
    }
  }

  const ultima = rodadas.data?.rodadas?.[0];
  return (
    <section aria-label="Inadimplentes – Histórico" className="cartao p-5 flex flex-col gap-3" style={{ borderLeft: `4px solid ${COR}` }}>
      <h3 className="text-sm font-bold">Inadimplentes – Histórico</h3>
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Planilhas atualizadas de meses anteriores (uma por competência), para ver quem pagou.
      </p>
      <Zona titulo="Inadimplentes – Histórico" rotulo=".xlsx / .xlsm" aceita=".xlsx,.xlsm" multiplo cor={COR} aoEscolher={(f) => void enviar(f)} />
      {enviando && <p role="status" className="text-xs" style={{ color: "var(--text-secondary)" }}>Processando…</p>}
      {erro && <p role="alert" className="text-xs font-semibold" style={{ color: "var(--negativo)" }}>{erro}</p>}
      {resultado.length > 0 && (
        <ul className="text-xs flex flex-col gap-1">
          {resultado.map((a) =>
            a.erro ? (
              <li key={a.nome} style={{ color: "var(--negativo)" }}>✗ {a.nome}: {a.erro}</li>
            ) : (
              <li key={a.nome} style={{ color: "var(--positivo)" }}>
                ✓ {competencia(a.competencia ?? "")} · {n(a.titulos ?? 0)} títulos · {n(a.pagaram ?? 0)} pagaram · {n(a.sairam ?? 0)} saíram
              </li>
            ),
          )}
        </ul>
      )}
      <div className="text-xs" style={{ color: "var(--text-muted)" }}>
        {rodadas.isPending ? "—" : ultima ? `Última rodada: ${dataBr(ultima.data)}` : "Nenhuma rodada"}
      </div>
    </section>
  );
}
