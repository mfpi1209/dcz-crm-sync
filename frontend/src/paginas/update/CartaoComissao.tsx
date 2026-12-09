import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { api } from "../../api";
import { ERRO_LEITURA, Zona, copiar, mensagemDe } from "./Zona";

/**
 * Card "Comissão (repasse)" (09/12/2026): planilha "Comissão Detalhado" da faculdade, enviada no fim de
 * cada mês. Os pagamentos ficam guardados (reenviar não duplica) e alimentam o "Repasse recuperado" da
 * aba Histórico da Inadimplência. Não mexe nos outros cards.
 */
interface Info {
  pagamentos: number;
  de: string | null;
  ate: string | null;
}

const COR = "var(--positivo)";
const dataBr = (iso: string | null) => (iso ? iso.split("-").reverse().join("/") : "—");
const n = (v: number) => v.toLocaleString("pt-BR");
const URL = "/api/inadimplencia/historico/comissao";

export function CartaoComissao() {
  const cliente = useQueryClient();
  const info = useQuery({ queryKey: ["inad-historico-comissao"], queryFn: () => api<{ comissao: Info }>(URL) });
  const [enviando, setEnviando] = useState(false);
  const [erro, setErro] = useState("");
  const [ok, setOk] = useState("");

  async function enviar(arquivos: File[]) {
    setErro("");
    setOk("");
    const f = arquivos[0];
    if (!f || !/\.(xlsx|xlsm)$/i.test(f.name)) {
      setErro("Aceitos: .xlsx ou .xlsm");
      return;
    }
    const form = new FormData();
    try {
      form.append("file", await copiar(f), f.name);
    } catch (e) {
      setErro(ERRO_LEITURA(e));
      return;
    }
    setEnviando(true);
    try {
      const d = await api<{ linhas: number; novas: number }>(URL, { method: "POST", body: form });
      setOk(`✓ ${n(d.linhas)} linhas lidas · ${n(d.novas)} novas`);
      void cliente.invalidateQueries({ queryKey: ["inad-historico-comissao"] });
      void cliente.invalidateQueries({ queryKey: ["inad-historico"] });
    } catch (e) {
      setErro(mensagemDe(e));
    } finally {
      setEnviando(false);
    }
  }

  const c = info.data?.comissao;
  return (
    <section aria-label="Comissão (repasse)" className="cartao p-5 flex flex-col gap-3" style={{ borderLeft: `4px solid ${COR}` }}>
      <h3 className="text-sm font-bold">Comissão (repasse)</h3>
      <p className="text-xs" style={{ color: "var(--text-muted)" }}>
        Planilha "Comissão Detalhado" do mês. Alimenta o repasse recuperado do Histórico.
      </p>
      <Zona titulo="Comissão (repasse)" rotulo=".xlsx" aceita=".xlsx,.xlsm" cor={COR} aoEscolher={(f) => void enviar(f)} />
      {enviando && <p role="status" className="text-xs" style={{ color: "var(--text-secondary)" }}>Processando…</p>}
      {erro && <p role="alert" className="text-xs font-semibold" style={{ color: "var(--negativo)" }}>{erro}</p>}
      {ok && <p className="text-xs font-semibold" style={{ color: "var(--positivo)" }}>{ok}</p>}
      <div className="text-xs" style={{ color: "var(--text-muted)" }}>
        {info.isPending ? "—" : c && c.pagamentos > 0 ? `${n(c.pagamentos)} pagamentos · ${dataBr(c.de)} a ${dataBr(c.ate)}` : "Nenhuma planilha"}
      </div>
    </section>
  );
}
