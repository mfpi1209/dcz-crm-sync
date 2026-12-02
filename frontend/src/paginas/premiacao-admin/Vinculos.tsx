import { useRef, useState } from "react";
import { api, ErroApi } from "../../api";
import type { Aviso } from "../../fixadas";
import { type Campanha, gravar, textoErro, useEnvio } from "./base";
import { Erro, SeletorCampanha } from "./Pecas";

/** Bloco "Unificar campanhas" e bloco "Upload recebimentos (CSV)" da antiga. */

export interface Vinculo {
  id: number;
  campanha_a_id?: number;
  campanha_b_id?: number;
  nome_a: string;
  nome_b: string;
}

export function Vinculos({
  campanhas,
  vinculos,
  carregando,
  erroCarga,
  recarregar,
  avisar,
}: {
  campanhas: Campanha[];
  vinculos: Vinculo[];
  carregando: boolean;
  erroCarga: unknown;
  recarregar: () => void;
  avisar: (a: Aviso) => void;
}) {
  const [a, setA] = useState("");
  const [b, setB] = useState("");
  const [erroForm, setErroForm] = useState<string | null>(null);
  const { ocupado, erro, enviar } = useEnvio();

  function vincular() {
    if (!a || !b || a === b) {
      setErroForm("Selecione duas campanhas diferentes.");
      return;
    }
    setErroForm(null);
    enviar(async () => {
      const r = await gravar<{ message?: string }>("/api/premiacao/campanha-links", "POST", {
        campanha_a_id: parseInt(a, 10),
        campanha_b_id: parseInt(b, 10),
      });
      avisar({ tipo: "sucesso", texto: r.message || "Campanhas vinculadas" });
      recarregar();
    });
  }

  function desvincular(v: Vinculo) {
    if (!window.confirm("Desvincular estas campanhas?")) return;
    setErroForm(null);
    enviar(async () => {
      await gravar(`/api/premiacao/campanha-links/${v.id}`, "DELETE");
      avisar({ tipo: "sucesso", texto: "Campanhas desvinculadas" });
      recarregar();
    });
  }

  return (
    <section className="cartao p-5" aria-label="Unificar campanhas">
      <h2 className="text-sm mb-1">Unificar campanhas</h2>
      <p className="text-xs mb-3" style={{ color: "var(--text-muted)" }}>
        Vincule duas campanhas para que o agente possa somar matrículas e alcançar um tier melhor.
      </p>
      <div className="flex flex-wrap items-end gap-3 mb-4">
        <SeletorCampanha rotulo="Campanha A" vazio="Selecionar..." valor={a} campanhas={campanhas} onChange={setA} />
        <span className="pb-2" aria-hidden>+</span>
        <SeletorCampanha rotulo="Campanha B" vazio="Selecionar..." valor={b} campanhas={campanhas} onChange={setB} />
        <button type="button" className="controle" disabled={ocupado} onClick={vincular}>
          Vincular
        </button>
      </div>
      <Erro texto={erroForm} />
      <Erro texto={erro} />
      {!!erroCarga && <Erro texto={`Não foi possível carregar os vínculos: ${textoErro(erroCarga)}`} />}
      <div className="flex flex-col gap-2">
        {carregando && <p className="text-sm" style={{ color: "var(--text-muted)" }}>Carregando...</p>}
        {!carregando && !erroCarga && vinculos.length === 0 && (
          <p className="text-xs" style={{ color: "var(--text-muted)" }}>Nenhum vínculo ativo.</p>
        )}
        {vinculos.map((v) => (
          <div key={v.id} className="cartao p-2 flex items-center justify-between">
            <span className="text-sm">
              <strong>{v.nome_a}</strong>
              <span className="mx-1" style={{ color: "var(--text-muted)" }}>⟷</span>
              <strong>{v.nome_b}</strong>
            </span>
            <button type="button" className="botao-icone" title="Desvincular" aria-label={`Desvincular ${v.nome_a} e ${v.nome_b}`} disabled={ocupado} onClick={() => desvincular(v)}>
              <span className="material-symbols-outlined" aria-hidden style={{ color: "var(--negativo)" }}>close</span>
            </button>
          </div>
        ))}
      </div>
    </section>
  );
}

export function Recebimentos() {
  const [mes, setMes] = useState("");
  const [arquivo, setArquivo] = useState<File | null>(null);
  const [resultado, setResultado] = useState<{ tom: "ok" | "bad"; texto: string } | null>(null);
  const [enviando, setEnviando] = useState(false);
  const campo = useRef<HTMLInputElement>(null);

  // Diferença de propósito: a antiga enviava no instante em que o arquivo era escolhido; aqui o
  // envio é um clique em "Enviar CSV" (nada de dinheiro é gravado só por escolher o arquivo).
  async function enviar() {
    if (!arquivo || enviando) return;
    const fd = new FormData();
    fd.append("file", arquivo);
    fd.append("mes_ref", mes);
    setEnviando(true);
    try {
      const d = await api<{ ok?: boolean; rows?: number; error?: string }>("/api/recebimentos/upload", { method: "POST", body: fd });
      setResultado(
        d.ok
          ? { tom: "ok", texto: `Upload concluído: ${d.rows} linhas importadas` }
          : { tom: "bad", texto: d.error || "Erro no upload" },
      );
    } catch (e) {
      // Resposta do servidor (recusa) mostra o motivo; sem resposta (rede, página fora do ar) é "Erro de conexão".
      setResultado({ tom: "bad", texto: e instanceof ErroApi ? e.message || "Erro no upload" : "Erro de conexão" });
    } finally {
      setEnviando(false);
      setArquivo(null);
      if (campo.current) campo.current.value = "";
    }
  }

  return (
    <section className="cartao p-5" aria-label="Upload de recebimentos">
      <h2 className="text-sm mb-4">Upload de recebimentos (CSV)</h2>
      <div className="cartao p-3 mb-4">
        <p className="text-sm mb-2">
          O arquivo deve ser <strong>CSV</strong> (separador <code>;</code> ou <code>,</code>) com <strong>cabeçalho na 1ª linha</strong>.
        </p>
        <p className="text-xs mb-2" style={{ color: "var(--text-muted)" }}>Colunas obrigatórias:</p>
        <div className="flex flex-wrap gap-1.5 mb-2">
          {["RGM", "Valor Pago", "Turma", "Beleza (tipo)", "Ciclo"].map((c) => (
            <span key={c} className="selo" data-tom="neutral">{c}</span>
          ))}
        </div>
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Exemplo: <code>RGM;Valor Pago;Turma;Beleza;ciclo</code> → <code>47990813;49,52;Abril;Mensalidade;2026/1</code>
        </p>
      </div>
      <div className="flex flex-wrap items-end gap-3">
        <label className="rotulo">
          <span className="block mb-1">Mês de referência</span>
          <input className="controle w-40" placeholder="Ex: Março 2026" value={mes} onChange={(e) => setMes(e.target.value)} />
        </label>
        <label className="rotulo">
          <span className="block mb-1">Arquivo CSV</span>
          <input
            ref={campo}
            type="file"
            accept=".csv"
            aria-label="Arquivo CSV de recebimentos"
            className="controle"
            style={{ height: "auto", padding: "0.4rem 0.6rem" }}
            onChange={(e) => {
              setArquivo(e.target.files?.[0] ?? null);
              setResultado(null);
            }}
          />
        </label>
        <button type="button" className="controle controle-primario" disabled={!arquivo || enviando} onClick={() => void enviar()}>
          Enviar CSV
        </button>
      </div>
      {resultado && (
        <p role="status" className="caixa-aviso mt-3" data-tom={resultado.tom}>
          {resultado.texto}
        </p>
      )}
    </section>
  );
}
