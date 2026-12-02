import { useState } from "react";
import { apiResposta } from "../../api";
import { API, Caixa, Cartao, Dica, mensagem } from "./comum";

/** Exportação do diagnóstico: só GET, por clique. O servidor devolve o arquivo já saneado. */
export function Diagnostico() {
  const [periodo, setPeriodo] = useState("24h");
  const [erro, setErro] = useState("");
  const [baixando, setBaixando] = useState(false);

  async function exportar() {
    setErro("");
    setBaixando(true);
    try {
      const res = await apiResposta(API + "/diagnostico?periodo=" + encodeURIComponent(periodo || "24h"));
      const cd = res.headers.get("Content-Disposition") || "";
      const m = /filename="([^"]+)"/.exec(cd);
      const blob = await res.blob();
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = m ? m[1] : "conexao-siaa-diagnostico.json";
      document.body.appendChild(a);
      a.click();
      document.body.removeChild(a);
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch (e) {
      setErro(mensagem(e, "Não foi possível gerar o diagnóstico."));
    } finally {
      setBaixando(false);
    }
  }

  return (
    <Cartao titulo="Diagnóstico" icone="download">
      <Dica className="mb-2.5">
        Gera um arquivo JSON com os registros já existentes (sondas, renovações, agenda e intervalos), sem cookies, tokens nem dados de alunos.
        Não consulta o SIAA.
      </Dica>
      {erro && (
        <div className="mb-2.5">
          <Caixa tom="bad" papel="alert">
            {erro}
          </Caixa>
        </div>
      )}
      <div className="flex flex-wrap gap-2 items-center">
        <select className="controle font-normal" aria-label="Período do diagnóstico" value={periodo} onChange={(e) => setPeriodo(e.target.value)}>
          <option value="6h">Últimas 6 horas</option>
          <option value="24h">Últimas 24 horas</option>
          <option value="3d">Últimos 3 dias</option>
          <option value="7d">Últimos 7 dias</option>
        </select>
        <button type="button" className="controle" disabled={baixando} onClick={exportar}>
          <span className="material-symbols-outlined text-[16px]" aria-hidden>
            download
          </span>
          Exportar diagnóstico (JSON)
        </button>
      </div>
    </Cartao>
  );
}
