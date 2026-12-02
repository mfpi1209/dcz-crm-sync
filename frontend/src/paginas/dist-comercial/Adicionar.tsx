import { type FormEvent, useRef, useState } from "react";
import { Janela } from "../configuracoes/Janela";
import { type Pessoa, URL_CRIAR } from "./base";

/**
 * Janela "Adicionar consultor". Só grava ao clicar em Cadastrar: `POST` direto no webhook `criar_consultor` do n8n
 * com `{nome, id_lead, status, quantidade_leads, observacao, timestamp}` (o mesmo corpo da antiga).
 * Cancelar, Esc e clicar fora não gravam.
 */
export function Adicionar({ dados, aoFechar, aoCadastrado }: { dados: Pessoa[]; aoFechar: () => void; aoCadastrado: (nome: string) => void }) {
  const [nome, setNome] = useState("");
  const [idLead, setIdLead] = useState("");
  const [status, setStatus] = useState("ATIVO");
  const [qtd, setQtd] = useState("1");
  const [obs, setObs] = useState("");
  const [erro, setErro] = useState<string | null>(null);
  const [enviando, setEnviando] = useState(false);
  const trava = useRef(false);

  async function enviar(ev: FormEvent) {
    ev.preventDefault();
    if (trava.current) return;
    const nomeAparado = nome.trim();
    const id = parseInt(idLead, 10);
    const quantidade = Math.min(5, Math.max(1, parseInt(qtd, 10) || 1));
    const observacao = obs.trim();

    if (!nomeAparado) {
      setErro("Informe o nome do consultor");
      return;
    }
    if (!Number.isFinite(id) || id <= 0) {
      setErro("ID Kommo inválido");
      return;
    }
    if (dados.some((p) => Number(p.id_lead) === Number(id))) {
      setErro("Este ID Kommo já está cadastrado no painel");
      return;
    }

    trava.current = true;
    setEnviando(true);
    setErro(null);
    try {
      const r = await fetch(URL_CRIAR, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          nome: nomeAparado,
          id_lead: id,
          status,
          quantidade_leads: quantidade,
          observacao,
          timestamp: new Date().toISOString(),
        }),
      });
      if (!r.ok) throw new Error("Erro ao cadastrar");
      aoCadastrado(nomeAparado);
    } catch {
      setErro("Erro ao cadastrar. Verifique o webhook criar_consultor no n8n.");
    } finally {
      trava.current = false;
      setEnviando(false);
    }
  }

  return (
    <Janela
      titulo="Adicionar consultor"
      largura="max-w-lg"
      onFechar={aoFechar}
      rodape={
        <>
          <button type="button" className="controle" onClick={aoFechar}>
            Cancelar
          </button>
          <button type="submit" form="dcom-form-adicionar" className="controle controle-primario" disabled={enviando}>
            Cadastrar
          </button>
        </>
      }
    >
      <p className="text-xs mb-4" style={{ color: "var(--text-secondary)" }}>
        Cadastra em <strong>distribuicao_comercial</strong> e cria os tickets em <strong>distrib_comercial</strong> (quantidade = tickets na fila).
      </p>
      <form id="dcom-form-adicionar" className="flex flex-col gap-4" onSubmit={(e) => void enviar(e)} aria-label="Adicionar consultor">
        <label className="flex flex-col gap-1.5">
          <span className="rotulo">Nome</span>
          <input className="controle w-full" type="text" required autoComplete="off" autoFocus placeholder="Ex: Gabriel Messias" value={nome} onChange={(e) => setNome(e.target.value)} />
        </label>
        <label className="flex flex-col gap-1.5">
          <span className="rotulo">ID Kommo (responsible_user_id)</span>
          <input className="controle w-full" type="number" required min={1} step={1} autoComplete="off" placeholder="Ex: 15352496" value={idLead} onChange={(e) => setIdLead(e.target.value)} />
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>
            Número do usuário no Kommo — mesmo valor usado na distribuição.
          </span>
        </label>
        <div className="grid grid-cols-2 gap-4">
          <label className="flex flex-col gap-1.5">
            <span className="rotulo">Status</span>
            <select className="controle w-full" value={status} onChange={(e) => setStatus(e.target.value)}>
              <option value="ATIVO">Ativo</option>
              <option value="INATIVO">Inativo</option>
            </select>
          </label>
          <label className="flex flex-col gap-1.5">
            <span className="rotulo">Quantidade de leads</span>
            <input className="controle w-full" type="number" required min={1} max={5} value={qtd} onChange={(e) => setQtd(e.target.value)} />
          </label>
        </div>
        <label className="flex flex-col gap-1.5">
          <span className="rotulo">Observação</span>
          <input className="controle w-full" type="text" placeholder="Opcional" value={obs} onChange={(e) => setObs(e.target.value)} />
        </label>
        {erro && (
          <div role="alert" className="caixa-aviso" data-tom="bad">
            {erro}
          </div>
        )}
      </form>
    </Janela>
  );
}
