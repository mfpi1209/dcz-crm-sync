import { useState } from "react";
import { Link, useSearchParams } from "react-router-dom";
import { Alerta } from "../ui/Alerta";
import { useAdmin } from "../ui/papel";
import { Selo } from "../Selo";
import { Sub, Tabela } from "../ui/Tabela";
import { camposDoEvento, ESTADO, eventoPorId, eventosDe, formaPorChave, nomeFase, nomeForma, NOME_MENSAGEM, paramsDoEvento, RAIZ_REGUA, servicoDe } from "./dados";
import { CartaoUnica } from "./CartaoUnica";
import { CartaoEnvio } from "./CartaoEnvio";
import { CartaoFollowups } from "./CartaoFollowups";
import { Gaveta } from "./Gaveta";
import type { EventoRegua, Regua } from "./tipos";

const FILTROS = [
  { id: "todas", nome: "Todas", ok: () => true },
  { id: "mensagem", nome: "Com mensagem", ok: (e: EventoRegua) => !!e.mensagem?.chave },
  { id: "sem-leitura", nome: "Sem leitura", ok: (e: EventoRegua) => e.mensagem?.estado === "sem leitura" },
  { id: "falta", nome: "Faltando", ok: (e: EventoRegua) => e.mensagem?.estado === "falta" },
  { id: "desligada", nome: "Desligadas", ok: (e: EventoRegua) => e.mensagem?.estado === "desligada" },
] as const;

const COLUNAS = [
  { chave: "quando", titulo: "Quando" },
  { chave: "card", titulo: "No card do CRM Bwipo" },
  { chave: "msg", titulo: "Mensagem ao aluno" },
  { chave: "acoes", titulo: "Ações", rotuloSr: "Ações", fixa: true },
];

/** "Regras e mensagens": tabela com filtro rápido; quem administra edita numa gaveta lateral. */
export function Regras({ regua, onSalva }: { regua: Regua; onSalva: (aviso: string) => void }) {
  const admin = useAdmin();
  const [params, setParams] = useSearchParams();
  const [filtro, setFiltro] = useState<(typeof FILTROS)[number]["id"]>("todas");
  const [editando, setEditando] = useState<string | null>(null);
  const forma = formaPorChave(regua, params.get("forma") ?? "")?.chave ?? regua.formas[0]?.chave ?? "";
  const s = regua.resumo ?? {};

  const todas = eventosDe(regua).filter((e) => (e.servico || e.mensagem?.chave) && e.id !== "inscricao.fila");
  const filtro_ = FILTROS.find((f) => f.id === filtro) ?? FILTROS[0];
  const linhas = todas.filter((e) => filtro_.ok(e));
  const aberto = editando ? eventoPorId(regua, editando) : null;

  return (
    <div className="flex flex-col gap-3">
      <CartaoUnica regua={regua} onAviso={onSalva} />
      <CartaoEnvio regua={regua} onAviso={onSalva} />
      <CartaoFollowups regua={regua} onAviso={onSalva} />
      <div className="flex items-center justify-between gap-3 flex-wrap">
        <div role="group" aria-label="Filtro rápido" className="flex flex-wrap gap-1.5">
          {FILTROS.map((f) => (
            <button
              key={f.id}
              type="button"
              aria-pressed={filtro === f.id}
              onClick={() => setFiltro(f.id)}
              className="text-[13px] font-semibold px-3 py-1.5 rounded-full border"
              style={{
                borderColor: filtro === f.id ? "var(--primary)" : "var(--border)",
                background: filtro === f.id ? "var(--primary)" : "var(--bg-elevated)",
                color: filtro === f.id ? "var(--bg-card)" : "var(--text-primary)",
              }}
            >
              {f.nome}
            </button>
          ))}
        </div>
        <p data-testid="resumo" className="text-xs" style={{ color: "var(--text-muted)" }}>
          {`Mensagens: ${s.ligada ?? 0} ligada(s) · ${s.desligada ?? 0} desligada(s) · ${s.falta ?? 0} faltando${s["sem leitura"] ? ` · ${s["sem leitura"]} sem leitura` : ""}`}
        </p>
      </div>

      <label className="flex items-center gap-2 text-xs font-semibold self-start" style={{ color: "var(--text-secondary)" }}>
        Forma de ingresso mostrada
        <select
          className="controle font-normal"
          value={forma}
          onChange={(e) => {
            const p = new URLSearchParams(params);
            p.set("forma", e.target.value);
            setParams(p, { replace: true });
          }}
        >
          {regua.formas.map((f) => <option key={f.chave} value={f.chave}>{nomeForma(f)}</option>)}
        </select>
      </label>

      {!admin && <Alerta tom="info">Você opera: vê as regras e simula. Quem administra edita.</Alerta>}

      <Tabela legenda="Regras e mensagens da régua" colunas={COLUNAS} vazio="Nenhuma regra neste filtro.">
        {linhas.map((e) => {
          const sv = servicoDe(e, forma);
          const m = e.mensagem?.chave ? e.mensagem : null;
          const est = m ? (ESTADO[m.estado] ?? ESTADO["sem leitura"]) : null;
          const pode = admin && camposDoEvento(regua, e, forma).length > 0;
          return (
            <tr key={e.id}>
              <td>
                <b>{e.titulo}</b>
                <Sub>{e.quando}</Sub>
              </td>
              <td>
                {sv && (sv.fase || sv.tags?.length) ? (
                  <>
                    {sv.fase && <div>{`→ ${nomeFase(sv.fase)}`}</div>}
                    {!!sv.tags?.length && (
                      <div className="flex flex-wrap gap-1.5 mt-0.5">
                        {sv.tags.map((t) => (
                          <span key={t} className="text-xs px-2 py-0.5 rounded-md font-semibold" style={{ background: "var(--insa-info-bg)", color: "var(--insa-info)" }}>{t}</span>
                        ))}
                      </div>
                    )}
                  </>
                ) : (
                  <span style={{ color: "var(--text-muted)" }}>não muda</span>
                )}
              </td>
              <td>
                {m && est ? (
                  <>
                    <Selo tom={est.tom}>{est.rotulo}</Selo>
                    <Sub>{`${NOME_MENSAGEM[m.chave] ?? m.chave}${m.modelo ? ` · ${m.modelo}` : ""}`}</Sub>
                  </>
                ) : (
                  <span style={{ color: "var(--text-muted)" }}>—</span>
                )}
              </td>
              <td className="sticky right-0 whitespace-nowrap" style={{ background: "var(--bg-card)" }}>
                <div className="flex gap-1.5 justify-end">
                  <Link className="controle" aria-label={`Simular: ${e.titulo}`} to={`${RAIZ_REGUA}/simulador?${paramsDoEvento(regua, e, forma).toString()}`}>
                    Simular
                  </Link>
                  {pode && (
                    <button type="button" className="controle" aria-label={`Editar: ${e.titulo}`} onClick={() => setEditando(e.id)}>
                      Editar
                    </button>
                  )}
                </div>
              </td>
            </tr>
          );
        })}
      </Tabela>

      {admin && aberto && (
        <Gaveta
          key={aberto.id}
          regua={regua}
          evento={aberto}
          forma={forma}
          onFechar={() => setEditando(null)}
          onSalva={(aviso) => {
            setEditando(null);
            onSalva(aviso);
          }}
        />
      )}
    </div>
  );
}
