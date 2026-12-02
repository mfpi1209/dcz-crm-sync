import type { ReactNode } from "react";
import { Caixa, Cartao, Dica, Fraco, Kv, Mono, Selo, SeloMapa } from "./comum";
import {
  atravessa,
  CLASSES,
  data,
  diasTexto,
  duracao,
  emBreve,
  ESTADOS,
  FORA,
  ha,
  intervaloTexto,
  MODOS,
  MODULOS,
  MODULOS_MANUAIS,
} from "./formato";
import type { Modulo, Resultado, StatusConexao } from "./tipos";

const ALEATORIO_AVISO = "A aleatoriedade só distribui as verificações no tempo; não evita detecção nem aumenta a duração da sessão.";

function proximaExecucao(m: Modulo, st: StatusConexao, agora: number): string {
  if (m.proxima_execucao) return data(m.proxima_execucao, true) + emBreve(m.proxima_execucao, agora);
  const ag = st.agenda || ({} as StatusConexao["agenda"]);
  if (m.estado === "pausa_manual") return "Pausado manualmente";
  if (m.estado === "fora_da_agenda") {
    return ag.proxima_mudanca ? "Na abertura da janela: " + data(ag.proxima_mudanca) : "Aguardando a janela da agenda";
  }
  return "—";
}

function UltimoResultado({ r }: { r: Resultado | null }) {
  if (!r || !r.em) return <Fraco>Nenhum resultado registrado.</Fraco>;
  const partes: ReactNode[] = [<strong key="c">{CLASSES[r.classe ?? ""] || r.classe || "—"}</strong>];
  if (r.motivo) partes.push(<Mono key="m">{r.motivo}</Mono>);
  if (r.status_http !== null && r.status_http !== undefined) partes.push(<span key="h">HTTP {r.status_http}</span>);
  if (r.duracao_ms !== null && r.duracao_ms !== undefined) partes.push(<span key="d">{r.duracao_ms} ms</span>);
  return (
    <>
      {partes.flatMap((p, i) => (i ? [<span key={"s" + i}> · </span>, p] : [p]))}
      <Dica>
        {data(r.em, true)}
        {r.etapa ? " · etapa " + r.etapa : ""}
      </Dica>
    </>
  );
}

function ComHa({ iso, agora, segundos = true }: { iso: string | null; agora: number; segundos?: boolean }) {
  return (
    <>
      {data(iso, segundos)}
      {iso && <Fraco> ({ha(iso, agora)})</Fraco>}
    </>
  );
}

export function Modulos({ st, agora }: { st: StatusConexao; agora: number }) {
  return (
    <div className="grid gap-4 grid-cols-1 xl:grid-cols-3">
      {MODULOS.map(([chave, nome, icone]) => {
        const m = (st.modulos || {})[chave as keyof StatusConexao["modulos"]] || ({} as Modulo);
        const modo = m.modo_usado ? MODOS[m.modo_usado] || m.modo_usado : "—";
        const manual = MODULOS_MANUAIS.includes(chave);
        let aviso: ReactNode = null;
        if (m.precisa_renovacao && !manual) {
          aviso = (
            <Caixa tom="bad" papel="alert">
              Precisa renovar a sessão: o último resultado foi sessão expirada. A renovação exige login com MFA dentro do RemoteApp e
              semeadura em Atualizar sessão SIAA.
            </Caixa>
          );
        }
        if (manual && m.estado === "nao_configurada") {
          aviso = <Dica>Sessão ainda não cadastrada; nada é verificado. Cadastre em Atualizar sessão SIAA, card Inscrições.</Dica>;
        } else if (manual && m.estado === "atualizacao_manual") {
          aviso = (
            <Caixa tom="bad" papel="alert">
              Sessão expirada. Cole um cURL novo em Atualizar sessão SIAA, card Inscrições. A renovação automática não cobre este módulo.
            </Caixa>
          );
        }
        return (
          <Cartao key={chave} titulo={nome} icone={icone} direita={<SeloMapa mapa={ESTADOS} valor={m.estado} />}>
            <Kv
              linhas={[
                ["Última confirmação", <ComHa iso={m.ultima_confirmacao} agora={agora} />],
                ["Última verificação", data(m.ultima_verificacao, true)],
                ["Próxima execução agendada", proximaExecucao(m, st, agora)],
                ["Modo usado", modo],
                ["Último resultado", <UltimoResultado r={m.ultimo_resultado} />],
              ]}
            />
            {aviso && <div className="mt-3">{aviso}</div>}
          </Cartao>
        );
      })}
    </div>
  );
}

export function Worker({ st, agora }: { st: StatusConexao; agora: number }) {
  const w = st.worker || ({} as StatusConexao["worker"]);
  let vivo = <Selo tom="neutral">Sem sinal</Selo>;
  if (w.visto_em) {
    // Sinal de vida a cada tick (<=10 s); mesmo limite da API (300 s).
    const idade = (agora - new Date(w.visto_em).getTime()) / 1000;
    vivo = idade <= 300 ? <Selo tom="ok">Ativo</Selo> : <Selo tom="warn">Sem sinal recente</Selo>;
  }
  const modo = w.modo ? MODOS[w.modo] || w.modo : "—";
  const linhas: [string, ReactNode][] = [
    ["Último sinal", <ComHa iso={w.visto_em} agora={agora} />],
    ["Iniciado em", data(w.iniciado_em)],
    ["Modo configurado", modo],
    ["Intervalo", intervaloTexto(w, null)],
  ];
  if (w.intervalo_modo === "aleatorio") {
    linhas.push([
      "Sorteado agora",
      w.intervalo_sorteado_s ? (
        <>
          {duracao(w.intervalo_sorteado_s)} <Fraco>({w.intervalo_sorteado_s} s)</Fraco>
        </>
      ) : (
        "—"
      ),
    ]);
  } else {
    linhas.push(["Intervalo efetivo", w.intervalo_s ? w.intervalo_s + " s" : "—"]);
  }
  linhas.push(["Próxima execução agendada", w.proxima_execucao ? data(w.proxima_execucao, true) + emBreve(w.proxima_execucao, agora) : "—"]);
  return (
    <Cartao titulo="Worker" icone="monitor_heart" direita={vivo}>
      <Kv larguraRotulo={130} linhas={linhas} />
      <Dica className="mt-3">{ALEATORIO_AVISO}</Dica>
    </Cartao>
  );
}

export function AgendaResumo({ st, agora }: { st: StatusConexao; agora: number }) {
  const a = st.agenda || ({} as StatusConexao["agenda"]);
  let selo: ReactNode;
  let corpo: ReactNode;
  if (!a.ativa) {
    selo = <Selo tom="neutral">Inativa</Selo>;
    corpo = <Fraco>Sem janela: o keepalive verifica o SIAA o tempo todo.</Fraco>;
  } else {
    selo = a.aberta_agora ? <Selo tom="ok">Aberta agora</Selo> : <Selo tom="warn">Fechada agora</Selo>;
    corpo = (
      <>
        <Kv
          larguraRotulo={130}
          linhas={[
            [
              "Janela",
              <>
                <span>
                  {a.inicio} às {a.fim}
                </span>
                {atravessa(a.inicio, a.fim) && <Fraco> (atravessa a meia-noite)</Fraco>}
              </>,
            ],
            ["Dias", diasTexto(a.dias)],
            [a.aberta_agora ? "Fecha em" : "Abre em", data(a.proxima_mudanca) + emBreve(a.proxima_mudanca, agora)],
            ["Intervalo", intervaloTexto(null, a)],
          ]}
        />
        <Dica className="mt-3">{ALEATORIO_AVISO}</Dica>
      </>
    );
  }
  const ilegivel = [a.ilegivel ? "agenda" : "", st.pausa_manual?.ilegivel ? "pausa manual" : ""].filter(Boolean);
  return (
    <Cartao titulo="Agenda" icone="schedule" direita={selo}>
      {ilegivel.length > 0 && (
        <div className="mb-3">
          <Caixa tom="bad">
            Arquivo de {ilegivel.join(" e ")} ilegível no servidor: tratado como desativado, o keepalive segue verificando o SIAA. Salve
            novamente para corrigir.
          </Caixa>
        </div>
      )}
      {corpo}
    </Cartao>
  );
}

export function PausaManual({
  st,
  motivo,
  onMotivo,
  onAlternar,
  msg,
  enviando,
}: {
  st: StatusConexao;
  motivo: string;
  onMotivo: (v: string) => void;
  onAlternar: (ativar: boolean) => void;
  msg: string;
  enviando: boolean;
}) {
  const p = st.pausa_manual || ({} as StatusConexao["pausa_manual"]);
  return (
    <Cartao
      titulo="Pausa manual"
      icone="pause_circle"
      direita={p.ativa ? <Selo tom="warn">Ativa</Selo> : <Selo tom="neutral">Desativada</Selo>}
    >
      {msg && (
        <div className="mb-3">
          <Caixa tom="bad" papel="alert">
            {msg}
          </Caixa>
        </div>
      )}
      {p.ativa ? (
        <>
          <div className="mb-3">
            <Kv
              larguraRotulo={90}
              linhas={[
                ["Desde", data(p.desde)],
                ["Motivo", p.motivo ? p.motivo : <Fraco>não informado</Fraco>],
              ]}
            />
          </div>
          <button type="button" className="controle controle-primario" disabled={enviando} onClick={() => onAlternar(false)}>
            <span className="material-symbols-outlined text-[16px]" aria-hidden>
              play_arrow
            </span>
            Desativar pausa
          </button>
        </>
      ) : (
        <>
          <label className="flex flex-col gap-1 mb-3">
            <span className="rotulo">Motivo (opcional)</span>
            <input
              className="controle font-normal"
              maxLength={200}
              placeholder="Ex.: manutenção do SIAA"
              value={motivo}
              onChange={(e) => onMotivo(e.target.value)}
            />
          </label>
          <button type="button" className="controle controle-perigo" disabled={enviando} onClick={() => onAlternar(true)}>
            <span className="material-symbols-outlined text-[16px]" aria-hidden>
              pause
            </span>
            Ativar pausa manual
          </button>
        </>
      )}
      <Dica className="mt-3">Suspende as verificações periódicas. Não apaga cookies nem encerra a sessão.</Dica>
    </Cartao>
  );
}

export function ForaDaAgenda({ st }: { st: StatusConexao }) {
  const lista = st.fora_da_agenda && st.fora_da_agenda.length ? st.fora_da_agenda : Object.keys(FORA);
  return (
    <div className="cartao p-5 flex gap-3 items-start text-[13px]">
      <span className="material-symbols-outlined" style={{ color: "var(--aviso)" }} aria-hidden>
        info
      </span>
      <div>
        <strong>Estas chamadas não obedecem à agenda nem à pausa manual</strong>
        <Dica className="mt-0.5">
          Elas podem consultar o SIAA mesmo com a agenda fechada. A agenda e a pausa só controlam as verificações periódicas do keepalive.
        </Dica>
        <ul className="mt-1.5 pl-5 list-disc" style={{ color: "var(--text-muted)" }}>
          {lista.map((k) => (
            <li key={k}>{FORA[k] || k}</li>
          ))}
        </ul>
      </div>
    </div>
  );
}
