import { type ReactNode, useRef, useState } from "react";
import { Caixa, Cartao, Dica, escrever, Fraco, Kv, LinhaAviso, Selo, SeloMapa } from "./comum";
import {
  data,
  ha,
  MODULOS_RENOVACAO,
  nomesMods,
  novoPedidoId,
  renovAtiva,
  RN_ACOES,
  RN_BLOQUEIOS,
  RN_COLETA,
  RN_ERROS,
  RN_ESTADOS,
  RN_ETAPAS,
  RN_EXEC_ESTADOS,
  RN_GATILHOS,
  RN_LOGIN,
  RN_MOTIVOS,
  RN_MSG_409,
  RN_NAO_EXECUTADO,
  RN_PUB,
  RN_RESULTADOS,
  RN_SITUACOES,
  RN_TIPOS,
  RN_VISAO,
  rnAlvo,
  rnAlvoRenovarTexto,
  rnDuracao,
  rnGatilho,
  rnLabel,
  rnModulosDaExecucao,
  rnParcialTexto,
  rnPodeLiberar,
  rnSituacao,
  rnSolicitados,
  rnTentativasTexto,
  rnValidos,
  simNao,
} from "./formato";
import type { EstadoModuloEpisodio, Execucao, Funcoes, ModuloRenov, Repeticao, StatusRenovacao, VisaoModulo } from "./tipos";
import type { RespostaEscrita } from "./comum";

type TomMsg = "ok" | "warn" | "bad";

function SituacaoModulo({ e, m, sit }: { e: Execucao; m: ModuloRenov; sit: string | null }) {
  if (!sit) return <>—</>;
  const motivo = sit === "nao_executado" ? e.modulos?.[m]?.motivo_situacao : null;
  return (
    <>
      <SeloMapa mapa={RN_SITUACOES} valor={sit} />
      {motivo && <Fraco> {rnLabel(RN_NAO_EXECUTADO, motivo, "")}</Fraco>}
    </>
  );
}

function ResultadoSelo({ e }: { e: Execucao }) {
  // Resultado (completo/parcial/falha) junto do estado só quando o estado diz algo a mais (incerta, interrompida).
  const estado = <SeloMapa mapa={RN_EXEC_ESTADOS} valor={e.estado} />;
  if (!e.resultado || !RN_RESULTADOS[e.resultado]) return estado;
  const resultado = <SeloMapa mapa={RN_RESULTADOS} valor={e.resultado} />;
  return e.estado === "incerta" || e.estado === "interrompida" ? (
    <>
      {resultado} {estado}
    </>
  ) : (
    resultado
  );
}

function TabelaModulos({ e }: { e: Execucao }) {
  return (
    <div className="overflow-x-auto">
      <table className="tabela-cartao" aria-label="Resultado por módulo">
        <thead>
          <tr>
            {["Módulo", "Situação", "Coleta", "HTTP", "Publicação confirmada", "Sessão validada"].map((t) => (
              <th key={t} className="text-left">
                {t}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rnModulosDaExecucao(e).map(([chave, nome]) => {
            const m = chave as ModuloRenov;
            const sit = rnSituacao(e, m);
            const vazio = sit === "nao_solicitado" || sit === "nao_executado";
            const x = e.modulos?.[m];
            return (
              <tr key={m}>
                <td>{nome}</td>
                <td>
                  <SituacaoModulo e={e} m={m} sit={sit} />
                </td>
                <td>{vazio ? "—" : rnLabel(RN_COLETA, x?.coleta)}</td>
                <td>{vazio || x?.http === null || x?.http === undefined ? "—" : x.http}</td>
                <td>{vazio ? "—" : rnLabel(RN_PUB, x?.publicacao)}</td>
                <td>{vazio ? "—" : simNao(x?.sessao_validada)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function Subtitulo({ children }: { children: ReactNode }) {
  return <h3 className="rotulo mt-4 mb-1.5">{children}</h3>;
}

function ExecucaoDetalhe({ e, titulo, agora }: { e: Execucao | null; titulo: string; agora: number }) {
  if (!e) return <Fraco>Nenhuma execução registrada ainda.</Fraco>;
  const prog = e.ultimo_progresso;
  const linhas: [string, ReactNode][] = [
    [
      "Resultado",
      <>
        <ResultadoSelo e={e} />
        {e.resultado === "parcial" && <Fraco> {rnParcialTexto(e)}</Fraco>}
      </>,
    ],
    ["Tipo", rnLabel(RN_TIPOS, e.tipo)],
    ["Módulos solicitados", nomesMods(rnSolicitados(e)) || "—"],
    ["Gatilho", rnGatilho(e)],
    ["Início", data(e.inicio || e.criada_em, true)],
    ["Duração", rnDuracao(e, agora)],
    [
      "Último progresso",
      prog?.etapa ? (
        <>
          {rnLabel(RN_ETAPAS, prog.etapa)}
          {prog.em && <Fraco> ({ha(prog.em, agora)})</Fraco>}
        </>
      ) : (
        "—"
      ),
    ],
    ["Login", rnLabel(RN_LOGIN, e.login)],
    ["Erro", e.erro ? rnLabel(RN_ERROS, e.erro) : "—"],
  ];
  if (e.janela_fechou_durante) linhas.push(["Agenda", "A janela fechou durante a execução; ela seguiu até concluir."]);
  return (
    <>
      <h3 className="rotulo mb-1.5">{titulo}</h3>
      <Kv linhas={linhas} />
      <Subtitulo>Resultado por módulo</Subtitulo>
      <TabelaModulos e={e} />
    </>
  );
}

function EpisodioModulos({ est }: { est: Partial<Record<ModuloRenov, EstadoModuloEpisodio>> }) {
  const linhas = MODULOS_RENOVACAO.filter(([m]) => est[m as ModuloRenov]);
  if (!linhas.length) return null;
  return (
    <div className="overflow-x-auto">
      <table className="tabela-cartao" aria-label="Situação dos módulos no episódio">
        <thead>
          <tr>
            {["Módulo", "Situação no episódio", "Tentativas automáticas", "Liberado em"].map((t) => (
              <th key={t} className="text-left">
                {t}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {linhas.map(([m, nome]) => {
            const x = est[m as ModuloRenov]!;
            let sit: ReactNode;
            if (x.bloqueado) {
              sit = (
                <>
                  <Selo tom="bad">Bloqueado</Selo> {rnLabel(RN_BLOQUEIOS, x.bloqueio_motivo, "")}
                </>
              );
            } else if (x.resolvido) {
              sit = (
                <>
                  <Selo tom="ok">Resolvido</Selo>
                  {x.resolvido_em && <Fraco> ({data(x.resolvido_em, true)})</Fraco>}
                </>
              );
            } else if (x.reexpirado_em) {
              sit = (
                <>
                  <Selo tom="warn">Expirou de novo</Selo> <Fraco>({data(x.reexpirado_em, true)}; só por ação manual)</Fraco>
                </>
              );
            } else sit = <Selo tom="warn">Aguardando renovação</Selo>;
            return (
              <tr key={m}>
                <td>{nome}</td>
                <td>{sit}</td>
                <td>{x.tentativas_automaticas === null || x.tentativas_automaticas === undefined ? "—" : x.tentativas_automaticas}</td>
                <td>{x.liberado_em ? data(x.liberado_em, true) : "—"}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function ProximaTexto({ v }: { v: VisaoModulo }) {
  const pv = v.proxima_verificacao;
  if (!v.proxima_tentativa && !pv) return <Fraco>Verificação no ritmo normal</Fraco>;
  return (
    <>
      {v.proxima_tentativa && <div>Tentativa (login): {data(v.proxima_tentativa, true)}</div>}
      {pv && (
        <div>
          Verificação (ping): {data(pv.em, true)} ({pv.motivo === "indisponibilidade" ? "SIAA indisponível" : "pings espaçados"})
        </div>
      )}
    </>
  );
}

/** Visão por módulo do episódio (API com a política de repetição). */
function VisaoModulos({ visao }: { visao: Partial<Record<ModuloRenov, VisaoModulo>> }) {
  const linhas = MODULOS_RENOVACAO.filter(([m]) => visao[m as ModuloRenov]);
  if (!linhas.length) return null;
  return (
    <div className="overflow-x-auto">
      <table className="tabela-cartao" aria-label="Situação dos módulos no episódio">
        <thead>
          <tr>
            {["Módulo", "Situação", "Última falha", "Próxima", "Tentativas"].map((t) => (
              <th key={t} className="text-left">
                {t}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {linhas.map(([m, nome]) => {
            const v = visao[m as ModuloRenov]!;
            const rot = RN_VISAO[v.estado ?? ""] || [String(v.estado || "—").replace(/_/g, " "), "warn"];
            return (
              <tr key={m}>
                <td>{nome}</td>
                <td>
                  <Selo tom={rot[1]}>{rot[0]}</Selo>
                  {v.motivo ? " " + rnLabel(RN_BLOQUEIOS, v.motivo, "") : ""}
                </td>
                <td>{v.ultima_falha ? rnLabel(RN_ERROS, v.ultima_falha) : "—"}</td>
                <td>{v.estado === "resolvido" ? "—" : <ProximaTexto v={v} />}</td>
                <td>{rnTentativasTexto(v.tentativas)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

/** Função habilitada (configuração). Ausente = "Não informado", nunca "desativada". */
function FuncaoTexto({ funcoes, chave, nota }: { funcoes: Funcoes | null | undefined; chave: keyof Funcoes; nota: string }) {
  const v = funcoes && typeof funcoes === "object" ? funcoes[chave] : undefined;
  if (v === true)
    return (
      <>
        Ativada <Fraco>({nota})</Fraco>
      </>
    );
  if (v === false) return <>Desativada</>;
  return <Fraco>Não informado</Fraco>;
}

/** Atividade da repetição no episódio aberto (não a configuração). */
function repeticaoLinha(r: Repeticao | null | undefined): [string, ReactNode] | null {
  if (!r) return null;
  if (!r.politica_ativa)
    return [
      "Tentativas automáticas no episódio",
      <>
        Uma tentativa automática por módulo <Fraco>(repetição desativada)</Fraco>
      </>,
    ];
  return [
    "Tentativas automáticas no episódio",
    <>
      {r.execucoes} de {r.limite} usadas · {r.saldo} restante(s)
      {r.proxima_tentativa_em ? (
        " · próxima tentativa " + data(r.proxima_tentativa_em, true)
      ) : (
        <>
          {" "}
          <Fraco>(nenhuma tentativa agendada)</Fraco>
        </>
      )}
    </>,
  ];
}

function CelulaModulo({ e, m }: { e: Execucao; m: ModuloRenov }) {
  const sit = rnSituacao(e, m);
  if (sit === "nao_solicitado" || sit === "nao_executado") return <SituacaoModulo e={e} m={m} sit={sit} />;
  const x = e.modulos?.[m];
  if (!x?.coleta && !x?.publicacao) return sit ? <SeloMapa mapa={RN_SITUACOES} valor={sit} /> : <Fraco>—</Fraco>;
  return (
    <div className="flex flex-col gap-0.5 text-xs whitespace-nowrap">
      {sit && (
        <span>
          <SeloMapa mapa={RN_SITUACOES} valor={sit} />
        </span>
      )}
      <span>Coleta: {rnLabel(RN_COLETA, x.coleta)}</span>
      <span>Publicação: {rnLabel(RN_PUB, x.publicacao)}</span>
      <span>Sessão validada: {simNao(x.sessao_validada)}</span>
    </div>
  );
}

export interface ListaExecucoes {
  itens: Execucao[];
  temMais: boolean;
  carregando: boolean;
  carregandoMais: boolean;
  erro: string | null;
  limite: string;
  onLimite: (v: string) => void;
  onMais: () => void;
}

function HistoricoExecucoes({ h, agora }: { h: ListaExecucoes; agora: number }) {
  return (
    <>
      <div className="flex items-center justify-between gap-3 flex-wrap mb-2">
        <h3 className="text-sm flex items-center gap-2">
          <span className="material-symbols-outlined" style={{ color: "var(--primary)" }} aria-hidden>
            history
          </span>
          Histórico de renovações
        </h3>
        <select className="controle font-normal" aria-label="Quantidade de renovações por vez" value={h.limite} onChange={(e) => h.onLimite(e.target.value)}>
          <option value="10">10 por vez</option>
          <option value="25">25 por vez</option>
          <option value="50">50 por vez</option>
          <option value="100">100 por vez</option>
        </select>
      </div>
      <div className="overflow-x-auto">
        <table className="tabela-cartao" aria-label="Histórico de renovações">
          <thead>
            <tr>
              {["Início", "Tipo", "Resultado", "Gatilho", "Duração", "Login", "Acadêmico", "Financeiro", "Inscrições", "Erro"].map((t) => (
                <th key={t} className="text-left">
                  {t}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {h.itens.length ? (
              h.itens.map((e, n) => (
                <tr key={(e.id || "") + n}>
                  <td className="whitespace-nowrap">{data(e.inicio || e.criada_em, true)}</td>
                  <td>{rnLabel(RN_TIPOS, e.tipo)}</td>
                  <td>
                    <ResultadoSelo e={e} />
                    {e.resultado === "parcial" && <Dica>{rnParcialTexto(e)}</Dica>}
                  </td>
                  <td>{rnGatilho(e)}</td>
                  <td className="whitespace-nowrap">{rnDuracao(e, agora)}</td>
                  <td>{rnLabel(RN_LOGIN, e.login)}</td>
                  <td>
                    <CelulaModulo e={e} m="academico" />
                  </td>
                  <td>
                    <CelulaModulo e={e} m="financeiro" />
                  </td>
                  <td>{e.modulos?.inscricoes ? <CelulaModulo e={e} m="inscricoes" /> : <Fraco>—</Fraco>}</td>
                  <td>{e.erro ? rnLabel(RN_ERROS, e.erro) : "—"}</td>
                </tr>
              ))
            ) : (
              <LinhaAviso
                colunas={10}
                texto={h.carregando ? "Carregando…" : h.erro ? h.erro : "Nenhuma renovação registrada."}
                erro={!h.carregando && !!h.erro}
              />
            )}
          </tbody>
        </table>
      </div>
      <div className="mt-3 flex gap-3 items-center">
        {h.temMais && (
          <button type="button" className="controle" disabled={h.carregandoMais} onClick={h.onMais}>
            Carregar mais
          </button>
        )}
        <Dica>{h.itens.length ? h.itens.length + " execuções exibidas" + (h.temMais ? "" : " (fim do histórico)") : ""}</Dica>
      </div>
    </>
  );
}

/**
 * Renovação automática. Leitura no polling (status e execuções); escrita (config, suspensão,
 * solicitar, liberar) só por clique, depois do mesmo confirm() da antiga.
 */
export function Renovacao({
  s,
  erro,
  agora,
  execucoes,
  onRecarregar,
}: {
  s: StatusRenovacao | undefined;
  erro: string | null;
  agora: number;
  execucoes: ListaExecucoes;
  /** Relê o status da renovação e a 1ª página das execuções (o csRenovRecarregar). */
  onRecarregar: () => Promise<unknown>;
}) {
  const [enviando, setEnviando] = useState(false);
  const [msg, setMsg] = useState<{ texto: string; tom: TomMsg } | null>(null);
  // Um pedido_id por confirmação; reaproveitado por até 2 min se a tentativa anterior ficou sem resposta definitiva.
  const pedido = useRef<{ id: string; em: number } | null>(null);
  // Trava síncrona contra clique duplo: o estado `enviando` só chega ao botão na próxima renderização.
  const emEnvio = useRef(false);

  async function enviar(method: "PUT" | "POST", caminho: string, corpo: unknown): Promise<RespostaEscrita> {
    emEnvio.current = true;
    setEnviando(true);
    try {
      return await escrever(method, caminho, corpo);
    } finally {
      emEnvio.current = false;
      setEnviando(false);
    }
  }

  /** true se a escrita foi aceita; em 409 mostra o motivo e recarrega. */
  async function aceita(r: RespostaEscrita, falhaPadrao: string): Promise<boolean> {
    if (r.status === 409) {
      setMsg({ texto: RN_MSG_409[r.erro ?? ""] || RN_MSG_409.versao, tom: "warn" });
      await onRecarregar();
      return false;
    }
    if ((r.status !== 200 && r.status !== 201) || !r.dados || !r.dados.ok) {
      setMsg({ texto: r.erro || falhaPadrao, tom: "bad" });
      return false;
    }
    return true;
  }

  async function ativar(liga: boolean) {
    if (!s || enviando || emEnvio.current) return;
    const texto = liga
      ? "Ativar a renovação automática? Quando o SIAA confirmar que a sessão expirou, dentro da agenda, o sistema fará login no SIAA (enviando credenciais) e substituirá as sessões servidas pela API. Pode haver uma tentativa automática por episódio."
      : "Desativar a renovação automática? Nenhuma nova renovação automática será iniciada. Uma execução em andamento não é interrompida.";
    if (!window.confirm(texto)) return;
    const r = await enviar("PUT", "/renovacao/config", { ativa: liga, versao: s.config?.versao });
    if (await aceita(r, "Não foi possível alterar a renovação automática.")) {
      setMsg({ texto: liga ? "Renovação automática ativada." : "Renovação automática desativada.", tom: "ok" });
      await onRecarregar();
    }
  }

  async function suspender(suspende: boolean) {
    if (!s || enviando || emEnvio.current) return;
    const texto = suspende
      ? "Suspender novas renovações? Isso não interrompe uma execução em andamento; apenas impede que novas comecem."
      : "Retomar as novas renovações?";
    if (!window.confirm(texto)) return;
    const r = await enviar("POST", "/renovacao/suspensao", { suspensa: suspende, versao: s.config?.versao });
    if (await aceita(r, "Não foi possível alterar a suspensão.")) {
      setMsg({ texto: suspende ? "Novas renovações suspensas." : "Novas renovações retomadas.", tom: "ok" });
      await onRecarregar();
    }
  }

  async function solicitar() {
    if (!s || enviando || emEnvio.current || renovAtiva(s)) return;
    const texto =
      "Renovar agora? O sistema fará login no SIAA, ENVIANDO as credenciais, e as sessões servidas pela API serão SUBSTITUÍDAS pelas novas. " +
      "Módulos atingidos: " +
      rnAlvoRenovarTexto(s) +
      ". " +
      "Isso pode rodar fora da agenda e não conta como tentativa automática. Confirma?";
    if (!window.confirm(texto)) return;
    const agoraMs = Date.now();
    const reaproveita = pedido.current && agoraMs - pedido.current.em < 120000;
    const p = reaproveita && pedido.current ? pedido.current : { id: novoPedidoId(), em: agoraMs };
    pedido.current = p;
    // Os módulos mostrados na confirmação vão junto: se mudarem até lá, a API recusa (409) e nada roda.
    const corpo: Record<string, unknown> = { pedido_id: p.id, confirmacao: "substituir_sessoes" };
    const alvo = rnAlvo(s, "renovar_agora");
    if (alvo && alvo.length) corpo.modulos = alvo;
    const r = await enviar("POST", "/renovacao/solicitar", corpo);
    const ambiguo = r.status === 0 || r.status === 502 || r.status === 504;
    if (!ambiguo) pedido.current = null;
    if (await aceita(r, "Não foi possível solicitar a renovação.")) {
      setMsg({
        texto: r.status === 200 ? "Este pedido já tinha sido registrado; mostrando a execução existente." : "Renovação solicitada. O executor assume em instantes.",
        tom: "ok",
      });
      await onRecarregar();
    } else if (ambiguo) {
      setMsg({ texto: "Sem resposta definitiva. Se tentar de novo em até 2 minutos, o mesmo pedido é reenviado sem duplicar a renovação.", tom: "warn" });
    }
  }

  async function liberar() {
    if (!s || enviando || emEnvio.current || !rnPodeLiberar(s) || !s.episodio) return;
    const alvo = rnAlvo(s, "liberar");
    const texto =
      alvo === null
        ? "Liberar nova tentativa? O bloqueio e as tentativas deste episódio são zerados. Nada é iniciado agora: a próxima renovação automática só roda se todas as regras (agenda, sessão expirada) valerem."
        : "Liberar nova tentativa para: " +
          nomesMods(alvo) +
          "? Cada um desses módulos ganha exatamente uma tentativa automática; módulos resolvidos não mudam. " +
          "Nada é iniciado agora: a próxima renovação automática só roda se todas as regras (agenda, sessão expirada) valerem.";
    if (!window.confirm(texto)) return;
    const corpo: Record<string, unknown> = { episodio_id: s.episodio.id, versao: s.config?.versao };
    if (alvo && alvo.length) corpo.modulos = alvo;
    const r = await enviar("POST", "/renovacao/liberar", corpo);
    if (await aceita(r, "Não foi possível liberar a nova tentativa.")) {
      const lib = rnValidos(r.dados?.modulos_liberados);
      setMsg({ texto: "Nova tentativa liberada" + (lib && lib.length ? ": " + nomesMods(lib) : "") + ".", tom: "ok" });
      await onRecarregar();
    }
  }

  const aviso = msg && (
    <div className="mb-3">
      <Caixa tom={msg.tom} papel={msg.tom === "ok" ? "status" : "alert"}>
        {msg.texto}
      </Caixa>
    </div>
  );

  const notas = (
    <ul className="text-xs mb-3 pl-5 list-disc" style={{ color: "var(--text-muted)" }}>
      <li>
        A renovação automática só roda dentro da agenda do keepalive e apenas depois de o SIAA confirmar que a sessão expirou. Nunca é
        disparada por duração presumida (8 ou 12 horas).
      </li>
      <li>Fora da agenda não há login automático. Se a sessão expirar e nenhuma renovação rodar, o módulo aparece como "precisa de renovação".</li>
      <li>"Renovar agora" é uma decisão humana e pode rodar fora da agenda. Ela envia credenciais ao SIAA e substitui as sessões servidas pela API.</li>
    </ul>
  );

  let corpo: ReactNode;
  if (!s) {
    corpo = erro ? <Caixa tom="bad">{erro}</Caixa> : <p className="py-7 text-center text-sm" style={{ color: "var(--text-muted)" }}>Carregando…</p>;
  } else {
    const cfg = s.config || ({} as StatusRenovacao["config"]);
    const ep = s.episodio;
    const ativa = renovAtiva(s);
    const estMods = ep && ep.modulos_estado && typeof ep.modulos_estado === "object" ? ep.modulos_estado : null;
    const visaoMods = ep && ep.modulos_visao && typeof ep.modulos_visao === "object" ? ep.modulos_visao : null;
    const bloq = !!(ep && (ep.bloqueado || (estMods && MODULOS_RENOVACAO.some(([m]) => estMods[m as ModuloRenov]?.bloqueado))));
    const podeLiberar = rnPodeLiberar(s);
    const alvoLiberar = rnAlvo(s, "liberar");
    const alvoAuto = rnAlvo(s, "automatica");

    const kv: [string, ReactNode][] = [
      ["Estado", <SeloMapa mapa={RN_ESTADOS} valor={s.estado} />],
      ["Motivo", s.motivo_estado ? RN_MOTIVOS[s.motivo_estado] || s.motivo_estado.replace(/_/g, " ") : "—"],
      [
        "Renovação automática",
        <>
          {cfg.ativa ? "Ativada" : "Desativada"}
          {cfg.suspensa && (
            <>
              {" "}
              <Selo tom="warn">Novas renovações suspensas</Selo>
            </>
          )}
          <Fraco> (versão {cfg.versao})</Fraco>
        </>,
      ],
      [
        "Última renovação bem-sucedida",
        <>
          {data(s.ultima_renovacao_ok, true)}
          {s.ultima_renovacao_ok && <Fraco> ({ha(s.ultima_renovacao_ok, agora)})</Fraco>}
        </>,
      ],
      [
        "Executor",
        s.executor && s.executor.visto_em ? "Visto " + ha(s.executor.visto_em, agora) + (s.executor.ocupado ? " · ocupado" : "") : <Fraco>Sem sinal</Fraco>,
      ],
      ["Próxima ação", <strong>{rnLabel(RN_ACOES, s.proxima_acao)}</strong>],
    ];
    kv.push(
      ["Repetição automática", <FuncaoTexto funcoes={s.funcoes} chave="repeticao_automatica" nota="só age quando uma renovação automática falha" />],
      [
        "Espaçamento de pings em falhas",
        <FuncaoTexto funcoes={s.funcoes} chave="espacamento_pings" nota="só espaça pings de módulo expirado ou bloqueado" />,
      ],
      [
        "Renovação automática de Inscrições",
        <FuncaoTexto funcoes={s.funcoes} chave="renovacao_inscricoes" nota="só renova Inscrições quando a sessão dela expira" />,
      ],
    );
    if (alvoAuto !== null) kv.push(["Renovação automática atingiria agora", alvoAuto.length ? nomesMods(alvoAuto) : "Nenhum módulo elegível"]);

    corpo = (
      <>
        {erro && (
          <div className="mb-3">
            <Caixa tom="warn">{erro}</Caixa>
          </div>
        )}
        <Kv linhas={kv} />
        {bloq && (
          <div className="mt-3">
            <Caixa tom="bad" papel="alert">
              {"Renovação automática bloqueada neste episódio" +
                (alvoLiberar && alvoLiberar.length ? " para " + nomesMods(alvoLiberar) : "") +
                ". Não há nova tentativa automática: revise o resultado e libere uma nova tentativa quando for seguro."}
            </Caixa>
          </div>
        )}
        {ep && (
          <>
            <Subtitulo>Episódio atual</Subtitulo>
            <Kv
              linhas={[
                ["Módulo(s)", nomesMods(ep.modulos) || "—"],
                ["Motivo do gatilho", rnLabel(RN_GATILHOS, ep.motivo)],
                ["Desde", data(ep.desde, true)],
                ["Tentativas automáticas", ep.tentativas_automaticas === null || ep.tentativas_automaticas === undefined ? "—" : ep.tentativas_automaticas],
                ...(bloq && !estMods
                  ? ([
                      [
                        "Bloqueio",
                        <>
                          <Selo tom="bad">Bloqueado</Selo> {rnLabel(RN_BLOQUEIOS, ep.bloqueio_motivo, "")}
                        </>,
                      ],
                    ] as [string, ReactNode][])
                  : []),
                ...(repeticaoLinha(ep.repeticao) ? [repeticaoLinha(ep.repeticao)!] : []),
              ]}
            />
            {visaoMods ? (
              <div className="mt-2">
                <VisaoModulos visao={visaoMods} />
              </div>
            ) : (
              estMods && (
                <div className="mt-2">
                  <EpisodioModulos est={estMods} />
                </div>
              )
            )}
          </>
        )}
        <div className="my-4" style={{ borderTop: "1px solid var(--border)" }} />
        {s.execucao_atual ? (
          <ExecucaoDetalhe e={s.execucao_atual} titulo="Execução em andamento" agora={agora} />
        ) : (
          <ExecucaoDetalhe e={s.ultima_execucao} titulo="Última execução" agora={agora} />
        )}
        <div className="flex gap-2.5 flex-wrap items-center mt-4">
          <button type="button" className={`controle ${cfg.ativa ? "" : "controle-primario"}`} disabled={enviando} onClick={() => ativar(!cfg.ativa)}>
            <span className="material-symbols-outlined text-[16px]" aria-hidden>
              {cfg.ativa ? "toggle_off" : "toggle_on"}
            </span>
            {cfg.ativa ? "Desativar renovação automática" : "Ativar renovação automática"}
          </button>
          <button type="button" className="controle" disabled={enviando} onClick={() => suspender(!cfg.suspensa)}>
            <span className="material-symbols-outlined text-[16px]" aria-hidden>
              {cfg.suspensa ? "play_arrow" : "pause"}
            </span>
            {cfg.suspensa ? "Retomar novas renovações" : "Suspender novas renovações"}
          </button>
          <button type="button" className="controle controle-perigo" disabled={enviando || ativa} onClick={solicitar}>
            <span className="material-symbols-outlined text-[16px]" aria-hidden>
              autorenew
            </span>
            {enviando ? "Enviando…" : "Renovar agora"}
          </button>
          {podeLiberar && (
            <button type="button" className="controle controle-primario" disabled={enviando} onClick={liberar}>
              <span className="material-symbols-outlined text-[16px]" aria-hidden>
                lock_open
              </span>
              {"Liberar nova tentativa" + (alvoLiberar && alvoLiberar.length ? " (" + nomesMods(alvoLiberar) + ")" : "")}
            </button>
          )}
        </div>
        <Dica className="mt-2">
          {'"Renovar agora" atinge: ' +
            rnAlvoRenovarTexto(s) +
            "." +
            (podeLiberar && alvoLiberar && alvoLiberar.length ? ' "Liberar nova tentativa" atinge: ' + nomesMods(alvoLiberar) + "." : "") +
            (bloq && !podeLiberar ? " Nenhum módulo bloqueado para liberar." : "")}
        </Dica>
        <Dica className="mt-1">
          {"Suspender não interrompe uma execução em andamento; só impede que novas comecem." +
            (ativa ? ' "Renovar agora" fica indisponível enquanto houver execução ativa.' : "")}
        </Dica>
      </>
    );
  }

  return (
    <Cartao titulo="Renovação automática" icone="autorenew" direita={s ? <SeloMapa mapa={RN_ESTADOS} valor={s.estado} /> : null}>
      {notas}
      {aviso}
      {corpo}
      <div className="my-4" style={{ borderTop: "1px solid var(--border)" }} />
      <HistoricoExecucoes h={execucoes} agora={agora} />
    </Cartao>
  );
}
