import { useIsFetching, useQuery, useQueryClient } from "@tanstack/react-query";
import { type ComponentType, lazy, Suspense } from "react";
import { Navigate, NavLink, Route, Routes } from "react-router-dom";
import { useMe } from "../../me";
import { type Automacao, type Saude, chamar } from "./api";
import { chaves } from "./chaves";
import { Manutencao } from "./manutencao/Manutencao";
import { NovaInscricao } from "./nova/NovaInscricao";
import { Selo } from "./Selo";
import { Fila } from "./fila/Fila";
import { VisaoGeral } from "./visao/VisaoGeral";

const ABAS = [
  { rota: "visao-geral", nome: "Visão geral", icone: "dashboard" },
  { rota: "fila", nome: "Fila", icone: "format_list_numbered" },
  { rota: "nova-inscricao", nome: "Nova inscrição", icone: "person_add" },
  { rota: "regua", nome: "Régua", icone: "campaign" },
  { rota: "relatorios", nome: "Relatórios", icone: "monitoring" },
  { rota: "manutencao", nome: "Manutenção", icone: "build" },
  { rota: "configuracao", nome: "Configuração", icone: "tune" },
] as const;

/** Caminhos absolutos: dentro da rota com splat (`:pagina/*`) o link relativo herdaria a sub-rota atual. */
const RAIZ_ROTA = "/inscricao_automatica";
const PAPEL_ADMIN = "inscricao_automatica_admin";
const INTERVALO_MS = 10_000;

// Relatórios leva o chart.js: carrega só quando a aba é aberta.
const Relatorios = lazy(() => import("./relatorios/Relatorios").then((m) => ({ default: m.Relatorios })));

const Regua = lazy(() => import("./regua/Regua").then((m) => ({ default: m.Regua })));
const Configuracao = lazy(() => import("./config/Configuracao").then((m) => ({ default: m.Configuracao })));

/** As 7 abas migradas. `AindaNaTelaAtual` fica só como reserva para uma aba nova sem tela. */
const TELAS: Partial<Record<(typeof ABAS)[number]["rota"], ComponentType>> = {
  "visao-geral": VisaoGeral,
  fila: Fila,
  relatorios: Relatorios,
  regua: Regua,
  "nova-inscricao": NovaInscricao,
  manutencao: Manutencao,
  configuracao: Configuracao,
};

/** Enquanto a aba não é migrada, leva para a tela atual do painel. */
function AindaNaTelaAtual({ nome }: { nome: string }) {
  return (
    <section className="cartao p-6 flex flex-col items-start gap-3 max-w-xl" aria-label={nome}>
      <h2 className="text-base font-bold" style={{ color: "var(--text-primary)" }}>
        Esta aba ainda está na tela atual
      </h2>
      <p className="text-sm" style={{ color: "var(--text-secondary)" }}>
        {nome} continua funcionando na tela atual do painel enquanto a migração não chega aqui.
      </p>
      <a className="controle controle-primario" href="/#inscricao_automatica">
        Abrir na tela atual
      </a>
    </section>
  );
}

export function InscricaoAutomatica() {
  const me = useMe();
  const cliente = useQueryClient();
  const admin = !!me.data?.nav.paginas.includes(PAPEL_ADMIN);

  const automacao = useQuery({
    queryKey: chaves.automacao,
    queryFn: () => chamar<Automacao>("orq/automacao"),
    refetchInterval: INTERVALO_MS,
  });
  const saude = useQuery({
    queryKey: chaves.saude,
    queryFn: () => chamar<Saude>("orq/health"),
    refetchInterval: INTERVALO_MS,
  });
  const atualizando = useIsFetching({ queryKey: chaves.raiz }) > 0;

  const a = automacao.data?.automacao;
  const h = saude.data;
  const modo = h ? ` · modo ${h.simulacao ? "simulação" : h.modo}` : "";
  const erro = automacao.error ?? saude.error;

  return (
    <div className="insa flex flex-col gap-4 max-w-7xl">
      <header className="insa-topo">
        <div className="flex items-center gap-4 min-w-0">
          <span className="insa-topo-icone" aria-hidden>
            <span className="material-symbols-outlined">smart_toy</span>
          </span>
          <div className="min-w-0">
            <p className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--primary)" }}>
              Comercial
            </p>
            <h2 className="text-2xl font-extrabold font-headline tracking-tight" style={{ color: "var(--text-primary)" }}>
              Inscrição - Automática
            </h2>
            <p className="text-sm mt-0.5 max-w-3xl" style={{ color: "var(--text-secondary)" }}>
              Leads do CRM Bwipo inscritos na loja com vínculo no SIAA.
            </p>
          </div>
        </div>
        <div className="flex items-center gap-2 flex-wrap">
          {a ? (
            <Selo
              tom={a.ligada ? "ok" : "erro"}
              ponto
              title="Automação das inscrições que chegam sozinhas do CRM Bwipo. O formulário da aba Nova inscrição tem modo próprio."
            >
              Automação CRM Bwipo: {a.ligada ? "ligada" : "desligada"}
              {modo}
            </Selo>
          ) : (
            <Selo tom="neutro">Automação: —</Selo>
          )}
          <Selo tom={admin ? "ativo" : "neutro"}>{admin ? "Você administra" : "Você opera"}</Selo>
          <button
            type="button"
            className="controle"
            aria-busy={atualizando}
            onClick={() => void cliente.invalidateQueries({ queryKey: chaves.raiz })}
          >
            <span className={`material-symbols-outlined ${atualizando ? "animate-spin" : ""}`} aria-hidden>refresh</span>
            Atualizar
          </button>
        </div>
      </header>

      {erro && (
        <p role="status" className="text-xs" style={{ color: "var(--insa-err)" }}>
          Não consegui consultar o serviço agora ({erro.message}). Tento de novo sozinho.
        </p>
      )}

      <nav aria-label="Inscrição - Automática" className="overflow-x-auto -mx-4 px-4 md:mx-0 md:px-0">
        <ul className="insa-abas">
          {ABAS.map((aba) => (
            <li key={aba.rota}>
              <NavLink
                to={`${RAIZ_ROTA}/${aba.rota}`}
                className="insa-aba"
              >
                <span className="material-symbols-outlined" aria-hidden>{aba.icone}</span>
                {aba.nome}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>

      <Routes>
        <Route index element={<Navigate to={`${RAIZ_ROTA}/visao-geral`} replace />} />
        {ABAS.map((aba) => {
          const Tela = TELAS[aba.rota];
          return (
            <Route
              key={aba.rota}
              path={`${aba.rota}/*`}
              element={
                Tela ? (
                  <Suspense fallback={<p role="status" className="text-sm">Carregando…</p>}>
                    <div className="insa-conteudo">
                      <Tela />
                    </div>
                  </Suspense>
                ) : (
                  <AindaNaTelaAtual nome={aba.nome} />
                )
              }
            />
          );
        })}
        <Route path="*" element={<Navigate to={`${RAIZ_ROTA}/visao-geral`} replace />} />
      </Routes>
    </div>
  );
}
