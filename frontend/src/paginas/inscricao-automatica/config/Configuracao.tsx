import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Navigate, NavLink, Route, Routes } from "react-router-dom";
import { chamar } from "../api";
import { chamarBruto, erroDe } from "../bruto";
import { chaves } from "../chaves";
import { Alerta } from "../ui/Alerta";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { useAdmin } from "../ui/papel";
import { usarAviso } from "../ui/usarAviso";
import { Afiliados } from "./Afiliados";
import { Automacao, chaveHistorico, RAIZ_CONFIG, SECOES } from "./Automacao";
import { Cadastros } from "./Cadastros";
import { type AutomacaoCrm, CtxCfg, type Etapa } from "./contexto";
import { clonar, contarMudancas, gravar, igual, normalizar, type Obj, secoesAlteradas } from "./rascunho";

const SUBABAS = [
  { rota: "automacao", nome: "Automação" },
  { rota: "cadastros", nome: "Cadastros" },
  { rota: "afiliados", nome: "Afiliados" },
] as const;

interface RespostaConfig { ok: boolean; config: Obj; segredos?: Record<string, boolean> }
interface RespostaRegua { ok?: boolean; regua?: { fasesCrm1?: Etapa[]; automacoesCrm1?: AutomacaoCrm[] } & Obj; fasesCrm1?: Etapa[]; automacoesCrm1?: AutomacaoCrm[] }

/** Avisa antes de perder o que está sendo editado: recarregar a página ou clicar num link para fora da Configuração. */
function useAvisoDeSaida(sujo: boolean) {
  const [pendente, setPendente] = useState<HTMLAnchorElement | null>(null);
  const liberado = useRef(false);
  useEffect(() => {
    if (!sujo) return;
    const antes = (ev: BeforeUnloadEvent) => {
      ev.preventDefault();
      ev.returnValue = "";
    };
    const clique = (ev: MouseEvent) => {
      if (liberado.current || ev.defaultPrevented || ev.button !== 0 || ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.altKey) return;
      const a = (ev.target as Element | null)?.closest?.("a[href]") as HTMLAnchorElement | null;
      if (!a || (a.target && a.target !== "_self")) return;
      const destino = new URL(a.href, window.location.href);
      if (destino.origin === window.location.origin && destino.pathname.includes(RAIZ_CONFIG)) return;
      ev.preventDefault();
      ev.stopPropagation();
      setPendente(a);
    };
    window.addEventListener("beforeunload", antes);
    document.addEventListener("click", clique, true);
    return () => {
      window.removeEventListener("beforeunload", antes);
      document.removeEventListener("click", clique, true);
    };
  }, [sujo]);
  const sair = useCallback(() => {
    const a = pendente;
    setPendente(null);
    if (!a) return;
    liberado.current = true;
    a.click();
    liberado.current = false;
  }, [pendente]);
  return { pendente, cancelar: () => setPendente(null), sair };
}

/** Configuração: Automação (4 seções), Cadastros e Afiliados. O rascunho da Automação mora aqui para sobreviver à troca de seção. */
export function Configuracao() {
  const admin = useAdmin();
  const cliente = useQueryClient();
  const { mostrar, toast } = usarAviso();

  const config = useQuery({
    queryKey: chaves.config,
    queryFn: () => chamar<RespostaConfig>("orq/config"),
    refetchOnWindowFocus: false,
  });
  const regua = useQuery({
    queryKey: [...chaves.config, "regua"],
    queryFn: async () => {
      const r = await chamarBruto<RespostaRegua>("orq/regua");
      // sem a lista do CRM Bwipo, os campos voltam a pedir o id
      if (!r.ok) return { fases: [] as Etapa[], automacoes: null as AutomacaoCrm[] | null };
      const rv = r.regua ?? r;
      return { fases: rv.fasesCrm1 ?? [], automacoes: Array.isArray(rv.automacoesCrm1) ? rv.automacoesCrm1 : null };
    },
    refetchOnWindowFocus: false,
  });

  const original = useMemo(() => (config.data?.config ? normalizar(config.data.config) : null), [config.data]);
  const [rascunho, setRascunho] = useState<Obj | null>(null);
  const anterior = useRef<Obj | null>(null);
  const [salvando, setSalvando] = useState(false);
  const [erroSalvar, setErroSalvar] = useState("");

  // o que chega do servidor só substitui o rascunho se ele ainda não foi mexido
  useEffect(() => {
    if (!original) return;
    setRascunho((r) => (r === null || igual(r, anterior.current) ? clonar(original) : r));
    anterior.current = original;
  }, [original]);

  const mudar = useCallback((caminho: string, valor: unknown) => {
    setRascunho((r) => {
      const n = clonar(r ?? {});
      gravar(n, caminho, valor);
      return n;
    });
  }, []);

  const secoes = secoesAlteradas(rascunho, original);
  const total = contarMudancas(rascunho, original);
  const sujo = admin && secoes.length > 0;
  const saida = useAvisoDeSaida(sujo);

  async function salvar() {
    if (!rascunho || !secoes.length) return;
    setSalvando(true);
    setErroSalvar("");
    try {
      const r = await chamarBruto<{ config?: Obj; mudancas?: { campo: string }[] }>("orq/config", {
        method: "PUT",
        corpo: Object.fromEntries(secoes.map((k) => [k, rascunho[k]])),
      });
      if (!r.ok || !r.config) {
        setErroSalvar(erroDe(r));
        mostrar("erro", erroDe(r));
        return;
      }
      const novo = normalizar(r.config);
      anterior.current = novo;
      setRascunho(clonar(novo));
      cliente.setQueryData<RespostaConfig>(chaves.config, (antigo) => ({ ok: true, segredos: antigo?.segredos, config: r.config as Obj }));
      void cliente.invalidateQueries({ queryKey: chaveHistorico });
      mostrar(
        "sucesso",
        r.mudancas?.length ? `Salvo: ${r.mudancas.map((m) => m.campo).join(", ")}. Vale a partir da próxima inscrição.` : "Nada mudou.",
      );
    } finally {
      setSalvando(false);
    }
  }

  const ctx = useMemo(
    () =>
      rascunho && original
        ? {
            cfg: rascunho,
            original,
            segredos: config.data?.segredos ?? {},
            fases: regua.data?.fases ?? [],
            automacoes: regua.data?.automacoes ?? null,
            editavel: admin,
            mudar,
          }
        : null,
    [rascunho, original, config.data?.segredos, regua.data, admin, mudar],
  );

  return (
    <section className="flex flex-col gap-4" aria-label="Configuração">
      <nav aria-label="Seções da configuração" className="overflow-x-auto">
        <ul
          className="inline-flex items-center gap-0.5 list-none p-[0.2rem] m-0 rounded-[10px]"
          style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}
        >
          {SUBABAS.map((s) => (
            <li key={s.rota}>
              <NavLink
                to={`${RAIZ_CONFIG}/${s.rota}`}
                className="inline-flex items-center h-8 px-3 rounded-[7px] text-[13px] font-semibold whitespace-nowrap"
                style={({ isActive }) => ({
                  background: isActive ? "var(--primary)" : "transparent",
                  color: isActive ? "var(--bg-card)" : "var(--text-secondary)",
                })}
              >
                {s.nome}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>

      <Routes>
        <Route index element={<Navigate to={`${RAIZ_CONFIG}/automacao`} replace />} />
        <Route path="automacao" element={<Navigate to={`${RAIZ_CONFIG}/automacao/${SECOES[0].rota}`} replace />} />
        <Route
          path="automacao/:secao"
          element={
            config.error ? (
              <Alerta tom="erro">Não consegui carregar a configuração ({config.error.message}).</Alerta>
            ) : ctx ? (
              <CtxCfg.Provider value={ctx}>
                <Automacao />
              </CtxCfg.Provider>
            ) : (
              <p role="status" className="text-sm">Carregando…</p>
            )
          }
        />
        <Route path="cadastros" element={<Cadastros />} />
        <Route path="afiliados" element={<Afiliados />} />
        <Route path="*" element={<Navigate to={`${RAIZ_CONFIG}/automacao`} replace />} />
      </Routes>

      {sujo && (
        <div
          role="region"
          aria-label="Alterações não salvas"
          className="sticky bottom-3 z-30 flex items-center justify-between gap-3 flex-wrap rounded-[12px] px-4 py-3"
          style={{ background: "var(--bg-card)", border: "1px solid var(--primary)", boxShadow: "0 10px 30px -10px rgba(2, 8, 20, 0.45)" }}
        >
          <span className="text-sm font-semibold" style={{ color: "var(--text-primary)" }}>
            {total} {total === 1 ? "alteração não salva" : "alterações não salvas"}
          </span>
          {erroSalvar && <span role="alert" className="text-xs font-semibold" style={{ color: "var(--insa-err)" }}>{erroSalvar}</span>}
          <div className="flex items-center gap-2">
            <button type="button" className="controle" disabled={salvando} onClick={() => original && setRascunho(clonar(original))}>
              Descartar
            </button>
            <button type="button" className="controle controle-primario" disabled={salvando} aria-busy={salvando} onClick={() => void salvar()}>
              {salvando ? "Salvando…" : "Salvar"}
            </button>
          </div>
        </div>
      )}

      {saida.pendente && (
        <ConfirmarAcao
          titulo="Sair sem salvar?"
          texto={`Há ${total} ${total === 1 ? "alteração não salva" : "alterações não salvas"} na configuração. Se sair agora, elas se perdem.`}
          acao="Descartar e sair"
          perigo
          onConfirmar={() => {
            saida.sair();
          }}
          onCancelar={saida.cancelar}
        />
      )}
      {toast}
    </section>
  );
}
