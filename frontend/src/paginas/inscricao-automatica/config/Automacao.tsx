import { useQuery } from "@tanstack/react-query";
import { Navigate, NavLink, useNavigate, useParams } from "react-router-dom";
import { chamarBruto } from "../bruto";
import { RAIZ } from "../chaves";
import { quando } from "../ui/formato";
import { SecaoBoletim } from "./SecaoBoletim";
import { SecaoAlertas } from "./SecaoAlertas";
import { SecaoIntegracao } from "./SecaoIntegracao";
import { SecaoLinkProva } from "./SecaoLinkProva";
import { SecaoMotores } from "./SecaoMotores";
import { useCfg } from "./contexto";

export const RAIZ_CONFIG = "/inscricao_automatica/configuracao";

export const SECOES = [
  { rota: "motores", nome: "Motores e ritmo", icone: "settings_suggest", tela: SecaoMotores },
  { rota: "integracao", nome: "Integração CRM Bwipo", icone: "hub", tela: SecaoIntegracao },
  { rota: "link-prova", nome: "Link da prova e short.io", icone: "link", tela: SecaoLinkProva },
  { rota: "boletim-enem", nome: "Boletim do ENEM", icone: "document_scanner", tela: SecaoBoletim },
  { rota: "alertas", nome: "Alertas e SIAA", icone: "notifications_active", tela: SecaoAlertas },
] as const;

interface Mudanca { campo: string; de: unknown; para: unknown }
interface Registro { em?: string; por?: string; mudancas?: Mudanca[] }

const chaveHistorico = [RAIZ, "config", "historico"] as const;

function Historico() {
  const q = useQuery({
    queryKey: chaveHistorico,
    queryFn: async () => {
      const r = await chamarBruto<{ historico?: Registro[] }>("orq/config/historico?limite=15");
      return r.ok ? (r.historico ?? []) : [];
    },
  });
  const itens = q.data ?? [];
  return (
    <section className="cartao p-5 flex flex-col gap-2" aria-label="Últimas alterações">
      <h3 className="text-base font-bold m-0" style={{ color: "var(--text-primary)" }}>Últimas alterações</h3>
      <ul className="list-none p-0 m-0 flex flex-col gap-2">
        {itens.map((x, i) => (
          <li key={i} className="text-[13px]" style={{ color: "var(--text-secondary)" }}>
            <time className="mr-2 tabular-nums" style={{ color: "var(--text-muted)" }}>{quando(x.em)}</time>
            <strong style={{ color: "var(--text-primary)" }}>{x.por ?? "?"}</strong>{" "}
            {`alterou ${(x.mudancas ?? []).map((m) => `${m.campo} (${JSON.stringify(m.de)} para ${JSON.stringify(m.para)})`).join("; ")}`}
          </li>
        ))}
        {!itens.length && <li className="text-xs" style={{ color: "var(--text-muted)" }}>Nenhuma alteração registrada.</li>}
      </ul>
    </section>
  );
}

function Secao() {
  const { secao } = useParams();
  const alvo = SECOES.find((s) => s.rota === secao);
  const { editavel } = useCfg();
  if (!alvo) return <Navigate to={`${RAIZ_CONFIG}/automacao/${SECOES[0].rota}`} replace />;
  const Tela = alvo.tela;
  return (
    <>
      {!editavel && (
        <p role="status" className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
          Você só consulta: mudar a configuração é de quem administra.
        </p>
      )}
      {/* fieldset desabilitado: quem opera vê os valores, mas nenhum campo edita */}
      <fieldset disabled={!editavel} className="border-0 p-0 m-0 min-w-0 flex flex-col gap-4">
        <Tela />
      </fieldset>
    </>
  );
}

/** Automação: menu lateral interno (seletor no celular) com 5 seções na URL `automacao/:secao`. */
export function Automacao() {
  const navegar = useNavigate();
  const { secao } = useParams();
  return (
    <div className="flex flex-col md:flex-row gap-4 items-start">
      <nav aria-label="Seções da automação" className="hidden md:block w-56 shrink-0">
        <ul className="list-none p-0 m-0 flex flex-col gap-1">
          {SECOES.map((s) => (
            <li key={s.rota}>
              <NavLink
                to={`${RAIZ_CONFIG}/automacao/${s.rota}`}
                className="insa-lateral-item"
              >
                <span className="material-symbols-outlined" aria-hidden>{s.icone}</span>
                {s.nome}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>
      <div className="md:hidden w-full">
        <label className="flex flex-col gap-1 text-[11px] font-semibold uppercase tracking-wide" style={{ color: "var(--text-secondary)" }}>
          Seção
          <select
            className="controle font-normal w-full"
            value={SECOES.some((s) => s.rota === secao) ? secao : SECOES[0].rota}
            onChange={(e) => navegar(`${RAIZ_CONFIG}/automacao/${e.target.value}`)}
          >
            {SECOES.map((s) => <option key={s.rota} value={s.rota}>{s.nome}</option>)}
          </select>
        </label>
      </div>
      <div className="flex-1 min-w-0 w-full flex flex-col gap-4">
        <p className="text-[13px] m-0" style={{ color: "var(--text-secondary)" }}>
          As mudanças valem para as próximas inscrições; as que estão em andamento terminam como começaram.
        </p>
        <Secao />
        <Historico />
      </div>
    </div>
  );
}

export { chaveHistorico };
