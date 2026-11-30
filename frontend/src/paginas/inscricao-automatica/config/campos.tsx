import { type ReactNode, useId } from "react";
import { Campo, CLASSE_CAMPO } from "../ui/Campo";
import { useCfg } from "./contexto";
import { daTela, ler, paraTela, type TipoCampo } from "./rascunho";

interface PropsTexto {
  rotulo: string;
  caminho: string;
  tipo?: TipoCampo;
  min?: number;
  max?: number;
  passo?: number;
  sufixo?: string;
  ajuda?: string;
  placeholder?: string;
  inputType?: "url" | "text";
  largo?: boolean;
}

/** Campo de texto, número, segundos, % ou lista ligado a um caminho do rascunho. */
export function CfTexto({ rotulo, caminho, tipo = "txt", min, max, passo, sufixo, ajuda, placeholder, inputType, largo }: PropsTexto) {
  const { cfg, mudar } = useCfg();
  const id = useId();
  const numerico = tipo === "num" || tipo === "seg" || tipo === "pct";
  const props = {
    className: CLASSE_CAMPO,
    type: numerico ? "number" : (inputType ?? "text"),
    inputMode: numerico ? ("decimal" as const) : undefined,
    autoComplete: "off",
    spellCheck: false,
    min,
    max,
    step: passo ?? (numerico ? 1 : undefined),
    placeholder,
    value: paraTela(tipo, ler(cfg, caminho)),
    onChange: (e: React.ChangeEvent<HTMLInputElement>) => mudar(caminho, daTela(tipo, e.target.value)),
  };
  if (!sufixo) {
    return (
      <Campo rotulo={rotulo} ajuda={ajuda} largo={largo}>
        <input {...props} />
      </Campo>
    );
  }
  // com sufixo (unidade ao lado do campo) o rótulo se liga ao input por id, sem o Campo
  return (
    <div className={`flex flex-col gap-1 min-w-0 ${largo ? "sm:col-span-2" : ""}`}>
      <label htmlFor={id} className="text-[11px] font-semibold uppercase tracking-wide" style={{ color: "var(--text-secondary)" }}>
        {rotulo}
      </label>
      <div className="flex items-center gap-2">
        <input {...props} id={id} aria-describedby={ajuda ? `${id}-ajuda` : undefined} />
        <span className="text-xs whitespace-nowrap" style={{ color: "var(--text-muted)" }}>{sufixo}</span>
      </div>
      {ajuda && (
        <small id={`${id}-ajuda`} className="text-[11px]" style={{ color: "var(--text-muted)" }}>{ajuda}</small>
      )}
    </div>
  );
}

/** Caixa de marcar. */
export function CfCheck({ rotulo, caminho, ajuda }: { rotulo: string; caminho: string; ajuda?: string }) {
  const { cfg, mudar } = useCfg();
  const id = useId();
  return (
    <div className="flex flex-col gap-1 min-w-0">
      <label className="inline-flex items-start gap-2 text-sm cursor-pointer" style={{ color: "var(--text-primary)" }}>
        <input type="checkbox" className="mt-0.5" checked={!!ler(cfg, caminho)} aria-describedby={ajuda ? id : undefined} onChange={(e) => mudar(caminho, e.target.checked)} />
        <span>{rotulo}</span>
      </label>
      {ajuda && (
        <small id={id} className="text-[11px] pl-6" style={{ color: "var(--text-muted)" }}>{ajuda}</small>
      )}
    </div>
  );
}

export function CfEscolha({ rotulo, caminho, opcoes }: { rotulo: string; caminho: string; opcoes: [string, string][] }) {
  const { cfg, mudar } = useCfg();
  return (
    <Campo rotulo={rotulo}>
      <select className={CLASSE_CAMPO} value={String(ler(cfg, caminho) ?? "")} onChange={(e) => mudar(caminho, e.target.value)}>
        {opcoes.map(([v, t]) => (
          <option key={v} value={v}>{t}</option>
        ))}
      </select>
    </Campo>
  );
}

/** Etapa do CRM Bwipo por nome, agrupada por funil. Sem a lista do CRM Bwipo, volta ao campo de id. */
export function CfEtapa({ rotulo, caminho, ajuda, vazio = "— não move —" }: { rotulo: string; caminho: string; ajuda?: string; vazio?: string }) {
  const { cfg, mudar, fases } = useCfg();
  if (!fases.length) {
    return (
      <CfTexto
        rotulo={rotulo}
        caminho={caminho}
        placeholder="id da etapa no CRM Bwipo (vazio = não move)"
        ajuda={`${ajuda ? `${ajuda} ` : ""}Lista do CRM Bwipo indisponível agora.`}
      />
    );
  }
  const v = String(ler(cfg, caminho) ?? "");
  const funis = [...new Set(fases.map((f) => f.funil ?? ""))];
  return (
    <Campo rotulo={rotulo} ajuda={ajuda}>
      <select className={CLASSE_CAMPO} value={v} onChange={(e) => mudar(caminho, e.target.value)}>
        <option value="">{vazio}</option>
        {v && !fases.some((f) => f.id === v) && <option value={v}>{`Etapa não encontrada no CRM Bwipo (id ${v})`}</option>}
        {funis.map((fu) => {
          const itens = fases.filter((f) => (f.funil ?? "") === fu).map((f) => <option key={f.id} value={f.id}>{f.nome}</option>);
          return fu ? <optgroup key={fu} label={fu}>{itens}</optgroup> : itens;
        })}
      </select>
    </Campo>
  );
}

/** Automações do CRM Bwipo por nome, marcáveis. Sem a lista do CRM Bwipo, volta ao campo de ids. */
export function CfAutomacoes({ rotulo, caminho, ajuda }: { rotulo: string; caminho: string; ajuda: string }) {
  const { cfg, mudar, automacoes } = useCfg();
  if (!automacoes) {
    return <CfTexto rotulo={rotulo} caminho={caminho} tipo="lista" placeholder="ids separados por vírgula" ajuda={`${ajuda} Lista do CRM Bwipo indisponível agora.`} />;
  }
  const marcadas = (ler(cfg, caminho) as string[] | undefined) ?? [];
  const perdidas = marcadas.filter((id) => !automacoes.some((a) => a.id === id));
  const alternar = (id: string, on: boolean) => mudar(caminho, on ? [...new Set([...marcadas, id])] : marcadas.filter((x) => x !== id));
  const item = (id: string, nome: string, extra?: string): ReactNode => (
    <label key={id} className="inline-flex items-center gap-2 text-sm cursor-pointer" style={{ color: "var(--text-primary)" }}>
      <input type="checkbox" checked={marcadas.includes(id)} onChange={(e) => alternar(id, e.target.checked)} />
      <span>
        {nome}
        {extra && <span className="ml-1 text-xs" style={{ color: "var(--text-muted)" }}>{extra}</span>}
      </span>
    </label>
  );
  return (
    <fieldset className="flex flex-col gap-1 min-w-0 border-0 p-0 m-0 sm:col-span-2">
      <legend className="text-[11px] font-semibold uppercase tracking-wide p-0 mb-1" style={{ color: "var(--text-secondary)" }}>{rotulo}</legend>
      <div className="flex flex-col gap-1.5 max-h-56 overflow-y-auto rounded-[10px] p-2.5" style={{ border: "1px solid var(--border)" }}>
        {perdidas.map((id) => item(id, `Não encontrada no CRM Bwipo (id ${id})`))}
        {automacoes.map((a) => item(a.id, a.nome, a.ativa ? "· ligada" : "· desligada"))}
        {!perdidas.length && !automacoes.length && <span className="text-xs" style={{ color: "var(--text-muted)" }}>Nenhuma automação no CRM Bwipo.</span>}
      </div>
      <small className="text-[11px]" style={{ color: "var(--text-muted)" }}>{ajuda}</small>
    </fieldset>
  );
}

/** Bloco com título e descrição; os campos entram numa grade de duas colunas. */
export function Bloco({ titulo, descricao, selos, children }: { titulo: string; descricao?: string; selos?: ReactNode; children: ReactNode }) {
  return (
    <section className="cartao p-5 flex flex-col gap-3" aria-label={titulo}>
      <div className="flex items-start justify-between gap-2 flex-wrap">
        <h3 className="text-base font-bold m-0" style={{ color: "var(--text-primary)" }}>{titulo}</h3>
        {selos && <div className="flex items-center gap-1.5 flex-wrap">{selos}</div>}
      </div>
      {descricao && <p className="text-[13px] m-0" style={{ color: "var(--text-secondary)" }}>{descricao}</p>}
      {children}
    </section>
  );
}

export function Grade({ children }: { children: ReactNode }) {
  return <div className="grid gap-3 sm:grid-cols-2">{children}</div>;
}

export function SubTitulo({ children }: { children: ReactNode }) {
  return <h4 className="text-sm font-bold m-0 mt-1" style={{ color: "var(--text-primary)" }}>{children}</h4>;
}
