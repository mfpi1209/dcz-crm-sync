import { useState } from "react";
import { SEM_PERMISSAO } from "../api";
import { useMe } from "../me";

/**
 * Atualizar sessão SIAA (página `siaa_sessao`, só admin; o servidor também exige). Mesmas rotas e mesmos campos da
 * tela antiga (templates/partials/_siaa_sessao.html): `POST /siaa-sessao/testar` e `POST /siaa-sessao/salvar` com
 * `{module, cookie}`. Ao abrir não chama nada. O texto colado (cURL ou cookie) só vai no corpo do POST: não é
 * guardado fora do campo, não vai para log, URL, toast nem storage. Nos cURL (inscrições) o campo é limpo ao salvar.
 */
type Modulo = "academico" | "financeiro" | "inscricoes";
type Status = "idle" | "loading" | "alive" | "dead" | "saved" | "error";
type Tipo = "info" | "success" | "error" | "warn";
interface Cartao {
  status: Status;
  rotulo: string;
  msg: string;
  tipo: Tipo;
}
type Dados = Record<string, unknown>;

const MODULOS: { id: Modulo; titulo: string; placeholder: string; dica?: boolean }[] = [
  { id: "academico", titulo: "Acadêmico", placeholder: "Cole aqui o Copy as cURL (bash) da tela Acadêmico do SIAA..." },
  { id: "financeiro", titulo: "Financeiro (Tesouraria)", placeholder: "Cole aqui o Copy as cURL (bash) da tela Tesouraria do SIAA..." },
  { id: "inscricoes", titulo: "Consulta de inscrições", placeholder: "Cole aqui o Copy as cURL (bash) da Consulta de inscrições do SIAA...", dica: true },
];
const CURL: Modulo[] = ["inscricoes"];
const INICIAL: Cartao = { status: "idle", rotulo: "—", msg: "", tipo: "info" };

const COR: Record<Status, string> = {
  idle: "var(--text-muted)",
  loading: "var(--primary)",
  alive: "var(--positivo)",
  dead: "var(--negativo)",
  saved: "var(--positivo)",
  error: "var(--negativo)",
};
const COR_MSG: Record<Tipo, string> = { info: "var(--text-secondary)", success: "var(--positivo)", error: "var(--negativo)", warn: "var(--aviso)" };

const txt = (v: unknown) => (v == null ? "" : String(v));

export function textoDoTeste(d: Dados): [Status, string, Tipo, string] {
  if (d.alive === true) {
    return ["alive", "VIVO", "success", `Sessão válida: a página abriu e o ping JSF respondeu${d.formulario ? ` (formulário ${txt(d.formulario)}).` : "."}`];
  }
  if (d.classe === "sessao_expirada") return ["dead", "EXPIRADA", "error", "Sessão expirada. Faça login no SIAA e copie um cURL novo."];
  if (d.classe === "indisponivel_siaa") return ["error", "SIAA FORA", "warn", `O SIAA não respondeu (${txt(d.motivo) || "sem resposta"}). Tente de novo em instantes.`];
  if (d.etapa === "formulario") {
    const ids = (Array.isArray(d.formularios_encontrados) ? d.formularios_encontrados : []).join(", ");
    return ["error", "INCONCLUSIVO", "warn", `A página abriu, mas o formulário da consulta não foi identificado (${txt(d.motivo) || "—"})${ids ? `. Formulários na página: ${ids}.` : "."}`];
  }
  return ["error", "INCONCLUSIVO", "warn", `Resultado inconclusivo (${txt(d.classe) || "—"}, ${txt(d.motivo) || "—"}).`];
}

async function chamar(endpoint: "testar" | "salvar", modulo: Modulo, cookie: string): Promise<{ status: number; data: Dados }> {
  const r = await fetch(`/siaa-sessao/${endpoint}`, {
    method: "POST",
    credentials: "same-origin",
    headers: { "Content-Type": "application/json", Accept: "application/json" },
    body: JSON.stringify({ module: modulo, cookie }),
  });
  const data = (await r.json().catch(() => ({ ok: false, error: "resposta invalida" }))) as Dados;
  return { status: r.status, data };
}

export function SiaaSessao() {
  const me = useMe();
  const admin = !!me.data?.nav.is_admin;
  const [campos, setCampos] = useState<Record<Modulo, string>>({ academico: "", financeiro: "", inscricoes: "" });
  const [cartoes, setCartoes] = useState<Record<Modulo, Cartao>>({ academico: INICIAL, financeiro: INICIAL, inscricoes: INICIAL });

  if (me.data && !admin) {
    return (
      <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
        {SEM_PERMISSAO}
      </p>
    );
  }

  const marcar = (m: Modulo, c: Cartao) => setCartoes((a) => ({ ...a, [m]: c }));

  async function testar(m: Modulo) {
    const cookie = campos[m].trim();
    if (!cookie) return marcar(m, { ...cartoes[m], msg: "Cole o cURL antes de testar.", tipo: "error" });
    marcar(m, { status: "loading", rotulo: "Testando...", msg: "Enviando teste ao servidor de sessão...", tipo: "info" });
    try {
      const { status, data } = await chamar("testar", m, cookie);
      if (status >= 400 || data.ok === false) return marcar(m, { status: "error", rotulo: "ERRO", msg: txt(data.error) || `HTTP ${status}`, tipo: "error" });
      if (CURL.includes(m)) {
        const [s, rot, tipo, msg] = textoDoTeste(data);
        return marcar(m, { status: s, rotulo: rot, msg, tipo });
      }
      const viva = data.alive === true || data.alive === "true" || data.status === 200;
      if (viva) marcar(m, { status: "alive", rotulo: "VIVO", msg: `Sessão respondeu com sucesso (HTTP ${txt(data.status) || 200}).`, tipo: "success" });
      else marcar(m, { status: "dead", rotulo: "MORTO", msg: `Sessão morta (HTTP ${txt(data.status) || "302"}). Cole um cURL novo.`, tipo: "error" });
    } catch {
      marcar(m, { status: "error", rotulo: "ERRO", msg: "Falha de rede.", tipo: "error" });
    }
  }

  async function salvar(m: Modulo) {
    const cookie = campos[m].trim();
    if (!cookie) return marcar(m, { ...cartoes[m], msg: "Cole o cURL antes de salvar.", tipo: "error" });
    marcar(m, { status: "loading", rotulo: "Salvando...", msg: "Gravando cookies no servidor de sessão...", tipo: "info" });
    try {
      const { status, data } = await chamar("salvar", m, cookie);
      if (status >= 400 || data.ok === false) return marcar(m, { status: "error", rotulo: "ERRO", msg: txt(data.error) || `HTTP ${status}`, tipo: "error" });
      if (CURL.includes(m)) {
        // Gravado: o campo é limpo (o cURL tem dados da busca e cookies).
        setCampos((a) => ({ ...a, [m]: "" }));
        const pub = (data.publicacao ?? {}) as Dados;
        const sonda = (data.sonda ?? {}) as Dados;
        if (pub.sonda_validou) {
          return marcar(m, { status: "saved", rotulo: "SALVO", msg: `Sessão salva e confirmada pelo SIAA (vínculo: ${txt(pub.vinculo) || "—"}).`, tipo: "success" });
        }
        return marcar(m, {
          status: "error",
          rotulo: "SALVO SEM CONFIRMAR",
          msg: `Sessão salva, mas a confirmação não passou (${txt(sonda.classe) || "sem sonda"}${sonda.motivo ? `, ${txt(sonda.motivo)}` : ""}). Veja o estado em Conexão SIAA; se expirou, cole um cURL novo.`,
          tipo: "warn",
        });
      }
      const len = typeof data.length === "number" ? data.length : null;
      marcar(m, { status: "saved", rotulo: "SALVO", msg: `Salvo com sucesso${len ? ` (${len} chars).` : "."}`, tipo: "success" });
    } catch {
      marcar(m, { status: "error", rotulo: "ERRO", msg: "Falha de rede.", tipo: "error" });
    }
  }

  const comTexto = MODULOS.filter((m) => campos[m.id].trim());

  return (
    <div className="max-w-6xl flex flex-col gap-4">
      <div className="cartao p-4 text-sm leading-relaxed">
        <strong>Como capturar:</strong> No SIAA, em cada tela (Acadêmico e Tesouraria): F12 → aba <strong>Network</strong> → botão direito numa requisição para{" "}
        <code>siaa.cruzeirodosul.edu.br</code> → <strong>Copy</strong> → <strong>Copy as cURL (bash)</strong> → cole na caixa correspondente abaixo.
      </div>
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-4">
        {MODULOS.map((m) => {
          const c = cartoes[m.id];
          return (
            <section key={m.id} className="cartao p-5 flex flex-col gap-3" aria-label={m.titulo}>
              <div className="flex items-center justify-between gap-2">
                <h3 className="text-base">{m.titulo}</h3>
                <span className="text-[10px] font-bold px-2 py-0.5 rounded-full uppercase whitespace-nowrap" style={{ color: COR[c.status], border: `1px solid ${COR[c.status]}` }} data-teste="status">
                  {c.rotulo}
                </span>
              </div>
              {m.dica && (
                <p className="text-xs leading-relaxed" style={{ color: "var(--text-muted)" }}>
                  Na tela Consulta de inscrições do SIAA, copie qualquer requisição para <code>wsvcon01.jsf</code> como <strong>Copy as cURL (bash)</strong>. Só os cookies da sessão são usados: a busca do cURL
                  (CPF e demais campos) é descartada e nunca é repetida nem gravada. Esta sessão não é renovada automaticamente; quando expirar, cole um cURL novo.
                </p>
              )}
              <textarea
                className="controle w-full font-mono text-xs"
                style={{ minHeight: 140 }}
                aria-label={`cURL ${m.titulo}`}
                autoComplete="off"
                spellCheck={false}
                placeholder={m.placeholder}
                value={campos[m.id]}
                onChange={(e) => setCampos((a) => ({ ...a, [m.id]: e.target.value }))}
              />
              <div className="flex gap-2">
                <button type="button" className="controle" onClick={() => void testar(m.id)} aria-label={`Testar ${m.titulo}`}>Testar</button>
                <button type="button" className="controle controle-primario" onClick={() => void salvar(m.id)} aria-label={`Salvar ${m.titulo}`}>Salvar</button>
              </div>
              <p role="status" className="text-sm min-h-[1.25rem]" style={{ color: COR_MSG[c.tipo] }}>{c.msg}</p>
            </section>
          );
        })}
      </div>
      <div className="flex gap-2">
        <button type="button" className="controle" onClick={() => void Promise.all(comTexto.map((m) => testar(m.id)))}>Testar todos</button>
        <button type="button" className="controle controle-primario" onClick={() => void Promise.all(comTexto.map((m) => salvar(m.id)))}>Salvar todos</button>
      </div>
    </div>
  );
}
