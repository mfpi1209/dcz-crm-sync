import { useQuery, useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useEffect, useState } from "react";
import { chamarBruto, erroDe } from "../bruto";
import { RAIZ } from "../chaves";
import { Selo } from "../Selo";
import { Alerta, type TomAlerta } from "../ui/Alerta";
import { Campo, CLASSE_CAMPO } from "../ui/Campo";
import { ConfirmarAcao } from "../ui/ConfirmarAcao";
import { useAdmin } from "../ui/papel";

const RAIZ_CAD = [RAIZ, "cadastros"] as const;
const dataHora = (iso?: string | null) => (iso ? new Date(iso).toLocaleString("pt-BR") : "—");
type Msg = { tom: TomAlerta; texto: string } | null;
type Pedido = { titulo: string; texto: string; acao: string; perigo?: boolean; executar: () => Promise<string | void> } | null;

function Cartao({ titulo, descricao, children }: { titulo: string; descricao?: string; children: React.ReactNode }) {
  return (
    <section className="cartao p-5 flex flex-col gap-3 min-w-0" aria-label={titulo}>
      <h3 className="text-base font-bold m-0" style={{ color: "var(--text-primary)" }}>{titulo}</h3>
      {descricao && <p className="text-[13px] m-0" style={{ color: "var(--text-secondary)" }}>{descricao}</p>}
      {children}
    </section>
  );
}

function Botao({ icone, children, ...p }: { icone?: string } & React.ButtonHTMLAttributes<HTMLButtonElement>) {
  return (
    <button type="button" {...p} className={`controle ${p.className ?? ""}`}>
      {icone && <span className="material-symbols-outlined" aria-hidden>{icone}</span>}
      {children}
    </button>
  );
}

// --- Campanha ---------------------------------------------------------------------------------

interface Campanha { ok: boolean; cupom?: string; obrigatorio?: boolean; descricao?: string; origem?: string; atualizadoEm?: string; atualizadoPor?: string }

function CartaoCampanha({ admin, pedir }: { admin: boolean; pedir: (p: Pedido) => void }) {
  const cliente = useQueryClient();
  const q = useQuery({ queryKey: [...RAIZ_CAD, "campanha"], queryFn: () => chamarBruto<Campanha>("campanha") });
  const c = q.data;
  const [cupom, setCupom] = useState("");
  const [obrigatorio, setObrigatorio] = useState(true);
  const [msg, setMsg] = useState<Msg>(null);
  useEffect(() => {
    if (!c?.ok) return;
    setCupom(c.cupom ?? "");
    setObrigatorio(!!c.obrigatorio || !c.cupom);
  }, [c]);

  async function validar(): Promise<boolean> {
    const v = cupom.trim();
    if (!v) {
      setMsg({ tom: "erro", texto: "Informe um cupom." });
      return false;
    }
    setMsg({ tom: "info", texto: "Validando na loja…" });
    const r = await chamarBruto<{ valido?: boolean; resumo?: string; conferidoEm?: { curso?: string; polo?: string } }>("cupom/validar", { method: "POST", corpo: { cupom: v } });
    if (r.valido) setMsg({ tom: "ok", texto: `Cupom válido — ${r.resumo ?? ""} (conferido em ${r.conferidoEm?.curso ?? "?"} · ${r.conferidoEm?.polo ?? "?"})` });
    else setMsg({ tom: "erro", texto: `Cupom recusado: ${r.erro ?? "sem resposta"}` });
    return !!r.valido;
  }

  function pedirSalvar(ev: FormEvent) {
    ev.preventDefault();
    const v = cupom.trim();
    pedir({
      titulo: "Salvar a campanha?",
      texto: v ? `O cupom ${v}${obrigatorio ? " passa a ser obrigatório" : ""} vale para a inscrição avulsa, o lote e o Playwright.` : "A campanha fica sem cupom.",
      acao: "Salvar",
      async executar() {
        if (v && !(await validar())) return "O cupom não passou na validação da loja.";
        const r = await chamarBruto<Campanha>("campanha", { method: "PUT", corpo: { cupom: v, obrigatorio, descricao: c?.cupom === v ? c.descricao : "" } });
        if (!r.ok) return erroDe(r);
        await cliente.invalidateQueries({ queryKey: [...RAIZ_CAD, "campanha"] });
        setMsg({ tom: "ok", texto: v ? `Campanha salva: ${v}${r.obrigatorio ? " (obrigatório)" : ""}. Vale para a inscrição avulsa, o lote e o Playwright.` : "Campanha salva sem cupom." });
      },
    });
  }

  return (
    <Cartao titulo="Campanha vigente">
      {q.isError && <Alerta tom="erro">Não consegui consultar a campanha ({q.error.message}).</Alerta>}
      {c && !c.ok && <Alerta tom="erro">{erroDe(c)}</Alerta>}
      {c?.ok && (
        <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
          {c.descricao ? `${c.descricao} · ` : ""}fonte: {c.origem ?? "—"} · atualizado {dataHora(c.atualizadoEm)}
          {c.atualizadoPor ? ` por ${c.atualizadoPor}` : ""}
        </p>
      )}
      <form noValidate className="flex flex-col gap-3" onSubmit={pedirSalvar} aria-label="Formulário da campanha">
        <Campo rotulo="Cupom da campanha">
          <input className={`${CLASSE_CAMPO} font-mono`} autoComplete="off" spellCheck={false} maxLength={40} placeholder="Ex.: ESQUENTABLACK" value={cupom} disabled={!admin} onChange={(e) => setCupom(e.target.value)} />
        </Campo>
        <label className="inline-flex items-center gap-2 text-sm">
          <input type="checkbox" checked={obrigatorio} disabled={!admin} onChange={(e) => setObrigatorio(e.target.checked)} />
          Obrigatório em toda inscrição
        </label>
        <div className="flex gap-2 flex-wrap">
          <Botao icone="check" onClick={() => void validar()}>Validar na loja</Botao>
          {admin && (
            <button type="submit" className="controle controle-primario">
              <span className="material-symbols-outlined" aria-hidden>save</span>
              Salvar campanha
            </button>
          )}
        </div>
      </form>
      {msg && <Alerta tom={msg.tom}>{msg.texto}</Alerta>}
    </Cartao>
  );
}

// --- Atendente --------------------------------------------------------------------------------

interface Atendente { email: string; senha: string; principal?: boolean }

function CartaoAtendente({ admin, pedir }: { admin: boolean; pedir: (p: Pedido) => void }) {
  const cliente = useQueryClient();
  const q = useQuery({ queryKey: [...RAIZ_CAD, "atendente"], queryFn: () => chamarBruto<{ atendentes?: Atendente[] }>("atendente") });
  const lista = q.data?.atendentes ?? [];
  const [email, setEmail] = useState("");
  const [senha, setSenha] = useState("");
  const [msg, setMsg] = useState<Msg>(null);
  const [testando, setTestando] = useState(false);

  function pedirSalvar(ev: FormEvent) {
    ev.preventDefault();
    pedir({
      titulo: "Salvar o atendente?",
      texto: `${email || "(sem e-mail)"} passa a ser o atendente principal: as inscrições usam o login dele. A senha fica só no servidor e nunca volta para a tela.`,
      acao: "Salvar",
      async executar() {
        const corpo = { email, senha };
        setSenha(""); // a senha não fica no estado depois do envio
        const r = await chamarBruto<{ atendentes?: Atendente[] }>("atendente", { method: "PUT", corpo });
        if (!r.ok) return erroDe(r);
        setEmail("");
        await cliente.invalidateQueries({ queryKey: [...RAIZ_CAD, "atendente"] });
        setMsg({ tom: "ok", texto: 'Atendente salvo como principal. Use "Testar login" para conferir.' });
      },
    });
  }

  function remover(i: number, mascarado: string) {
    pedir({
      titulo: "Remover atendente?",
      texto: `Remover o atendente ${mascarado}? As inscrições usam o atendente principal.`,
      acao: "Remover",
      perigo: true,
      async executar() {
        const r = await chamarBruto("atendente", { method: "DELETE", corpo: { indice: i } });
        if (!r.ok) return erroDe(r);
        await cliente.invalidateQueries({ queryKey: [...RAIZ_CAD, "atendente"] });
        setMsg({ tom: "ok", texto: "Atendente removido." });
      },
    });
  }

  async function testar() {
    setTestando(true);
    setMsg({ tom: "info", texto: "Fazendo login com o robô (pode levar até 1 min)…" });
    try {
      const r = await chamarBruto<{ expiraEm?: string; detalhe?: string[] }>("atendente/testar", { method: "POST" });
      if (r.ok) setMsg({ tom: "ok", texto: `Login OK — sessão de atendente válida até ${r.expiraEm ? dataHora(r.expiraEm) : "?"}.` });
      else setMsg({ tom: "erro", texto: `Login falhou: ${erroDe(r)}${r.detalhe?.length ? ` — ${r.detalhe.join(" · ")}` : ""}` });
    } finally {
      setTestando(false);
    }
  }

  return (
    <Cartao titulo="Atendente (login de polo)" descricao="Gravado só no servidor do serviço de inscrição. A senha nunca volta para a tela.">
      {q.isError && <Alerta tom="erro">Não consegui consultar os atendentes ({q.error.message}).</Alerta>}
      <ul className="list-none p-0 m-0 flex flex-col gap-1.5" aria-label="Atendentes cadastrados">
        {lista.map((a, i) => (
          <li key={`${a.email}-${i}`} className="flex items-center gap-2 flex-wrap text-sm">
            <span style={{ color: "var(--text-primary)" }}>{a.email}</span>
            <span className="font-mono text-xs" style={{ color: "var(--text-muted)" }}>{a.senha}</span>
            {a.principal && <Selo tom="ativo">Principal</Selo>}
            {admin && <Botao className="ml-auto" onClick={() => remover(i, a.email)} aria-label={`Remover ${a.email}`}>Remover</Botao>}
          </li>
        ))}
        {q.data && !lista.length && <li className="text-xs" style={{ color: "var(--text-muted)" }}>Nenhum atendente cadastrado.</li>}
      </ul>
      {admin ? (
        <form noValidate autoComplete="off" className="flex flex-col gap-3" onSubmit={pedirSalvar} aria-label="Formulário do atendente">
          <Campo rotulo="E-mail do atendente">
            <input className={CLASSE_CAMPO} type="email" autoComplete="off" spellCheck={false} placeholder="nome.sobrenome50@polo.cruzeirodosul.edu.br" value={email} onChange={(e) => setEmail(e.target.value)} />
          </Campo>
          <Campo rotulo="Senha">
            <input className={CLASSE_CAMPO} type="password" autoComplete="new-password" placeholder="••••••••" value={senha} onChange={(e) => setSenha(e.target.value)} />
          </Campo>
          <div className="flex gap-2 flex-wrap">
            <button type="submit" className="controle controle-primario">
              <span className="material-symbols-outlined" aria-hidden>save</span>
              Salvar atendente
            </button>
            <Botao icone="key" disabled={testando} aria-busy={testando} onClick={() => void testar()}>Testar login</Botao>
          </div>
        </form>
      ) : (
        <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>Cadastrar, remover e testar o login é de quem administra.</p>
      )}
      {msg && <Alerta tom={msg.tom}>{msg.texto}</Alerta>}
    </Cartao>
  );
}

// --- Polos ------------------------------------------------------------------------------------

interface PoloApi { poleId?: string | number; nome?: string; apelidos?: string[]; latitude?: string | number; longitude?: string | number; aceitaInscricao?: boolean; observacao?: string; nomeCatalogo?: string; endereco?: string }
interface Catalogo { id: string | number; nome: string; cidade?: string }
interface LinhaPolo { uid: number; poleId: string; nome: string; apelidos: string; latitude: string; longitude: string; aceita: boolean; observacao: string; nomeCatalogo: string; endereco: string }
interface RespostaPolos { polos?: PoloApi[]; catalogo?: Catalogo[]; google?: string; atualizadoEm?: string; atualizadoPor?: string }

let seq = 0;
const s = (v: unknown) => (v == null ? "" : String(v));
const linhaDe = (p: PoloApi): LinhaPolo => ({
  uid: ++seq, poleId: s(p.poleId), nome: s(p.nome), apelidos: (p.apelidos ?? []).join(", "), latitude: s(p.latitude), longitude: s(p.longitude),
  aceita: p.aceitaInscricao !== false, observacao: s(p.observacao), nomeCatalogo: s(p.nomeCatalogo), endereco: s(p.endereco),
});

function CartaoPolos({ admin, pedir }: { admin: boolean; pedir: (p: Pedido) => void }) {
  const cliente = useQueryClient();
  const q = useQuery({ queryKey: [...RAIZ_CAD, "polos"], queryFn: () => chamarBruto<RespostaPolos>("polos") });
  const [linhas, setLinhas] = useState<LinhaPolo[]>([]);
  const [novo, setNovo] = useState("");
  const [cep, setCep] = useState("");
  const [resultado, setResultado] = useState("");
  const [msg, setMsg] = useState<Msg>(null);
  const [chaveGoogle, setChaveGoogle] = useState("");
  const catalogo = q.data?.catalogo ?? [];

  useEffect(() => {
    if (q.data?.ok) setLinhas((q.data.polos ?? []).map(linhaDe));
  }, [q.data]);

  const mudar = (uid: number, parte: Partial<LinhaPolo>) => setLinhas((ls) => ls.map((l) => (l.uid === uid ? { ...l, ...parte } : l)));

  function adicionar() {
    const c = catalogo.find((x) => String(x.id) === novo);
    setLinhas((ls) => [...ls, linhaDe(c ? { poleId: String(c.id), nome: c.nome, nomeCatalogo: c.nome, apelidos: [], aceitaInscricao: true } : { aceitaInscricao: true })]);
    setMsg({ tom: "info", texto: "Preencha a latitude e a longitude do novo polo (ex.: pelo Google Maps) e clique em Salvar polos." });
  }

  function pedirSalvar() {
    pedir({
      titulo: "Salvar os polos?",
      texto: `${linhas.length} polos, ${linhas.filter((l) => !l.aceita).length} sem cota. Vale já para as próximas inscrições.`,
      acao: "Salvar polos",
      async executar() {
        const corpo = {
          polos: linhas.map((l) => ({
            poleId: l.poleId.trim(), nome: l.nome, apelidos: l.apelidos, latitude: l.latitude.trim().replace(",", "."), longitude: l.longitude.trim().replace(",", "."),
            aceitaInscricao: l.aceita, observacao: l.observacao, nomeCatalogo: l.nomeCatalogo, endereco: l.endereco,
          })),
        };
        const r = await chamarBruto<{ polos?: unknown[] }>("polos", { method: "PUT", corpo });
        if (!r.ok) return erroDe(r);
        await cliente.invalidateQueries({ queryKey: [...RAIZ_CAD, "polos"] });
        setMsg({ tom: "ok", texto: `Salvo: ${(r.polos ?? []).length} polos. Já vale para as próximas inscrições.` });
      },
    });
  }

  async function testarCep() {
    setResultado("Calculando…");
    const r = await chamarBruto<{ poleId?: string; nome?: string; km?: number; fonte?: string; ranking?: { poleId: string; nome: string; km: number; aceitaInscricao?: boolean }[] }>("polos/testar", { method: "POST", corpo: { cep: cep.replace(/\D/g, "") } });
    if (!r.ok) return setResultado(erroDe(r));
    const outros = (r.ranking ?? []).filter((y) => y.poleId !== r.poleId).slice(0, 3).map((y) => `${y.nome} ${y.km} km${y.aceitaInscricao ? "" : " (sem cota)"}`);
    setResultado(`→ ${r.nome} (${r.poleId}), ${r.km} km em linha reta · localização pelo ${r.fonte === "google" ? "Google" : "CEP da VTEX"}${outros.length ? ` · depois: ${outros.join(", ")}` : ""}`);
  }

  function pedirGoogle(ev: FormEvent) {
    ev.preventDefault();
    pedir({
      titulo: chaveGoogle.trim() ? "Salvar a chave do Google?" : "Remover a chave do Google?",
      texto: chaveGoogle.trim() ? "O CEP passa a ser localizado pelo Google. A chave fica só no servidor e volta mascarada." : "Sem a chave, a localização do CEP volta a usar a VTEX.",
      acao: chaveGoogle.trim() ? "Salvar chave" : "Remover chave",
      async executar() {
        const chave = chaveGoogle.trim();
        setChaveGoogle(""); // apagada já: não fica no estado depois do envio
        const r = await chamarBruto<{ google?: string }>("polos/google", { method: "PUT", corpo: { chave } });
        if (!r.ok) return erroDe(r);
        await cliente.invalidateQueries({ queryKey: [...RAIZ_CAD, "polos"] });
        setMsg({ tom: "ok", texto: r.google ? "Chave do Google salva: o CEP passa a ser localizado pelo Google." : "Chave removida: volta a usar a VTEX." });
      },
    });
  }

  const dis = !admin;
  const cel = "w-full min-w-[6rem] controle font-normal";
  return (
    <Cartao
      titulo="Polos de inscrição"
      descricao={'Polos que entram no polo mais próximo (pelo CEP) e nomes que o CRM usa. Desmarque "Aceita" para tirar um polo sem cota: ele sai do cálculo e a inscrição nele é recusada. Vale na hora, sem mexer no código.'}
    >
      {q.isError && <Alerta tom="erro">Não consegui consultar os polos ({q.error.message}).</Alerta>}
      {q.data && !q.data.ok && <Alerta tom="erro">{erroDe(q.data)}</Alerta>}
      <div className="flex items-end gap-2 flex-wrap">
        <div className="w-44">
          <Campo rotulo="Testar CEP">
            <input className={CLASSE_CAMPO} inputMode="numeric" placeholder="00000-000" value={cep} onChange={(e) => setCep(e.target.value)} onKeyDown={(e) => { if (e.key === "Enter") { e.preventDefault(); void testarCep(); } }} />
          </Campo>
        </div>
        <Botao icone="near_me" onClick={() => void testarCep()}>Polo mais próximo</Botao>
      </div>
      {resultado && <p role="status" className="text-xs m-0" style={{ color: "var(--text-muted)" }}>{resultado}</p>}

      <div className="overflow-x-auto">
        <table className="w-full text-sm" aria-label="Polos">
          <thead>
            <tr className="text-left text-[11px] uppercase" style={{ color: "var(--text-secondary)" }}>
              {["Código", "Nome", "Nomes no CRM (separe por vírgula)", "Latitude", "Longitude", "Aceita", "Observação"].map((t) => <th key={t} className="py-1 pr-2">{t}</th>)}
              <th><span className="sr-only">Ações</span></th>
            </tr>
          </thead>
          <tbody>
            {linhas.map((l) => (
              <tr key={l.uid} style={l.aceita ? undefined : { opacity: 0.7 }}>
                <td className="pr-2 py-1"><input className={cel} inputMode="numeric" aria-label="Código do polo" value={l.poleId} disabled={dis} onChange={(e) => mudar(l.uid, { poleId: e.target.value })} /></td>
                <td className="pr-2 py-1"><input className={cel} aria-label="Nome do polo" value={l.nome} disabled={dis} onChange={(e) => mudar(l.uid, { nome: e.target.value })} /></td>
                <td className="pr-2 py-1"><input className={cel} aria-label="Nomes no CRM" value={l.apelidos} disabled={dis} onChange={(e) => mudar(l.uid, { apelidos: e.target.value })} /></td>
                <td className="pr-2 py-1"><input className={cel} inputMode="decimal" placeholder="-23.5" aria-label="Latitude" value={l.latitude} disabled={dis} onChange={(e) => mudar(l.uid, { latitude: e.target.value })} /></td>
                <td className="pr-2 py-1"><input className={cel} inputMode="decimal" placeholder="-46.6" aria-label="Longitude" value={l.longitude} disabled={dis} onChange={(e) => mudar(l.uid, { longitude: e.target.value })} /></td>
                <td className="pr-2 py-1 text-center"><input type="checkbox" aria-label="Aceita inscrição" checked={l.aceita} disabled={dis} onChange={(e) => mudar(l.uid, { aceita: e.target.checked })} /></td>
                <td className="pr-2 py-1"><input className={cel} aria-label="Observação" value={l.observacao} disabled={dis} onChange={(e) => mudar(l.uid, { observacao: e.target.value })} /></td>
                <td className="py-1">
                  {admin && (
                    <Botao aria-label={`Remover polo ${l.poleId || l.nome}`} onClick={() => { setLinhas((ls) => ls.filter((x) => x.uid !== l.uid)); setMsg({ tom: "info", texto: "Polo tirado da lista. Clique em Salvar polos para gravar." }); }}>×</Botao>
                  )}
                </td>
              </tr>
            ))}
            {q.data?.ok && !linhas.length && <tr><td colSpan={8} className="py-2 text-xs" style={{ color: "var(--text-muted)" }}>Nenhum polo cadastrado.</td></tr>}
          </tbody>
        </table>
      </div>
      {q.data?.ok && (
        <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
          {linhas.length} polos · {linhas.filter((l) => !l.aceita).length} sem cota · alterado em {dataHora(q.data.atualizadoEm)} ({q.data.atualizadoPor ?? "—"})
        </p>
      )}
      {admin && (
        <div className="flex items-center gap-2 flex-wrap">
          <select className={`${CLASSE_CAMPO} !w-auto max-w-full`} aria-label="Polo do catálogo para adicionar" value={novo} onChange={(e) => setNovo(e.target.value)}>
            <option value="">Polo do catálogo…</option>
            {catalogo.map((c) => <option key={c.id} value={String(c.id)}>{`${c.nome} — ${c.cidade ?? ""} (${c.id})`}</option>)}
          </select>
          <Botao onClick={adicionar}>+ Adicionar polo</Botao>
          <button type="button" className="controle controle-primario" onClick={pedirSalvar}>
            <span className="material-symbols-outlined" aria-hidden>save</span>
            Salvar polos
          </button>
        </div>
      )}
      {msg && <Alerta tom={msg.tom}>{msg.texto}</Alerta>}

      <details className="mt-1">
        <summary className="text-sm font-semibold cursor-pointer" style={{ color: "var(--text-primary)" }}>Localização do CEP: Google ou VTEX</summary>
        <p className="text-[13px] mt-2" style={{ color: "var(--text-secondary)" }}>
          Com a chave do Google Maps (Geocoding API) a localização do CEP é mais precisa. Sem ela, usa a localização que a VTEX devolve para o CEP. A distância é em linha reta.
        </p>
        <p className="text-xs" style={{ color: "var(--text-muted)" }}>
          Agora: <span className="font-mono">{q.data?.google ? `chave ${q.data.google} (Google)` : "sem chave (usa a VTEX)"}</span>
        </p>
        {admin && (
          <form noValidate autoComplete="off" className="flex items-end gap-2 flex-wrap mt-2" onSubmit={pedirGoogle} aria-label="Formulário da chave do Google">
            <div className="flex-1 min-w-[12rem]">
              <Campo rotulo="Chave do Google Maps">
                <input className={CLASSE_CAMPO} type="password" autoComplete="new-password" spellCheck={false} placeholder="AIza…" value={chaveGoogle} onChange={(e) => setChaveGoogle(e.target.value)} />
              </Campo>
            </div>
            <button type="submit" className="controle">
              <span className="material-symbols-outlined" aria-hidden>key</span>
              Salvar chave
            </button>
          </form>
        )}
      </details>
    </Cartao>
  );
}

/** Cadastros: campanha e cupom, atendente (login de polo) e polos. Ações de admin pedem confirmação; quem opera só consulta. */
export function Cadastros() {
  const admin = useAdmin();
  const [pedido, setPedido] = useState<Pedido>(null);
  return (
    <div className="flex flex-col gap-4">
      {!admin && <p role="status" className="text-xs m-0" style={{ color: "var(--text-muted)" }}>Você só consulta: cadastrar e alterar é de quem administra.</p>}
      <div className="grid gap-4 lg:grid-cols-2 items-start">
        <CartaoCampanha admin={admin} pedir={setPedido} />
        <CartaoAtendente admin={admin} pedir={setPedido} />
      </div>
      <CartaoPolos admin={admin} pedir={setPedido} />
      {pedido && <ConfirmarAcao titulo={pedido.titulo} texto={pedido.texto} acao={pedido.acao} perigo={pedido.perigo} onConfirmar={pedido.executar} onCancelar={() => setPedido(null)} />}
    </div>
  );
}
