import { useQuery, useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useCallback, useMemo, useRef, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { useMe } from "../../../me";
import { chamar } from "../api";
import { chamarBruto, erroDe } from "../bruto";
import { RAIZ } from "../chaves";
import { Alerta } from "../ui/Alerta";
import { Campo, CLASSE_CAMPO } from "../ui/Campo";
import { ConfirmarAcao as Confirmar } from "../ui/ConfirmarAcao";
import { Execucao, type ValidacaoFeita } from "./Execucao";
import { Historico } from "./Historico";
import { opcoesDeModo, SeletorModo } from "./SeletorModo";
import type { Campanha, Curso, Execucao as Job, Forma, ModoInscricao, Motor, Polo, StatusNova, Verificacao } from "./tipos";
import {
  mascaraCep,
  mascaraCpf,
  mascaraNascimento,
  soDigitos,
  validarCep,
  validarCpf,
  validarCupom,
  validarEmail,
  validarNascimento,
  validarNome,
  validarTelefone,
} from "./validacao";

const PAPEL_ADMIN = "inscricao_automatica_admin";
const ehPos = (f: Forma | null) => f?.departamento === "Pós-Graduação";
const cursosDaForma = (cursos: Curso[], f: Forma | null) =>
  cursos.filter((c) => (ehPos(f) ? c.nivel === "pos" : c.nivel !== "pos" && (!f || (c.formas ?? []).includes(f.formaIngresso ?? ""))));

const MOTORES: { valor: Motor; rotulo: string }[] = [
  { valor: "http", rotulo: "HTTP (padrão, ~2 min)" },
  { valor: "auto", rotulo: "Automático: HTTP e, em falha técnica, Playwright" },
  { valor: "playwright", rotulo: "Playwright pelas telas (contingência, ~6–10 min)" },
];

/** Chave do erro do servidor → chave do campo no formulário. */
const CAMPO_DO_ERRO: Record<string, string> = { skuId: "curso", poleId: "polo" };

type Erros = Record<string, string>;

interface Dados {
  forma: string;
  curso: string;
  polo: string;
  nome: string;
  email: string;
  telefone: string;
  cpf: string;
  nascimento: string;
  cep: string;
  motor: Motor;
  extras: Record<string, string>;
}
const VAZIO: Dados = { forma: "", curso: "", polo: "", nome: "", email: "", telefone: "", cpf: "", nascimento: "", cep: "", motor: "http", extras: {} };

export function NovaInscricao() {
  const me = useMe();
  const admin = !!me.data?.nav.paginas.includes(PAPEL_ADMIN);
  const cliente = useQueryClient();
  const [params] = useSearchParams();

  const status = useQuery({ queryKey: [RAIZ, "nova", "status"], queryFn: () => chamar<StatusNova>("status"), refetchInterval: 15_000 });
  const cursosQ = useQuery({ queryKey: [RAIZ, "nova", "cursos"], queryFn: () => chamar<{ cursos?: Curso[] }>("catalogo/cursos"), staleTime: 300_000 });
  const polosQ = useQuery({ queryKey: [RAIZ, "nova", "polos"], queryFn: () => chamar<{ polos?: Polo[] }>("catalogo/polos"), staleTime: 300_000 });
  const campanhaQ = useQuery({ queryKey: [RAIZ, "nova", "campanha"], queryFn: () => chamar<Campanha>("campanha"), staleTime: 60_000 });

  const s = status.data;
  const cursos = useMemo(() => cursosQ.data?.cursos ?? [], [cursosQ.data]);
  const polos = polosQ.data?.polos ?? [];
  const camp = campanhaQ.data ?? {};
  const formas = s?.formas ?? [];

  const [d, setD] = useState<Dados>(VAZIO);
  const [cupomEditado, setCupomEditado] = useState<string | null>(null);
  const [modoEscolhido, setModoEscolhido] = useState<ModoInscricao>("validar");
  const [erros, setErros] = useState<Erros>({});
  const [msg, setMsg] = useState<{ tom: "ok" | "erro" | "info"; texto: string } | null>(null);
  const [cupomMsg, setCupomMsg] = useState<{ tom: "ok" | "erro" | "info"; texto: string } | null>(null);
  const [enviando, setEnviando] = useState(false);
  const [confirmaReal, setConfirmaReal] = useState(false);
  const [jobId, setJobId] = useState<string | null>(params.get("job"));
  const [jobAtual, setJobAtual] = useState<string | null>(null); // execução desta tela ainda rodando
  const [validacao, setValidacao] = useState<ValidacaoFeita | null>(null);
  const formRef = useRef<HTMLFormElement>(null);

  const formaId = d.forma || formas[0]?.id || "";
  const forma = formas.find((f) => f.id === formaId) ?? null;
  const listaCursos = cursosDaForma(cursos, forma);
  const curso = listaCursos.find((c) => c.nome.toLowerCase() === d.curso.trim().toLowerCase()) ?? null;
  const aceitaCupom = forma ? forma.cupom : true;
  const cupom = aceitaCupom ? (cupomEditado ?? camp.cupom ?? "") : "";
  const camposExtras = (forma?.camposExtras ?? []).filter((c) => c.tipo !== "fixo");

  const opcoes = opcoesDeModo(s, admin);
  const modo = opcoes.find((o) => o.modo === modoEscolhido && !o.trava)?.modo ?? "validar";
  const travado = enviando || !!jobAtual;

  const motorIndisponivel = (m: Motor) => s?.motores?.[m] === false || (ehPos(forma) && m !== "http");
  const motor = motorIndisponivel(d.motor) ? "http" : d.motor;

  const campo = (k: keyof Dados) => (v: string) => setD((x) => ({ ...x, [k]: v }));
  const limpar = (k: string) => setErros((e) => (e[k] ? { ...e, [k]: "" } : e));

  function mudarForma(id: string) {
    const nova = formas.find((f) => f.id === id) ?? null;
    const ainda = cursosDaForma(cursos, nova).some((c) => c.nome.toLowerCase() === d.curso.trim().toLowerCase());
    setD((x) => ({ ...x, forma: id, curso: ainda ? x.curso : "" }));
    setCupomMsg(null);
  }

  /** Valida o formulário inteiro; devolve as mensagens por campo (vazio = tudo certo). */
  function conferir(): Erros {
    const e: Erros = {};
    if (!forma) e.forma = "Escolha a forma de ingresso.";
    if (!d.curso.trim()) e.curso = "Escolha o curso.";
    else if (!curso) e.curso = "Escolha um curso da lista para esta forma de ingresso.";
    if (!d.polo) e.polo = "Escolha o polo (ou o mais próximo pelo CEP).";
    e.nome = validarNome(d.nome);
    e.email = validarEmail(d.email);
    e.telefone = validarTelefone(d.telefone);
    e.cpf = validarCpf(d.cpf, modo);
    e.nascimento = validarNascimento(d.nascimento);
    e.cep = validarCep(d.cep);
    e.cupom = aceitaCupom ? validarCupom(cupom, !!camp.obrigatorio) : "";
    for (const c of camposExtras) {
      if (c.obrigatorio && !(d.extras[c.key] ?? "").trim()) e[`extras.${c.key}`] = `Informe ${c.label.toLowerCase()}.`;
    }
    return Object.fromEntries(Object.entries(e).filter(([, v]) => v));
  }

  function corpo(m: ModoInscricao) {
    const extras: Record<string, string> = {};
    for (const [k, v] of Object.entries(d.extras)) if (v.trim()) extras[k] = v.trim().replace(",", ".");
    return {
      modo: m,
      skuId: curso?.skuId,
      poleId: d.polo,
      forma: formaId,
      nome: d.nome,
      email: d.email,
      telefone: d.telefone,
      cpf: d.cpf,
      nascimento: d.nascimento,
      cep: d.cep,
      cupom: cupom.trim(),
      motor,
      extras,
    };
  }

  const aoTerminar = useCallback(
    (j: Job | null) => {
      setJobAtual(null);
      void cliente.invalidateQueries({ queryKey: [RAIZ, "nova", "historico"] });
      void cliente.invalidateQueries({ queryKey: [RAIZ, "nova", "status"] });
      if (!j) setMsg({ tom: "erro", texto: "Execução não encontrada (o serviço pode ter reiniciado)." });
      else if (j.resultado?.ok) setMsg({ tom: "ok", texto: "Concluído." });
      else setMsg({ tom: "erro", texto: "Terminou com problema — veja o resultado." });
    },
    [cliente],
  );

  async function enviar(m: ModoInscricao) {
    setErros({});
    setEnviando(true);
    setMsg({ tom: "info", texto: m === "validar" ? "Validando…" : "Enviando…" });
    try {
      const r = await chamarBruto<{ erros?: Record<string, string>; checks?: Verificacao[]; id?: string }>("inscricoes", { method: "POST", corpo: corpo(m) });
      if (r.http === 422) {
        const e: Erros = {};
        for (const [k, v] of Object.entries(r.erros ?? {})) e[CAMPO_DO_ERRO[k] ?? k] = v;
        setErros(e);
        setMsg({ tom: "erro", texto: "Corrija os campos destacados." });
        return;
      }
      if (!r.ok) {
        setMsg({ tom: "erro", texto: erroDe(r) });
        return;
      }
      if (m === "validar") {
        const checks = r.checks ?? [];
        const falhas = checks.filter((c) => !c.ok).length;
        setJobId(null);
        setValidacao({ titulo: `Validação · ${d.nome} · ${curso?.nome ?? "?"}`, checks });
        setMsg(falhas ? { tom: "erro", texto: `${falhas} verificação(ões) com problema.` } : { tom: "ok", texto: "Tudo certo para inscrever." });
        return;
      }
      setValidacao(null);
      setJobId(r.id ?? null);
      setJobAtual(r.id ?? null);
      setMsg({ tom: "info", texto: `Execução iniciada (${m}). Acompanhe abaixo — leva cerca de 2 min.` });
    } finally {
      setEnviando(false);
    }
  }

  function aoEnviar(ev: FormEvent) {
    ev.preventDefault();
    if (travado) return;
    const e = conferir();
    setErros(e);
    if (Object.keys(e).length) {
      setMsg({ tom: "erro", texto: "Corrija os campos destacados." });
      requestAnimationFrame(() => formRef.current?.querySelector<HTMLElement>('[aria-invalid="true"]')?.focus());
      return;
    }
    if (modo === "real") setConfirmaReal(true);
    else void enviar(modo);
  }

  async function validarCupomNaLoja() {
    const v = cupom.trim();
    const e = validarCupom(v, true);
    if (e) {
      setCupomMsg({ tom: "erro", texto: v ? e : "Informe um cupom." });
      return;
    }
    setCupomMsg({ tom: "info", texto: "Validando na loja…" });
    const r = await chamarBruto<{ valido?: boolean; resumo?: string; erro?: string; conferidoEm?: { curso?: string; polo?: string } }>("cupom/validar", {
      method: "POST",
      corpo: { cupom: v, skuId: curso?.skuId, poleId: d.polo, forma: formaId },
    });
    if (r.valido) {
      setCupomMsg({ tom: "ok", texto: `Cupom válido — ${r.resumo ?? ""} (conferido em ${r.conferidoEm?.curso ?? "?"} · ${r.conferidoEm?.polo ?? "?"})` });
    } else {
      setCupomMsg({ tom: "erro", texto: `Cupom recusado: ${r.erro || (r.ok ? "sem resposta" : erroDe(r))}` });
    }
  }

  function ver(id: string) {
    if (jobAtual && jobAtual !== id) {
      setMsg({ tom: "info", texto: "Aguarde a execução atual terminar para ver outra." });
      return;
    }
    setValidacao(null);
    setJobId(id);
  }

  const loja = s?.loja;
  const corMsg = { ok: "var(--insa-ok)", erro: "var(--insa-err)", info: "var(--text-secondary)" } as const;
  const avisoModo = !s
    ? null
    : [
        loja && !loja.producao ? `Loja ${loja.conta || "?"} (não é a produção)` : "",
        s.modos?.real ? "inscrição REAL liberada neste servidor" : s.modos?.ensaio ? "ensaio liberado, real travado" : "só validação (seguro); ensaio e real travados no servidor",
      ]
        .filter(Boolean)
        .join(" · ");

  return (
    <div className="flex flex-col gap-4">
      {status.error && <Alerta tom="erro">Não consegui carregar o formulário ({status.error.message}). Tento de novo sozinho.</Alerta>}
      {loja && !loja.producao && (
        <Alerta tom="atencao">
          <strong>Loja {loja.conta || "?"}: não é a produção.</strong> Nada do que for feito aqui chega à loja real.
        </Alerta>
      )}
      {avisoModo && (
        <Alerta tom={s?.modos?.real ? "erro" : s?.modos?.ensaio || (loja && !loja.producao) ? "atencao" : "info"}>
          <strong>Formulário manual: {avisoModo}.</strong>
          {s?.modos?.real && !admin && " A inscrição real é só de quem administra; você pode validar e ensaiar."}
        </Alerta>
      )}
      {s?.operador === false && (
        <Alerta tom="atencao">Falta cadastrar o atendente (aba Cadastros da tela atual). Sem ele, a inscrição não roda.</Alerta>
      )}
      {s?.ocupado && <Alerta tom="info">Há uma inscrição em execução no serviço.</Alerta>}

      <form ref={formRef} noValidate onSubmit={aoEnviar} className="cartao p-5 flex flex-col gap-4" aria-label="Nova inscrição">
        <h3 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>
          Nova inscrição
        </h3>

        <SeletorModo opcoes={opcoes} valor={modo} desabilitado={travado} onChange={setModoEscolhido} />

        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
          <Campo rotulo="Forma de ingresso" erro={erros.forma}>
            <select className={CLASSE_CAMPO} value={formaId} onChange={(e) => mudarForma(e.target.value)} disabled={travado}>
              {formas.map((f) => (
                <option key={f.id} value={f.id}>
                  {f.label}
                </option>
              ))}
            </select>
          </Campo>
          <Campo rotulo="Curso" erro={erros.curso}>
            <input
              className={CLASSE_CAMPO}
              list="nova-cursos"
              autoComplete="off"
              placeholder={`Digite para buscar (${listaCursos.length} cursos)`}
              value={d.curso}
              disabled={travado}
              onChange={(e) => {
                campo("curso")(e.target.value);
                limpar("curso");
              }}
            />
          </Campo>
          <datalist id="nova-cursos">
            {listaCursos.map((c) => (
              <option key={String(c.skuId)} value={c.nome} />
            ))}
          </datalist>
          <Campo rotulo="Polo" erro={erros.polo}>
            <select
              className={CLASSE_CAMPO}
              value={d.polo}
              disabled={travado}
              onChange={(e) => {
                campo("polo")(e.target.value);
                limpar("polo");
              }}
            >
              <option value="">Selecione o polo</option>
              <option value="proximo">Polo mais próximo (pelo CEP)</option>
              {polos.map((p) => (
                <option key={String(p.id)} value={String(p.id)}>{`${p.nome} — ${p.cidade || ""} (${p.id})`}</option>
              ))}
            </select>
          </Campo>
        </div>
        {forma && (
          <p role="status" className="text-xs m-0" style={{ color: "var(--text-secondary)" }}>
            {`${forma.label}: ${aceitaCupom ? "com cupom" : "sem cupom"}${ehPos(forma) ? " · só motor HTTP" : ""}${forma.ensaio ? ` · ${forma.ensaio.ok ? "ensaiada" : "não ensaiada"} em ${forma.ensaio.em}` : ""}`}
          </p>
        )}

        {camposExtras.length > 0 && (
          <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
            {camposExtras.map((c) => (
              <Campo key={c.key} rotulo={c.label + (c.obrigatorio ? "" : " (opcional)")} erro={erros[`extras.${c.key}`]}>
                <input
                  className={CLASSE_CAMPO}
                  inputMode="decimal"
                  autoComplete="off"
                  placeholder={c.tipo === "ano" ? "AAAA" : c.tipo === "nota" ? "0 a 1000" : ""}
                  value={d.extras[c.key] ?? ""}
                  disabled={travado}
                  onChange={(e) => {
                    setD((x) => ({ ...x, extras: { ...x.extras, [c.key]: e.target.value } }));
                    limpar(`extras.${c.key}`);
                  }}
                />
              </Campo>
            ))}
          </div>
        )}

        <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
          <Campo rotulo="Nome completo" largo erro={erros.nome}>
            <input className={CLASSE_CAMPO} autoComplete="off" value={d.nome} disabled={travado} onChange={(e) => { campo("nome")(e.target.value); limpar("nome"); }} />
          </Campo>
          <Campo rotulo="E-mail" erro={erros.email}>
            <input className={CLASSE_CAMPO} type="email" autoComplete="off" value={d.email} disabled={travado} onChange={(e) => { campo("email")(e.target.value); limpar("email"); }} />
          </Campo>
          <Campo rotulo="Telefone (DDD)" erro={erros.telefone}>
            <input className={CLASSE_CAMPO} inputMode="numeric" placeholder="11999999999" value={d.telefone} disabled={travado} onChange={(e) => { campo("telefone")(soDigitos(e.target.value).slice(0, 11)); limpar("telefone"); }} />
          </Campo>
          <Campo rotulo="CPF" erro={erros.cpf} ajuda="Ensaio: CPF de teste 111.111.111-11 (não vale na real)">
            <input className={CLASSE_CAMPO} inputMode="numeric" placeholder="000.000.000-00" value={d.cpf} disabled={travado} onChange={(e) => { campo("cpf")(mascaraCpf(e.target.value)); limpar("cpf"); }} />
          </Campo>
          <Campo rotulo="Nascimento" erro={erros.nascimento}>
            <input className={CLASSE_CAMPO} inputMode="numeric" placeholder="DD/MM/AAAA" value={d.nascimento} disabled={travado} onChange={(e) => { campo("nascimento")(mascaraNascimento(e.target.value)); limpar("nascimento"); }} />
          </Campo>
          <Campo rotulo="CEP" erro={erros.cep}>
            <input className={CLASSE_CAMPO} inputMode="numeric" placeholder="00000-000" value={d.cep} disabled={travado} onChange={(e) => { campo("cep")(mascaraCep(e.target.value)); limpar("cep"); }} />
          </Campo>
          <div className="sm:col-span-2 flex flex-col gap-1">
            <div className="flex items-end gap-2">
              <div className="flex-1 min-w-0">
                <Campo rotulo="Cupom de desconto" erro={erros.cupom}>
                  <input
                    className={`${CLASSE_CAMPO} font-mono`}
                    autoComplete="off"
                    spellCheck={false}
                    maxLength={40}
                    placeholder={aceitaCupom ? (camp.obrigatorio ? "obrigatório" : "opcional") : "não se aplica a esta forma"}
                    value={cupom}
                    disabled={!aceitaCupom || travado}
                    onChange={(e) => {
                      setCupomEditado(e.target.value);
                      setCupomMsg(null);
                      limpar("cupom");
                    }}
                  />
                </Campo>
              </div>
              <button type="button" className="controle" disabled={!aceitaCupom || travado} onClick={() => void validarCupomNaLoja()}>
                Validar
              </button>
            </div>
            {cupomMsg && (
              <p role="status" aria-live="polite" className="text-[13px] m-0" style={{ color: corMsg[cupomMsg.tom] }}>
                {cupomMsg.texto}
              </p>
            )}
          </div>
          <Campo rotulo="Motor" largo erro={erros.motor} ajuda="O fallback só roda quando o HTTP falha sem criar pedido (evita inscrição dupla).">
            <select className={CLASSE_CAMPO} value={motor} disabled={travado} onChange={(e) => setD((x) => ({ ...x, motor: e.target.value as Motor }))}>
              {MOTORES.map((m) => (
                <option key={m.valor} value={m.valor} disabled={motorIndisponivel(m.valor)}>
                  {m.rotulo}
                  {s?.motores?.[m.valor] === false ? " — indisponível neste servidor" : ""}
                </option>
              ))}
            </select>
          </Campo>
        </div>

        <div className="flex items-center gap-3 flex-wrap">
          <button
            type="submit"
            disabled={travado}
            className="controle controle-primario"
            style={modo === "real" ? { background: "var(--insa-err)", borderColor: "var(--insa-err)", color: "#fff" } : undefined}
          >
            <span className="material-symbols-outlined" aria-hidden>
              {modo === "real" ? "play_arrow" : modo === "ensaio" ? "science" : "check"}
            </span>
            {modo === "real" ? "Inscrever de verdade" : modo === "ensaio" ? "Ensaio (sem pedido)" : "Validar dados"}
          </button>
          {msg && (
            <p role={msg.tom === "erro" ? "alert" : "status"} aria-live="polite" className="text-[13px] m-0" style={{ color: corMsg[msg.tom] }}>
              {msg.texto}
            </p>
          )}
        </div>
      </form>

      <Execucao id={jobId} validacao={validacao} onFim={aoTerminar} />
      <Historico onVer={ver} desabilitado={!!jobAtual} />

      {confirmaReal && (
        <Confirmar
          titulo="Criar a inscrição REAL?"
          perigo
          acao="Inscrever de verdade"
          texto={`${d.nome || "(sem nome)"} em ${d.curso || "(sem curso)"}. Forma: ${forma?.label ?? "?"} · Cupom: ${cupom || "(sem cupom)"} · Motor: ${MOTORES.find((m) => m.valor === motor)?.rotulo}. Cria o pedido na loja com vínculo no SIAA; não dá para desfazer por aqui.`}
          onCancelar={() => setConfirmaReal(false)}
          onConfirmar={async () => {
            setConfirmaReal(false);
            await enviar("real");
          }}
        />
      )}
    </div>
  );
}
