import { useMutation } from "@tanstack/react-query";
import { useCallback, useState } from "react";
import { api, ErroApi } from "../../api";
import { BotaoMais, BotaoTirar, Cartao, EscolherArquivo, Indicador, MenuCotas } from "./comum";
import type { Logar } from "./Log";
import {
  canalAlvo,
  canalMarAberto,
  cotasDoCurso,
  dinheiro,
  descreveValor,
  ehBase,
  mensagem,
  num,
  resumoPlanilha,
  rotuloCanal,
  SIAA,
  SIAA_ROTULO,
  SITES_GRAD,
  type SiteGrad,
  semValorSiaa,
  sugeridas,
} from "./regras";
import type { LinhaPainel, PreviewGrad, RespostaAplicar, RespostaSite } from "./tipos";

const P = "/api/bwipo-precos/";

function formulario(campos: Record<string, string | File>) {
  const fd = new FormData();
  Object.entries(campos).forEach(([k, v]) => fd.append(k, v));
  return fd;
}

/** Estado e ações da planilha de Graduação (bpPreview, bpAplicar, bpAtualizarSite, bpAtualizarIa). */
export function useGraduacao(logar: Logar, aoAplicar: () => void) {
  const [arquivo, setArquivo] = useState<File | null>(null);
  const [preview, setPreview] = useState<PreviewGrad | null>(null);
  const [globais, setGlobais] = useState<string[]>([]);
  const [porCurso, setPorCurso] = useState<Record<string, string[]>>({});
  const [site, setSite] = useState<SiteGrad>("wix");
  const [canalSite, setCanalSite] = useState("");
  const [canalIa, setCanalIa] = useState("");
  const [status, setStatus] = useState("");
  // Sem cota (01/12): só o PREÇO SIAA vai para o produto; as cotas do CRM ficam.
  const [semCota, setSemCota] = useState(false);
  // undefined = fechado; null = cota para todos; texto = chave do curso.
  const [menu, setMenu] = useState<string | null | undefined>(undefined);

  const canais = preview?.canais ?? [];

  const ler = useMutation({
    mutationFn: async (f: File) => {
      setArquivo(f);
      setPreview(null);
      setMenu(undefined);
      setStatus("Lendo planilha e cruzando com o CRM…");
      let data: PreviewGrad;
      try {
        data = await api<PreviewGrad>(P + "preview", { method: "POST", body: formulario({ file: f }) });
      } catch (e) {
        setStatus(mensagem(e) ?? "Falha ao ler a planilha.");
        return;
      }
      if (!data.ok) {
        setStatus(data.error || "Falha ao ler a planilha.");
        return;
      }
      setPreview(data);
      setGlobais(sugeridas(data));
      setPorCurso({});
      const aberto = canalMarAberto(data.canais || []);
      setCanalSite(aberto ? aberto.canal : "");
      setCanalIa(aberto ? aberto.canal : "");
      const ign = data.ignorados || [];
      if (ign.length) {
        logar(
          "Planilha",
          `${ign.length} ${ign.length === 1 ? "linha ignorada" : "linhas ignoradas"} (Cst Em / 4.0 do mesmo curso): ${ign.map((i) => i.curso).join(", ")}`,
          "info",
        );
      }
      if (data.pular) {
        logar(
          "Planilha",
          `${data.pular} ${data.pular === 1 ? "curso" : "cursos"} com nome Cst Em / 4.0 sem produto no CRM: não serão criados.`,
          "erro",
        );
      }
      setStatus("");
    },
  });

  const aplicar = useMutation({
    mutationFn: async ({ somenteHistorico, lista, semCota: sem }: { somenteHistorico: boolean; lista: string; semCota: boolean }) => {
      if (!arquivo || !preview) return;
      const n = preview.cursos || 0;
      const alvo = somenteHistorico ? "Histórico" : "CRM";
      setStatus(somenteHistorico ? "Gravando histórico…" : "Atualizando o CRM… pode levar alguns minutos.");
      logar(alvo, somenteHistorico ? `Gravando ${n} cursos, sem mexer no CRM.` : `Começou. ${n} cursos. Cotas: ${lista || "por curso"}.`, "info");
      let data: RespostaAplicar;
      try {
        data = await api<RespostaAplicar>(P + "aplicar", {
          method: "POST",
          body: formulario({
            file: arquivo,
            somente_historico: somenteHistorico ? "1" : "0",
            canais: JSON.stringify(sem ? [] : globais),
            por_curso: JSON.stringify(sem ? {} : porCurso),
            ...(sem ? { sem_cota: "1" } : {}),
          }),
        });
        if (!data.ok) throw new Error(data.error || "");
      } catch (e) {
        const m = mensagem(e) ?? "Falha ao aplicar.";
        setStatus(m);
        logar(alvo, m, "erro");
        return;
      }
      (data.resultados || []).forEach((r) => {
        const nome = `${r.curso || ""}${r.grau ? " · " + r.grau : ""}`;
        logar("CRM", r.ok ? `${nome} — ${r.acao || "ok"}` : `${nome} — ${r.erro || "erro"}`, r.ok ? "ok" : "erro");
      });
      const r = data.resumo || {};
      const pulados = r.pulado ? `, ${r.pulado} pulados` : "";
      setStatus(somenteHistorico ? `Histórico ${data.snapshot_id} gravado.` : `Aplicado. ${r.ok || 0} ok, ${r.erro || 0} erro${pulados}.`);
      logar(
        alvo,
        somenteHistorico ? `Gravado. Snapshot ${data.snapshot_id}.` : `Fechou. ${r.ok || 0} ok, ${r.erro || 0} erro${pulados}.`,
        r.erro ? "erro" : "ok",
      );
      aoAplicar();
    },
  });

  const atualizarSite = useMutation({
    mutationFn: async ({ s, alvo }: { s: SiteGrad; alvo: { canal: string; label: string; siaa?: boolean } }) => {
      if (!arquivo) return;
      const [nome, url] = SITES_GRAD[s];
      setStatus(`Atualizando ${nome}…`);
      logar(nome, `Começou. O valor é ${descreveValor(alvo)}.`, "info");
      let data: RespostaSite;
      try {
        data = await api<RespostaSite>(url, { method: "POST", body: formulario({ file: arquivo, canal: alvo.canal }) });
        if (data.error) throw new Error(data.error);
      } catch (e) {
        const m = mensagem(e);
        setStatus(`${nome}: ${m || "falhou"}`);
        logar(nome, m || "Falhou.", "erro");
        return;
      }
      (data.linhas || []).forEach((l) => {
        const dur = l.dur_para ? ` · duração ${l.dur_de || "—"} → ${l.dur_para}` : "";
        const mudou = `${l.chave}: ${l.de == null ? "—" : l.de} → ${l.para}${dur}`;
        logar(nome, l.ok ? mudou : `${mudou}. ${l.erro || "erro"}`, l.ok ? "ok" : "erro");
      });
      if ((data.duracao_ambigua || []).length)
        logar(nome, `Duração não alterada (mais de uma na planilha): ${data.duracao_ambigua!.join(", ")}`, "info");
      if ((data.sem_chave || []).length) logar(nome, `Sem chave no site: ${data.sem_chave!.join(", ")}`, "erro");
      const erros = data.erros ? `, ${data.erros} erro` : "";
      const iguais = data.iguais ? `, ${data.iguais} iguais` : "";
      const semPreco = (data.sem_preco || []).length ? `, ${data.sem_preco!.length} fora da planilha` : "";
      setStatus(`${nome}: ${data.atualizados || 0} atualizados${iguais}${erros}${semPreco}`);
      logar(nome, `Fechou. ${data.atualizados || 0} atualizados${iguais}${erros}.`, data.erros ? "erro" : "ok");
      if (data.ultimo_erro) logar(nome, data.ultimo_erro, "erro");
    },
  });

  const atualizarIa = useMutation({
    mutationFn: async (alvo: { canal: string; label: string; siaa?: boolean }) => {
      if (!arquivo) return;
      setStatus("Atualizando a base da IA…");
      logar("IA", `Começou. O valor é ${descreveValor(alvo)}.`, "info");
      const corpo = () => formulario({ file: arquivo, canal: alvo.canal });
      const fechar = (quem: string, data: RespostaSite) => {
        (data.linhas || []).forEach((l) => {
          const mudou = `${l.chave}: ${l.de == null ? "—" : l.de} → ${l.para}`;
          logar(quem, l.ok ? mudou : `${mudou}. ${l.erro || "erro"}`, l.ok ? "ok" : "erro");
        });
        const erros = data.erros ? `, ${data.erros} erro` : "";
        const iguais = data.iguais ? `, ${data.iguais} iguais` : "";
        logar(quem, `Fechou. ${data.atualizados || 0} atualizados${iguais}${erros}.`, data.erros ? "erro" : "ok");
        if (data.ultimo_erro) logar(quem, data.ultimo_erro, "erro");
        return `${data.atualizados || 0} atualizados${iguais}${erros}`;
      };
      // Erro HTTP de uma rota não impede a outra (como a antiga); erro de rede para tudo.
      const chamar = async (quem: string, url: string) => {
        let data: RespostaSite = {};
        let falha: string | null = null;
        try {
          data = await api<RespostaSite>(url, { method: "POST", body: corpo() });
          if (data.error) falha = data.error;
        } catch (e) {
          // 200 com corpo que não é JSON: a antiga seguia com {} (res.json().catch(() => ({}))).
          if (e instanceof SyntaxError) data = {};
          else if (!(e instanceof ErroApi)) throw e;
          else falha = mensagem(e) ?? "";
        }
        if (falha !== null) {
          setStatus(`${quem}: ${falha || "falhou"}`);
          logar(quem, falha || "Falhou.", "erro");
        } else {
          setStatus(`${quem}: ${fechar(quem, data)}`);
        }
      };
      try {
        await chamar("IA", "/api/atualizar_grad_canal");
        logar("Salesbot", "Começou. Preço eduit 1 do curso que já existe.", "info");
        await chamar("Salesbot", "/api/atualizar_salesbot_canal");
      } catch (e) {
        const m = mensagem(e);
        setStatus(`IA: ${m || "falhou"}`);
        logar("IA", m || "Falhou.", "erro");
      }
    },
  });

  const ocupado = ler.isPending || aplicar.isPending || atualizarSite.isPending || atualizarIa.isPending;

  function pedirAplicar(somenteHistorico: boolean) {
    if (!arquivo || !preview || ocupado) return;
    const n = preview.cursos || 0;
    const sem = !somenteHistorico && semCota;
    const nomes = globais.map((c) => rotuloCanal(canais, c));
    const temPorCurso = Object.values(porCurso).some((l) => l && l.length);
    if (!somenteHistorico && !sem && !nomes.length && !temPorCurso) {
      setStatus("Escolha ao menos uma cota para subir.");
      logar("CRM", "Nenhuma cota escolhida.", "erro");
      return;
    }
    const lista = sem
      ? "nenhuma cota (só o PREÇO SIAA; as cotas do CRM ficam como estão)"
      : nomes.join(", ") + (temPorCurso ? " (e cotas marcadas por curso)" : "");
    let msg: string;
    if (somenteHistorico) msg = `Gravar o histórico de ${n} cursos, sem mexer no CRM?`;
    else if (sem)
      msg = `Atualizar só o PREÇO SIAA de ${n} cursos no CRM, sem cota? As cotas que já estão no produto ficam como estão. Curso que não existe no CRM não é criado.`;
    else msg = `Aplicar ${n} cursos no CRM? Sobem: ${lista || "só as cotas marcadas por curso"}. Grade e imagem ficam.`;
    if (!window.confirm(msg)) return;
    aplicar.mutate({ somenteHistorico, lista, semCota: sem });
  }

  function pedirSite() {
    if (!arquivo || !preview || ocupado) return;
    const [nome] = SITES_GRAD[site];
    const alvo = canalAlvo(canalSite, canais);
    if (!alvo) {
      setStatus("Escolha o canal do site ao lado do botão.");
      logar(nome, "Nenhum canal escolhido para o site.", "erro");
      return;
    }
    if (!window.confirm(`Atualizar ${nome} com ${descreveValor(alvo)}?`)) return;
    atualizarSite.mutate({ s: site, alvo });
  }

  function pedirIa() {
    if (!arquivo || !preview || ocupado) return;
    const alvo = canalAlvo(canalIa, canais);
    if (!alvo) {
      setStatus("Escolha o canal da IA ao lado do botão.");
      logar("IA", "Nenhum canal escolhido para a IA.", "erro");
      return;
    }
    if (
      !window.confirm(
        `Atualizar a base da IA com ${descreveValor(alvo)}? O curso que já existe troca o preço em documents_precos e em cursos_salesbot, no Postgres e no Supabase.`,
      )
    )
      return;
    atualizarIa.mutate(alvo);
  }

  const fecharMenu = useCallback(() => setMenu(undefined), []);

  function escolherCota(canal: string) {
    if (menu) {
      const chave = menu;
      setPorCurso((p) => ({ ...p, [chave]: (p[chave] || []).includes(canal) ? p[chave] : [...(p[chave] || []), canal] }));
    } else if (menu === null) {
      setGlobais((g) => (g.includes(canal) ? g : [...g, canal]));
    }
    setMenu(undefined);
  }

  /** Cotas ainda livres para o menu aberto (as globais e as do curso saem). */
  function opcoesMenu(chave: string | null) {
    const usados = new Set(globais);
    if (chave) (porCurso[chave] || []).forEach((c) => usados.add(c));
    return canais.filter((c) => !usados.has(c.canal));
  }

  return {
    arquivo,
    preview,
    canais,
    globais,
    porCurso,
    site,
    setSite,
    canalSite,
    setCanalSite,
    canalIa,
    setCanalIa,
    status,
    semCota,
    setSemCota,
    ocupado,
    menu,
    setMenu,
    fecharMenu,
    escolherCota,
    opcoesMenu,
    lendo: ler.isPending,
    ler: (f: File) => ler.mutate(f),
    tirarGlobal: (c: string) => setGlobais((g) => g.filter((x) => x !== c)),
    tirarDoCurso: (chave: string, c: string) => setPorCurso((p) => ({ ...p, [chave]: (p[chave] || []).filter((x) => x !== c) })),
    pedirAplicar,
    pedirSite,
    pedirIa,
  };
}

export type Graduacao = ReturnType<typeof useGraduacao>;

function OpcoesCanal({ vazio, canais }: { vazio: string; canais: { canal: string; label: string }[] }) {
  return (
    <>
      <option value="">{vazio}</option>
      <option value={SIAA}>{SIAA_ROTULO}</option>
      {semValorSiaa(canais).map((c) => (
        <option key={c.canal} value={c.canal}>
          {c.label || c.canal}
        </option>
      ))}
    </>
  );
}

export function CartaoGraduacao({ g }: { g: Graduacao }) {
  const travado = !g.preview || g.ocupado;
  return (
    <Cartao titulo="Graduação" icone="school" sub="Atualiza o CRM, os sites, a IA e o histórico.">
      <div className="flex flex-col gap-4">
        <div className="flex flex-wrap gap-2 items-center">
          <EscolherArquivo rotulo="Planilha de Graduação" nome={g.arquivo?.name ?? null} desligado={g.ocupado} onEscolher={g.ler} />
          <div className="flex flex-wrap gap-2 md:ml-auto">
            <button type="button" className="controle" disabled={travado} onClick={() => g.pedirAplicar(true)}>
              Só gravar histórico
            </button>
            <button type="button" className="controle controle-primario" disabled={travado} onClick={() => g.pedirAplicar(false)}>
              Aplicar no CRM
            </button>
          </div>
        </div>

        <div className="flex flex-wrap gap-2 items-center">
          <span className="rotulo w-14">Sites</span>
          <select
            className="controle"
            aria-label="Site"
            value={g.site}
            disabled={travado}
            onChange={(e) => g.setSite(e.target.value as SiteGrad)}
          >
            {Object.entries(SITES_GRAD).map(([v, [nome]]) => (
              <option key={v} value={v}>
                {nome}
              </option>
            ))}
          </select>
          <select
            className="controle"
            aria-label="Canal do site"
            title="Canal da planilha cujo valor com desconto vai para o site, ou o Preço SIAA sem desconto"
            value={g.canalSite}
            disabled={travado}
            onChange={(e) => g.setCanalSite(e.target.value)}
          >
            <OpcoesCanal vazio="Canal do site" canais={g.canais} />
          </select>
          <button type="button" className="controle" disabled={travado} onClick={g.pedirSite}>
            Atualizar este site
          </button>
        </div>

        <div className="flex flex-wrap gap-2 items-center">
          <span className="rotulo w-14">IA</span>
          <select
            className="controle"
            aria-label="Canal da IA"
            title="Canal da planilha cujo valor com desconto vai para a IA, ou o Preço SIAA sem desconto"
            value={g.canalIa}
            disabled={travado}
            onChange={(e) => g.setCanalIa(e.target.value)}
          >
            <OpcoesCanal vazio="Canal da IA" canais={g.canais} />
          </select>
          <button type="button" className="controle" disabled={travado} onClick={g.pedirIa}>
            Atualizar a IA
          </button>
        </div>

        {g.preview && (
          <div>
            <p className="rotulo mb-2">Cotas de todos os cursos</p>
            <div
              role="group"
              aria-label="Cotas de todos os cursos"
              className="flex flex-wrap items-center gap-2"
              style={g.semCota ? { opacity: 0.4 } : undefined}
            >
              {g.globais.map((c) => {
                const nome = rotuloCanal(g.canais, c);
                return (
                  <span
                    key={c}
                    className="inline-flex items-center gap-2 h-9 px-3 rounded-full text-[13px] font-semibold border"
                    style={{ background: "var(--primary-light)", borderColor: "var(--border)" }}
                  >
                    {nome}
                    <BotaoTirar rotulo={`Remover ${nome}`} onClick={() => g.tirarGlobal(c)} />
                  </span>
                );
              })}
              {!g.globais.length && (
                <span className="text-xs" style={{ color: "var(--aviso)" }}>
                  Nenhuma cota escolhida. Use o + para adicionar.
                </span>
              )}
              <span className="relative">
                <BotaoMais rotulo="Adicionar cota para todos" onClick={() => g.setMenu(g.menu === null ? undefined : null)} />
                {g.menu === null && <MenuCotas opcoes={g.opcoesMenu(null)} onEscolher={g.escolherCota} onFechar={g.fecharMenu} />}
              </span>
            </div>
            <label
              className="inline-flex items-center gap-1.5 text-sm mt-2"
              title="Só o PREÇO SIAA vai para o produto. As cotas que já estão no CRM ficam com o canal e o desconto delas. Curso que não existe no CRM não é criado."
            >
              <input type="checkbox" checked={g.semCota} disabled={g.ocupado} onChange={(e) => g.setSemCota(e.target.checked)} />
              Sem cota (só o Preço SIAA)
            </label>
          </div>
        )}

        <p role="status" aria-label="Situação da Graduação" className="text-sm min-h-[1.25rem]" style={{ color: "var(--text-muted)" }}>
          {g.status}
        </p>
      </div>
    </Cartao>
  );
}

export function ResumoPlanilha({ g, canalHistorico, historico }: { g: Graduacao; canalHistorico: string; historico: LinhaPainel[] }) {
  if (!g.preview) return null;
  const r = resumoPlanilha(g.preview, canalHistorico, historico);
  if (!r) return null;
  return (
    <section aria-label="Resumo da planilha" className="flex flex-col gap-3">
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-3">
        {r.cartoes.map((c) => (
          <Indicador key={c.titulo} rotulo={c.titulo} valor={c.valor} detalhe={c.detalhe} />
        ))}
      </div>
      {!!r.frases.length && (
        <div className="cartao px-5 py-3 flex flex-col gap-1">
          {r.frases.map((f) => (
            <p key={f} className="text-[13px] leading-snug" style={{ color: "var(--text-muted)" }}>
              {f}
            </p>
          ))}
        </div>
      )}
    </section>
  );
}

const SELO = {
  criar: { texto: "Criar", cor: "var(--grafico-9)", dica: undefined },
  pular: { texto: "Pular", cor: "var(--aviso)", dica: "Nome Cst Em / 4.0 sem produto no CRM: não cria" },
  atualizar: { texto: "Atualizar", cor: "var(--positivo)", dica: undefined },
} as const;

export function CursosPlanilha({ g }: { g: Graduacao }) {
  const [aberto, setAberto] = useState(false);
  const [busca, setBusca] = useState("");
  if (!g.preview) return null;
  const total = g.preview.linhas.length;
  const q = busca.toLocaleLowerCase("pt-BR");
  const linhas = g.preview.linhas.filter((l) => !q || (l.curso + " " + l.grau).toLocaleLowerCase("pt-BR").includes(q));
  return (
    <section className="cartao overflow-hidden" aria-label="Cursos da planilha">
      <div className="flex flex-wrap items-center justify-between gap-3 px-5 py-3">
        <button type="button" className="flex items-center gap-2 text-sm font-semibold" aria-expanded={aberto} onClick={() => setAberto((a) => !a)}>
          <span className="material-symbols-outlined text-xl" aria-hidden>
            {aberto ? "expand_less" : "expand_more"}
          </span>
          Cursos da planilha
          <span className="font-normal" style={{ color: "var(--text-muted)" }}>
            {q ? `${linhas.length} de ${total}` : `${total} cursos`}
          </span>
        </button>
        <input
          type="search"
          className="controle w-52"
          placeholder="Buscar curso"
          aria-label="Buscar curso"
          value={busca}
          onChange={(e) => {
            setBusca(e.target.value);
            if (e.target.value.trim()) setAberto(true);
          }}
        />
      </div>
      {aberto && (
        <div className="max-h-[28rem] overflow-auto">
          {!linhas.length && (
            <p className="px-5 py-6 text-sm" style={{ color: "var(--text-muted)" }}>
              Nenhum curso com esse nome.
            </p>
          )}
          <ul aria-label="Cursos">
            {linhas.map((l) => {
              const selo = SELO[l.acao] ?? SELO.atualizar;
              const proprias = g.porCurso[l.chave] || [];
              return (
                <li
                  key={l.chave}
                  aria-label={l.curso}
                  className="grid md:grid-cols-[minmax(180px,1.1fr)_minmax(0,2fr)_auto] gap-x-4 gap-y-3 items-center px-5 py-3.5 border-t"
                  style={{ borderColor: "var(--border)" }}
                >
                  <div>
                    <div className="font-semibold text-sm">{l.curso}</div>
                    <div className="text-xs" style={{ color: "var(--text-muted)" }}>
                      {l.grau}
                      {l.sub ? " · " + l.sub : ""}
                    </div>
                    {l.aviso && (
                      <div className="text-xs mt-1" style={{ color: "var(--aviso)" }}>
                        Parecido com {l.aviso}
                      </div>
                    )}
                    {l.nome_planilha && l.nome_planilha !== l.curso && (
                      <div className="text-xs mt-1" style={{ color: "var(--text-muted)" }}>
                        Na planilha: {l.nome_planilha}
                      </div>
                    )}
                  </div>
                  <div className="flex flex-wrap items-center gap-2">
                    {cotasDoCurso(g.globais, proprias).map((canal) => {
                      const c = l.cotas.find((x) => x.canal === canal) ?? { label: canal, final: null, desconto: null };
                      return (
                        <div
                          key={canal}
                          role="group"
                          aria-label={c.label}
                          className="inline-flex flex-col min-w-[132px] px-2.5 py-2 rounded-xl border"
                          style={{
                            background: "var(--bg-elevated)",
                            borderColor: ehBase(canal) ? "var(--primary)" : "var(--border)",
                          }}
                        >
                          <span className="text-[11px] flex items-center gap-1" style={{ color: "var(--text-muted)" }}>
                            {c.label}
                            {proprias.includes(canal) && (
                              <BotaoTirar rotulo={`Tirar ${c.label} deste curso`} onClick={() => g.tirarDoCurso(l.chave, canal)} />
                            )}
                          </span>
                          <b className="text-[13px]">{dinheiro(c.final)}</b>
                          <span className="text-[11px]" style={{ color: "var(--text-muted)" }}>
                            {c.desconto == null ? "" : num(c.desconto) + "%"}
                          </span>
                        </div>
                      );
                    })}
                    <span className="relative">
                      <BotaoMais
                        rotulo="Adicionar bolsa só neste curso"
                        onClick={() => g.setMenu(g.menu === l.chave ? undefined : l.chave)}
                      />
                      {g.menu === l.chave && (
                        <MenuCotas opcoes={g.opcoesMenu(l.chave)} onEscolher={g.escolherCota} onFechar={g.fecharMenu} />
                      )}
                    </span>
                  </div>
                  <span className="text-xs font-semibold" style={{ color: selo.cor }} title={selo.dica}>
                    {selo.texto}
                  </span>
                </li>
              );
            })}
          </ul>
        </div>
      )}
    </section>
  );
}
