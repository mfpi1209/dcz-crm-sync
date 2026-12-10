import { useMutation, useQuery } from "@tanstack/react-query";
import { useEffect, useRef, useState } from "react";
import { api } from "../../api";
import { Cartao, EscolherArquivo } from "./comum";
import type { Logar } from "./Log";
import { canalAlvo, descreveValor, mensagem, semValorSiaa, SIAA, SIAA_ROTULO, SITES_POS, type SitePos, statusDe } from "./regras";
import { relogio } from "./relogio";
import type { CampoSite, JobPos, PreviewPos, RespostaPosAplicar, RespostaSite } from "./tipos";

const P = "/api/bwipo-precos/pos/";
/** Intervalo do acompanhamento da subida (o mesmo da antiga). */
export const INTERVALO_POS_MS = 2000;
const NOTA_INICIAL = "Planilha de Pós com SKU_CRM. Atualiza o CRM (pelo SKU, sem criar produto) e os sites Wix.";

function formulario(campos: Record<string, string | File>) {
  const fd = new FormData();
  Object.entries(campos).forEach(([k, v]) => fd.append(k, v));
  return fd;
}

/** Pós-Graduação (bpArquivoPos, bpPosCampos, bpPosAplicar, bpPosAtualizarSite). */
export function CartaoPos({ logar }: { logar: Logar }) {
  const [arquivo, setArquivo] = useState<File | null>(null);
  const [preview, setPreview] = useState<PreviewPos | null>(null);
  const [nota, setNota] = useState(NOTA_INICIAL);
  // Sem cota (01/12): só o PREÇO SIAA vai para o produto; as cotas do CRM ficam.
  const [semCota, setSemCota] = useState(false);
  const [marcadas, setMarcadas] = useState<string[]>([]);
  const [site, setSite] = useState<SitePos>("wix");
  const [canalSite, setCanalSite] = useState("");
  const [campos, setCampos] = useState<string[] | null>(null);
  // Cada planilha lida volta os campos ao padrão (como o bpPosCampos da antiga), mesmo com o cache.
  const [leitura, setLeitura] = useState(0);
  // Para o acompanhamento ao sair da tela.
  // Criado no efeito (o StrictMode monta duas vezes no desenvolvimento).
  const parar = useRef<AbortController | null>(null);
  useEffect(() => {
    const c = new AbortController();
    parar.current = c;
    return () => c.abort();
  }, []);

  const camposQ = useQuery({
    queryKey: ["precos-bwipo", "campos-pos", site],
    queryFn: ({ signal }) => api<CampoSite[]>(SITES_POS[site][1], { signal }),
    enabled: !!preview,
  });
  const listaCampos = Array.isArray(camposQ.data) ? camposQ.data : [];
  useEffect(() => {
    setCampos(camposQ.data ? (Array.isArray(camposQ.data) ? camposQ.data : []).filter((c) => c.key !== "mix").map((c) => c.key) : null);
  }, [camposQ.data, leitura]);

  const ler = useMutation({
    mutationFn: async (f: File) => {
      setArquivo(f);
      setPreview(null);
      setNota("Lendo a planilha de Pós e cruzando com o CRM…");
      let data: PreviewPos;
      try {
        data = await api<PreviewPos>(P + "preview", { method: "POST", body: formulario({ file: f }) });
        if (!data.ok) throw new Error(data.error || "");
      } catch (e) {
        const m = mensagem(e) ?? "Falha ao ler a planilha de Pós.";
        setNota(m);
        logar("Pós", mensagem(e) ?? "Falha ao ler a planilha.", "erro");
        return;
      }
      setPreview(data);
      setLeitura((n) => n + 1);
      setNota(`${data.cursos} cursos × duração. No CRM: ${data.atualizar} com produto, ${data.sem_produto} sem produto (não são criados).`);
      // Cota "Valor SIAA" (02/12): opcional, vem desmarcada e fora do canal do site.
      const canais = semValorSiaa(data.canais || []);
      setMarcadas(canais.map((c) => c.canal));
      setCanalSite(canais.length === 1 ? canais[0].canal : "");
      logar("Pós", `Planilha lida: ${data.cursos} cursos × duração, ${data.atualizar} com produto no CRM, ${data.sem_produto} sem produto.`, "info");
      if (data.inativos) logar("Pós", `${data.inativos} com STATUS_CRM Inativo: ficam de fora.`, "info");
      if ((data.sem_sku || []).length) logar("Pós", `Sem SKU_CRM (ficam de fora): ${data.sem_sku.join(", ")}`, "erro");
      if ((data.conflitos || []).length) logar("Pós", `Valores diferentes para o mesmo SKU e canal: ${data.conflitos.join(", ")}`, "erro");
      const sem = (data.linhas || []).filter((l) => l.acao === "sem_produto");
      if (sem.length) logar("Pós", `Sem produto no CRM: ${sem.map((l) => l.sku).join(", ")}`, "erro");
      if (data.renomear) {
        const ex = (data.renomear_exemplos || []).map((r) => `"${r.de}" → "${r.para}"`).join("; ");
        logar("Pós", `${data.renomear} produtos vão ter o nome corrigido pela coluna CURSOS (acento e maiúsculas). Ex.: ${ex}`, "info");
      }
      if (data.amostra) {
        const a = data.amostra;
        logar("Pós", `Produto de Pós no CRM (ex.: ${a.produto}): nível ${a.level || "—"}, cotas ${(a.cotas || []).join(", ") || "—"}.`, "info");
      }
    },
  });

  const aplicar = useMutation({
    mutationFn: async ({ canais, soSku, sem }: { canais: string[]; soSku: string | null; sem: boolean }) => {
      if (!arquivo) return;
      const sinal = (parar.current ?? new AbortController()).signal;
      const A = "Pós · CRM";
      const corpo: Record<string, string | File> = { file: arquivo, canais: JSON.stringify(canais) };
      if (sem) corpo.sem_cota = "1";
      if (soSku) corpo.so_sku = soSku;
      let inicio: RespostaPosAplicar;
      try {
        // Sem signal: sair da tela não cancela uma escrita já enviada (só o acompanhamento para).
        inicio = await api<RespostaPosAplicar>(P + "aplicar", { method: "POST", body: formulario(corpo) });
        if (!inicio.ok) throw new Error(inicio.error || "");
      } catch (e) {
        logar(A, mensagem(e) ?? `Falha ao aplicar (HTTP ${statusDe(e) || 200}).`, "erro");
        return;
      }
      // Roda em segundo plano no servidor; aqui só acompanha, a cada 2 s, até fechar ou sair da tela.
      let desde = 0;
      let ultimoAviso = 0;
      for (;;) {
        await relogio.esperar(INTERVALO_POS_MS, sinal);
        if (sinal.aborted) return;
        let job: JobPos;
        try {
          job = await api<JobPos>(`${P}aplicar/${encodeURIComponent(inicio.job_id)}?desde=${desde}`, { signal: sinal });
          if (!job.ok) throw new Error(job.error || "");
        } catch (e) {
          if (sinal.aborted) return;
          logar(A, mensagem(e) ?? `Perdi o acompanhamento (HTTP ${statusDe(e) || 200}). A subida pode seguir no servidor.`, "erro");
          return;
        }
        (job.resultados || []).forEach((r) => {
          const nome = `${r.curso || ""} · ${r.duracao || ""}`;
          if (r.ok) logar(A, r.nome_antes ? `${nome} — atualizado; nome: "${r.nome_antes}" → "${r.nome}"` : `${nome} — atualizado`, "ok");
          else if (r.acao === "erro") logar(A, `${nome} — ${r.erro || "erro"}`, "erro");
        });
        desde += (job.resultados || []).length;
        if (job.status === "erro") {
          logar(A, `Parou: ${job.erro || "erro"}.`, "erro");
          return;
        }
        if (job.status === "fim") {
          const r = job.resumo || {};
          logar(A, `Fechou. ${r.ok || 0} ok, ${r.erro || 0} erro, ${r.sem_produto || 0} sem produto.`, r.erro ? "erro" : "ok");
          return;
        }
        if (job.feitos - ultimoAviso >= 50) {
          ultimoAviso = job.feitos;
          logar(A, `Andamento: ${job.feitos} de ${job.total}.`, "info");
        }
      }
    },
  });

  const atualizarSite = useMutation({
    mutationFn: async ({ s, canal, lista }: { s: SitePos; canal: string; lista: string[] }) => {
      if (!arquivo) return;
      const [nomeSite, , url] = SITES_POS[s];
      const nome = `${nomeSite} · Pós`;
      let data: RespostaSite;
      try {
        data = await api<RespostaSite>(url, {
          method: "POST",
          body: formulario({ file: arquivo, mapping: JSON.stringify(lista.map((campo) => ({ campo, canal }))) }),
        });
        if (data.error) throw new Error(data.error);
      } catch (e) {
        logar(nome, mensagem(e) ?? "Falhou.", "erro");
        return;
      }
      // eduit.com.br (02/12) devolve também linhas, iguais e o que não casou.
      (data.linhas ?? []).forEach((l) => logar(nome, `${l.chave}: ${l.de == null ? "—" : l.de} → ${l.para}`, "ok"));
      if (data.ajustes?.length) logar(nome, `Durações como na planilha: ${data.ajustes.join("; ")}`, "ok");
      if (data.sem_preco?.length) logar(nome, `Fora da planilha (não mudou): ${data.sem_preco.join(", ")}`, "info");
      if (data.nao_encontrados?.length) logar(nome, `Sem preço na planilha (não mudou): ${data.nao_encontrados.join(", ")}`, "info");
      if (data.sem_duracao?.length) logar(nome, `Oferta sem duração legível no site: ${data.sem_duracao.join(", ")}`, "erro");
      const iguais = data.iguais ? `, ${data.iguais} já iguais à planilha` : "";
      logar(nome, `Fechou. ${data.atualizados || 0} atualizados${iguais}${data.erros ? `, ${data.erros} erro` : ""}.`, data.erros ? "erro" : "ok");
      if (data.ultimo_erro) logar(nome, data.ultimo_erro, "erro");
    },
  });

  const ocupado = ler.isPending || aplicar.isPending || atualizarSite.isPending;
  const canais = preview?.canais ?? [];
  const rotulo = (c: string) => canais.find((k) => k.canal === c)?.label || c;

  function pedirAplicar(teste: boolean) {
    if (!arquivo || !preview || ocupado) return;
    const escolhidas = canais.map((c) => c.canal).filter((c) => marcadas.includes(c));
    if (!semCota && !escolhidas.length) {
      logar("Pós · CRM", "Nenhuma cota escolhida.", "erro");
      return;
    }
    const nomes = semCota ? ["nenhuma (só o PREÇO SIAA; as cotas do CRM ficam como estão)"] : escolhidas.map(rotulo);
    const alvo = teste ? (preview.linhas || []).find((l) => l.acao === "atualizar") : null;
    if (teste && !alvo) {
      logar("Pós · CRM", "Nenhum produto de Pós com SKU no CRM para testar.", "erro");
      return;
    }
    const pergunta = alvo
      ? `Atualizar só "${alvo.curso} · ${alvo.duracao}" (SKU ${alvo.sku}) no CRM? Cotas: ${nomes.join(", ")}. Depois confira o produto no Bwipo.`
      : `Atualizar ${preview.atualizar} produtos de Pós no CRM? Cotas: ${nomes.join(", ")}. Produto que não existe não é criado.`;
    if (!window.confirm(pergunta)) return;
    logar(
      "Pós · CRM",
      alvo ? `Teste em 1 produto: ${alvo.curso} · ${alvo.duracao}.` : `Começou. ${preview.atualizar} produtos. Cotas: ${nomes.join(", ")}.`,
      "info",
    );
    aplicar.mutate({ canais: semCota ? [] : escolhidas, soSku: alvo ? alvo.sku : null, sem: semCota });
  }

  function pedirSite() {
    if (!arquivo || !preview || ocupado) return;
    const [nomeSite] = SITES_POS[site];
    const nome = `${nomeSite} · Pós`;
    const canal = canalAlvo(canalSite, canais);
    if (!canal) {
      logar(nome, "Escolha o canal do site ao lado do botão.", "erro");
      return;
    }
    const lista = listaCampos.map((c) => c.key).filter((k) => (campos ?? []).includes(k));
    if (!lista.length) {
      logar(nome, "Marque ao menos um campo do site.", "erro");
      return;
    }
    if (!window.confirm(`Atualizar a Pós de ${nomeSite} (campos ${lista.join(", ")}) com ${descreveValor(canal)}?`)) return;
    logar(nome, `Começou. Campos ${lista.join(", ")}; o valor é ${descreveValor(canal)}.`, "info");
    atualizarSite.mutate({ s: site, canal: canal.canal, lista });
  }

  const alternar = (lista: string[], v: string) => (lista.includes(v) ? lista.filter((x) => x !== v) : [...lista, v]);

  return (
    <Cartao titulo="Pós-Graduação" icone="workspace_premium" sub="Atualiza o CRM e os sites Wix.">
      <div className="flex flex-col gap-4">
        <div className="flex flex-wrap gap-3 items-center">
          <EscolherArquivo rotulo="Planilha de Pós-Graduação" nome={arquivo?.name ?? null} desligado={ocupado} onEscolher={(f) => ler.mutate(f)} />
          <p className="text-sm" style={{ color: "var(--text-muted)" }}>
            {nota}
          </p>
        </div>
        {preview && (
          <>
            <div>
              <p className="rotulo mb-2">Cotas da Pós no CRM</p>
              <div className="flex flex-wrap items-center gap-3">
                {canais.map((c) => (
                  <label key={c.canal} className="inline-flex items-center gap-1.5 text-sm">
                    <input
                      type="checkbox"
                      checked={marcadas.includes(c.canal)}
                      disabled={semCota}
                      onChange={() => setMarcadas((m) => alternar(m, c.canal))}
                    />
                    {c.label || c.canal}
                  </label>
                ))}
                <label
                  className="inline-flex items-center gap-1.5 text-sm"
                  title="Só o PREÇO SIAA vai para o produto. As cotas que já estão no CRM ficam com o canal e o desconto delas."
                >
                  <input type="checkbox" checked={semCota} disabled={ocupado} onChange={(e) => setSemCota(e.target.checked)} />
                  Sem cota (só o Preço SIAA)
                </label>
                <div className="flex flex-wrap gap-2 md:ml-auto">
                  <button
                    type="button"
                    className="controle"
                    disabled={ocupado}
                    title="Atualiza só o primeiro produto com SKU no CRM, para conferir no Bwipo antes de subir todos"
                    onClick={() => pedirAplicar(true)}
                  >
                    Testar em 1 produto
                  </button>
                  <button type="button" className="controle controle-primario" disabled={ocupado} onClick={() => pedirAplicar(false)}>
                    Aplicar Pós no CRM
                  </button>
                </div>
              </div>
            </div>
            <div>
              <p className="rotulo mb-2">Sites (Pós)</p>
              <div className="flex flex-wrap items-center gap-2">
                <select className="controle" aria-label="Site da Pós" value={site} disabled={ocupado} onChange={(e) => setSite(e.target.value as SitePos)}>
                  {Object.entries(SITES_POS).map(([v, [nome]]) => (
                    <option key={v} value={v}>
                      {nome}
                    </option>
                  ))}
                </select>
                <select
                  className="controle"
                  aria-label="Canal do site da Pós"
                  title="Canal da planilha cujo valor com desconto vai para o site, ou o Preço SIAA sem desconto"
                  value={canalSite}
                  disabled={ocupado}
                  onChange={(e) => setCanalSite(e.target.value)}
                >
                  <option value="">Canal do site</option>
                  <option value={SIAA}>{SIAA_ROTULO}</option>
                  {semValorSiaa(canais).map((c) => (
                    <option key={c.canal} value={c.canal}>
                      {c.label || c.canal}
                    </option>
                  ))}
                </select>
                <button type="button" className="controle" disabled={ocupado} onClick={pedirSite}>
                  Atualizar este site
                </button>
              </div>
              <div className="flex flex-wrap items-center gap-3 text-sm mt-2">
                {camposQ.isPending ? (
                  <span style={{ color: "var(--text-muted)" }}>Carregando campos…</span>
                ) : camposQ.isError ? (
                  <span style={{ color: "var(--negativo)" }}>{mensagem(camposQ.error) ?? "Não deu para ler os campos do site."}</span>
                ) : (
                  <>
                    <span style={{ color: "var(--text-muted)" }}>Campos que recebem o preço:</span>
                    {listaCampos.map((c) => (
                      <label key={c.key} className="inline-flex items-center gap-1.5">
                        <input
                          type="checkbox"
                          checked={(campos ?? []).includes(c.key)}
                          onChange={() => setCampos((m) => alternar(m ?? [], c.key))}
                        />
                        {c.label || c.key}
                      </label>
                    ))}
                  </>
                )}
              </div>
            </div>
          </>
        )}
      </div>
    </Cartao>
  );
}
