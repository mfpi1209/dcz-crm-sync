import { type FormEvent, useRef, useState } from "react";
import { ErroApi, SEM_PERMISSAO, api } from "../api";
import { useMe } from "../me";
import { RGM_VALIDO, type Titulo, atrasoRotulo, brl, bucketsDePagamento, ordenarPorRef, refRotulo } from "./siaa-consulta/calculo";

/**
 * Consulta SIAA (página `siaa_consulta`, só admin; o servidor também exige). Mesma rota e mesmos campos da tela antiga
 * (templates/partials/_siaa_consulta.html): `GET /api/siaa/aluno/<rgm>` (última captura guardada) e, só no botão
 * "Consultar SIAA agora", `GET /api/siaa/aluno/<rgm>?refresh=1`, que consulta o SIAA ao vivo (pode levar ~60 s).
 * Ao abrir não chama nada. O resultado fica só no estado desta tela: não vai para cache de consultas, storage, log,
 * URL nem toast, e some ao sair da tela. Texto do servidor sempre como texto.
 */

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Dados = Record<string, any>;
type Tom = "ok" | "warning" | "critical" | "neutral";

const COR_TOM: Record<Tom, string> = {
  ok: "var(--positivo)",
  warning: "var(--aviso)",
  critical: "var(--negativo)",
  neutral: "var(--text-muted)",
};
const tom = (t: unknown): Tom => (t === "ok" || t === "warning" || t === "critical" ? t : "neutral");
const txt = (v: unknown) => (v == null ? "" : String(v));
const NAO_ACHADO = "Não identificado na consulta atual";

function Pilula({ rotulo, tom: t }: { rotulo: unknown; tom: Tom }) {
  return (
    <span className="inline-block text-[11px] font-bold px-2.5 py-0.5 rounded-full" style={{ color: COR_TOM[t], border: `1px solid ${COR_TOM[t]}` }}>
      {txt(rotulo) || "—"}
    </span>
  );
}

function Sanfona({ titulo, selos, aberta, children }: { titulo: string; selos: React.ReactNode; aberta: boolean; children: React.ReactNode }) {
  const [aberto, setAberto] = useState(aberta);
  return (
    <div className="cartao overflow-hidden">
      <button type="button" className="w-full flex items-center justify-between px-4 py-3 text-sm font-bold" aria-expanded={aberto} onClick={() => setAberto((a) => !a)}>
        <span className="flex items-center gap-2">
          {titulo}
          {selos}
        </span>
        <span aria-hidden="true">{aberto ? "▾" : "▸"}</span>
      </button>
      {aberto && <div className="px-4 pb-4">{children}</div>}
    </div>
  );
}

function Selo({ cor, children }: { cor: string; children: React.ReactNode }) {
  return (
    <span className="text-[11px] font-bold px-2 py-0.5 rounded-full" style={{ color: cor, border: `1px solid ${cor}` }}>
      {children}
    </span>
  );
}

const CELULA = "py-1.5 pr-3 text-left whitespace-nowrap";

function Tabela({ cabecalho, linhas, vazio }: { cabecalho: string[]; linhas: string[][]; vazio: string }) {
  if (!linhas.length) return <p className="text-sm" style={{ color: "var(--text-muted)" }}>{vazio}</p>;
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-sm">
        <thead>
          <tr style={{ color: "var(--text-muted)" }}>
            {cabecalho.map((c) => (
              <th key={c} className={`${CELULA} text-xs font-semibold`}>{c}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {linhas.map((l, i) => (
            <tr key={i} style={{ borderTop: "1px solid var(--border-subtle)" }}>
              {l.map((c, j) => (
                <td key={j} className={CELULA}>{c}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Financeiro({ fd }: { fd: Dados }) {
  const v = fd.vencidos as Dados | undefined;
  const av = fd.a_vencer as Dados | undefined;
  const pg = fd.pagos as Dados | undefined;
  const analise = (pg?.analise ?? {}) as Dados;
  const b = pg ? bucketsDePagamento(pg.itens) : null;
  const metricas: [string, unknown][] = b
    ? [
        ["Pagas até dia 10", b.ate10],
        ["Pagas entre dia 11 e 25", b.ate25],
        ["Após dia 25 ou fora do mês", b.apos25],
        ["Consistência", analise.consistencia],
        ["Valor típico", analise.valor_tipico != null ? brl(analise.valor_tipico) : null],
        ["Forma predominante", analise.forma_predominante],
        ["Mensalidades analisadas", analise.qtd_analisada],
        ["% em dia", analise.pct_em_dia != null ? `${analise.pct_em_dia}%` : null],
      ]
    : [];
  const t = (i: Titulo, k: keyof Titulo) => txt(i[k]) || "—";
  return (
    <div className="flex flex-col gap-2">
      <h3 className="text-sm font-bold">Detalhe Financeiro</h3>
      {v && (
        <Sanfona
          titulo="Vencidos"
          aberta={(v.count || 0) > 0 && v.tem === true}
          selos={
            <>
              <Selo cor={(v.count || 0) > 0 ? "var(--negativo)" : "var(--positivo)"}>{v.count || 0}</Selo>
              <Selo cor={(v.count || 0) > 0 ? "var(--negativo)" : "var(--positivo)"}>{v.total != null ? brl(v.total) : "—"}</Selo>
            </>
          }
        >
          <Tabela
            cabecalho={["Tipo", "Nº", "Referência", "Vencimento", "Atraso", "Total"]}
            linhas={ordenarPorRef<Titulo>(v.itens).map((i) => [t(i, "tipo_titulo"), t(i, "numero_titulo"), refRotulo(i.numero_titulo), t(i, "vencimento"), atrasoRotulo(i.atraso), brl(i.total)])}
            vazio="Nenhum título vencido."
          />
        </Sanfona>
      )}
      {av && (
        <Sanfona titulo="A Vencer" aberta={false} selos={<Selo cor="var(--primary)">{av.count || 0}</Selo>}>
          <Tabela
            cabecalho={["Tipo", "Nº", "Referência", "Vencimento", "Total"]}
            linhas={ordenarPorRef<Titulo>(av.itens).map((i) => [t(i, "tipo_titulo"), t(i, "numero_titulo"), refRotulo(i.numero_titulo), t(i, "vencimento"), brl(i.total)])}
            vazio="Nenhum título a vencer."
          />
        </Sanfona>
      )}
      {pg && (
        <Sanfona titulo="Pagos" aberta={false} selos={<Selo cor="var(--positivo)">{pg.count || 0}</Selo>}>
          <div className="grid grid-cols-2 sm:grid-cols-4 gap-3 mb-3">
            {metricas.map(([rot, val]) => (
              <div key={rot} className="rounded-lg p-3" style={{ border: "1px solid var(--border-subtle)" }}>
                <div className="rotulo">{rot}</div>
                <div className="text-sm font-bold">{val != null ? String(val) : "—"}</div>
              </div>
            ))}
          </div>
          <Tabela
            cabecalho={["Tipo", "Nº", "Referência", "Data Pgto", "Valor Pago", "Forma", "Atraso"]}
            linhas={ordenarPorRef<Titulo>(pg.itens).map((i) => [t(i, "tipo_titulo"), t(i, "numero_titulo"), refRotulo(i.numero_titulo), t(i, "data_pagamento"), brl(i.valor_pago), t(i, "tipo_pagamento"), atrasoRotulo(i.atraso)])}
            vazio="Nenhum título pago encontrado."
          />
        </Sanfona>
      )}
    </div>
  );
}

function Resultado({ ins }: { ins: Dados }) {
  const a = ins.aluno as Dados | undefined;
  const campos: Dados[] = Array.isArray(a?.fields) ? a!.fields : [];
  const nomeCampo = campos.find((f) => /^nome$/i.test(txt(f.label)));
  const nome = nomeCampo && nomeCampo.value && nomeCampo.value !== NAO_ACHADO ? txt(nomeCampo.value) : "Aluno";
  const cartoes: [string, Dados | undefined][] = [
    ["Status Geral", ins.status_geral],
    ["Risco", ins.risco],
    ["Documentação", ins.documentacao],
    ["Financeiro", ins.financeiro],
  ];
  const acao = ins.proxima_acao as Dados | undefined;
  const meta = ins.meta as Dados | undefined;
  const partes: string[] = [];
  if (meta) {
    if (meta.captura_id) partes.push(`Captura #${txt(meta.captura_id)}`);
    if (meta.documentos_count != null) partes.push(`${txt(meta.documentos_count)} documento(s)`);
    if (meta.titulos_count != null) partes.push(`${txt(meta.titulos_count)} título(s)`);
    if (meta.ultima_consulta) partes.push(`Última consulta: ${txt(meta.ultima_consulta)}`);
  }
  return (
    <div className="flex flex-col gap-4">
      {a && (
        <section className="cartao p-5" style={{ borderLeft: `4px solid ${COR_TOM[tom(a.tone)]}` }} aria-label="Aluno">
          <div className="flex items-center justify-between gap-3 mb-3 flex-wrap">
            <h2 className="text-lg font-extrabold">{nome}</h2>
            <Pilula rotulo={a.status_label} tom={tom(a.tone)} />
          </div>
          <div className="grid grid-cols-2 md:grid-cols-4 gap-3">
            {campos.map((f, i) => (
              <div key={i}>
                <div className="rotulo">{txt(f.label)}</div>
                <div className="text-sm" style={!f.value || f.value === NAO_ACHADO ? { color: "var(--text-muted)" } : undefined}>
                  {txt(f.value) || NAO_ACHADO}
                </div>
              </div>
            ))}
          </div>
        </section>
      )}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-3">
        {cartoes.map(([titulo, d]) => (
          <section key={titulo} className="cartao p-4" style={{ borderLeft: `4px solid ${COR_TOM[tom(d?.tone)]}` }} aria-label={titulo}>
            <div className="rotulo">{titulo}</div>
            <div className="text-base font-bold my-1">{d ? txt(d.value || d.label) || "—" : "—"}</div>
            {d && <Pilula rotulo={d.status_label} tom={tom(d.tone)} />}
            {d?.detail ? <p className="text-xs mt-2" style={{ color: "var(--text-secondary)" }}>{txt(d.detail)}</p> : null}
          </section>
        ))}
      </div>
      {ins.financeiro_detalhe && <Financeiro fd={ins.financeiro_detalhe as Dados} />}
      {acao && (
        <section className="cartao p-5" style={{ borderLeft: `4px solid ${COR_TOM[tom(acao.tone)]}` }} aria-label="Próxima ação">
          <div className="rotulo">Próxima Ação Recomendada</div>
          <div className="text-base font-bold my-1">{txt(acao.value || acao.label) || "—"}</div>
          <Pilula rotulo={acao.status_label} tom={tom(acao.tone)} />
          {acao.detail ? <p className="text-xs mt-2" style={{ color: "var(--text-secondary)" }}>{txt(acao.detail)}</p> : null}
        </section>
      )}
      {meta && (
        <p className="text-xs flex items-center gap-2 flex-wrap" style={{ color: "var(--text-muted)" }} data-teste="meta">
          {partes.join(" · ")}
          {ins.siaa_online === true && <Selo cor="var(--positivo)">SIAA ONLINE</Selo>}
        </p>
      )}
    </div>
  );
}

type Alerta = { tipo: "info" | "warn" | "error"; texto: string };
const COR_ALERTA = { info: "var(--primary)", warn: "var(--aviso)", error: "var(--negativo)" };

export function SiaaConsulta() {
  const me = useMe();
  const admin = !!me.data?.nav.is_admin;
  const [rgm, setRgm] = useState("");
  const [carregando, setCarregando] = useState<string | null>(null);
  const [alerta, setAlerta] = useState<Alerta | null>(null);
  const [resultado, setResultado] = useState<Dados | null>(null);
  const [online, setOnline] = useState(false);
  const [podeAtualizar, setPodeAtualizar] = useState(false);
  const [chave, setChave] = useState(0);
  const pedido = useRef(0);

  if (me.data && !admin) {
    return (
      <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
        {SEM_PERMISSAO}
      </p>
    );
  }

  async function consultar(ao_vivo: boolean) {
    const valor = rgm.trim();
    if (!RGM_VALIDO.test(valor)) {
      setAlerta({ tipo: "warn", texto: "Informe um RGM válido (somente números, 5 a 15 dígitos)." });
      return;
    }
    const meu = ++pedido.current;
    setCarregando(ao_vivo ? "Consultando SIAA ao vivo..." : "Buscando dados...");
    setResultado(null);
    setAlerta(null);
    setOnline(false);
    try {
      const d = await api<Dados>(`/api/siaa/aluno/${encodeURIComponent(valor)}${ao_vivo ? "?refresh=1" : ""}`, { cache: "no-store" });
      if (meu !== pedido.current) return;
      if (d.ok === false) {
        setAlerta({ tipo: "error", texto: txt(d.error) || "Erro na consulta." });
        return;
      }
      setPodeAtualizar(true);
      if (d.found === false) {
        setAlerta({ tipo: "info", texto: 'Nenhuma captura para este RGM ainda. Clique em "Consultar SIAA agora" para buscar ao vivo.' });
        return;
      }
      if (d.refresh_status === "fail") {
        setAlerta({ tipo: "warn", texto: txt(d.refresh_message) || "Falha ao atualizar no SIAA. Exibindo última captura disponível." });
      } else if (d.refresh_status === "preservado" && d.refresh_message) {
        setAlerta({ tipo: "info", texto: txt(d.refresh_message) });
      }
      if (d.insights) {
        setResultado(d.insights as Dados);
        setOnline(d.insights.siaa_online === true);
        setChave((c) => c + 1);
      }
    } catch (e) {
      if (meu !== pedido.current) return;
      if (e instanceof ErroApi) setAlerta({ tipo: "error", texto: e.message });
      else setAlerta({ tipo: "error", texto: "Falha de rede ao consultar SIAA." });
    } finally {
      if (meu === pedido.current) setCarregando(null);
    }
  }

  const enviar = (e: FormEvent) => {
    e.preventDefault();
    if (!carregando) void consultar(false);
  };

  return (
    <div className="max-w-6xl flex flex-col gap-4">
      <form className="flex flex-wrap items-center gap-2" onSubmit={enviar}>
        <input
          className="controle w-64"
          inputMode="numeric"
          maxLength={15}
          autoComplete="off"
          aria-label="RGM do aluno"
          placeholder="RGM do aluno (ex: 12345)"
          value={rgm}
          onChange={(e) => setRgm(e.target.value)}
        />
        <button type="submit" className="controle controle-primario" disabled={!!carregando}>Buscar</button>
        {podeAtualizar && (
          <button type="button" className="controle" disabled={!!carregando} onClick={() => void consultar(true)}>Consultar SIAA agora</button>
        )}
        {online && <Selo cor="var(--positivo)">SIAA ONLINE</Selo>}
      </form>
      {carregando && (
        <p role="status" className="text-sm" style={{ color: "var(--text-secondary)" }}>{carregando}</p>
      )}
      {alerta && (
        <p role={alerta.tipo === "error" ? "alert" : "status"} className="cartao p-3 text-sm" style={{ color: COR_ALERTA[alerta.tipo], borderColor: COR_ALERTA[alerta.tipo] }}>
          {alerta.texto}
        </p>
      )}
      {resultado && <Resultado key={chave} ins={resultado} />}
    </div>
  );
}
