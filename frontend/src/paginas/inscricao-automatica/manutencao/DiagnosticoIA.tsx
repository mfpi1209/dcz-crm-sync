import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { Link, useNavigate, useSearchParams } from "react-router-dom";
import { ErroApi } from "../../../api";
import { useMe } from "../../../me";
import { chamar } from "../api";
import { chamarBruto, erroDe } from "../bruto";
import { RAIZ } from "../chaves";
import { type Tom, Selo } from "../Selo";
import { Alerta } from "../ui/Alerta";
import { ConfirmarAcao as Confirmar } from "../ui/ConfirmarAcao";
import { hora } from "../ui/formatoNova";
import { PAPEL_ADMIN, RAIZ_MANUTENCAO } from "./dados";

const CATEGORIAS: Record<string, string> = {
  dados_candidato: "Dados do candidato",
  catalogo_curso_polo: "Curso / polo",
  cupom_campanha: "Cupom / campanha",
  login_atendente: "Login do atendente",
  rede_instabilidade_vtex: "Instabilidade VTEX",
  motor_http: "Motor HTTP",
  motor_playwright: "Motor Playwright",
  vinculo_siaa: "Vínculo SIAA",
  inscricao_duplicada: "Inscrição duplicada",
  outro: "Outro",
};
const TIPOS_ACAO: Record<string, string> = {
  reexecutar: "Reexecutar",
  testar_login: "Testar login",
  revisar_campanha: "Revisar campanha",
  conferir_manual: "Conferir",
  corrigir_codigo: "Corrigir código",
};
const TOM_CONFIANCA: Record<string, Tom> = { alta: "ok", media: "atencao", média: "atencao", baixa: "erro" };

interface Acao {
  tipo: string;
  titulo: string;
  motivo?: string;
  motor?: string;
  modo?: string;
  cupom?: string;
}
interface Diag {
  id: string;
  status: string;
  modelo?: string;
  erro?: { mensagem: string; codigo: string };
  eventos?: { em: string; tipo?: string; texto: string }[];
  aplicadas?: number[];
  diagnostico?: {
    categoria?: string;
    confianca?: string;
    resumo?: string;
    causa?: string;
    evidencias?: string[];
    acoes?: Acao[];
  };
}

export function DiagnosticoIA() {
  const [params] = useSearchParams();
  const id = params.get("id");
  const me = useMe();
  const admin = !!me.data?.nav.paginas.includes(PAPEL_ADMIN);
  const navegar = useNavigate();
  const cliente = useQueryClient();
  const [aplicando, setAplicando] = useState<number | null>(null);
  const [msg, setMsg] = useState<{ tom: "ok" | "erro"; texto: string } | null>(null);

  const q = useQuery({
    queryKey: [RAIZ, "manutencao", "diagnostico", id],
    queryFn: () => chamar<Diag>(`manutencao/diagnosticos/${id}`),
    enabled: !!id,
    retry: false,
    refetchInterval: (c) => (c.state.data?.status === "concluido" || c.state.error ? false : 2000),
  });

  if (!id) {
    return (
      <p className="text-[13px] m-0" style={{ color: "var(--text-muted)" }}>
        Escolha um problema em <Link to={`${RAIZ_MANUTENCAO}/problemas`} className="underline">Problemas</Link> ou diagnostique por e-mail.
      </p>
    );
  }
  if (q.error) {
    const sumiu = q.error instanceof ErroApi && q.error.status === 404;
    return <Alerta tom="erro">{sumiu ? "Diagnóstico não encontrado (o serviço pode ter reiniciado)." : `Não consegui carregar o diagnóstico (${q.error.message}).`}</Alerta>;
  }
  const d = q.data;
  if (!d) {
    return (
      <p role="status" className="text-[13px] m-0" style={{ color: "var(--text-secondary)" }}>
        Carregando…
      </p>
    );
  }

  const concluido = d.status === "concluido";
  const g = d.diagnostico ?? {};
  const acoes = g.acoes ?? [];
  const aplicadas = d.aplicadas ?? [];
  const acaoAplicando = aplicando != null ? acoes[aplicando] : null;

  async function aplicar(indice: number): Promise<string | void> {
    const r = await chamarBruto<{ jobId?: string; modo?: string; motor?: string; resultado?: { ok?: boolean; expiraEm?: string; erro?: string } }>("manutencao/aplicar", {
      method: "POST",
      corpo: { diagId: d?.id, indice },
    });
    if (!r.ok) return erroDe(r);
    void cliente.invalidateQueries({ queryKey: [RAIZ, "manutencao"] });
    if (r.jobId) navegar(`/inscricao_automatica/nova-inscricao?job=${encodeURIComponent(r.jobId)}`); // acompanha lá
    else if (r.resultado) {
      setMsg(
        r.resultado.ok
          ? { tom: "ok", texto: `Login OK — sessão válida até ${new Date(r.resultado.expiraEm ?? "").toLocaleString("pt-BR")}.` }
          : { tom: "erro", texto: `Login falhou: ${r.resultado.erro || "erro"}` },
      );
    }
  }

  const real = acaoAplicando?.modo === "real";

  return (
    <div className="flex flex-col gap-3">
      <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>
        {`Diagnóstico · ${id}`}
      </p>
      <p role="status" aria-live="polite" className="text-[13px] m-0" style={{ color: d.erro ? "var(--insa-err)" : "var(--text-secondary)" }}>
        {!concluido ? "A IA está investigando (costuma levar de 30 s a 2 min)…" : d.erro ? `${d.erro.mensagem} (${d.erro.codigo})` : `Concluído${d.modelo ? ` · ${d.modelo}` : ""}.`}
      </p>

      {(d.eventos ?? []).length > 0 && (
        <ul className="list-none p-0 m-0" aria-label="Andamento">
          {(d.eventos ?? []).map((ev, i) => (
            <li key={i} className="grid gap-2 py-1.5 text-[13px]" style={{ gridTemplateColumns: "90px minmax(0, 1fr)", borderBottom: "1px solid var(--border-subtle)", color: "var(--text-primary)" }}>
              <time className="text-xs" style={{ color: "var(--text-muted)" }}>{hora(ev.em)}</time>
              <div>{ev.tipo === "ferramenta" ? <>consultou <code className="text-xs">{ev.texto}</code></> : ev.texto}</div>
            </li>
          ))}
        </ul>
      )}

      {concluido && !d.erro && (
        <section className="flex flex-col gap-3" aria-label="Resultado do diagnóstico">
          <div className="flex gap-2 flex-wrap">
            <Selo tom="ativo">{CATEGORIAS[g.categoria ?? ""] ?? g.categoria ?? "—"}</Selo>
            <Selo tom={TOM_CONFIANCA[g.confianca ?? ""] ?? "neutro"}>{`confiança ${g.confianca || "?"}`}</Selo>
          </div>
          <p className="text-sm font-semibold m-0" style={{ color: "var(--text-primary)" }}>{g.resumo}</p>
          <h4 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>Causa</h4>
          <p className="text-sm m-0" style={{ color: "var(--text-primary)" }}>{g.causa}</p>
          <h4 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>Evidências</h4>
          <ul className="list-disc pl-5 text-sm m-0" style={{ color: "var(--text-secondary)" }}>
            {(g.evidencias ?? []).map((e, i) => <li key={i}>{e}</li>)}
          </ul>
          <h4 className="text-[11px] font-bold uppercase tracking-wide m-0" style={{ color: "var(--text-secondary)" }}>Ações propostas</h4>
          {acoes.length === 0 && <p className="text-xs m-0" style={{ color: "var(--text-muted)" }}>Nenhuma ação proposta.</p>}
          {acoes.map((a, i) => {
            const tags = [TIPOS_ACAO[a.tipo] ?? a.tipo];
            if (a.motor && a.motor !== "nenhum") tags.push(`motor ${a.motor}`);
            if (a.modo && a.modo !== "nenhum") tags.push(a.modo);
            if (a.cupom) tags.push(`cupom ${a.cupom}`);
            const executavel = a.tipo === "reexecutar" || a.tipo === "testar_login";
            const ja = aplicadas.includes(i);
            return (
              <div key={i} className="flex gap-3 items-start justify-between flex-wrap rounded-xl p-3" style={{ border: "1px solid var(--border)", background: "var(--bg-elevated)" }}>
                <div className="min-w-0">
                  <strong style={{ color: "var(--text-primary)" }}>{a.titulo}</strong>
                  <small className="block text-xs my-0.5" style={{ color: "var(--text-secondary)" }}>{a.motivo}</small>
                  <div className="flex gap-1.5 flex-wrap mt-1">
                    {tags.map((t) => <Selo key={t} tom={t === "real" ? "erro" : "neutro"}>{t}</Selo>)}
                  </div>
                </div>
                {ja ? (
                  <button type="button" className="controle" disabled>Aplicada</button>
                ) : !executavel ? (
                  <button type="button" className="controle" disabled title="Siga a orientação descrita">Manual</button>
                ) : !admin ? (
                  <small className="text-xs" style={{ color: "var(--text-muted)" }}>Aplicar é de quem administra.</small>
                ) : (
                  <button
                    type="button"
                    className="controle controle-primario"
                    style={a.modo === "real" ? { background: "var(--insa-err)", borderColor: "var(--insa-err)", color: "#fff" } : undefined}
                    aria-label={`Aplicar: ${a.titulo}`}
                    onClick={() => setAplicando(i)}
                  >
                    Aplicar
                  </button>
                )}
              </div>
            );
          })}
        </section>
      )}
      {msg && <Alerta tom={msg.tom}>{msg.texto}</Alerta>}

      {acaoAplicando && aplicando != null && (
        <Confirmar
          titulo={`Aplicar "${acaoAplicando.titulo}"?`}
          perigo={real}
          acao={real ? "Já conferi, aplicar" : "Aplicar"}
          texto={
            acaoAplicando.tipo === "testar_login"
              ? "Faz o login do atendente com o robô agora (pode levar até 1 min)."
              : real
                ? `Isto cria uma inscrição REAL (motor ${acaoAplicando.motor || "http"}). Confira no SIAA antes: se a inscrição já existir, ela será duplicada.`
                : `Reexecuta a inscrição em ensaio (motor ${acaoAplicando.motor || "http"}), sem criar pedido. Você acompanha na aba Nova inscrição.`
          }
          onCancelar={() => setAplicando(null)}
          onConfirmar={() => aplicar(aplicando)}
        />
      )}
    </div>
  );
}
