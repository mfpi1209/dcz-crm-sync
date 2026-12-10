import { useQuery } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { api } from "../../api";
import { fmtNum, rankingCursos } from "./calculo";
import type { Hoje } from "./tipos";
import { BarraRanking, Cartao, corTexto2, Erro, EsqueletoAba, hojeISO, Icone, INICIO_DADOS, Indisponivel, Variacao } from "./ui";

const antes = (iso: string) => { const d = new Date(`${iso}T12:00:00Z`); d.setUTCDate(d.getUTCDate() - 1); return d.toISOString().slice(0, 10); };
const ddmm = (iso: string) => `${iso.slice(8, 10)}/${iso.slice(5, 7)}`;

/** Cursos mais procurados e leads recebidos por atendente no dia (saíram da aba Hoje). Usa a mesma rota /hoje. */
export function AbaAtendimento() {
  const [diaEscolhido, setDiaEscolhido] = useState("");
  const q = useQuery({
    queryKey: ["camp-midia", "hoje", diaEscolhido],
    queryFn: () => api<Hoje>(`/api/campanhas-midia/hoje${diaEscolhido ? `?dia=${diaEscolhido}` : ""}`),
    refetchInterval: diaEscolhido ? false : 15 * 60_000,
  });
  const [todosCursos, setTodosCursos] = useState(false);
  const d = q.data;
  const passado = d?.e_hoje === false;
  const nomeDia = passado && d?.dia ? ddmm(d.dia) : "Hoje";
  const cursos = useMemo(() => (d ? rankingCursos(d.por_curso) : []), [d]);

  if (q.isError) return <Erro e={q.error} />;
  if (!d) return <EsqueletoAba />;

  const listaCursos = todosCursos ? cursos : cursos.slice(0, 10);
  const maxCurso = Math.max(...cursos.map((c) => c.hoje), 1);
  const maxAtendente = Math.max(...d.recebidos_por_atendente.map((a) => a.recebidos), 1);
  const semTocados = d.recebidos_por_atendente.every((a) => a.tocados == null);

  const seletorDia = (
    <div className="flex flex-wrap items-center gap-3 text-sm" data-testid="atendimento-seletor">
      <label className="flex items-center gap-2">
        <Icone nome="event" />
        <span style={corTexto2}>Dia</span>
        <input type="date" className="controle text-sm" min={INICIO_DADOS} max={hojeISO()} value={diaEscolhido || d.dia || hojeISO()}
          onChange={(e) => setDiaEscolhido(!e.target.value || e.target.value >= hojeISO() ? "" : e.target.value)} aria-label="Dia" />
      </label>
      {diaEscolhido && (
        <button type="button" className="text-xs font-semibold" style={{ color: "var(--grafico-novos)" }} onClick={() => setDiaEscolhido("")}>Voltar para hoje</button>
      )}
      <span className="text-xs" style={corTexto2}>
        {passado ? `Dia inteiro de ${nomeDia}, comparado com o dia anterior (${ddmm(antes(d.dia!))}).` : "Hoje até agora, comparado com ontem até a mesma hora."}
      </span>
    </div>
  );

  return (
    <div className="flex flex-col gap-4">
      {seletorDia}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Cartao
          titulo={passado ? `Cursos mais procurados em ${nomeDia}` : "Cursos mais procurados hoje"}
          icone="school"
          acao={cursos.length > 10 && (
            <button type="button" className="text-xs font-semibold" style={{ color: "var(--grafico-novos)" }} onClick={() => setTodosCursos((v) => !v)}>
              {todosCursos ? "Mostrar só os 10 primeiros" : `Ver todos (${cursos.length})`}
            </button>
          )}
        >
          {!cursos.length ? <p className="text-sm" style={corTexto2}>{passado ? "Nenhum lead neste dia." : "Nenhum lead hoje ainda."}</p> : (
            <div className="flex flex-col gap-3">
              {listaCursos.map((c) => (
                <BarraRanking key={c.curso} testid="curso-linha" rotulo={c.curso} valor={c.hoje} max={maxCurso} extra={<Variacao pct={c.variacaoPct} compacta />} />
              ))}
            </div>
          )}
        </Cartao>
        <Cartao titulo="Leads recebidos por atendente" icone="support_agent">
          <div className="flex flex-col gap-3">
            {d.recebidos_por_atendente.map((a) => (
              <BarraRanking key={a.atendente} rotulo={a.atendente} valor={a.recebidos} max={maxAtendente} cor="--grafico-texto"
                extra={a.tocados != null ? <span className="text-xs" style={corTexto2}>{fmtNum(a.tocados)} tocados</span> : undefined} />
            ))}
            {!d.recebidos_por_atendente.length && <p className="text-sm" style={corTexto2}>{passado ? "Nenhum lead neste dia." : "Nenhum lead hoje ainda."}</p>}
          </div>
          <div className="flex flex-wrap gap-2 pt-1">
            {!d.fila.disponivel && <Indisponivel rotulo="Fila agora" motivo={d.fila.motivo} testid="bloco-fila" />}
            {!d.mediana_primeiro_contato.disponivel && <Indisponivel rotulo="Mediana até o 1º contato" motivo={d.mediana_primeiro_contato.motivo} testid="bloco-mediana" />}
            {semTocados && <Indisponivel rotulo="Tocados" motivo="depende do primeiro contato" />}
          </div>
          {d.fila.disponivel && (
            <div data-testid="bloco-fila" className="flex flex-col gap-2">
              <p className="text-xs font-semibold" style={corTexto2}>Fila agora (sem primeiro contato)</p>
              {d.fila.itens.map((i) => (
                <div key={i.atendente} className="flex justify-between text-sm"><span>{i.atendente}</span><span className="tabular-nums">{fmtNum(i.leads)} · espera máx. {Math.round(i.espera_max_s / 60)} min</span></div>
              ))}
            </div>
          )}
          {d.mediana_primeiro_contato.disponivel && (
            <p className="text-sm" data-testid="bloco-mediana">
              Mediana até o 1º contato: {d.mediana_primeiro_contato.hoje_s == null ? "—" : `${Math.round(d.mediana_primeiro_contato.hoje_s / 60)} min`}
            </p>
          )}
        </Cartao>
      </div>
    </div>
  );
}
