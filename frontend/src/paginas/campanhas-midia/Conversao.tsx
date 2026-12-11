import { fmtData, fmtNum, fmtPct, infoOrigem, linhasConversao, rotuloSite } from "./calculo";
import type { ItemMidia, Midia } from "./tipos";
import { Cartao, corTexto2 } from "./ui";

/** Conversão (lead × matrícula) por canal e do Google Ads por site, nas semanas maduras da janela de 12 semanas. */

type LinhaConversao = ReturnType<typeof linhasConversao>[number];

/** Leads × matrículas × conversão, uma linha por item. A barra mostra a conversão (a mesma escala para todos). */
export function TabelaConversao({ linhas, rotulo, testid, corDe, nomeDe }: {
  linhas: LinhaConversao[]; rotulo: string; testid: string; corDe: (chave: string) => string; nomeDe: (chave: string) => string;
}) {
  const maxTaxa = Math.max(...linhas.map((l) => l.taxa ?? 0), 0.0001);
  const tot = linhas.reduce((a, l) => ({ leads: a.leads + l.leads, matriculas: a.matriculas + l.matriculas }), { leads: 0, matriculas: 0 });
  const borda = { borderColor: "var(--border)" };
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-sm" data-testid={testid}>
        <thead>
          <tr className="text-xs border-b" style={{ ...borda, ...corTexto2 }}>
            <th className="font-medium py-2 text-left">{rotulo}</th>
            <th className="font-medium py-2 text-right">Leads</th>
            <th className="font-medium py-2 text-right">Matrículas</th>
            <th className="font-medium py-2 text-left pl-4 w-[38%]">Conversão</th>
          </tr>
        </thead>
        <tbody>
          {linhas.map((l) => (
            <tr key={l.chave} data-testid={`${testid}-linha`} className="border-b last:border-0" style={borda}>
              <td className="py-2.5 pr-3 max-w-[14rem]">
                <span className="flex items-center gap-2 min-w-0">
                  <span className="inline-block w-2.5 h-2.5 rounded-full shrink-0" style={{ background: `var(${corDe(l.chave)})` }} />
                  <span className="truncate" title={nomeDe(l.chave)}>{nomeDe(l.chave)}</span>
                </span>
              </td>
              <td className="py-2.5 text-right tabular-nums">{fmtNum(l.leads)}</td>
              <td className="py-2.5 text-right font-semibold tabular-nums">{fmtNum(l.matriculas)}</td>
              <td className="py-2.5 pl-4">
                <div className="flex items-center gap-2">
                  <div className="flex-1 h-2 rounded-full overflow-hidden" style={{ background: "var(--surface-variant)" }}>
                    <div className="h-full rounded-full" style={{ width: `${Math.max(((l.taxa ?? 0) / maxTaxa) * 100, l.taxa ? 2 : 0)}%`, background: `var(${corDe(l.chave)})` }} />
                  </div>
                  <span className="tabular-nums w-14 text-right font-medium">{fmtPct(l.taxa)}</span>
                </div>
              </td>
            </tr>
          ))}
          {!linhas.length && <tr><td colSpan={4} className="py-6 text-center text-sm" style={corTexto2}>Sem dados no período.</td></tr>}
        </tbody>
        {linhas.length > 1 && (
          <tfoot>
            <tr className="border-t text-xs" style={{ ...borda, ...corTexto2 }}>
              <td className="py-2">Total</td>
              <td className="py-2 text-right tabular-nums">{fmtNum(tot.leads)}</td>
              <td className="py-2 text-right tabular-nums">{fmtNum(tot.matriculas)}</td>
              <td className="py-2 pl-4 text-right tabular-nums">{fmtPct(tot.leads ? tot.matriculas / tot.leads : null)}</td>
            </tr>
          </tfoot>
        )}
      </table>
    </div>
  );
}


function googlePorSite(d: Midia): ItemMidia[] {
  const v = (d.google as Record<string, unknown>)?.por_site;
  return Array.isArray(v) ? (v as ItemMidia[]) : [];
}

export function CartoesConversao({ d }: { d: Midia }) {
  const canais = linhasConversao(d.por_canal ?? []);
  const sites = linhasConversao(googlePorSite(d));
  const p = d.periodo;
  const periodo = p?.maduras_ini && p.maduras_fim ? `Leads de ${fmtData(p.maduras_ini)} a ${fmtData(p.maduras_fim)} (semanas que já tiveram ${p.dias_maturacao} dias para converter), com as matrículas até hoje.` : "";
  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
      <Cartao titulo="Conversão por canal" icone="percent">
        <TabelaConversao linhas={canais} rotulo="Canal" testid="conversao-canais"
          corDe={(k) => infoOrigem(k).cor} nomeDe={(k) => infoOrigem(k).rotulo} />
        <p className="text-xs" style={corTexto2}>{periodo} O volume muda muito entre canais; compare pela conversão.</p>
      </Cartao>
      <Cartao titulo="Google Ads por site" icone="language">
        <TabelaConversao linhas={sites} rotulo="Site" testid="google-sites"
          corDe={() => "--canal-google"} nomeDe={rotuloSite} />
        <p className="text-xs" style={corTexto2}>Leads do Google Ads pelo site do formulário (ou utm_source). Negócio criado pelo Comercial com campanha conta pelo site da campanha; indicação de consultor é só o que não tem campanha.</p>
      </Cartao>
    </div>
  );
}
