import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { chamar } from "../api";
import { chaves } from "../chaves";
import { Selo, type Tom } from "../Selo";
import type { RespostaRetorno } from "../tipos";
import { postar } from "../ui/chamarOk";
import { linkNegocioCrm, quando, textoErro } from "../ui/formato";
import { Sub, Tabela } from "../ui/Tabela";

const DESFECHO: Record<string, { rotulo: string; tom: Tom }> = {
  inscrito: { rotulo: "Inscrito", tom: "ok" },
  pendencia: { rotulo: "Pendência", tom: "neutro" },
  manual: { rotulo: "Inscrição manual", tom: "atencao" },
  revisao: { rotulo: "Conferir", tom: "atencao" },
};
const ENTREGA: Record<string, { rotulo: string; tom: Tom }> = {
  pendente: { rotulo: "Enviando", tom: "ativo" },
  enviado: { rotulo: "No CRM Bwipo", tom: "ok" },
  falhou: { rotulo: "Não entregue", tom: "erro" },
  pulado: { rotulo: "Não enviado", tom: "erro" },
};

function Alerta({ tom, children }: { tom: "erro" | "atencao"; children: string }) {
  return (
    <div
      role={tom === "erro" ? "alert" : undefined}
      className="rounded-lg px-3 py-2 text-sm"
      style={{ background: tom === "erro" ? "var(--insa-err-bg)" : "var(--insa-warn-bg)", color: tom === "erro" ? "var(--insa-err)" : "var(--insa-warn)" }}
    >
      {children}
    </div>
  );
}

/** Devolvidos ao CRM Bwipo: alertas de entrega, tabela e o "Reenviar" (admin). */
export function Retorno({
  admin,
  onAviso,
}: {
  admin: boolean;
  onAviso: (tipo: "erro" | "sucesso", texto: string) => void;
}) {
  const cliente = useQueryClient();
  const q = useQuery({
    queryKey: chaves.retorno,
    queryFn: () => chamar<RespostaRetorno>("orq/crm1/retorno"),
    refetchInterval: 10_000,
  });
  const reenviar = useMutation({
    mutationFn: () => postar<{ ok: boolean; reenfileirados?: number }>("orq/crm1/retorno/reenviar"),
    onSuccess: (r) => {
      onAviso("sucesso", `${r.reenfileirados ?? 0} negócio(s) voltaram para o envio.`);
      void cliente.invalidateQueries({ queryKey: chaves.retorno });
    },
    onError: (e) => onAviso("erro", textoErro(e)),
  });

  const d = q.data?.ok ? q.data.retorno : undefined;
  if (!d) return null; // como a tela atual: some quando o serviço não devolve o retorno
  const c = d.contagem ?? {};
  const problemas = (c.falhou || 0) + (c.pulado || 0);

  return (
    <section className="cartao p-5 flex flex-col gap-3" aria-label="Devolvidos ao CRM Bwipo">
      <div className="flex items-center justify-between gap-2 flex-wrap">
        <h3 className="text-base font-bold" style={{ color: "var(--text-primary)" }}>Devolvidos ao CRM Bwipo</h3>
        {problemas > 0 && admin && (
          <button type="button" className="controle controle-primario" disabled={reenviar.isPending} onClick={() => reenviar.mutate()}>
            {`Reenviar ${problemas} não entregue(s)`}
          </button>
        )}
      </div>
      {!d.ativo && (
        <Alerta tom="atencao">
          O retorno está desligado: os negócios ficam só neste painel. Ligue em Configuração → Retorno ao CRM Bwipo.
        </Alerta>
      )}
      {d.ativo && !d.crm1Configurado && (
        <Alerta tom="erro">Retorno ligado, mas falta o endereço ou o token do CRM Bwipo: nada chega ao CRM Bwipo.</Alerta>
      )}
      {problemas > 0 && (
        <Alerta tom="erro">{`${problemas} negócio(s) não chegaram ao CRM Bwipo. Até reenviar, devolva-os ao humano por fora.`}</Alerta>
      )}
      <Tabela
        legenda="Negócios devolvidos ao CRM Bwipo"
        colunas={[
          { chave: "quando", titulo: "Quando" },
          { chave: "negocio", titulo: "Negócio no CRM Bwipo" },
          { chave: "resultado", titulo: "Resultado" },
          { chave: "entrega", titulo: "Entrega" },
          { chave: "detalhe", titulo: "Detalhe" },
        ]}
        vazio="Nenhum negócio devolvido ainda."
      >
        {(d.itens ?? []).map((i, n) => {
          const des = DESFECHO[i.desfecho ?? ""] ?? { rotulo: i.desfecho ?? "—", tom: "neutro" as Tom };
          const ent = ENTREGA[i.estado ?? ""] ?? { rotulo: i.estado ?? "—", tom: "neutro" as Tom };
          return (
            <tr key={`${i.jobId ?? ""}-${i.dealId ?? ""}-${n}`}>
              <td className="whitespace-nowrap tabular-nums">
                {quando(i.ultimaEm || i.criadoEm)}
                {i.jobId && <Sub>{i.jobId}</Sub>}
              </td>
              <td className="tabular-nums font-mono">
                {linkNegocioCrm(i.dealId) ? (
                  <a
                    href={linkNegocioCrm(i.dealId)!}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="underline inline-flex items-center gap-0.5"
                    title="Abrir o negócio no CRM Bwipo"
                  >
                    {i.dealId}
                    <span className="material-symbols-outlined" aria-hidden style={{ fontSize: 12 }}>open_in_new</span>
                  </a>
                ) : (
                  i.dealId ?? "—"
                )}
              </td>
              <td><Selo tom={des.tom}>{des.rotulo}</Selo></td>
              <td>
                <Selo tom={ent.tom}>{ent.rotulo}</Selo>
                {(i.tentativas ?? 0) > 1 && <Sub>{`${i.tentativas} tentativas`}</Sub>}
              </td>
              <td style={{ color: "var(--text-muted)" }}>{i.motivo || (i.etapaId ? `etapa ${i.etapaId}` : "sem mudar de etapa")}</td>
            </tr>
          );
        })}
      </Tabela>
    </section>
  );
}
