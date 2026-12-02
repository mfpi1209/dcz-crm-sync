import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import type { Agente, Campanha } from "./premiacao-admin/base";
import { Campanhas } from "./premiacao-admin/Campanhas";
import { Grupos, PixEquipe } from "./premiacao-admin/Equipes";
import { MetaSuporte, MetasAgente } from "./premiacao-admin/Metas";
import { Recebimentos, type Vinculo, Vinculos } from "./premiacao-admin/Vinculos";

/**
 * Premiação (página `premiacao_admin`). Mesmas rotas e regras da tela antiga
 * (templates/partials/_premiacao_admin.html + static/js/premiacao_admin.js).
 *
 * Ao abrir: `GET /api/premiacao/campanhas` e `GET /api/minha-performance/agentes` (juntas) e, depois
 * que as duas respondem, `GET /api/premiacao/campanha-links`. Cada bloco lê só quando se escolhe uma
 * campanha nele. Uma gravação relê só a lista dela. Sem atualização periódica (a antiga não tinha).
 * Todas as gravações são por clique; a permissão de cada rota continua no servidor.
 */

const CHAVE = ["premiacao"] as const;

export function PremiacaoAdmin() {
  const cliente = useQueryClient();
  const [aviso, setAviso] = useState<Aviso | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);
  const [cidDiario, setCidDiario] = useState("");

  const campanhas = useQuery({
    queryKey: [...CHAVE, "campanhas"],
    queryFn: () => api<{ campanhas?: Campanha[] }>("/api/premiacao/campanhas"),
  });
  const agentes = useQuery({
    queryKey: [...CHAVE, "agentes"],
    queryFn: () => api<{ agentes?: Agente[] }>("/api/minha-performance/agentes"),
  });
  // Os vínculos só são lidos depois que campanhas e agentes responderam, uma vez (como a antiga).
  const [liberarVinculos, setLiberarVinculos] = useState(false);
  useEffect(() => {
    if (campanhas.isSuccess && agentes.isSuccess) setLiberarVinculos(true);
  }, [campanhas.isSuccess, agentes.isSuccess]);
  const vinculos = useQuery({
    queryKey: [...CHAVE, "vinculos"],
    queryFn: () => api<{ links?: Vinculo[] }>("/api/premiacao/campanha-links"),
    enabled: liberarVinculos,
  });

  const lista = campanhas.data?.campanhas ?? [];
  const listaAgentes = agentes.data?.agentes ?? [];
  const avisar = (a: Aviso) => setAviso(a);
  const recarregarCampanhas = () => void campanhas.refetch();

  return (
    <div className="flex flex-col gap-5 max-w-6xl">
      {agentes.isError && (
        <p role="alert" className="caixa-aviso" data-tom="bad">
          Não foi possível carregar os agentes: {agentes.error instanceof Error ? agentes.error.message : "Erro"}
        </p>
      )}
      <Campanhas
        campanhas={lista}
        carregando={campanhas.isPending}
        erroCarga={campanhas.error}
        recarregar={recarregarCampanhas}
        avisar={avisar}
      />
      <MetasAgente campanhas={lista} agentes={listaAgentes} garantirAgentes={() => void agentes.refetch()} avisar={avisar} />
      <MetaSuporte campanhas={lista} avisar={avisar} />
      <Grupos
        campanhas={lista}
        agentes={listaAgentes}
        cidDiario={cidDiario}
        recarregarDiario={(cid) => void cliente.refetchQueries({ queryKey: [...CHAVE, "pix-equipe", cid], exact: true })}
        avisar={avisar}
      />
      <PixEquipe
        campanhas={lista}
        agentes={listaAgentes}
        garantirAgentes={() => void agentes.refetch()}
        cid={cidDiario}
        setCid={setCidDiario}
        avisar={avisar}
      />
      <Vinculos
        campanhas={lista}
        vinculos={vinculos.data?.links ?? []}
        carregando={liberarVinculos && vinculos.isPending}
        erroCarga={vinculos.error}
        recarregar={() => void vinculos.refetch()}
        avisar={avisar}
      />
      <Recebimentos />
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
