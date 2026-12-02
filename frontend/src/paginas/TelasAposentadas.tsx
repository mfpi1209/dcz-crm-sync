import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { NOMES_TELAS_NOVAS } from "../telas";
import { TITULOS } from "../titulos";

/**
 * Telas aposentadas (página `telas_aposentadas`, só admin). Lista as telas que saíram do menu
 * (`GET /api/telas-aposentadas`) e muda cada uma por clique (`POST /api/telas-aposentadas/<pagina>`
 * com `{aposentada}`). O estado fica no banco: voltar ao menu vale na hora, sem deploy.
 */

export interface TelaAposentada {
  pagina: string;
  titulo: string;
  aposentada: boolean;
  alterado_em: string | null;
  alterado_por: string;
}
interface Resp {
  ok?: boolean;
  telas?: TelaAposentada[];
  error?: string;
}

const API = "/api/telas-aposentadas";
const CHAVE = ["telas-aposentadas"] as const;

function textoErro(e: unknown): string {
  return e instanceof Error && e.message ? e.message : "Falha na operação";
}

function quando(iso: string | null): string {
  if (!iso) return "—";
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return "—";
  return d.toLocaleString("pt-BR", { dateStyle: "short", timeStyle: "short" });
}

function enderecoDaTela(pagina: string): string {
  return NOMES_TELAS_NOVAS.has(pagina) ? `/app/${pagina}` : `/#${pagina}`;
}

export function TelasAposentadas() {
  const cliente = useQueryClient();
  const [aviso, setAviso] = useState<Aviso | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const q = useQuery({
    queryKey: CHAVE,
    queryFn: async () => {
      const d = await api<Resp>(API);
      if (d.ok === false) throw new Error(d.error || "Falha ao carregar");
      return d.telas ?? [];
    },
  });

  const mudar = useMutation({
    mutationFn: async ({ pagina, aposentada }: { pagina: string; aposentada: boolean }) => {
      const d = await api<Resp>(`${API}/${encodeURIComponent(pagina)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ aposentada }),
      });
      if (d?.ok === false) throw new Error(d.error || "Falha na operação");
      return d;
    },
    onSuccess: (_d, v) => {
      setErro(null);
      setAviso({
        tipo: "sucesso",
        texto: v.aposentada ? "Tela tirada do menu." : "Tela de volta ao menu. Aparece para todos em até 1 minuto.",
      });
      void cliente.invalidateQueries({ queryKey: CHAVE });
    },
    onError: (e) => setErro(`Erro ao salvar: ${textoErro(e)}`),
  });

  function aoMudar(t: TelaAposentada) {
    const nome = TITULOS[t.pagina] ?? t.titulo;
    const pergunta = t.aposentada ? `Voltar ${nome} ao menu?` : `Tirar ${nome} do menu?`;
    if (!window.confirm(pergunta)) return;
    setErro(null);
    mudar.mutate({ pagina: t.pagina, aposentada: !t.aposentada });
  }

  const telas = q.data ?? [];
  const erroLista = q.isError ? `Erro ao carregar: ${textoErro(q.error)}` : null;

  return (
    <div className="flex flex-col gap-6 max-w-5xl">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>
        A tela aposentada sai dos dois menus, mas o código continua no painel e ela abre pelo link. Voltar ao menu vale na hora, sem
        deploy.
      </p>

      {(erro || erroLista) && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erro ?? erroLista}
        </p>
      )}

      <section className="cartao p-5" aria-label="Telas">
        <div className="overflow-x-auto">
          <table className="tabela-cartao text-left">
            <thead>
              <tr>
                <th>Tela</th>
                <th>Situação</th>
                <th>Alterada em</th>
                <th>Por</th>
                <th></th>
              </tr>
            </thead>
            <tbody>
              {q.isPending && (
                <tr>
                  <td colSpan={5} className="text-center" style={{ color: "var(--text-muted)" }}>Carregando…</td>
                </tr>
              )}
              {q.data && telas.length === 0 && (
                <tr>
                  <td colSpan={5} className="text-center" style={{ color: "var(--text-muted)" }}>Nenhuma tela na lista.</td>
                </tr>
              )}
              {telas.map((t) => {
                const nome = TITULOS[t.pagina] ?? t.titulo;
                return (
                  <tr key={t.pagina}>
                    <td className="font-semibold">{nome}</td>
                    <td>
                      <span
                        className="inline-flex text-xs font-semibold px-3 py-1 rounded-full border border-[var(--border)]"
                        style={{ color: t.aposentada ? "var(--aviso)" : "var(--positivo)" }}
                      >
                        {t.aposentada ? "Aposentada" : "No menu"}
                      </span>
                    </td>
                    <td>{quando(t.alterado_em)}</td>
                    <td>{t.alterado_por || "—"}</td>
                    <td className="whitespace-nowrap">
                      <a className="controle" href={enderecoDaTela(t.pagina)} aria-label={`Abrir ${nome}`}>
                        Abrir
                      </a>{" "}
                      <button
                        type="button"
                        className={t.aposentada ? "controle controle-primario" : "controle"}
                        disabled={mudar.isPending}
                        aria-label={`${t.aposentada ? "Voltar ao menu" : "Aposentar"}: ${nome}`}
                        onClick={() => aoMudar(t)}
                      >
                        {t.aposentada ? "Voltar ao menu" : "Aposentar"}
                      </button>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </section>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
