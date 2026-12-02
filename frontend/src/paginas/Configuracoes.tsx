import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import { api } from "../api";
import { Toast } from "../componentes/Toast";
import type { Aviso } from "../fixadas";
import { useMe } from "../me";
import { Periodos, type Periodo } from "./configuracoes/Periodos";
import { Regua, type ListaRegras } from "./configuracoes/Regua";
import { Usuarios, type ListaUsuarios } from "./configuracoes/Usuarios";

/**
 * Configurações (página `config`). Mesmas rotas e regras da tela antiga
 * (templates/partials/_config.html + static/js/config.js), com a edição das regras da régua,
 * que morava na tela Inteligência antiga (static/js/intelligence.js).
 *
 * Quando cada aba lê (igual à antiga): ao abrir, Ciclos e Turmas; ao clicar numa aba, só a dela
 * (também no clique em Ciclos e Turmas, que relê). Usuários e Régua só leem no clique. Nada
 * atualiza sozinho.
 */

type Aba = "ciclos" | "turmas" | "usuarios" | "regua";

const ABAS: { id: Aba; rotulo: string; soAdmin?: boolean }[] = [
  { id: "ciclos", rotulo: "Ciclos" },
  { id: "turmas", rotulo: "Turmas" },
  { id: "usuarios", rotulo: "Usuários", soAdmin: true },
  { id: "regua", rotulo: "Régua" },
];

export function Configuracoes() {
  const me = useMe();
  // A aba Usuários é só do admin (a antiga a escondia do resto).
  const admin = !!me.data?.nav.is_admin;
  const [aba, setAba] = useState<Aba>("ciclos");
  const [aviso, setAviso] = useState<Aviso | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 4000);
    return () => clearTimeout(t);
  }, [aviso]);

  const ciclos = useQuery({ queryKey: ["config", "ciclos"], queryFn: () => api<Periodo[]>("/api/ciclos") });
  const turmas = useQuery({ queryKey: ["config", "turmas"], queryFn: () => api<Periodo[]>("/api/turmas") });
  // Só leem quando se clica na aba (enabled: false), como a antiga.
  const usuarios = useQuery({ queryKey: ["config", "usuarios"], queryFn: () => api<ListaUsuarios>("/api/users"), enabled: false });
  const regras = useQuery({ queryKey: ["config", "regua"], queryFn: () => api<ListaRegras>("/api/comm/rules"), enabled: false });

  function escolher(id: Aba) {
    setAba(id);
    if (id === "ciclos") void ciclos.refetch();
    if (id === "turmas") void turmas.refetch();
    if (id === "usuarios") void usuarios.refetch();
    if (id === "regua") void regras.refetch();
  }

  const abas = ABAS.filter((a) => !a.soAdmin || admin);
  const carregando = (q: { isPending: boolean; isError: boolean }) => q.isPending && !q.isError;

  return (
    <div className="flex flex-col gap-6 max-w-7xl">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>Gerencie ciclos, turmas e parâmetros do sistema.</p>

      <div className="segmentado self-start" role="group" aria-label="Seção">
        {abas.map((a) => (
          <button key={a.id} type="button" aria-pressed={aba === a.id} onClick={() => escolher(a.id)}>
            {a.rotulo}
          </button>
        ))}
      </div>

      {aba === "ciclos" && (
        <Periodos
          tipo="ciclo"
          dados={ciclos.data}
          carregando={carregando(ciclos)}
          erroCarga={ciclos.error}
          recarregar={() => void ciclos.refetch()}
          avisar={setAviso}
        />
      )}
      {aba === "turmas" && (
        <Periodos
          tipo="turma"
          dados={turmas.data}
          carregando={carregando(turmas)}
          erroCarga={turmas.error}
          recarregar={() => void turmas.refetch()}
          avisar={setAviso}
        />
      )}
      {aba === "usuarios" && admin && (
        <Usuarios
          dados={usuarios.data}
          carregando={carregando(usuarios)}
          erroCarga={usuarios.error}
          recarregar={() => void usuarios.refetch()}
          avisar={setAviso}
        />
      )}
      {aba === "regua" && (
        <Regua
          dados={regras.data}
          carregando={carregando(regras)}
          erroCarga={regras.error}
          recarregar={() => void regras.refetch()}
          avisar={setAviso}
        />
      )}
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
