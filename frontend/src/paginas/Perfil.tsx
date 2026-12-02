import { useEffect, useState } from "react";
import { Toast } from "../componentes/Toast";
import { aplicarTema, temaAtual } from "../componentes/BarraTopo";
import type { Aviso } from "../fixadas";
import { useMe } from "../me";

/**
 * Meu Perfil (página `profile`). Mesmos dados da tela antiga (templates/partials/_profile.html
 * + static/js/profile.js): só leitura, vindos do /api/me, mais a escolha de tema (guardada
 * em localStorage "eduit-theme", a mesma chave do painel atual). Não grava nada no servidor.
 */

const FUNCOES: Record<string, string> = {
  admin: "Administrador",
  gestor: "Gestor",
  supervisor: "Supervisor",
  consultor: "Consultor",
  suporte: "Suporte",
  viewer: "Visualizador",
};

function iniciais(nome: string): string {
  const partes = nome.trim().split(/\s+/).filter(Boolean);
  const a = partes[0]?.[0] ?? "";
  const b = partes.length > 1 ? (partes[partes.length - 1]?.[0] ?? "") : "";
  return (a + b).toUpperCase() || nome.slice(0, 2).toUpperCase() || "–";
}

function Linha({ rotulo, valor }: { rotulo: string; valor: string }) {
  return (
    <div className="flex items-center justify-between text-xs">
      <span style={{ color: "var(--text-muted)" }}>{rotulo}</span>
      <span className="font-semibold tabular-nums" data-valor={rotulo}>
        {valor}
      </span>
    </div>
  );
}

function Leitura({ rotulo, valor }: { rotulo: string; valor: string }) {
  return (
    <label className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--text-muted)" }}>
      {rotulo}
      <input readOnly className="controle w-full mt-1.5 text-sm font-medium normal-case tracking-normal" value={valor} />
    </label>
  );
}

export function Perfil() {
  const me = useMe();
  const [tema, setTema] = useState(temaAtual);
  const [aviso, setAviso] = useState<Aviso | null>(null);
  useEffect(() => {
    if (!aviso) return;
    const t = setTimeout(() => setAviso(null), 1800);
    return () => clearTimeout(t);
  }, [aviso]);

  if (me.isPending) {
    return (
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>
        Carregando...
      </p>
    );
  }
  if (me.isError || !me.data) {
    return (
      <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
        Não foi possível carregar o perfil: {me.error instanceof Error ? me.error.message : "erro"}
      </p>
    );
  }

  const d = me.data;
  const nome = d.username || "—";
  const funcao = FUNCOES[d.role] ?? (d.role || "—");
  const uid = d.user_id != null ? String(d.user_id) : "—";
  const kommo = d.kommo_user_id != null && String(d.kommo_user_id) !== "" ? String(d.kommo_user_id) : "—";
  const categoria = d.categoria || "—";

  function escolher(novo: "dark" | "light") {
    if (temaAtual() !== novo) aplicarTema(novo);
    setTema(novo);
    setAviso({ tipo: "sucesso", texto: novo === "dark" ? "Modo escuro ativado" : "Modo claro ativado" });
  }

  const botaoTema = (valor: "dark" | "light", titulo: string, texto: string) => (
    <button
      type="button"
      className="cartao p-4 text-left"
      aria-pressed={tema === valor}
      style={tema === valor ? { boxShadow: "0 0 0 2px var(--primary) inset", borderColor: "var(--primary)" } : undefined}
      onClick={() => escolher(valor)}
    >
      <span className="block text-sm font-bold">{titulo}</span>
      <span className="block text-[11px] mt-1" style={{ color: "var(--text-muted)" }}>
        {texto}
      </span>
    </button>
  );

  return (
    <div className="flex flex-col gap-5 max-w-5xl">
      <p className="text-sm" style={{ color: "var(--text-muted)" }}>
        Gerencie suas informações e preferências.
      </p>
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-5">
        <section className="cartao p-6 flex flex-col items-center text-center gap-3" aria-label="Identidade">
          <div
            aria-hidden
            className="w-24 h-24 rounded-full flex items-center justify-center text-3xl font-extrabold text-white"
            style={{ background: "var(--primary)" }}
          >
            {iniciais(nome)}
          </div>
          <h2 className="text-lg font-bold">{nome}</h2>
          <p className="text-[10px] font-bold uppercase tracking-[0.2em]" style={{ color: "var(--primary)" }}>
            {funcao.toUpperCase()}
          </p>
          <div className="w-full flex flex-col gap-3 pt-3 border-t" style={{ borderColor: "var(--border)" }}>
            <Linha rotulo="ID do usuário" valor={uid} />
            <Linha rotulo="Kommo User" valor={kommo} />
            <Linha rotulo="Categoria" valor={categoria} />
          </div>
        </section>

        <div className="lg:col-span-2 flex flex-col gap-5">
          <section className="cartao p-6" aria-label="Dados da conta">
            <div className="flex items-center mb-4">
              <h2 className="text-sm">Dados da conta</h2>
              <span className="ml-auto text-[10px] font-bold uppercase tracking-[0.15em]" style={{ color: "var(--text-muted)" }}>
                somente leitura
              </span>
            </div>
            <div className="grid grid-cols-1 md:grid-cols-2 gap-4">
              <Leitura rotulo="Usuário" valor={nome} />
              <Leitura rotulo="Função" valor={funcao} />
              <Leitura rotulo="ID" valor={uid} />
              <Leitura rotulo="Categoria comercial" valor={categoria} />
            </div>
            <p className="mt-4 text-[11px] leading-relaxed" style={{ color: "var(--text-secondary)" }}>
              Para alterar usuário, função ou categoria, peça ao <strong>administrador</strong> do sistema. Suas permissões de
              página são reavaliadas a cada login.
            </p>
          </section>

          <section className="cartao p-6" aria-label="Aparência">
            <h2 className="text-sm mb-4">Aparência</h2>
            <div className="grid grid-cols-2 gap-3">
              {botaoTema("light", "Modo claro", "Fundo branco, alto contraste para uso diurno.")}
              {botaoTema("dark", "Modo escuro", "Conforto visual em ambientes com pouca luz.")}
            </div>
          </section>

          <section className="cartao p-6" aria-label="Sessão">
            <h2 className="text-sm mb-4">Sessão</h2>
            <div className="flex flex-col sm:flex-row sm:items-center gap-3">
              <p className="text-xs flex-1 leading-relaxed" style={{ color: "var(--text-secondary)" }}>
                Encerre a sessão para forçar novo login. Isso limpa cookies e cache local da aplicação.
              </p>
              <a href="/trocar-senha" className="controle">
                Trocar minha senha
              </a>
              <a href="/logout" className="controle" style={{ color: "var(--negativo)" }}>
                Sair da conta
              </a>
            </div>
          </section>
        </div>
      </div>
      <Toast aviso={aviso} onFechar={() => setAviso(null)} />
    </div>
  );
}
