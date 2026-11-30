import { type Ref, useEffect, useState } from "react";
import { useAvisosNaoLidos } from "../avisos";
import { MAX_FIXADAS, useFixadas } from "../fixadas";
import { Toast } from "./Toast";

type Tema = "dark" | "light";

export function temaAtual(): Tema {
  return document.documentElement.classList.contains("dark") ? "dark" : "light";
}

/** Mesma chave do painel atual (eduit-theme), para o tema valer nos dois. */
export function aplicarTema(novo: Tema) {
  const html = document.documentElement;
  html.classList.remove("dark", "light");
  html.classList.add(novo);
  try {
    localStorage.setItem("eduit-theme", novo);
  } catch {
    /* navegador sem armazenamento: vale só nesta aba */
  }
}

/** Estrela da tela aberta. Só aparece quando as fixadas carregaram. */
function Estrela({ pagina }: { pagina: string }) {
  const { dados, fixada, alternar } = useFixadas();
  if (!dados) return null;
  const ativa = fixada(pagina);
  const cheio = !ativa && dados.fixadas.length >= MAX_FIXADAS;
  return (
    <button
      type="button"
      className="botao-icone"
      aria-pressed={ativa}
      aria-label={ativa ? "Desafixar esta tela" : "Fixar esta tela"}
      title={cheio ? `Máximo de ${MAX_FIXADAS} fixadas` : ativa ? "Tirar das fixadas" : "Fixar no menu"}
      disabled={cheio}
      onClick={() => alternar(pagina)}
    >
      <span className={`material-symbols-outlined ${ativa ? "icone-cheio text-primary" : ""}`} aria-hidden>
        star
      </span>
    </button>
  );
}

function Sino() {
  const n = useAvisosNaoLidos();
  return (
    <a
      href="/#avisos"
      className="botao-icone"
      aria-label={n ? `Avisos, ${n} não lidos` : "Avisos"}
      title="Avisos (abre no painel atual)"
    >
      <span className="material-symbols-outlined" aria-hidden>notifications</span>
      {n > 0 && (
        <span data-bolinha className="bolinha" aria-hidden>
          {n > 99 ? "99+" : n}
        </span>
      )}
    </a>
  );
}

function BotaoTema() {
  const [tema, setTema] = useState<Tema>(temaAtual);
  // Outra tela (Meu Perfil) também troca o tema: acompanha a classe do <html>.
  useEffect(() => {
    const obs = new MutationObserver(() => setTema(temaAtual()));
    obs.observe(document.documentElement, { attributes: true, attributeFilter: ["class"] });
    return () => obs.disconnect();
  }, []);
  const proximo: Tema = tema === "dark" ? "light" : "dark";
  return (
    <button
      type="button"
      className="botao-icone"
      aria-label={proximo === "light" ? "Mudar para tema claro" : "Mudar para tema escuro"}
      title={proximo === "light" ? "Tema claro" : "Tema escuro"}
      onClick={() => {
        aplicarTema(proximo);
        setTema(proximo);
      }}
    >
      <span className="material-symbols-outlined" aria-hidden>
        {tema === "dark" ? "light_mode" : "dark_mode"}
      </span>
    </button>
  );
}

/** Aviso ao fixar/desafixar: confirmação ou erro (a estrela já voltou ao estado anterior). */
function AvisoFixadas() {
  const { aviso, fecharAviso } = useFixadas();
  return <Toast aviso={aviso} onFechar={fecharAviso} />;
}

/**
 * Barra de cima de cada tela: no celular, o botão que abre a gaveta do menu;
 * grupo (pequeno) e título; à direita o aviso das fixadas, a estrela (só em
 * tela migrada: `pagina`), o sino de avisos e o tema.
 */
export function BarraTopo({
  titulo,
  grupo,
  pagina,
  menuAberto,
  onMenu,
  refMenu,
}: {
  titulo: string;
  grupo?: string;
  pagina?: string;
  menuAberto: boolean;
  onMenu: () => void;
  refMenu?: Ref<HTMLButtonElement>;
}) {
  return (
    <header
      aria-label="Barra da tela"
      className="sticky top-0 z-20 flex items-center justify-between gap-4 px-4 md:px-8 py-3 border-b"
      style={{ borderColor: "var(--border-subtle)", background: "var(--bg-main)" }}
    >
      <div className="flex items-center gap-3 min-w-0">
        <button
          ref={refMenu}
          type="button"
          className="botao-icone md:hidden shrink-0"
          aria-label="Menu"
          aria-expanded={menuAberto}
          aria-controls="menu-lateral"
          onClick={onMenu}
        >
          {/* Só o ícone no celular: sobra espaço para o título. */}
          <span className="material-symbols-outlined" aria-hidden>
            {menuAberto ? "close" : "menu"}
          </span>
        </button>
        <div className="min-w-0">
          {grupo && (
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>
              {grupo}
            </p>
          )}
          <h1 className="text-lg md:text-xl truncate">{titulo}</h1>
        </div>
      </div>
      <div className="flex items-center gap-1 shrink-0">
        <AvisoFixadas />
        {pagina && <Estrela pagina={pagina} />}
        <Sino />
        <BotaoTema />
      </div>
    </header>
  );
}
