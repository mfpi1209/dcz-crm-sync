import { useState } from "react";
import {
  type GrupoMontado,
  type SecaoMontada,
  rotuloCurto,
  rotuloPagina,
  slugsDoGrupo,
  slugsNaOrdem,
} from "./permissoes";

/**
 * Caixas de permissão por página, agrupadas como no menu (editor da antiga: `_renderPermsGrouped`).
 * O estado (as páginas marcadas) mora no formulário que usa o editor; aqui só se desenha e se
 * pede a mudança.
 */

export function marcarTudo(secoes: SecaoMontada[], atual: Set<string>, desabilitado: boolean): Set<string> {
  return desabilitado ? atual : new Set([...atual, ...slugsNaOrdem(secoes)]);
}

export function limparTudo(secoes: SecaoMontada[], atual: Set<string>, desabilitado: boolean): Set<string> {
  if (desabilitado) return atual;
  const novo = new Set(atual);
  for (const s of slugsNaOrdem(secoes)) novo.delete(s);
  return novo;
}

export function BarraPermissoes({ onMarcarTudo, onLimpar }: { onMarcarTudo: () => void; onLimpar: () => void }) {
  return (
    <div className="flex flex-wrap gap-2 mb-3">
      <button type="button" className="controle" onClick={onMarcarTudo}>
        <span className="material-symbols-outlined text-[15px]" aria-hidden>done_all</span>
        Marcar tudo
      </button>
      <button type="button" className="controle" onClick={onLimpar}>
        <span className="material-symbols-outlined text-[15px]" aria-hidden>remove_done</span>
        Limpar seleção
      </button>
    </div>
  );
}

function Caixa({
  slug,
  rotulo,
  marcada,
  desabilitada,
  onAlternar,
  pequena,
}: {
  slug: string;
  rotulo: string;
  marcada: boolean;
  desabilitada: boolean;
  onAlternar: (slug: string) => void;
  pequena?: boolean;
}) {
  return (
    <label className={`flex items-center gap-2.5 py-1 px-2 rounded-lg select-none ${pequena ? "text-xs" : "text-[13px]"}`}>
      <input
        type="checkbox"
        value={slug}
        checked={marcada}
        disabled={desabilitada}
        onChange={() => onAlternar(slug)}
        className="w-3.5 h-3.5 shrink-0"
      />
      <span className="truncate flex-1">{rotulo}</span>
    </label>
  );
}

function Mestre({
  filhos,
  marcadas,
  desabilitada,
  onAlternar,
}: {
  filhos: string[];
  marcadas: Set<string>;
  desabilitada: boolean;
  onAlternar: (slug: string) => void;
}) {
  // Já nasce aberto se alguma aba individual estiver marcada.
  const [aberto, setAberto] = useState(() => filhos.some((c) => marcadas.has(c)));
  return (
    <>
      <div className="flex items-center">
        <div className="flex-1 min-w-0">
          <Caixa
            slug="disparador_whatsapp"
            rotulo={rotuloPagina("disparador_whatsapp")}
            marcada={marcadas.has("disparador_whatsapp")}
            desabilitada={desabilitada}
            onAlternar={onAlternar}
          />
        </div>
        <button
          type="button"
          className="botao-icone"
          title="Mostrar/ocultar abas individuais"
          aria-label="Mostrar/ocultar abas individuais"
          aria-expanded={aberto}
          onClick={() => setAberto((v) => !v)}
        >
          <span className="material-symbols-outlined text-[16px]" aria-hidden>
            {aberto ? "expand_less" : "expand_more"}
          </span>
        </button>
      </div>
      {aberto && (
        <div className="flex flex-col gap-px ml-4 pl-2" style={{ borderLeft: "1px solid var(--border)" }}>
          {filhos.map((c) => (
            <Caixa
              key={c}
              slug={c}
              rotulo={rotuloCurto(c)}
              marcada={marcadas.has(c)}
              desabilitada={desabilitada}
              onAlternar={onAlternar}
              pequena
            />
          ))}
        </div>
      )}
    </>
  );
}

function Grupo({
  g,
  marcadas,
  desabilitado,
  onAlternar,
  onAlternarGrupo,
}: {
  g: GrupoMontado;
  marcadas: Set<string>;
  desabilitado: boolean;
  onAlternar: (slug: string) => void;
  onAlternarGrupo: (g: GrupoMontado) => void;
}) {
  return (
    <div className="rounded-xl p-3" style={{ border: "1px solid var(--border)" }} data-grupo={g.slug}>
      <div className="flex items-center gap-1.5 mb-2 px-1">
        <span className="material-symbols-outlined text-[14px]" aria-hidden style={{ color: "var(--primary)" }}>
          {g.icon}
        </span>
        <p className="rotulo flex-1">{g.label}</p>
        {!desabilitado && (
          <button
            type="button"
            className="botao-icone"
            title="Marcar/Desmarcar todos deste grupo"
            aria-label={`Marcar ou desmarcar todos do grupo ${g.label}`}
            onClick={() => onAlternarGrupo(g)}
          >
            <span className="material-symbols-outlined text-[15px]" aria-hidden>done_all</span>
          </button>
        )}
      </div>
      <div className="flex flex-col gap-0.5">
        {g.itens.map((i) =>
          i.filhos ? (
            <Mestre key={i.slug} filhos={i.filhos} marcadas={marcadas} desabilitada={desabilitado} onAlternar={onAlternar} />
          ) : (
            <Caixa
              key={i.slug}
              slug={i.slug}
              rotulo={rotuloPagina(i.slug)}
              marcada={marcadas.has(i.slug)}
              desabilitada={desabilitado}
              onAlternar={onAlternar}
            />
          ),
        )}
      </div>
      {g.subItems && g.subItems.length > 0 && (
        <div className="mt-2 pt-2" style={{ borderTop: "1px solid var(--border-subtle)" }}>
          <p className="rotulo mb-1">Inclui</p>
          {g.subItems.map((s) => (
            <div key={s.label} className="flex items-center gap-1.5 text-xs py-0.5" style={{ color: "var(--text-muted)" }}>
              <span className="material-symbols-outlined text-[13px]" aria-hidden>{s.icon}</span>
              <span className="truncate">{s.label}</span>
            </div>
          ))}
        </div>
      )}
    </div>
  );
}

export function EditorPermissoes({
  secoes,
  marcadas,
  desabilitado,
  onMudar,
}: {
  secoes: SecaoMontada[];
  marcadas: Set<string>;
  desabilitado: boolean;
  onMudar: (novo: Set<string>) => void;
}) {
  function alternar(slug: string) {
    if (desabilitado) return;
    const novo = new Set(marcadas);
    if (novo.has(slug)) novo.delete(slug);
    else novo.add(slug);
    onMudar(novo);
  }
  function alternarGrupo(g: GrupoMontado) {
    const slugs = slugsDoGrupo(g);
    const todas = slugs.every((s) => marcadas.has(s));
    const novo = new Set(marcadas);
    for (const s of slugs) {
      if (todas) novo.delete(s);
      else novo.add(s);
    }
    onMudar(novo);
  }
  return (
    <div className="flex flex-col gap-4">
      {secoes.map((s) => (
        <div key={s.chave}>
          {s.label && (
            <p className="rotulo text-center mb-2">— {s.label} —</p>
          )}
          <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-3">
            {s.grupos.map((g) => (
              <Grupo
                key={g.slug}
                g={g}
                marcadas={marcadas}
                desabilitado={desabilitado}
                onAlternar={alternar}
                onAlternarGrupo={alternarGrupo}
              />
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}
