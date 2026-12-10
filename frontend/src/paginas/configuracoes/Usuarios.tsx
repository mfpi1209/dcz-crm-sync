import { useMutation } from "@tanstack/react-query";
import { useMemo, useState } from "react";
import { ErroApi, api, apiResposta, navegador } from "../../api";
import type { Aviso } from "../../fixadas";
import { BarraPermissoes, EditorPermissoes, limparTudo, marcarTudo } from "./EditorPermissoes";
import { Janela } from "./Janela";
import {
  CATEGORIAS,
  CATEGORY_PRESETS,
  NIVEIS,
  montarSecoes,
  rotuloPagina,
  slugsNaOrdem,
  type SecaoMontada,
} from "./permissoes";

/**
 * Aba Usuários (só admin). Mesmas rotas, corpos e confirmações de static/js/config.js:
 * GET /api/users, POST /api/users, PUT /api/users/<id>, DELETE /api/users/<id>,
 * POST /api/users/<id>/entrar-como e POST /api/users/import-kommo.
 */

export interface Usuario {
  id: number;
  username: string;
  role: string;
  kommo_user_id?: number | null;
  email_cruzeiro?: string | null;
  categoria?: string | null;
  created_at?: string | null;
  pages?: string[];
}

export interface ListaUsuarios {
  users?: Usuario[];
  all_pages?: string[];
}

type Avisar = (a: Aviso) => void;

const textoErro = (e: unknown) => (e instanceof Error && e.message ? e.message : "Falha na operação");

const MAX_VISIVEIS = 3;

function Avatar({ u }: { u: Usuario }) {
  const origem = (u.username || "?").trim();
  const inicial = (origem.replace(/[^A-Za-z0-9]/g, "").charAt(0) || "?").toUpperCase();
  return (
    <span className="avatar" aria-hidden>
      {inicial}
    </span>
  );
}

function Permissoes({ u }: { u: Usuario }) {
  if (u.role === "admin") return <span className="selo" data-tom="ok">Acesso total</span>;
  const paginas = u.pages || [];
  if (!paginas.length) return <span className="text-xs" style={{ color: "var(--text-muted)" }}>Sem permissões</span>;
  const rotulos = paginas.map(rotuloPagina);
  const visiveis = rotulos.slice(0, MAX_VISIVEIS);
  const ocultas = rotulos.slice(MAX_VISIVEIS);
  return (
    <div className="flex flex-wrap gap-1 items-center">
      {visiveis.map((l, i) => (
        <span key={i} className="selo" data-tom="neutral">{l}</span>
      ))}
      {ocultas.length > 0 && (
        <span className="selo" data-tom="neutral" title={ocultas.join(", ")}>
          +{ocultas.length} {ocultas.length === 1 ? "permissão" : "permissões"}
        </span>
      )}
    </div>
  );
}

function Rotulo({ texto, children, className = "" }: { texto: string; children: React.ReactNode; className?: string }) {
  return (
    <label className={`block text-xs ${className}`} style={{ color: "var(--text-muted)" }}>
      <span className="block mb-1.5 font-medium">{texto}</span>
      {children}
    </label>
  );
}

function SeletorCategoria({
  valor,
  onMudar,
  onPreset,
}: {
  valor: string;
  onMudar: (v: string) => void;
  onPreset: () => void;
}) {
  return (
    <div className="flex items-stretch gap-2">
      <select className="controle flex-1 min-w-0" aria-label="Categoria" value={valor} onChange={(e) => onMudar(e.target.value)}>
        <option value="">— Nenhuma —</option>
        {CATEGORIAS.map((c) => (
          <option key={c} value={c}>{c}</option>
        ))}
      </select>
      <button type="button" className="controle" title="Aplicar preset de permissões da categoria" onClick={onPreset}>
        <span className="material-symbols-outlined text-[14px]" aria-hidden>auto_fix_high</span>
        Preset
      </button>
    </div>
  );
}

/** Preset: troca por completo as caixas que podem mudar (as demais ficam como estão). */
function aplicarPreset(
  categoria: string,
  secoes: SecaoMontada[],
  marcadas: Set<string>,
  desabilitado: boolean,
): { marcadas: Set<string>; aviso: { tipo: "erro" | "sucesso"; texto: string } } {
  if (!categoria) return { marcadas, aviso: { tipo: "erro", texto: "Selecione uma categoria antes de aplicar o preset." } };
  const paginas = CATEGORY_PRESETS[categoria];
  if (!paginas) return { marcadas, aviso: { tipo: "erro", texto: `Sem preset definido para "${categoria || "—"}"` } };
  const aviso = { tipo: "sucesso" as const, texto: `Preset "${categoria}" aplicado (${paginas.length} páginas marcadas).` };
  if (desabilitado) return { marcadas, aviso };
  const set = new Set(paginas);
  const novo = new Set(marcadas);
  for (const s of slugsNaOrdem(secoes)) {
    if (set.has(s)) novo.add(s);
    else novo.delete(s);
  }
  return { marcadas: novo, aviso };
}

/** Só as páginas das caixas que aparecem na tela, na ordem da tela (como a antiga as lê). */
function paginasEnviadas(secoes: SecaoMontada[], marcadas: Set<string>): string[] {
  return slugsNaOrdem(secoes).filter((s) => marcadas.has(s));
}

function JanelaNovoUsuario({
  todas,
  secoes,
  onFechar,
  onCriado,
  avisar,
}: {
  todas: string[];
  secoes: SecaoMontada[];
  onFechar: () => void;
  onCriado: () => void;
  avisar: Avisar;
}) {
  const [username, setUsername] = useState("");
  const [senha, setSenha] = useState("");
  const [kommo, setKommo] = useState("");
  const [email, setEmail] = useState("");
  const [categoria, setCategoria] = useState("");
  const [role, setRole] = useState("viewer");
  // A antiga abre o formulário com todas as páginas marcadas.
  const [marcadas, setMarcadas] = useState<Set<string>>(() => new Set(todas));
  const [erro, setErro] = useState<string | null>(null);

  const criar = useMutation({
    mutationFn: (corpo: Record<string, unknown>) =>
      api<{ error?: string }>("/api/users", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(corpo),
      }),
    onSuccess: (d) => {
      if (d?.error) {
        setErro(d.error);
        return;
      }
      avisar({ tipo: "sucesso", texto: "Usuário criado com sucesso" });
      onCriado();
    },
    onError: (e) => setErro(`Erro: ${textoErro(e)}`),
  });

  function enviar() {
    let nome = username.trim();
    const emailCruzeiro = email.trim() || null;
    if (!nome && emailCruzeiro) nome = emailCruzeiro;
    if (!nome || !senha) {
      setErro("Usuário e senha são obrigatórios");
      return;
    }
    const kommoTxt = kommo.trim();
    setErro(null);
    criar.mutate({
      username: nome,
      password: senha,
      role,
      pages: paginasEnviadas(secoes, marcadas),
      kommo_user_id: kommoTxt ? parseInt(kommoTxt, 10) : null,
      email_cruzeiro: emailCruzeiro,
      categoria: categoria || null,
    });
  }

  function preset() {
    const r = aplicarPreset(categoria, secoes, marcadas, false);
    setMarcadas(r.marcadas);
    if (r.aviso.tipo === "erro") setErro(r.aviso.texto);
    else {
      setErro(null);
      avisar(r.aviso);
    }
  }

  return (
    <Janela
      titulo="Novo usuário"
      onFechar={onFechar}
      rodape={
        <>
          <button type="button" className="controle" onClick={onFechar}>Cancelar</button>
          <button type="button" className="controle controle-primario" disabled={criar.isPending} onClick={enviar}>
            <span className="material-symbols-outlined text-[18px]" aria-hidden>check</span>
            {criar.isPending ? "Criando…" : "Criar usuário"}
          </button>
        </>
      }
    >
      <p className="text-xs mb-4" style={{ color: "var(--text-muted)" }}>Preencha os dados e selecione as permissões abaixo.</p>
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-4">
        <Rotulo texto="Usuário (login)">
          <input className="controle w-full" placeholder="login" autoComplete="off" autoFocus value={username} onChange={(e) => setUsername(e.target.value)} />
        </Rotulo>
        <Rotulo texto="Senha">
          <input type="password" className="controle w-full" placeholder="••••••" autoComplete="new-password" value={senha} onChange={(e) => setSenha(e.target.value)} />
        </Rotulo>
        <Rotulo texto="Kommo user ID">
          <input type="number" title="ID do Kommo. Consultor só do Bwipo: o número interno (a partir de 900000000) criado em Editar consultores, no Dashboard Comercial Bwipo." className="controle w-full" placeholder="Ex: 9876543" autoComplete="off" value={kommo} onChange={(e) => setKommo(e.target.value)} />
        </Rotulo>
        <Rotulo texto="E-mail Cruzeiro" className="sm:col-span-2">
          <input type="email" className="controle w-full" placeholder="nome@cruzeirodosul.edu.br" autoComplete="off" value={email} onChange={(e) => setEmail(e.target.value)} />
        </Rotulo>
        <Rotulo texto="Categoria">
          <SeletorCategoria valor={categoria} onMudar={setCategoria} onPreset={preset} />
        </Rotulo>
        <Rotulo texto="Nível">
          <select className="controle w-full" value={role} onChange={(e) => setRole(e.target.value)}>
            {NIVEIS.map((n) => (
              <option key={n.valor} value={n.valor}>{n.rotulo}</option>
            ))}
          </select>
        </Rotulo>
      </div>
      {/* Administrador não vê as caixas, mas o que estava marcado continua indo no corpo (como na antiga). */}
      <div className="mt-5" hidden={role === "admin"}>
        <p className="rotulo mb-3">Permissões por página</p>
        <BarraPermissoes
          onMarcarTudo={() => setMarcadas(marcarTudo(secoes, marcadas, false))}
          onLimpar={() => setMarcadas(limparTudo(secoes, marcadas, false))}
        />
        <EditorPermissoes secoes={secoes} marcadas={marcadas} desabilitado={false} onMudar={setMarcadas} />
      </div>
      {erro && (
        <p role="alert" className="mt-4 text-sm" style={{ color: "var(--negativo)" }}>
          {erro}
        </p>
      )}
    </Janela>
  );
}

function JanelaEditarUsuario({
  u,
  todas,
  secoes,
  onFechar,
  onSalvo,
  avisar,
}: {
  u: Usuario;
  todas: string[];
  secoes: SecaoMontada[];
  onFechar: () => void;
  onSalvo: () => void;
  avisar: Avisar;
}) {
  const [username, setUsername] = useState(u.username || "");
  const [senha, setSenha] = useState("");
  const [kommo, setKommo] = useState(u.kommo_user_id ? String(u.kommo_user_id) : "");
  const [email, setEmail] = useState(u.email_cruzeiro || "");
  const [categoria, setCategoria] = useState(u.categoria || "");
  const [role, setRole] = useState(NIVEIS.some((n) => n.valor === u.role) ? u.role : "viewer");
  const [marcadas, setMarcadas] = useState<Set<string>>(() => new Set(u.role === "admin" ? todas : u.pages || []));
  const [erro, setErro] = useState<string | null>(null);
  const admin = role === "admin";

  const salvar = useMutation({
    mutationFn: (corpo: Record<string, unknown>) =>
      api<{ error?: string }>(`/api/users/${u.id}`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(corpo),
      }),
    onSuccess: (d) => {
      if (d?.error) {
        setErro(d.error);
        return;
      }
      avisar({ tipo: "sucesso", texto: "Usuário atualizado" });
      onSalvo();
    },
    onError: (e) => setErro(`Erro: ${textoErro(e)}`),
  });

  function mudarNivel(v: string) {
    setRole(v);
    // Administrador tem tudo marcado e travado; ao voltar, o que estava marcado continua.
    if (v === "admin") setMarcadas(new Set(slugsNaOrdem(secoes)));
  }

  function enviar() {
    const kommoTxt = kommo.trim();
    const corpo: Record<string, unknown> = {
      username: username.trim(),
      role,
      pages: paginasEnviadas(secoes, marcadas),
      kommo_user_id: kommoTxt ? parseInt(kommoTxt, 10) : null,
      email_cruzeiro: email.trim() || null,
      categoria: categoria || null,
    };
    if (senha) corpo.password = senha;
    setErro(null);
    salvar.mutate(corpo);
  }

  function preset() {
    const r = aplicarPreset(categoria, secoes, marcadas, admin);
    setMarcadas(r.marcadas);
    if (r.aviso.tipo === "erro") setErro(r.aviso.texto);
    else {
      setErro(null);
      avisar(r.aviso);
    }
  }

  return (
    <Janela
      titulo={`Editar: ${u.username}`}
      largura="max-w-2xl"
      onFechar={onFechar}
      rodape={
        <>
          <button type="button" className="controle" onClick={onFechar}>Cancelar</button>
          <button type="button" className="controle controle-primario" disabled={salvar.isPending} onClick={enviar}>
            {salvar.isPending ? "Salvando…" : "Salvar alterações"}
          </button>
        </>
      }
    >
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-4">
        <Rotulo texto="Login (usuário no acesso)" className="sm:col-span-2">
          <input className="controle w-full" autoComplete="off" placeholder="ex: email@gmail.com" value={username} onChange={(e) => setUsername(e.target.value)} />
        </Rotulo>
        <Rotulo texto="Nova senha">
          <input type="password" className="controle w-full" autoComplete="new-password" placeholder="Vazio = manter" value={senha} onChange={(e) => setSenha(e.target.value)} />
        </Rotulo>
        <Rotulo texto="Kommo user ID">
          <input type="number" title="ID do Kommo. Consultor só do Bwipo: o número interno (a partir de 900000000) criado em Editar consultores, no Dashboard Comercial Bwipo." className="controle w-full" placeholder="ID do Kommo" value={kommo} onChange={(e) => setKommo(e.target.value)} />
        </Rotulo>
        <Rotulo texto="E-mail Cruzeiro">
          <input type="email" className="controle w-full" placeholder="nome@cruzeirodosul.edu.br" value={email} onChange={(e) => setEmail(e.target.value)} />
        </Rotulo>
        <Rotulo texto="Categoria">
          <SeletorCategoria valor={categoria} onMudar={setCategoria} onPreset={preset} />
        </Rotulo>
        <Rotulo texto="Nível">
          <select className="controle w-full" value={role} onChange={(e) => mudarNivel(e.target.value)}>
            {NIVEIS.map((n) => (
              <option key={n.valor} value={n.valor}>{n.rotulo}</option>
            ))}
          </select>
        </Rotulo>
      </div>
      {!admin && (
        <div className="mt-5">
          <p className="rotulo mb-3">Permissões por página</p>
          <BarraPermissoes
            onMarcarTudo={() => setMarcadas(marcarTudo(secoes, marcadas, false))}
            onLimpar={() => setMarcadas(limparTudo(secoes, marcadas, false))}
          />
          <EditorPermissoes secoes={secoes} marcadas={marcadas} desabilitado={false} onMudar={setMarcadas} />
        </div>
      )}
      {erro && (
        <p role="alert" className="mt-4 text-sm" style={{ color: "var(--negativo)" }}>
          {erro}
        </p>
      )}
    </Janela>
  );
}

export function Usuarios({
  dados,
  carregando,
  erroCarga,
  recarregar,
  avisar,
}: {
  dados: ListaUsuarios | undefined;
  carregando: boolean;
  erroCarga: unknown;
  recarregar: () => void;
  avisar: Avisar;
}) {
  const [busca, setBusca] = useState("");
  const [filtroCat, setFiltroCat] = useState("");
  const [novo, setNovo] = useState(false);
  const [edicao, setEdicao] = useState<Usuario | null>(null);
  const [erro, setErro] = useState<string | null>(null);
  const [msgImport, setMsgImport] = useState("");

  const usuarios = useMemo(() => dados?.users ?? [], [dados]);
  const todas = useMemo(() => dados?.all_pages ?? [], [dados]);
  const secoes = useMemo(() => montarSecoes(todas), [todas]);

  const visiveis = useMemo(() => {
    const q = busca.toLowerCase().trim();
    return usuarios.filter((u) => {
      const nome = (u.username || "").toLowerCase();
      const email = (u.email_cruzeiro || "").toLowerCase();
      const cat = u.categoria || "";
      if (q && !nome.includes(q) && !email.includes(q)) return false;
      if (filtroCat === "__none__" && cat !== "") return false;
      if (filtroCat && filtroCat !== "__none__" && cat !== filtroCat) return false;
      return true;
    });
  }, [usuarios, busca, filtroCat]);

  const total = usuarios.length;
  const rotuloContagem =
    total === 0
      ? "Nenhum usuário cadastrado"
      : visiveis.length === total
        ? `${total} usuário${total === 1 ? "" : "s"} cadastrado${total === 1 ? "" : "s"}`
        : `Mostrando ${visiveis.length} de ${total} usuários`;

  const entrarComo = useMutation({
    mutationFn: (u: Usuario) => api<{ ok?: boolean; error?: string; redirect?: string }>(`/api/users/${u.id}/entrar-como`, { method: "POST" }),
    onSuccess: (d) => {
      if (!d?.ok) {
        setErro(d?.error || "Não foi possível entrar como este usuário");
        return;
      }
      navegador.irPara(d.redirect || "/");
    },
    onError: (e) => setErro(`Erro: ${textoErro(e)}`),
  });

  const excluir = useMutation({
    mutationFn: async (u: Usuario) => {
      const r = await apiResposta(`/api/users/${u.id}`, { method: "DELETE" });
      const texto = await r.text();
      let corpo: { error?: string } = {};
      try {
        corpo = JSON.parse(texto);
      } catch {
        throw new Error("Não foi possível excluir o usuário. Recarregue a página e tente de novo.");
      }
      if (corpo.error) throw new Error(corpo.error);
    },
    onSuccess: () => {
      avisar({ tipo: "sucesso", texto: "Usuário excluído" });
      recarregar();
    },
    onError: (e) => {
      // Resposta sem mensagem do servidor (ex.: página de erro): o mesmo texto da antiga.
      const semMensagem = e instanceof ErroApi && e.message === `Erro ${e.status}` && e.status >= 500;
      setErro(semMensagem ? "Não foi possível excluir o usuário. Recarregue a página e tente de novo." : textoErro(e));
    },
  });

  const importar = useMutation({
    mutationFn: () =>
      api<{ ok?: boolean; summary?: string; error?: string }>("/api/users/import-kommo", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
      }),
    onMutate: () => setMsgImport("Importando do Kommo..."),
    onSuccess: (d) => {
      if (d?.ok) {
        avisar({ tipo: "sucesso", texto: d.summary ?? "" });
        setMsgImport(d.summary ?? "");
        recarregar();
      } else {
        setErro(d?.error || "Erro");
        setMsgImport(d?.error || "Erro");
      }
    },
    onError: (e) => {
      setErro(`Erro: ${textoErro(e)}`);
      setMsgImport(e instanceof ErroApi ? textoErro(e) : "Erro de conexão");
    },
  });

  function pedirEntrar(u: Usuario) {
    if (!window.confirm(`Entrar como "${u.username}"? Você verá o painel como esta pessoa até clicar em "Voltar para o admin".`)) return;
    setErro(null);
    entrarComo.mutate(u);
  }

  function pedirExclusao(u: Usuario) {
    if (!window.confirm(`Excluir o usuário "${u.username}"?`)) return;
    setErro(null);
    excluir.mutate(u);
  }

  const ocupado = entrarComo.isPending || excluir.isPending;

  return (
    <div className="flex flex-col gap-6">
      {erro && (
        <p role="alert" className="text-sm" style={{ color: "var(--negativo)" }}>
          {erro}
        </p>
      )}
      <section className="cartao overflow-hidden" aria-label="Usuários">
        <div className="flex flex-wrap items-center justify-between gap-3 px-5 pt-5 pb-3">
          <div>
            <h2 className="text-sm">Usuários</h2>
            <p className="text-xs" style={{ color: "var(--text-muted)" }}>
              {carregando ? "Carregando..." : rotuloContagem}
            </p>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <input
              className="controle w-64"
              placeholder="Buscar por nome ou e-mail..."
              aria-label="Buscar por nome ou e-mail"
              value={busca}
              onChange={(e) => setBusca(e.target.value)}
            />
            <select className="controle" aria-label="Filtrar por categoria" value={filtroCat} onChange={(e) => setFiltroCat(e.target.value)}>
              <option value="">Todas as categorias</option>
              {CATEGORIAS.map((c) => (
                <option key={c} value={c}>{c}</option>
              ))}
              <option value="__none__">Sem categoria</option>
            </select>
            <button type="button" className="controle" title="Recarregar lista" aria-label="Recarregar lista" onClick={recarregar}>
              <span className="material-symbols-outlined text-[17px]" aria-hidden>refresh</span>
            </button>
            <button type="button" className="controle controle-primario" onClick={() => setNovo(true)}>
              <span className="material-symbols-outlined text-[18px]" aria-hidden>person_add</span>
              Novo usuário
            </button>
          </div>
        </div>
        {!!erroCarga && (
          <p role="alert" className="px-5 pb-3 text-sm" style={{ color: "var(--negativo)" }}>
            Não foi possível carregar: {textoErro(erroCarga)}
          </p>
        )}
        <div className="overflow-x-auto">
          <table className="tabela-cartao text-left">
            <thead>
              <tr>
                <th className="text-left">Usuário</th>
                <th className="text-left">Categoria</th>
                <th className="text-left">Nível</th>
                <th className="text-left">Permissões</th>
                <th className="text-left">Criado em</th>
                <th className="text-right">Ações</th>
              </tr>
            </thead>
            <tbody>
              {carregando && (
                <tr><td colSpan={6} style={{ color: "var(--text-muted)" }}>Carregando...</td></tr>
              )}
              {!carregando && total === 0 && !erroCarga && (
                <tr><td colSpan={6} style={{ color: "var(--text-muted)" }}>Nenhum usuário cadastrado</td></tr>
              )}
              {visiveis.map((u) => (
                <tr key={u.id}>
                  <td>
                    <div className="flex items-center gap-2.5 min-w-0">
                      <Avatar u={u} />
                      <div className="min-w-0">
                        <div className="font-semibold truncate" style={{ color: "var(--text-primary)" }}>{u.username}</div>
                        {u.email_cruzeiro && (
                          <div className="text-xs truncate" style={{ color: "var(--text-muted)" }}>{u.email_cruzeiro}</div>
                        )}
                      </div>
                    </div>
                  </td>
                  <td>
                    {u.categoria ? (
                      <span className="selo" data-tom="neutral">{u.categoria}</span>
                    ) : (
                      <span className="text-xs" style={{ color: "var(--text-muted)" }}>—</span>
                    )}
                  </td>
                  <td>
                    <span className="selo" data-tom={u.role === "admin" ? "warn" : "neutral"}>
                      {u.role === "admin" ? "Admin" : u.role === "editor" ? "Editor" : "Viewer"}
                    </span>
                  </td>
                  <td><Permissoes u={u} /></td>
                  <td className="text-xs whitespace-nowrap" style={{ color: "var(--text-muted)" }}>{u.created_at || "—"}</td>
                  <td>
                    <div className="flex items-center justify-end gap-1">
                      <button
                        type="button"
                        className="botao-icone"
                        title="Entrar como este usuário"
                        aria-label={`Entrar como ${u.username}`}
                        disabled={ocupado}
                        onClick={() => pedirEntrar(u)}
                      >
                        <span className="material-symbols-outlined" aria-hidden>login</span>
                      </button>
                      <button
                        type="button"
                        className="botao-icone"
                        title="Editar usuário"
                        aria-label={`Editar ${u.username}`}
                        onClick={() => setEdicao(u)}
                      >
                        <span className="material-symbols-outlined" aria-hidden>edit</span>
                      </button>
                      <button
                        type="button"
                        className="botao-icone"
                        style={{ color: "var(--negativo)" }}
                        title="Excluir usuário"
                        aria-label={`Excluir ${u.username}`}
                        disabled={ocupado}
                        onClick={() => pedirExclusao(u)}
                      >
                        <span className="material-symbols-outlined" aria-hidden>delete</span>
                      </button>
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section className="cartao p-5" aria-label="Importar agentes">
        <h2 className="text-sm mb-2">Importar agentes</h2>
        <p className="text-xs mb-3" style={{ color: "var(--text-muted)" }}>
          Importar usuários como app_users (e-mail como login, senha padrão: eduit2026, permissão: Minha Performance). Re-importar atualiza login para e-mail.
        </p>
        <div className="flex flex-wrap items-center gap-3">
          <button type="button" className="controle controle-primario" disabled={importar.isPending} onClick={() => importar.mutate()}>
            Importar do Kommo
          </button>
          <span className="text-xs" style={{ color: "var(--text-muted)" }}>{msgImport}</span>
        </div>
      </section>

      {novo && (
        <JanelaNovoUsuario
          todas={todas}
          secoes={secoes}
          avisar={avisar}
          onFechar={() => setNovo(false)}
          onCriado={() => {
            setNovo(false);
            recarregar();
          }}
        />
      )}
      {edicao && (
        <JanelaEditarUsuario
          u={edicao}
          todas={todas}
          secoes={secoes}
          avisar={avisar}
          onFechar={() => setEdicao(null)}
          onSalvo={() => {
            setEdicao(null);
            recarregar();
          }}
        />
      )}
    </div>
  );
}
