// Harness sem rede da visão por módulo da renovação (PR 4): DOM e fetch simulados.
// Uso: node tests/js/conexao_siaa_renovacao_visao_harness.js   (sai com código != 0 se falhar)
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const assert = require('assert');

class El {
    constructor(id) { this.id = id; this._html = ''; this.textContent = ''; this.value = '25'; this.checked = false;
        this.disabled = false; this.style = {}; this.children = []; this.className = '';
        this.classList = { add() {}, remove() {}, contains: () => false }; }
    set innerHTML(v) { this._html = String(v); }
    get innerHTML() { return this._html; }
    querySelectorAll() { return []; }
}
const els = {};
const document = {
    hidden: false,
    getElementById(id) { return els[id] || (els[id] = new El(id)); },
    createElement() {
        const d = { _t: '' };
        Object.defineProperty(d, 'textContent', { set(v) { d._t = v; }, get() { return d._t; } });
        Object.defineProperty(d, 'innerHTML', { get() { return String(d._t).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;'); } });
        return d;
    },
    querySelectorAll() { return []; },
};

const calls = [];
const sv = { status: null, exec: [], liberar: null, confirmar: true, confirms: [] };
const MOD_OK = { coleta: 'ok', http: 200, publicacao: 'ok', vinculo: null, sessao_validada: true };
const MOD_FALHOU = { coleta: 'falhou', http: null, publicacao: 'nao_executada', vinculo: null, sessao_validada: false };
const MOD_ZERO = { coleta: 'nao_executada', http: null, publicacao: 'nao_executada', vinculo: null, sessao_validada: null };
function exec(over) {
    return Object.assign({ id: 'rn-1', tipo: 'automatica', estado: 'concluida',
        gatilho: { modulos: ['academico'], motivo: 'sessao_expirada' },
        criada_em: '2026-11-19T10:00:00Z', inicio: '2026-11-19T10:00:05Z', fim: '2026-11-19T10:03:00Z', duracao_ms: 170000,
        ultimo_progresso: null, janela_fechou_durante: false, login: 'ok', erro: null, proxima_acao: 'nenhuma',
        modulos: { academico: Object.assign({}, MOD_OK), financeiro: Object.assign({}, MOD_OK) } }, over);
}
function status(over) {
    return Object.assign({ ok: true, gerado_em: '2026-11-19T10:05:00Z', estado: 'monitorando', motivo_estado: null,
        config: { ativa: true, suspensa: false, versao: 4, atualizada_em: null },
        executor: { visto_em: '2026-11-19T10:04:50Z', ocupado: false }, episodio: null,
        execucao_atual: null, ultima_execucao: null, ultima_renovacao_ok: null, proxima_acao: 'nenhuma' }, over);
}
const J = (st, obj) => Promise.resolve({ status: st, json: () => Promise.resolve(obj) });
function fetchFake(url, opts) {
    opts = opts || {};
    const method = opts.method || 'GET';
    const body = opts.body ? JSON.parse(opts.body) : undefined;
    calls.push({ method, url, body });
    const p = new URL(url, 'http://x').pathname.replace('/api/conexao-siaa', '');
    if (p === '/status') return J(200, { ok: true, modulos: {}, agenda: {}, pausa_manual: {}, worker: {} });
    if (p === '/historico') return J(200, { ok: true, itens: [], proximo_antes: null });
    if (p === '/renovacao/status') return J(200, sv.status);
    if (p === '/renovacao/execucoes') return J(200, { ok: true, itens: sv.exec, proximo_antes: null });
    if (p === '/renovacao/solicitar') return J(201, { ok: true, execucao: exec({ estado: 'pendente' }) });
    if (p === '/renovacao/liberar') return J(200, sv.liberar);
    return J(404, { ok: false, error: 'nao' });
}

const ctx = vm.createContext({
    document, console, URLSearchParams, URL, Date, Math, JSON, Promise, Uint8Array, parseInt, isNaN, setInterval, clearInterval,
    fetch: fetchFake,
});
ctx.window = { confirm: (m) => { sv.confirms.push(m); return sv.confirmar; }, crypto: require('crypto').webcrypto };
ctx.crypto = ctx.window.crypto;
vm.runInContext(fs.readFileSync(path.join(__dirname, '..', '..', 'static', 'js', 'conexao_siaa.js'), 'utf8'), ctx);
const run = (code) => vm.runInContext(code, ctx);
const settle = () => new Promise(r => setTimeout(r, 5));
const escritas = () => calls.filter(c => c.method !== 'GET');
const html = (id) => els[id].innerHTML;
// Linha <tr> da tabela que começa com o nome do módulo.
function linha(h, nome) {
    const m = h.split('<tr>').filter(t => t.indexOf('<td>' + nome + '</td>') === 0);
    assert(m.length >= 1, 'linha de ' + nome + ' não encontrada');
    return m[0];
}
async function carregar(st, execs) {
    sv.status = st; sv.exec = execs || [];
    await run('csRenovCarregarStatus()');
    await run('csRenovCarregarExecucoes(false)');
    await settle();
}


function episodio(visao, extra) {
    return Object.assign({ id: 'ep-1', desde: '2026-11-19T09:00:00Z', modulos: ['academico', 'financeiro'],
        motivo: 'sessao_expirada', tentativas_automaticas: 1, bloqueado: false, bloqueio_motivo: null, liberado_em: null,
        modulos_estado: { academico: { tentativas_automaticas: 1, bloqueado: false, bloqueio_motivo: null, resolvido: false },
                          financeiro: { tentativas_automaticas: 1, bloqueado: false, bloqueio_motivo: null, resolvido: false } },
        modulos_visao: visao }, extra || {});
}
function v(over) {
    return Object.assign({ estado: 'aguardando_primeira_tentativa', motivo: null, ultima_falha: null, proxima_tentativa: null,
        proxima_verificacao: null, tentativas: { compartilhado: false, usadas: 0, limite: 1, restantes: 1 },
        repeticao_ativa: false, acao_manual: false }, over);
}
const COMP = (u) => ({ compartilhado: true, usadas: u, limite: 3, restantes: 3 - u });

(async () => {
    let n = 0; const ok = (nome) => { n++; console.log('ok -', nome); };

    // 1) espera: próxima tentativa (login) distinta da verificação (ping); repetição ativa
    let ep = episodio({ financeiro: v({ estado: 'aguardando_tentativa', ultima_falha: 'tela_desconhecida',
        proxima_tentativa: '2026-11-19T10:06:00Z', tentativas: COMP(1), repeticao_ativa: true }) },
        { repeticao: { politica_ativa: true, limite: 3, execucoes: 1, saldo: 2 } });
    await carregar(status({ episodio: ep, estado: 'monitorando', motivo_estado: 'aguardando_repeticao', proxima_acao: 'aguardar' }));
    let c = html('cs-renov-corpo');
    let l = linha(c, 'Financeiro');
    assert(/Aguardando nova tentativa automática/.test(l), l);
    assert(/Tentativa \(login\):/.test(l) && !/Verificação \(ping\)/.test(l), l);
    assert(/tela não reconhecida/.test(l));
    assert(/1 de 3 usadas · 2 restante/.test(l));
    assert(/Tentativas automáticas no episódio<\/dt><dd>1 de 3 usadas · 2 restante/.test(c));
    assert(/Aguardando a próxima tentativa automática/.test(c));
    ok('espera: próxima tentativa, saldo e repetição ativa');

    // 2) bloqueio sem política: ação manual, verificação espaçada, repetição desativada
    ep = episodio({ financeiro: v({ estado: 'acao_manual', motivo: 'falha_login', ultima_falha: 'login_falhou', acao_manual: true,
        proxima_verificacao: { em: '2026-11-19T10:20:00Z', motivo: 'espacamento' },
        tentativas: { compartilhado: false, usadas: 1, limite: 1, restantes: 0 } }) },
        { bloqueado: true, bloqueio_motivo: 'falha_login', repeticao: { politica_ativa: false, limite: 3, execucoes: 1, saldo: 2 } });
    await carregar(status({ episodio: ep, estado: 'bloqueada', motivo_estado: 'episodio_bloqueado', proxima_acao: 'revisar_e_liberar',
        alvos: { renovar_agora: ['financeiro'], liberar: ['financeiro'], automatica: [] } }));
    c = html('cs-renov-corpo');
    l = linha(c, 'Financeiro');
    assert(/Ação manual necessária/.test(l) && /falha de login/.test(l));
    assert(/Verificação \(ping\):/.test(l) && /pings espaçados/.test(l) && !/Tentativa \(login\)/.test(l));
    assert(/Tentativa automática usada/.test(l));
    assert(/Tentativas automáticas no episódio<\/dt><dd>Uma tentativa automática por módulo/.test(c), 'desativada nunca aparece ativa');
    ok('bloqueio: ação manual e repetição desativada');

    // 3) recuperação parcial: acadêmico resolvido, financeiro aguardando
    ep = episodio({ academico: v({ estado: 'resolvido' }),
        financeiro: v({ estado: 'aguardando_tentativa', ultima_falha: 'coleta_falhou', proxima_tentativa: '2026-11-19T10:06:00Z',
            tentativas: COMP(1), repeticao_ativa: true }) }, { repeticao: { politica_ativa: true, limite: 3, execucoes: 1, saldo: 2 } });
    await carregar(status({ episodio: ep }));
    c = html('cs-renov-corpo');
    assert(/Resolvido/.test(linha(c, 'Acadêmico')) && /<td>—<\/td>/.test(linha(c, 'Acadêmico')));
    assert(/Aguardando nova tentativa/.test(linha(c, 'Financeiro')));
    ok('parcial: só o pendente aguarda');

    // 4) orçamento esgotado
    ep = episodio({ financeiro: v({ estado: 'acao_manual', motivo: 'orcamento_esgotado', ultima_falha: 'tela_desconhecida',
        acao_manual: true, tentativas: COMP(3), repeticao_ativa: true }) },
        { bloqueado: true, bloqueio_motivo: 'orcamento_esgotado', repeticao: { politica_ativa: true, limite: 3, execucoes: 3, saldo: 0 } });
    await carregar(status({ episodio: ep, estado: 'bloqueada', proxima_acao: 'revisar_e_liberar',
        alvos: { renovar_agora: ['financeiro'], liberar: ['financeiro'], automatica: [] } }));
    l = linha(html('cs-renov-corpo'), 'Financeiro');
    assert(/Ação manual necessária/.test(l) && /tentativas automáticas esgotadas/.test(l) && /3 de 3 usadas · 0 restante/.test(l));
    ok('orçamento esgotado');

    // 5) confirmação de recuperação
    ep = episodio({ financeiro: v({ estado: 'confirmando_recuperacao', tentativas: COMP(0), repeticao_ativa: true }) },
        { repeticao: { politica_ativa: true, limite: 3, execucoes: 0, saldo: 3 } });
    await carregar(status({ episodio: ep, motivo_estado: 'confirmando_recuperacao' }));
    l = linha(html('cs-renov-corpo'), 'Financeiro');
    assert(/Confirmando recuperação/.test(l) && /Verificação no ritmo normal/.test(l));
    ok('confirmação de recuperação');

    // 6) API antiga: sem modulos_visao nem repeticao -> tabela antiga, sem linha de repetição
    ep = episodio(undefined);
    delete ep.modulos_visao;
    ep.modulos_estado.financeiro = { tentativas_automaticas: 1, bloqueado: true, bloqueio_motivo: 'falha_login', resolvido: false };
    await carregar(status({ episodio: ep, estado: 'bloqueada' }));
    c = html('cs-renov-corpo');
    assert(/Situação no episódio/.test(c) && /Bloqueado/.test(linha(c, 'Financeiro')));
    assert(!/Tentativas automáticas no episódio/.test(c) && !/Última falha/.test(c));
    assert(/Repetição automática<\/dt><dd><span class="cs-muted">Não informado/.test(c));
    ok('API antiga: tabela antiga, sem repetição');

    console.log('\n' + n + ' verificações passaram.');
})().catch(e => { console.error('FALHOU:', e); process.exit(1); });
