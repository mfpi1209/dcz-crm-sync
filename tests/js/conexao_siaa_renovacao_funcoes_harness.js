// Harness sem rede: funções habilitadas (repetição e espaçamento) x atividade no episódio.
// Uso: node tests/js/conexao_siaa_renovacao_funcoes_harness.js   (sai com código != 0 se falhar)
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



const kv = (c, rot) => { const m = c.match(new RegExp(rot + '<\/dt><dd>(.*?)<\/dd>')); assert(m, 'linha ' + rot + ' ausente'); return m[1]; };
const REP = 'Repetição automática', ESP = 'Espaçamento de pings em falhas', ATIV = 'Tentativas automáticas no episódio';

(async () => {
    let n = 0; const ok = (nome) => { n++; console.log('ok -', nome); };

    // 1) saudável, funções ativadas: aparecem sem episódio, com a ressalva de que não há atividade
    await carregar(status({ funcoes: { repeticao_automatica: true, espacamento_pings: true } }));
    let c = html('cs-renov-corpo');
    assert(/^Ativada /.test(kv(c, REP)) && /só age quando uma renovação automática falha/.test(kv(c, REP)), kv(c, REP));
    assert(/^Ativada /.test(kv(c, ESP)) && /só espaça pings/.test(kv(c, ESP)), kv(c, ESP));
    assert(!new RegExp(ATIV).test(c), 'sem episódio não há atividade');
    assert(!/agendada|próxima tentativa/i.test(c), 'habilitada não sugere tentativa agendada');
    ok('saudável: ativadas, sem atividade');

    // 2) saudável, funções desativadas
    await carregar(status({ funcoes: { repeticao_automatica: false, espacamento_pings: false } }));
    c = html('cs-renov-corpo');
    assert(kv(c, REP) === 'Desativada' && kv(c, ESP) === 'Desativada', c);
    ok('saudável: desativadas');

    // 3) episódio aberto: configuração e atividade em linhas distintas
    const ep = { id: 'ep-1', desde: '2026-11-19T09:00:00Z', modulos: ['financeiro'], motivo: 'sessao_expirada',
        tentativas_automaticas: 1, bloqueado: false, bloqueio_motivo: null, liberado_em: null,
        modulos_estado: { financeiro: { tentativas_automaticas: 1, bloqueado: false, bloqueio_motivo: null, resolvido: false } },
        modulos_visao: { financeiro: { estado: 'aguardando_tentativa', motivo: null, ultima_falha: 'tela_desconhecida',
            proxima_tentativa: '2026-11-19T10:06:00Z', proxima_verificacao: null,
            tentativas: { compartilhado: true, usadas: 1, limite: 3, restantes: 2 }, repeticao_ativa: true, acao_manual: false } },
        repeticao: { politica_ativa: true, limite: 3, execucoes: 1, saldo: 2, proxima_tentativa_em: '2026-11-19T10:06:00Z' } };
    await carregar(status({ episodio: ep, funcoes: { repeticao_automatica: true, espacamento_pings: true } }));
    c = html('cs-renov-corpo');
    assert(/^Ativada /.test(kv(c, REP)) && /^Ativada /.test(kv(c, ESP)));
    assert(/^1 de 3 usadas · 2 restante\(s\) · próxima tentativa /.test(kv(c, ATIV)), kv(c, ATIV));
    // episódio aberto sem tentativa agendada: a atividade diz isso, a função continua "Ativada"
    ep.repeticao.proxima_tentativa_em = null;
    await carregar(status({ episodio: ep, funcoes: { repeticao_automatica: true, espacamento_pings: true } }));
    c = html('cs-renov-corpo');
    assert(/nenhuma tentativa agendada/.test(kv(c, ATIV)) && /^Ativada /.test(kv(c, REP)));
    ok('episódio aberto: função x atividade');

    // 4) API antiga (sem funcoes) e informação parcial: "Não informado", nunca "Desativada"
    await carregar(status({}));
    c = html('cs-renov-corpo');
    assert(/Não informado/.test(kv(c, REP)) && /Não informado/.test(kv(c, ESP)), c);
    assert(!/Desativada/.test(c));
    await carregar(status({ funcoes: { repeticao_automatica: true, espacamento_pings: null } }));
    c = html('cs-renov-corpo');
    assert(/^Ativada /.test(kv(c, REP)) && /Não informado/.test(kv(c, ESP)));
    await carregar(status({ funcoes: null }));
    assert(/Não informado/.test(kv(html('cs-renov-corpo'), REP)));
    ok('API antiga ou ausente: Não informado');

    console.log('\n' + n + ' verificações passaram.');
})().catch(e => { console.error('FALHOU:', e); process.exit(1); });
