// Harness do "Editar consultores" (bwipo_comercial.js): consultor interno (10/12).
// Funções reais extraídas do arquivo, modal/fetch/confirm simulados. Sai com 1 se falhar.
'use strict';
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const assert = require('assert');

const src = fs.readFileSync(path.join(__dirname, '..', '..', 'static', 'js', 'bwipo_comercial.js'), 'utf8').split('\r\n').join('\n');
function fn(nome) {
    const m = src.match(new RegExp('^function ' + nome + '\\(.*?^}\\n', 'ms'));
    if (!m) throw new Error('função não encontrada: ' + nome);
    return m[0];
}

function ambiente({ confirma = true, resposta }) {
    const ctx = {
        modal: null, enviados: [], toasts: [], recarregou: [], perguntas: [],
        _bwcEsc: (s) => String(s == null ? '' : s).replace(/[&<>"']/g, (c) => '&#' + c.charCodeAt(0) + ';'),
        _bwcNum: (n) => String(n),
        document: { getElementById: () => null },
        window: {},
        console,
    };
    ctx._bwcModal = (t, sub, html) => { ctx.modal = { t, sub, html }; };
    ctx.window.confirm = (q) => { ctx.perguntas.push(q); return confirma; };
    ctx._bwcSend = (url, metodo, corpo) => { ctx.enviados.push({ url, metodo, corpo }); return resposta(); };
    ctx.toast = (m, tipo) => ctx.toasts.push({ m, tipo });
    ctx._bwcConsRecarregar = (m) => ctx.recarregou.push(m);
    vm.createContext(ctx);
    vm.runInContext('let _bwcCons = null;\n' + fn('_bwcPintarConsultores') + fn('bwcCriarInterno'), ctx);
    return ctx;
}

const DADOS = {
    admin_sistema_uid: 8261837,
    consultores: [
        { id: 15352480, name: 'Rahi', email: 'r@x', interno: false, bwipo: [], hidden: false, excluido: false },
        { id: 900000000, name: 'Thalyta Ruf', email: 't@x', interno: true, bwipo: [{ id: 'bw1', name: 'Thalyta Ruf', match: 'interno', deals: 53 }], hidden: false, excluido: false },
    ],
    bwipo_sem_depara: [{ id: 'bw3', name: 'Dayane', email: 'd@x', deals: 35 }],
};

(async () => {
    // 1) lista: interno marcado como "Interno #", Kommo continua "Kommo #"; sem consultor tem o botão
    let c = ambiente({ resposta: () => Promise.resolve({ ok: true }) });
    vm.runInContext('_bwcCons = ' + JSON.stringify(DADOS) + '; _bwcPintarConsultores();', c);
    const h = c.modal.html;
    assert.ok(h.includes('Kommo #15352480'), 'Kommo # do consultor do Kommo');
    assert.ok(h.includes('Interno #900000000'), 'Interno # do consultor interno');
    assert.ok(!h.includes('Kommo #900000000'), 'interno não aparece como Kommo');
    assert.ok(h.includes("bwcCriarInterno('bw3'"), 'botão de criar interno no responsável sem consultor');
    assert.ok(h.includes('interno'), 'vínculo do interno identificado');

    // 2) criar: confirma, chama a rota, avisa o número para o login e recarrega
    c = ambiente({ resposta: () => Promise.resolve({ ok: true, id: 900000001, nome: 'Dayane', novo: true }) });
    await vm.runInContext("bwcCriarInterno('bw3', 'Dayane')", c);
    assert.deepStrictEqual(JSON.parse(JSON.stringify(c.enviados)), [{ url: '/api/bwipo/painel/consultor-interno', metodo: 'POST', corpo: { bwipo_user_id: 'bw3' } }]);
    assert.ok(c.perguntas[0].includes('Dayane'), 'pergunta cita o nome');
    assert.strictEqual(c.recarregou.length, 1);
    assert.ok(c.recarregou[0].includes('900000001'), 'mensagem traz o número para o login');

    // 3) cancelar não chama a rota
    c = ambiente({ confirma: false, resposta: () => { throw new Error('não devia chamar'); } });
    await vm.runInContext("bwcCriarInterno('bw3', 'Dayane')", c);
    assert.strictEqual(c.enviados.length, 0);

    // 4) erro da rota vira toast de erro, sem recarregar
    c = ambiente({ resposta: () => Promise.reject(new Error('já está ligado ao consultor #15352480')) });
    await vm.runInContext("bwcCriarInterno('bw3', 'Dayane')", c);
    assert.strictEqual(c.recarregou.length, 0);
    assert.deepStrictEqual(JSON.parse(JSON.stringify(c.toasts)), [{ m: 'já está ligado ao consultor #15352480', tipo: 'error' }]);

    console.log('ok');
})().catch((e) => { console.error(e); process.exit(1); });
