let _bpPreview = null;
let _bpLinhas = [];
let _bpGlobais = [];
let _bpPorCurso = {};
let _bpMenuFor = null;
let _bpMenuBtn = null;
let _bpSort = { col: 'final', dir: 'desc' };
let _bpCursosAbertos = false;

function loadPrecosBwipo() {
    bpPainel();
    if (!window._bpMenuBound) {
        document.addEventListener('click', bpFecharMenu);
        window.addEventListener('scroll', bpPosicionarMenu, true);
        window.addEventListener('resize', bpPosicionarMenu);
        window._bpMenuBound = true;
    }
}

function _bpEsc(s) {
    return String(s ?? '').replace(/[&<>"']/g, ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch]));
}

function _bpMoney(n) {
    if (n == null || n === '') return '—';
    return Number(n).toLocaleString('pt-BR', { style: 'currency', currency: 'BRL' });
}

function _bpFile() {
    const input = document.getElementById('bp-file');
    return input && input.files && input.files[0];
}

// ── Pós-Graduação (18/11): CRM pelo SKU_CRM e sites Wix pelas rotas de Pós ──
let _bpPosPreview = null;

const _bpPosSites = {
    wix: ['Site Cruzeiro', '/api/listar_campos_wix_pos', '/api/atualizar_wix_pos_canais'],
    wix2: ['Eduit-ead', '/api/listar_campos_wix2_pos', '/api/atualizar_wix2_pos_canais'],
    wix3: ['Eduit New', '/api/listar_campos_wix3_pos', '/api/atualizar_wix3_pos_canais'],
    eduit: ['eduit.com.br', '/api/listar_campos_site_eduit_pos', '/api/atualizar_site_eduit_pos_canais'],
};

function _bpFilePos() {
    const input = document.getElementById('bp-file-pos');
    return input && input.files && input.files[0];
}

function _bpPosBotoes(travar) {
    ['bp-pos-btn-crm', 'bp-pos-btn-teste', 'bp-pos-btn-site', 'bp-pos-site', 'bp-pos-canal-site'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.disabled = travar;
    });
}

async function bpArquivoPos() {
    const file = _bpFilePos();
    const nota = document.getElementById('bp-pos-nota');
    if (!file || !nota) return;
    document.getElementById('bp-file-pos-name').textContent = file.name;
    nota.textContent = 'Lendo a planilha de Pós e cruzando com o CRM…';
    _bpPosBotoes(true);
    const body = new FormData();
    body.append('file', file);
    const res = await fetch('/api/bwipo-precos/pos/preview', { method: 'POST', body });
    const data = await res.json().catch(() => ({}));
    if (!res.ok || !data.ok) {
        nota.textContent = data.error || 'Falha ao ler a planilha de Pós.';
        bpLog('Pós', data.error || 'Falha ao ler a planilha.', 'erro');
        return;
    }
    _bpPosPreview = data;
    nota.textContent = `${data.cursos} cursos × duração. No CRM: ${data.atualizar} com produto, ${data.sem_produto} sem produto (não são criados).`;
    const canais = _bpSemValorSiaa(data.canais);
    // Cota "Valor SIAA" (02/12): opcional, vem desmarcada.
    document.getElementById('bp-pos-canais').innerHTML = (data.canais || []).map(c =>
        `<label class="inline-flex items-center gap-1"><input type="checkbox" class="bp-pos-canal" value="${_bpEsc(c.canal)}" ${c.canal === _BP_SIAA ? '' : 'checked'}> ${_bpEsc(c.label || c.canal)}</label>`
    ).join('');
    bpPosSemCota();
    const sel = document.getElementById('bp-pos-canal-site');
    sel.innerHTML = '<option value="">Canal do site</option>' + _bpOpcaoSiaa() + canais.map(c =>
        `<option value="${_bpEsc(c.canal)}">${_bpEsc(c.label || c.canal)}</option>`
    ).join('');
    sel.value = canais.length === 1 ? canais[0].canal : '';
    document.getElementById('bp-pos-wrap').classList.remove('hidden');
    bpLog('Pós', `Planilha lida: ${data.cursos} cursos × duração, ${data.atualizar} com produto no CRM, ${data.sem_produto} sem produto.`, 'info');
    if (data.inativos) bpLog('Pós', `${data.inativos} com STATUS_CRM Inativo: ficam de fora.`, 'info');
    if ((data.sem_sku || []).length) bpLog('Pós', `Sem SKU_CRM (ficam de fora): ${data.sem_sku.join(', ')}`, 'erro');
    if ((data.conflitos || []).length) bpLog('Pós', `Valores diferentes para o mesmo SKU e canal: ${data.conflitos.join(', ')}`, 'erro');
    const sem = (data.linhas || []).filter(l => l.acao === 'sem_produto');
    if (sem.length) bpLog('Pós', `Sem produto no CRM: ${sem.map(l => l.sku).join(', ')}`, 'erro');
    if (data.renomear) {
        const ex = (data.renomear_exemplos || []).map(r => `"${r.de}" → "${r.para}"`).join('; ');
        bpLog('Pós', `${data.renomear} produtos vão ter o nome corrigido pela coluna CURSOS (acento e maiúsculas). Ex.: ${ex}`, 'info');
    }
    if (data.amostra) {
        const a = data.amostra;
        bpLog('Pós', `Produto de Pós no CRM (ex.: ${a.produto}): nível ${a.level || '—'}, cotas ${(a.cotas || []).join(', ') || '—'}.`, 'info');
    }
    _bpPosBotoes(false);
    await bpPosCampos();
}

async function bpPosCampos() {
    const box = document.getElementById('bp-pos-campos');
    const site = _bpPosSites[document.getElementById('bp-pos-site').value];
    if (!box || !site) return;
    box.innerHTML = '<span class="text-[var(--text-muted)]">Carregando campos…</span>';
    const res = await fetch(site[1]);
    const campos = await res.json().catch(() => []);
    box.innerHTML = '<span class="text-[var(--text-muted)]">Campos que recebem o preço:</span>' + (Array.isArray(campos) ? campos : []).map(c =>
        `<label class="inline-flex items-center gap-1"><input type="checkbox" class="bp-pos-campo" value="${_bpEsc(c.key)}" ${c.key === 'mix' ? '' : 'checked'}> ${_bpEsc(c.label || c.key)}</label>`
    ).join('');
}

// Sem cota (01/12): só o PREÇO SIAA vai para o produto; as cotas do CRM ficam.
function _bpPosSemCota() {
    const el = document.getElementById('bp-pos-sem-cota');
    return !!(el && el.checked);
}

function bpPosSemCota() {
    const sem = _bpPosSemCota();
    document.querySelectorAll('.bp-pos-canal').forEach(i => { i.disabled = sem; });
}

async function bpPosAplicar(teste) {
    const file = _bpFilePos();
    if (!file || !_bpPosPreview) return;
    const semCota = _bpPosSemCota();
    const canais = semCota ? [] : [...document.querySelectorAll('.bp-pos-canal:checked')].map(i => i.value);
    if (!semCota && !canais.length) {
        bpLog('Pós · CRM', 'Nenhuma cota escolhida.', 'erro');
        return;
    }
    const nomes = semCota
        ? ['nenhuma (só o PREÇO SIAA; as cotas do CRM ficam como estão)']
        : canais.map(c => { const x = (_bpPosPreview.canais || []).find(k => k.canal === c); return (x && x.label) || c; });
    const alvo = teste ? (_bpPosPreview.linhas || []).find(l => l.acao === 'atualizar') : null;
    if (teste && !alvo) {
        bpLog('Pós · CRM', 'Nenhum produto de Pós com SKU no CRM para testar.', 'erro');
        return;
    }
    const pergunta = teste
        ? `Atualizar só "${alvo.curso} · ${alvo.duracao}" (SKU ${alvo.sku}) no CRM? Cotas: ${nomes.join(', ')}. Depois confira o produto no Bwipo.`
        : `Atualizar ${_bpPosPreview.atualizar} produtos de Pós no CRM? Cotas: ${nomes.join(', ')}. Produto que não existe não é criado.`;
    if (!window.confirm(pergunta)) return;
    bpLog('Pós · CRM', teste ? `Teste em 1 produto: ${alvo.curso} · ${alvo.duracao}.` : `Começou. ${_bpPosPreview.atualizar} produtos. Cotas: ${nomes.join(', ')}.`, 'info');
    _bpPosBotoes(true);
    const body = new FormData();
    body.append('file', file);
    body.append('canais', JSON.stringify(canais));
    if (semCota) body.append('sem_cota', '1');
    if (teste) body.append('so_sku', alvo.sku);
    try {
        const res = await fetch('/api/bwipo-precos/pos/aplicar', { method: 'POST', body });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || !data.ok) {
            bpLog('Pós · CRM', data.error || `Falha ao aplicar (HTTP ${res.status}).`, 'erro');
            return;
        }
        // Roda em segundo plano no servidor; aqui só acompanha (18/11).
        let desde = 0;
        let ultimoAviso = 0;
        while (true) {
            await new Promise(ok => setTimeout(ok, 2000));
            const st = await fetch(`/api/bwipo-precos/pos/aplicar/${encodeURIComponent(data.job_id)}?desde=${desde}`);
            const job = await st.json().catch(() => ({}));
            if (!st.ok || !job.ok) {
                bpLog('Pós · CRM', job.error || `Perdi o acompanhamento (HTTP ${st.status}). A subida pode seguir no servidor.`, 'erro');
                return;
            }
            (job.resultados || []).forEach(r => {
                const nome = `${r.curso || ''} · ${r.duracao || ''}`;
                if (r.ok) bpLog('Pós · CRM', r.nome_antes ? `${nome} — atualizado; nome: "${r.nome_antes}" → "${r.nome}"` : `${nome} — atualizado`, 'ok');
                else if (r.acao === 'erro') bpLog('Pós · CRM', `${nome} — ${r.erro || 'erro'}`, 'erro');
            });
            desde += (job.resultados || []).length;
            if (job.status === 'erro') {
                bpLog('Pós · CRM', `Parou: ${job.erro || 'erro'}.`, 'erro');
                return;
            }
            if (job.status === 'fim') {
                const r = job.resumo || {};
                bpLog('Pós · CRM', `Fechou. ${r.ok || 0} ok, ${r.erro || 0} erro, ${r.sem_produto || 0} sem produto.`, r.erro ? 'erro' : 'ok');
                return;
            }
            if (job.feitos - ultimoAviso >= 50) {
                ultimoAviso = job.feitos;
                bpLog('Pós · CRM', `Andamento: ${job.feitos} de ${job.total}.`, 'info');
            }
        }
    } catch (e) {
        bpLog('Pós · CRM', e.message || 'Falhou.', 'erro');
    } finally {
        _bpPosBotoes(false);
    }
}

async function bpPosAtualizarSite() {
    const file = _bpFilePos();
    const site = _bpPosSites[document.getElementById('bp-pos-site').value];
    if (!file || !_bpPosPreview || !site) return;
    const nome = `${site[0]} · Pós`;
    const canal = _bpCanalAlvoPos(document.getElementById('bp-pos-canal-site').value);
    if (!canal) {
        bpLog(nome, 'Escolha o canal do site ao lado do botão.', 'erro');
        return;
    }
    const campos = [...document.querySelectorAll('.bp-pos-campo:checked')].map(i => i.value);
    if (!campos.length) {
        bpLog(nome, 'Marque ao menos um campo do site.', 'erro');
        return;
    }
    if (!window.confirm(`Atualizar a Pós de ${site[0]} (campos ${campos.join(', ')}) com ${_bpDescreveValor(canal)}?`)) return;
    bpLog(nome, `Começou. Campos ${campos.join(', ')}; o valor é ${_bpDescreveValor(canal)}.`, 'info');
    _bpPosBotoes(true);
    const body = new FormData();
    body.append('file', file);
    body.append('mapping', JSON.stringify(campos.map(campo => ({ campo, canal: canal.canal }))));
    try {
        const res = await fetch(site[2], { method: 'POST', body });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.error) {
            bpLog(nome, data.error || 'Falhou.', 'erro');
            return;
        }
        // eduit.com.br (02/12) devolve também linhas, iguais e o que não casou.
        (data.linhas || []).forEach(l => bpLog(nome, `${l.chave}: ${l.de == null ? '—' : l.de} → ${l.para}`, 'ok'));
        // eduit.com.br (08/12): durações iguais às da planilha.
        if ((data.ajustes || []).length) bpLog(nome, `Durações como na planilha: ${data.ajustes.join('; ')}`, 'ok');
        if ((data.sem_preco || []).length) bpLog(nome, `Fora da planilha (não mudou): ${data.sem_preco.join(', ')}`, 'info');
        if ((data.nao_encontrados || []).length) bpLog(nome, `Sem preço na planilha (não mudou): ${data.nao_encontrados.join(', ')}`, 'info');
        if ((data.sem_duracao || []).length) bpLog(nome, `Oferta sem duração legível no site: ${data.sem_duracao.join(', ')}`, 'erro');
        const iguais = data.iguais ? `, ${data.iguais} já iguais à planilha` : '';
        bpLog(nome, `Fechou. ${data.atualizados || 0} atualizados${iguais}${data.erros ? `, ${data.erros} erro` : ''}.`, data.erros ? 'erro' : 'ok');
        if (data.ultimo_erro) bpLog(nome, data.ultimo_erro, 'erro');
    } catch (e) {
        bpLog(nome, e.message || 'Falhou.', 'erro');
    } finally {
        _bpPosBotoes(false);
    }
}

function _bpCanalAlvoPos(v) {
    if (!v) return null;
    if (v === _BP_SIAA) return { canal: _BP_SIAA, label: _BP_SIAA_LABEL, siaa: true };
    return ((_bpPosPreview && _bpPosPreview.canais) || []).find(c => c.canal === v) || null;
}

function _bpCanal(nome) {
    return (_bpPreview && _bpPreview.canais || []).find(c => c.canal === nome);
}

// Opção "Preço SIAA" do site e da IA (18/11): sobe o PREÇO SIAA da planilha, sem
// desconto e sem cota. O backend já entende o canal '__SIAA__' (SIAA_SENTINEL).
const _BP_SIAA = '__SIAA__';
const _BP_SIAA_LABEL = 'Preço SIAA (sem desconto)';

// A cota "Valor SIAA" do CRM usa o mesmo id; nos seletores de site e IA ela já
// aparece como a opção acima, então sai da lista de canais da planilha.
function _bpSemValorSiaa(canais) {
    return (canais || []).filter(c => c.canal !== _BP_SIAA);
}

function _bpOpcaoSiaa() {
    return `<option value="${_BP_SIAA}">${_BP_SIAA_LABEL}</option>`;
}

function _bpCanalAlvo(v) {
    if (!v) return null;
    if (v === _BP_SIAA) return { canal: _BP_SIAA, label: _BP_SIAA_LABEL, siaa: true };
    return _bpCanal(v);
}

function _bpDescreveValor(c) {
    return c.siaa ? 'o PREÇO SIAA, sem desconto e sem cota' : `o valor com desconto do canal ${c.label || c.canal}`;
}

function _bpEhBase(canal) {
    return _bpFold(canal).includes('estrateg');
}

function _bpEhAprovados(canal) {
    const f = _bpFold(canal);
    return f === 'aprovados' || f === 'mar aberto';
}

function _bpCanalMarAberto() {
    return (_bpPreview && _bpPreview.canais || []).find(c => _bpEhAprovados(c.canal));
}

// Cotas que vêm marcadas ao carregar a planilha (Estratégico e Mar Aberto, quando
// existem). Desde 17/11 nenhuma é obrigatória: todas são chips removíveis.
function _bpSugeridas() {
    return (_bpPreview && _bpPreview.canais || []).filter(c => _bpEhBase(c.canal) || _bpEhAprovados(c.canal));
}

function _bpFold(s) {
    return String(s || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().trim();
}

function _bpOpcionais() {
    return (_bpPreview && _bpPreview.canais || []);
}

const _bpSites = {
    wix: ['Site Cruzeiro', '/api/atualizar_wix_canal'],
    wix2: ['Eduit-ead', '/api/atualizar_wix2_canal'],
    wix3: ['Eduit New', '/api/atualizar_wix3_canal'],
    eduit: ['eduit.com.br', '/api/atualizar_site_eduit_canal'],
};

function _bpBotoes(travar) {
    ['bp-btn-aplicar', 'bp-btn-hist', 'bp-btn-ia', 'bp-canal-ia', 'bp-btn-site', 'bp-site', 'bp-canal-site'].forEach(id => {
        const el = document.getElementById(id);
        if (el) el.disabled = travar;
    });
}

function bpLog(alvo, texto, tipo) {
    const box = document.getElementById('bp-log');
    if (!box) return;
    const vazio = document.getElementById('bp-log-vazio');
    if (vazio) vazio.remove();
    const hora = new Date().toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit', second: '2-digit' });
    const linha = document.createElement('div');
    linha.className = 'bp-log-linha' + (tipo === 'ok' ? ' is-ok' : tipo === 'erro' ? ' is-erro' : '');
    linha.innerHTML = `<span class="bp-log-hora">${hora}</span><span class="bp-log-alvo">${_bpEsc(alvo)}</span><span class="bp-log-txt">${_bpEsc(texto)}</span>`;
    box.appendChild(linha);
    box.scrollTop = box.scrollHeight;
}

async function bpPreview() {
    const file = _bpFile();
    const status = document.getElementById('bp-status');
    if (!file) return;
    document.getElementById('bp-file-name').textContent = file.name;
    status.textContent = 'Lendo planilha e cruzando com o CRM…';
    _bpBotoes(true);
    const body = new FormData();
    body.append('file', file);
    const res = await fetch('/api/bwipo-precos/preview', { method: 'POST', body });
    const data = await res.json().catch(() => ({}));
    if (!res.ok || !data.ok) {
        status.textContent = data.error || 'Falha ao ler a planilha.';
        _bpBotoes(false);
        return;
    }
    _bpPreview = data;
    _bpGlobais = _bpSugeridas().map(c => c.canal);
    _bpPorCurso = {};
    bpRenderCanais();
    bpRenderCanalIa();
    bpRenderCanalSite();
    bpRenderCursos();
    bpInsights();
    document.getElementById('bp-preview-wrap').classList.remove('hidden');
    const ign = data.ignorados || [];
    if (ign.length) {
        bpLog('Planilha', `${ign.length} ${ign.length === 1 ? 'linha ignorada' : 'linhas ignoradas'} (Cst Em / 4.0 do mesmo curso): ${ign.map(i => i.curso).join(', ')}`, 'info');
    }
    if (data.pular) {
        bpLog('Planilha', `${data.pular} ${data.pular === 1 ? 'curso' : 'cursos'} com nome Cst Em / 4.0 sem produto no CRM: não serão criados.`, 'erro');
    }
    status.textContent = '';
    _bpBotoes(false);
}

// Canal cujo VALOR COM DESCONTO sobe para a IA. Vem marcado o Mar Aberto (APROVADOS)
// quando a planilha tem; sem ele, o usuário escolhe.
function bpRenderCanalIa() {
    const sel = document.getElementById('bp-canal-ia');
    if (!sel) return;
    const canais = _bpSemValorSiaa(_bpPreview && _bpPreview.canais);
    const aberto = _bpCanalMarAberto();
    sel.innerHTML = '<option value="">Canal da IA</option>' + _bpOpcaoSiaa() + canais.map(c =>
        `<option value="${_bpEsc(c.canal)}">${_bpEsc(c.label || c.canal)}</option>`
    ).join('');
    sel.value = aberto ? aberto.canal : '';
}

// Canal cujo VALOR COM DESCONTO sobe para o site escolhido. Mesma regra do canal
// da IA: vem marcado o Mar Aberto (APROVADOS) quando existe; sem ele, o usuário
// escolhe (17/11: a planilha de Graduação deixou de trazer o APROVADOS).
function bpRenderCanalSite() {
    const sel = document.getElementById('bp-canal-site');
    if (!sel) return;
    const canais = _bpSemValorSiaa(_bpPreview && _bpPreview.canais);
    const aberto = _bpCanalMarAberto();
    sel.innerHTML = '<option value="">Canal do site</option>' + _bpOpcaoSiaa() + canais.map(c =>
        `<option value="${_bpEsc(c.canal)}">${_bpEsc(c.label || c.canal)}</option>`
    ).join('');
    sel.value = aberto ? aberto.canal : '';
}

function _bpCanalSite() {
    const sel = document.getElementById('bp-canal-site');
    const v = sel ? sel.value : '';
    return _bpCanalAlvo(v);
}

function _bpCanalIa() {
    const sel = document.getElementById('bp-canal-ia');
    const v = sel ? sel.value : '';
    return _bpCanalAlvo(v);
}

function bpRenderCanais() {
    const box = document.getElementById('bp-canais');
    if (!box) return;
    const extras = _bpGlobais.map(canal => {
        const c = _bpCanal(canal);
        const nome = (c && c.label) || canal;
        return `<span class="bp-pill">${_bpEsc(nome)}<button type="button" onclick="bpTirarGlobal('${_bpEsc(canal)}')" aria-label="Remover">×</button></span>`;
    }).join('');
    const vazio = extras ? '' : `<span class="text-xs text-amber-500">Nenhuma cota escolhida. Use o + para adicionar.</span>`;
    box.innerHTML = extras + vazio + `<button type="button" class="bp-plus" onclick="bpAbrirMenu(event, null)" aria-label="Adicionar cota para todos">+</button>`;
}

function bpTirarGlobal(canal) {
    _bpGlobais = _bpGlobais.filter(c => c !== canal);
    bpRenderCanais();
    bpRenderCursos();
}

function bpAbrirMenu(ev, chave) {
    ev.stopPropagation();
    const menu = document.getElementById('bp-menu');
    const usados = new Set(_bpGlobais);
    if (chave && _bpPorCurso[chave]) _bpPorCurso[chave].forEach(c => usados.add(c));
    const opcoes = _bpOpcionais().filter(c => !usados.has(c.canal));
    if (!opcoes.length) {
        menu.innerHTML = `<div class="px-3 py-2 text-sm text-[var(--text-muted)]">Nenhuma outra cota na planilha.</div>`;
    } else {
        menu.innerHTML = opcoes.map(c =>
            `<button type="button" data-canal="${_bpEsc(c.canal)}">${_bpEsc(c.label)}</button>`
        ).join('');
        menu.querySelectorAll('button').forEach(btn => {
            btn.onclick = (e) => {
                e.stopPropagation();
                bpEscolherCota(btn.dataset.canal);
            };
        });
    }
    _bpMenuFor = chave;
    _bpMenuBtn = ev.currentTarget;
    menu.onclick = (e) => e.stopPropagation();
    if (menu.parentElement !== document.body) document.body.appendChild(menu);
    menu.classList.remove('hidden');
    bpPosicionarMenu();
}

function bpPosicionarMenu(ev) {
    if (ev && ev.target && ev.target.closest && ev.target.closest('#bp-menu')) return;
    const menu = document.getElementById('bp-menu');
    if (!menu || menu.classList.contains('hidden') || !_bpMenuBtn) return;
    if (!document.body.contains(_bpMenuBtn)) {
        bpFecharMenu();
        return;
    }
    const r = _bpMenuBtn.getBoundingClientRect();
    const margem = 8;
    const mw = menu.offsetWidth;
    const mh = menu.offsetHeight;
    let left = r.left;
    if (left + mw > window.innerWidth - margem) left = r.right - mw;
    left = Math.max(margem, Math.min(left, window.innerWidth - mw - margem));
    let top = r.bottom + 6;
    if (top + mh > window.innerHeight - margem) top = r.top - mh - 6;
    if (top < margem) top = margem;
    menu.style.left = left + 'px';
    menu.style.top = top + 'px';
}

function bpEscolherCota(canal) {
    if (_bpMenuFor) {
        const lista = _bpPorCurso[_bpMenuFor] || [];
        if (!lista.includes(canal)) lista.push(canal);
        _bpPorCurso[_bpMenuFor] = lista;
    } else if (!_bpGlobais.includes(canal)) {
        _bpGlobais.push(canal);
        bpRenderCanais();
    }
    bpFecharMenu();
    bpRenderCursos();
}

function bpFecharMenu() {
    const menu = document.getElementById('bp-menu');
    if (menu) menu.classList.add('hidden');
    _bpMenuFor = null;
    _bpMenuBtn = null;
}

function bpTirarCurso(chave, canal) {
    _bpPorCurso[chave] = (_bpPorCurso[chave] || []).filter(c => c !== canal);
    bpRenderCursos();
}

function _bpCotaDoCurso(linha, canal) {
    return (linha.cotas || []).find(c => c.canal === canal);
}

function bpToggleCursos(abrir) {
    _bpCursosAbertos = typeof abrir === 'boolean' ? abrir : !_bpCursosAbertos;
    const lista = document.getElementById('bp-preview');
    const seta = document.getElementById('bp-seta-cursos');
    if (lista) lista.classList.toggle('hidden', !_bpCursosAbertos);
    if (seta) seta.textContent = _bpCursosAbertos ? 'expand_less' : 'expand_more';
}

function bpBuscarCursos() {
    const q = (document.getElementById('bp-busca-cursos').value || '').trim();
    if (q) bpToggleCursos(true);
    bpRenderCursos();
}

function _bpMedia(nums) {
    if (!nums.length) return null;
    return nums.reduce((s, n) => s + n, 0) / nums.length;
}

function _bpCard(titulo, valor, detalhe) {
    return `<div class="bp-card p-4">
        <div class="text-[11px] uppercase tracking-wider text-[var(--text-muted)]">${_bpEsc(titulo)}</div>
        <div class="text-xl font-bold mt-1">${_bpEsc(valor)}</div>
        <div class="text-xs text-[var(--text-muted)] mt-1">${_bpEsc(detalhe)}</div>
    </div>`;
}

function bpInsights() {
    const box = document.getElementById('bp-insights');
    const cards = document.getElementById('bp-insights-cards');
    const notas = document.getElementById('bp-insights-notas');
    if (!box || !cards || !notas || !_bpPreview) return;
    const linhas = _bpPreview.linhas || [];
    const comBase = linhas.map(l => ({ l, c: (l.cotas || []).find(c => _bpEhBase(c.canal)) })).filter(x => x.c && x.c.final != null);
    if (!comBase.length) {
        box.classList.add('hidden');
        return;
    }
    const menor = comBase.reduce((a, b) => a.c.final < b.c.final ? a : b);
    const maior = comBase.reduce((a, b) => a.c.final > b.c.final ? a : b);
    const media = _bpMedia(comBase.map(x => x.c.final));
    const pares = linhas.map(l => {
        const b = (l.cotas || []).find(c => _bpEhBase(c.canal));
        const a = (l.cotas || []).find(c => _bpEhAprovados(c.canal));
        if (!b || !a || b.final == null || a.final == null || a.final === 0) return null;
        return { nome: l.curso, dif: a.final - b.final, pct: (a.final - b.final) / a.final * 100 };
    }).filter(Boolean);
    const econ = _bpMedia(pares.map(p => p.dif));
    const econPct = _bpMedia(pares.map(p => p.pct));
    const criar = linhas.filter(l => l.acao === 'criar');
    const atualizar = linhas.filter(l => l.acao === 'atualizar').length;
    const pular = linhas.filter(l => l.acao === 'pular').length;
    cards.innerHTML = [
        _bpCard('Cursos', String(linhas.length), `${atualizar} para atualizar · ${criar.length} para criar${pular ? ` · ${pular} pulados` : ''}`),
        _bpCard('Mais barato', _bpMoney(menor.c.final), `${menor.l.curso} · ${Number(menor.c.desconto).toLocaleString('pt-BR')}%`),
        _bpCard('Mais caro', _bpMoney(maior.c.final), `${maior.l.curso} · ${Number(maior.c.desconto).toLocaleString('pt-BR')}%`),
        _bpCard('Estratégico vs Mar Aberto', econ == null ? '—' : _bpMoney(econ), econPct == null ? '' : `em média ${econPct.toLocaleString('pt-BR', { maximumFractionDigits: 1 })}% abaixo · média ${_bpMoney(media)}`),
    ].join('');

    const frases = [];
    const desc = new Map();
    comBase.forEach(x => {
        const k = Number(x.c.desconto);
        desc.set(k, (desc.get(k) || 0) + 1);
    });
    const moda = [...desc.entries()].sort((a, b) => b[1] - a[1])[0];
    if (moda && moda[1] < comBase.length) {
        const outros = comBase.filter(x => Number(x.c.desconto) !== moda[0]).slice(0, 3).map(x => `${x.l.curso} (${Number(x.c.desconto).toLocaleString('pt-BR')}%)`);
        frases.push(`O desconto de ${moda[0].toLocaleString('pt-BR')}% cobre ${moda[1]} cursos. Fora dele: ${outros.join(', ')}${comBase.length - moda[1] > 3 ? '…' : ''}.`);
    }
    const digital = comBase.filter(x => _bpFold(x.l.sub).includes('digital'));
    const semi = comBase.filter(x => _bpFold(x.l.sub).includes('semi'));
    if (digital.length >= 5 && semi.length >= 5) {
        const md = _bpMedia(digital.map(x => x.c.final));
        const ms = _bpMedia(semi.map(x => x.c.final));
        const diff = ms - md;
        frases.push(diff > 1
            ? `Semipresencial custa em média ${_bpMoney(diff)} a mais que o Digital (${_bpMoney(ms)} contra ${_bpMoney(md)}).`
            : `Digital e Semipresencial ficam perto: ${_bpMoney(md)} e ${_bpMoney(ms)} em média.`);
    }
    if (criar.length) {
        frases.push(`${criar.length === 1 ? 'Ainda não existe no CRM' : 'Ainda não existem no CRM'}: ${criar.slice(0, 4).map(l => l.curso).join(', ')}.`);
    }
    const sel = document.getElementById('bp-canal');
    if (sel && _bpEhBase(sel.value) && _bpLinhas.length && pares.length) {
        const map = new Map(_bpLinhas.map(h => [`${_bpFold(h.curso)}|${_bpFold(h.grau)}`, h]));
        let caiu = 0, subiu = 0, igual = 0;
        let queda = null, alta = null;
        comBase.forEach(x => {
            const h = map.get(x.l.chave);
            if (!h || h.final == null) return;
            const d = x.c.final - Number(h.final);
            const pct = Number(h.final) ? d / Number(h.final) * 100 : 0;
            if (d < -0.05) {
                caiu += 1;
                if (!queda || d < queda.d) queda = { nome: x.l.curso, d, pct };
            } else if (d > 0.05) {
                subiu += 1;
                if (!alta || d > alta.d) alta = { nome: x.l.curso, d, pct };
            } else igual += 1;
        });
        if (caiu + subiu + igual) {
            let txt = `Contra o último preço gravado do Balcão Estratégico: ${caiu} ficam mais baratos, ${subiu} mais caros e ${igual} iguais.`;
            if (queda) txt += ` Maior queda: ${queda.nome} (${queda.pct.toLocaleString('pt-BR', { maximumFractionDigits: 1 })}%).`;
            if (alta) txt += ` Maior alta: ${alta.nome} (${alta.pct.toLocaleString('pt-BR', { maximumFractionDigits: 1 })}%).`;
            frases.push(txt);
        }
    }
    notas.innerHTML = frases.map(f => `<p class="bp-nota">${_bpEsc(f)}</p>`).join('');
    notas.classList.toggle('hidden', !frases.length);
    box.classList.remove('hidden');
}

function bpRenderCursos() {
    const box = document.getElementById('bp-preview');
    if (!box || !_bpPreview) return;
    const q = (document.getElementById('bp-busca-cursos').value || '').toLocaleLowerCase('pt-BR');
    const linhas = (_bpPreview.linhas || []).filter(l => !q || (l.curso + ' ' + l.grau).toLocaleLowerCase('pt-BR').includes(q));
    const contagem = document.getElementById('bp-contagem');
    if (contagem) contagem.textContent = q ? `${linhas.length} de ${_bpPreview.linhas.length}` : `${_bpPreview.linhas.length} cursos`;
    box.innerHTML = linhas.map(l => {
        const extras = []
            .concat(_bpGlobais)
            .concat(_bpPorCurso[l.chave] || [])
            .filter((c, i, arr) => arr.indexOf(c) === i)
            .sort((a, b) => (_bpEhBase(a) ? 0 : 1) - (_bpEhBase(b) ? 0 : 1));
        const blocos = '';
        const mais = extras.map(canal => {
            const c = _bpCotaDoCurso(l, canal) || { label: canal, final: null, desconto: null };
            const soDeste = (_bpPorCurso[l.chave] || []).includes(canal);
            const x = soDeste ? `<button type="button" onclick="bpTirarCurso('${_bpEsc(l.chave)}','${_bpEsc(canal)}')">×</button>` : '';
            return `<div class="bp-cota"><span>${_bpEsc(c.label)} ${x}</span><b>${_bpMoney(c.final)}</b><span>${c.desconto == null ? '' : Number(c.desconto).toLocaleString('pt-BR') + '%'}</span></div>`;
        }).join('');
        let aviso = l.aviso ? `<div class="text-xs text-amber-500 mt-1">Parecido com ${_bpEsc(l.aviso)}</div>` : '';
        if (l.nome_planilha && l.nome_planilha !== l.curso) {
            aviso += `<div class="text-xs text-[var(--text-muted)] mt-1">Na planilha: ${_bpEsc(l.nome_planilha)}</div>`;
        }
        const badge = l.acao === 'criar'
            ? '<span class="text-xs font-semibold text-sky-500">Criar</span>'
            : l.acao === 'pular'
                ? '<span class="text-xs font-semibold text-amber-500" title="Nome Cst Em / 4.0 sem produto no CRM: não cria">Pular</span>'
                : '<span class="text-xs font-semibold text-emerald-500">Atualizar</span>';
        return `<div class="bp-row">
            <div>
                <div class="font-semibold">${_bpEsc(l.curso)}</div>
                <div class="text-xs text-[var(--text-muted)]">${_bpEsc(l.grau)}${l.sub ? ' · ' + _bpEsc(l.sub) : ''}</div>
                ${aviso}
            </div>
            <div class="flex flex-wrap items-center gap-2">${blocos}${mais}
                <button type="button" class="bp-plus" onclick="bpAbrirMenu(event, '${_bpEsc(l.chave)}')" aria-label="Adicionar bolsa só neste curso">+</button>
            </div>
            <div>${badge}</div>
        </div>`;
    }).join('') || `<p class="px-4 py-6 text-sm text-[var(--text-muted)]">Nenhum curso com esse nome.</p>`;
}

// Sem cota (01/12): só o PREÇO SIAA vai para o produto; as cotas do CRM ficam.
function _bpSemCota() {
    const el = document.getElementById('bp-sem-cota');
    return !!(el && el.checked);
}

function bpSemCota() {
    const box = document.getElementById('bp-canais');
    if (box) box.style.opacity = _bpSemCota() ? '0.4' : '';
}

async function bpAplicar(somenteHistorico) {
    const file = _bpFile();
    if (!file || !_bpPreview) return;
    const status = document.getElementById('bp-status');
    const n = _bpPreview.cursos || 0;
    const semCota = !somenteHistorico && _bpSemCota();
    const nomes = _bpGlobais.map(canal => { const c = _bpCanal(canal); return (c && c.label) || canal; });
    const porCurso = Object.values(_bpPorCurso).some(l => l && l.length);
    if (!somenteHistorico && !semCota && !nomes.length && !porCurso) {
        status.textContent = 'Escolha ao menos uma cota para subir.';
        bpLog('CRM', 'Nenhuma cota escolhida.', 'erro');
        return;
    }
    const lista = semCota
        ? 'nenhuma cota (só o PREÇO SIAA; as cotas do CRM ficam como estão)'
        : nomes.join(', ') + (porCurso ? ' (e cotas marcadas por curso)' : '');
    let msg;
    if (somenteHistorico) msg = `Gravar o histórico de ${n} cursos, sem mexer no CRM?`;
    else if (semCota) msg = `Atualizar só o PREÇO SIAA de ${n} cursos no CRM, sem cota? As cotas que já estão no produto ficam como estão. Curso que não existe no CRM não é criado.`;
    else msg = `Aplicar ${n} cursos no CRM? Sobem: ${lista || 'só as cotas marcadas por curso'}. Grade e imagem ficam.`;
    if (!window.confirm(msg)) return;
    const alvo = somenteHistorico ? 'Histórico' : 'CRM';
    status.textContent = somenteHistorico ? 'Gravando histórico…' : 'Atualizando o CRM… pode levar alguns minutos.';
    bpLog(alvo, somenteHistorico ? `Gravando ${n} cursos, sem mexer no CRM.` : `Começou. ${n} cursos. Cotas: ${lista || 'por curso'}.`, 'info');
    _bpBotoes(true);
    const body = new FormData();
    body.append('file', file);
    body.append('somente_historico', somenteHistorico ? '1' : '0');
    body.append('canais', JSON.stringify(semCota ? [] : _bpGlobais));
    body.append('por_curso', JSON.stringify(semCota ? {} : _bpPorCurso));
    if (semCota) body.append('sem_cota', '1');
    const res = await fetch('/api/bwipo-precos/aplicar', { method: 'POST', body });
    const data = await res.json().catch(() => ({}));
    _bpBotoes(false);
    if (!res.ok || !data.ok) {
        status.textContent = data.error || 'Falha ao aplicar.';
        bpLog(alvo, data.error || 'Falha ao aplicar.', 'erro');
        return;
    }
    (data.resultados || []).forEach(r => {
        const nome = `${r.curso || ''}${r.grau ? ' · ' + r.grau : ''}`;
        bpLog('CRM', r.ok ? `${nome} — ${r.acao || 'ok'}` : `${nome} — ${r.erro || 'erro'}`, r.ok ? 'ok' : 'erro');
    });
    const r = data.resumo || {};
    const pulados = r.pulado ? `, ${r.pulado} pulados` : '';
    status.textContent = somenteHistorico
        ? `Histórico ${data.snapshot_id} gravado.`
        : `Aplicado. ${r.ok || 0} ok, ${r.erro || 0} erro${pulados}.`;
    bpLog(alvo, somenteHistorico ? `Gravado. Snapshot ${data.snapshot_id}.` : `Fechou. ${r.ok || 0} ok, ${r.erro || 0} erro${pulados}.`, (r.erro ? 'erro' : 'ok'));
    bpPainel();
}

async function bpAtualizarSite() {
    const file = _bpFile();
    const sel = document.getElementById('bp-site');
    const site = _bpSites[sel && sel.value];
    if (!file || !_bpPreview || !site) return;
    const status = document.getElementById('bp-status');
    const [nome, url] = site;
    const aberto = _bpCanalSite();
    if (!aberto) {
        status.textContent = 'Escolha o canal do site ao lado do botão.';
        bpLog(nome, 'Nenhum canal escolhido para o site.', 'erro');
        return;
    }
    if (!window.confirm(`Atualizar ${nome} com ${_bpDescreveValor(aberto)}?`)) return;
    status.textContent = `Atualizando ${nome}…`;
    bpLog(nome, `Começou. O valor é ${_bpDescreveValor(aberto)}.`, 'info');
    _bpBotoes(true);
    const body = new FormData();
    body.append('file', file);
    body.append('canal', aberto.canal);
    try {
        const res = await fetch(url, { method: 'POST', body });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.error) {
            status.textContent = `${nome}: ${data.error || 'falhou'}`;
            bpLog(nome, data.error || 'Falhou.', 'erro');
            return;
        }
        (data.linhas || []).forEach(l => {
            const dur = l.dur_para ? ` · duração ${l.dur_de || '—'} → ${l.dur_para}` : '';
            const mudou = `${l.chave}: ${l.de == null ? '—' : l.de} → ${l.para}${dur}`;
            bpLog(nome, l.ok ? mudou : `${mudou}. ${l.erro || 'erro'}`, l.ok ? 'ok' : 'erro');
        });
        if ((data.duracao_ambigua || []).length) {
            bpLog(nome, `Duração não alterada (mais de uma na planilha): ${data.duracao_ambigua.join(', ')}`, 'info');
        }
        if ((data.sem_chave || []).length) {
            bpLog(nome, `Sem chave no site: ${data.sem_chave.join(', ')}`, 'erro');
        }
        const erros = data.erros ? `, ${data.erros} erro` : '';
        const iguais = data.iguais ? `, ${data.iguais} iguais` : '';
        const semPreco = (data.sem_preco || []).length ? `, ${data.sem_preco.length} fora da planilha` : '';
        status.textContent = `${nome}: ${data.atualizados || 0} atualizados${iguais}${erros}${semPreco}`;
        bpLog(nome, `Fechou. ${data.atualizados || 0} atualizados${iguais}${erros}.`, data.erros ? 'erro' : 'ok');
        if (data.ultimo_erro) bpLog(nome, data.ultimo_erro, 'erro');
    } catch (e) {
        status.textContent = `${nome}: ${e.message || 'falhou'}`;
        bpLog(nome, e.message || 'Falhou.', 'erro');
    } finally {
        _bpBotoes(false);
    }
}

async function bpAtualizarIa() {
    const file = _bpFile();
    if (!file || !_bpPreview) return;
    const status = document.getElementById('bp-status');
    const aberto = _bpCanalIa();
    if (!aberto) {
        status.textContent = 'Escolha o canal da IA ao lado do botão.';
        bpLog('IA', 'Nenhum canal escolhido para a IA.', 'erro');
        return;
    }
    if (!window.confirm(`Atualizar a base da IA com ${_bpDescreveValor(aberto)}? O curso que já existe troca o preço em documents_precos e em cursos_salesbot, no Postgres e no Supabase.`)) return;
    status.textContent = 'Atualizando a base da IA…';
    bpLog('IA', `Começou. O valor é ${_bpDescreveValor(aberto)}.`, 'info');
    _bpBotoes(true);
    const body = () => {
        const fd = new FormData();
        fd.append('file', file);
        fd.append('canal', aberto.canal);
        return fd;
    };
    const fechar = (alvo, data) => {
        (data.linhas || []).forEach(l => {
            const mudou = `${l.chave}: ${l.de == null ? '—' : l.de} → ${l.para}`;
            bpLog(alvo, l.ok ? mudou : `${mudou}. ${l.erro || 'erro'}`, l.ok ? 'ok' : 'erro');
        });
        const erros = data.erros ? `, ${data.erros} erro` : '';
        const iguais = data.iguais ? `, ${data.iguais} iguais` : '';
        bpLog(alvo, `Fechou. ${data.atualizados || 0} atualizados${iguais}${erros}.`, data.erros ? 'erro' : 'ok');
        if (data.ultimo_erro) bpLog(alvo, data.ultimo_erro, 'erro');
        return `${data.atualizados || 0} atualizados${iguais}${erros}`;
    };
    try {
        const res = await fetch('/api/atualizar_grad_canal', { method: 'POST', body: body() });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || data.error) {
            status.textContent = `IA: ${data.error || 'falhou'}`;
            bpLog('IA', data.error || 'Falhou.', 'erro');
        } else {
            const resumo = fechar('IA', data);
            status.textContent = `IA: ${resumo}`;
        }
        bpLog('Salesbot', 'Começou. Preço eduit 1 do curso que já existe.', 'info');
        const res2 = await fetch('/api/atualizar_salesbot_canal', { method: 'POST', body: body() });
        const data2 = await res2.json().catch(() => ({}));
        if (!res2.ok || data2.error) {
            status.textContent = `Salesbot: ${data2.error || 'falhou'}`;
            bpLog('Salesbot', data2.error || 'Falhou.', 'erro');
        } else {
            const resumo2 = fechar('Salesbot', data2);
            status.textContent = `Salesbot: ${resumo2}`;
        }
    } catch (e) {
        status.textContent = `IA: ${e.message || 'falhou'}`;
        bpLog('IA', e.message || 'Falhou.', 'erro');
    } finally {
        _bpBotoes(false);
    }
}

async function bpPainel() {
    const sel = document.getElementById('bp-canal');
    if (!sel) return;
    const canal = sel.value || '';
    const res = await fetch('/api/bwipo-precos/painel' + (canal ? ('?canal=' + encodeURIComponent(canal)) : ''));
    const data = await res.json().catch(() => ({}));
    if (!res.ok || !data.ok) return;
    document.getElementById('bp-kpi-caiu').textContent = data.caiu;
    document.getElementById('bp-kpi-subiu').textContent = data.subiu;
    document.getElementById('bp-kpi-igual').textContent = data.igual;
    const atual = sel.value;
    const opts = data.canais || [];
    if (sel.options.length !== opts.length) {
        const ordenados = opts.slice().sort((a, b) => {
            const pa = _bpEhBase(a.canal) ? 0 : (_bpEhAprovados(a.canal) ? 1 : 2);
            const pb = _bpEhBase(b.canal) ? 0 : (_bpEhAprovados(b.canal) ? 1 : 2);
            return pa - pb || a.label.localeCompare(b.label, 'pt-BR');
        });
        sel.innerHTML = ordenados.map(c => {
            const nome = _bpEhBase(c.canal) ? 'Balcão Estratégico' : (_bpEhAprovados(c.canal) ? 'Mar Aberto' : c.label);
            return `<option value="${_bpEsc(c.canal)}">${_bpEsc(nome)}</option>`;
        }).join('');
        const preferido = atual && ordenados.some(c => c.canal === atual)
            ? atual
            : (ordenados.find(c => _bpEhBase(c.canal)) || ordenados[0] || {}).canal;
        if (preferido) sel.value = preferido;
    }
    _bpLinhas = data.linhas || [];
    document.getElementById('bp-vazio').classList.toggle('hidden', _bpLinhas.length > 0);
    bpFiltrar();
    if (_bpPreview) bpInsights();
}

function bpOrdenar(col) {
    if (_bpSort.col === col) _bpSort.dir = _bpSort.dir === 'desc' ? 'asc' : 'desc';
    else _bpSort = { col, dir: 'desc' };
    document.querySelectorAll('#page-precos_bwipo .bp-sort').forEach(btn => {
        const on = btn.dataset.col === _bpSort.col;
        btn.classList.toggle('is-on', on);
        const seta = btn.querySelector('.bp-seta');
        if (seta) seta.textContent = on ? (_bpSort.dir === 'desc' ? '▼' : '▲') : '';
    });
    bpFiltrar();
}

function _bpCampo(l, col) {
    if (col === 'curso') return l.curso || '';
    if (col === 'grau') return l.grau || '';
    if (col === 'final') return l.final;
    if (col === 'delta') return l.delta;
    return l.menor_6m;
}

function bpFiltrar() {
    const q = (document.getElementById('bp-busca').value || '').toLocaleLowerCase('pt-BR');
    const filtro = (document.getElementById('bp-filtro') || {}).value || '';
    const rows = _bpLinhas.filter(l => {
        if (q && !(l.curso + ' ' + l.grau).toLocaleLowerCase('pt-BR').includes(q)) return false;
        if (filtro === 'subiu') return l.delta != null && l.delta > 0.05;
        if (filtro === 'caiu') return l.delta != null && l.delta < -0.05;
        if (filtro === 'igual') return l.delta != null && Math.abs(l.delta) <= 0.05;
        if (filtro === 'acima') return l.menor_6m != null && l.final != null && l.menor_6m < l.final - 0.009;
        return true;
    });
    const col = _bpSort.col;
    const desc = _bpSort.dir === 'desc';
    rows.sort((a, b) => {
        const va = _bpCampo(a, col);
        const vb = _bpCampo(b, col);
        const na = va == null || va === '';
        const nb = vb == null || vb === '';
        if (na || nb) return na - nb;
        if (typeof va === 'number' && typeof vb === 'number') return desc ? vb - va : va - vb;
        return desc
            ? String(vb).localeCompare(String(va), 'pt-BR')
            : String(va).localeCompare(String(vb), 'pt-BR');
    });
    document.getElementById('bp-hist').innerHTML = rows.map(l => {
        let delta = '—';
        if (l.delta != null) {
            const cls = l.delta < 0 ? 'text-emerald-500' : (l.delta > 0 ? 'text-rose-500' : '');
            const sinal = l.delta > 0 ? '+' : '';
            delta = `<span class="${cls}">${sinal}${l.delta.toLocaleString('pt-BR')}%</span>`;
        }
        const menor = l.menor_6m != null && l.final != null && l.menor_6m < l.final - 0.009
            ? _bpMoney(l.menor_6m) : 'é o menor';
        return `<tr class="border-t border-[var(--border)]">
            <td class="px-4 py-2">${_bpEsc(l.curso)}</td>
            <td class="py-2">${_bpEsc(l.grau)}</td>
            <td class="py-2">${_bpMoney(l.final)}</td>
            <td class="py-2">${delta}</td>
            <td class="py-2 pr-4">${menor}</td>
        </tr>`;
    }).join('');
}

// Duplicatas "Cst Em X" / "X (4.0)" no CRM (18/11). Primeiro só lista; apagar é
// um segundo clique com confirmação, e o servidor relê o CRM antes de apagar.
let _bpDup = null;

async function bpDuplicatas() {
    const box = document.getElementById('bp-dup');
    const btn = document.getElementById('bp-btn-dup');
    const apagar = document.getElementById('bp-btn-dup-apagar');
    if (!box) return;
    btn.disabled = true;
    apagar.classList.add('hidden');
    box.classList.remove('hidden');
    box.innerHTML = '<p class="text-[var(--text-muted)]">Lendo os produtos do CRM…</p>';
    try {
        const res = await fetch('/api/bwipo-precos/duplicatas');
        const data = await res.json().catch(() => ({}));
        if (!res.ok || !data.ok) throw new Error(data.error || 'Falha ao listar.');
        _bpDup = data;
        bpRenderDuplicatas();
        bpLog('Duplicatas', `${data.apagar.length} para apagar, ${(data.outros || []).length} que não foram criadas pelo painel, ${data.sem_base.length} sem original.`, 'info');
    } catch (e) {
        box.innerHTML = `<p class="text-rose-500">${_bpEsc(e.message)}</p>`;
        bpLog('Duplicatas', e.message, 'erro');
    } finally {
        btn.disabled = false;
    }
}

function bpRenderDuplicatas() {
    const box = document.getElementById('bp-dup');
    const apagar = document.getElementById('bp-btn-dup-apagar');
    if (!box || !_bpDup) return;
    const lin = x => `<label class="flex items-start gap-2 py-1">
            <input type="checkbox" class="bp-dup-chk mt-1" value="${_bpEsc(x.id)}" checked onchange="bpContarDuplicatas()">
            <span><b>${_bpEsc(x.nome)}</b> <span class="text-[var(--text-muted)]">· ${_bpEsc(x.grau)} · ${_bpMoney(x.preco)}</span><br>
            <span class="text-xs text-[var(--text-muted)]">Fica: ${_bpEsc(x.mantem_nome)}</span></span>
        </label>`;
    const bloco = (lista, titulo) => lista && lista.length
        ? `<div class="pt-3"><div class="font-semibold">${titulo} (${lista.length}), não serão apagados:</div>
            <div class="text-xs text-[var(--text-muted)]">${lista.map(x => `${_bpEsc(x.nome)} (${_bpEsc(x.grau)}${x.sku ? ' · ' + _bpEsc(x.sku) : ''})`).join(' · ')}</div></div>`
        : '';
    const semBase = bloco(_bpDup.outros, 'Têm o original, mas não foram criados pelo painel')
        + bloco(_bpDup.sem_base, 'Sem o curso original no CRM');
    box.innerHTML = (_bpDup.apagar.length
        ? `<div class="max-h-80 overflow-auto">${_bpDup.apagar.map(lin).join('')}</div>`
        : '<p class="text-[var(--text-muted)]">Nenhuma duplicata com o curso original no CRM.</p>') + semBase;
    apagar.classList.toggle('hidden', !_bpDup.apagar.length);
    bpContarDuplicatas();
}

function _bpDupMarcados() {
    return [...document.querySelectorAll('.bp-dup-chk:checked')].map(el => el.value);
}

function bpContarDuplicatas() {
    const btn = document.getElementById('bp-btn-dup-apagar');
    if (!btn) return;
    const n = _bpDupMarcados().length;
    btn.textContent = `Apagar ${n} ${n === 1 ? 'duplicata' : 'duplicatas'}`;
    btn.disabled = !n;
}

async function bpApagarDuplicatas() {
    const ids = _bpDupMarcados();
    if (!ids.length) return;
    if (!window.confirm(`Apagar ${ids.length} produtos duplicados no CRM? Não tem como desfazer. O curso de nome limpo fica.`)) return;
    const btn = document.getElementById('bp-btn-dup-apagar');
    btn.disabled = true;
    document.getElementById('bp-btn-dup').disabled = true;
    bpLog('Duplicatas', `Apagando ${ids.length}…`, 'info');
    try {
        const res = await fetch('/api/bwipo-precos/duplicatas/apagar', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ ids }),
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok || !data.ok) throw new Error(data.error || 'Falha ao apagar.');
        (data.resultados || []).forEach(r => {
            bpLog('Duplicatas', r.ok ? `${r.nome} — apagado (fica ${r.mantem_nome})` : `${r.nome || r.id} — ${r.erro}`, r.ok ? 'ok' : 'erro');
        });
        bpLog('Duplicatas', `Fechou. ${data.apagados} apagados, ${data.erros} erro.`, data.erros ? 'erro' : 'ok');
    } catch (e) {
        bpLog('Duplicatas', e.message, 'erro');
    }
    document.getElementById('bp-btn-dup').disabled = false;
    bpDuplicatas();
}
