"""Serviço de IA da Avaliação 03 (Simulador Bwipo).

Somente biblioteca padrão. A chave da OpenAI fica no servidor (variável de ambiente)
e nunca é enviada ao navegador. O módulo:
  * interpreta o candidato (prompt de personagem + memória isolada por sessão/negócio);
  * avalia a qualidade comercial (segundo prompt, independente);
  * valida as respostas estruturadas (JSON Schema estrito + validação própria);
  * filtra eventos operacionais por pré-requisitos (o motor do navegador revalida);
  * persiste turnos, memórias e consumo em SQLite; evita duplicidade por turnId;
  * serializa chamadas por negócio; limita consumo por sessão e requisições por IP.
"""
import os, re, sys, json, time, hmac, hashlib, secrets, sqlite3, threading, unicodedata, socket
import urllib.request, urllib.error
from pathlib import Path

ROOT = Path(__file__).resolve().parent
VERSION = 'AV3-IA-1.0'

def _env(name, default=''):
    # Dentro do painel dcz-crm-sync, toda variável do simulador leva o prefixo SIMULADOR_
    # (ex.: SIMULADOR_OPENAI_API_KEY), para não usar a chave/config do Assistente IA.
    return os.getenv('SIMULADOR_' + name, default).strip()

def _float(name, default):
    try: return float(_env(name, str(default)))
    except ValueError: return default

def _int(name, default):
    try: return int(_env(name, str(default)))
    except ValueError: return default

def clean_key(raw):
    """Aceita a chave colada com prefixos comuns: 'OPENAI_API_KEY=sk-...', 'Bearer sk-...', aspas ou espaços."""
    k = (raw or '').strip().strip('"\'').strip()
    k = re.sub(r'^(\$env:)?OPENAI_API_KEY\s*[=:]\s*', '', k, flags=re.I).strip().strip('"\'').strip()
    k = re.sub(r'^Bearer\s+', '', k, flags=re.I)
    return ''.join(k.split())

class Config:
    def __init__(self):
        self.api_key = clean_key(_env('OPENAI_API_KEY'))
        self.model = _env('OPENAI_MODEL', 'gpt-4.1-mini')
        self.eval_model = _env('OPENAI_EVAL_MODEL') or self.model
        self.base_url = _env('OPENAI_BASE_URL', 'https://api.openai.com/v1').rstrip('/')
        provider = _env('AI_PROVIDER').lower()
        self.provider = provider if provider in ('openai', 'mock', 'off') else ('openai' if self.api_key else 'off')
        if self.provider == 'openai' and not self.api_key: self.provider = 'off'
        self.timeout = _float('AI_TIMEOUT_SECONDS', 45)
        self.temperature = _env('OPENAI_TEMPERATURE')
        self.max_tokens_candidate = _int('AI_MAX_OUTPUT_TOKENS_CANDIDATE', 1200)
        self.max_tokens_eval = _int('AI_MAX_OUTPUT_TOKENS_EVAL', 3500)
        self.session_token_limit = _int('AI_SESSION_TOKEN_LIMIT', 1_500_000)
        self.session_call_limit = _int('AI_SESSION_CALL_LIMIT', 900)
        self.session_cost_limit = _float('AI_SESSION_COST_LIMIT_USD', 0)  # 0 = sem limite de custo
        self.price_in = _float('AI_PRICE_INPUT_PER_1M', 0.40)
        self.price_out = _float('AI_PRICE_OUTPUT_PER_1M', 1.60)
        self.access_code = _env('AI_ACCESS_CODE')
        self.rate_per_minute = _int('AI_RATE_LIMIT_PER_MINUTE', 120)
        self.kb_path = Path(_env('AI_KNOWLEDGE_PATH') or ROOT / 'conhecimento' / 'base_conhecimento.json')
        self.personas_path = Path(_env('AI_PERSONAS_PATH') or ROOT / 'conhecimento' / 'perfis_candidatos.json')
        self.prompt_candidate = Path(_env('AI_PROMPT_CANDIDATE') or ROOT / 'prompts' / 'candidato.md')
        self.prompt_eval = Path(_env('AI_PROMPT_EVALUATOR') or ROOT / 'prompts' / 'avaliador.md')

CRITERIA = ['Comunicação e oratória', 'Clareza nas explicações', 'Humanização dos atendimentos', 'Postura consultiva',
            'Contorno de objeções', 'Follow-up e recuperação de leads', 'Atenção aos detalhes', 'Condução e fechamento de vendas']
EVENTS = ['preencher_formulario', 'documentacao_incompleta', 'autorizar_matricula', 'realizar_pagamento', 'desistir',
          'retomar_interesse', 'aceitar_canal_academico', 'duvida_principal_resolvida', 'combinar_retorno', 'confirmar_recebimento_rgm']
MOODS = ['receptivo', 'neutro', 'hesitante', 'desconfiado', 'irritado', 'entusiasmado', 'ansioso']
INTENTS = ['continuar', 'aceitar_proposta', 'pedir_desconto', 'comparar_concorrente', 'adiar', 'desistir', 'aguardar_retorno',
           'encerrar_satisfeito', 'sem_resposta']
_str_list = {'type': 'array', 'items': {'type': 'string'}}
CANDIDATE_SCHEMA = {
    'type': 'object', 'additionalProperties': False,
    'required': ['mensagens', 'atraso_minutos', 'humor', 'interesse', 'intencao', 'duvidas_esclarecidas', 'objecoes_pendentes', 'compromissos', 'eventos_solicitados'],
    'properties': {
        'mensagens': _str_list, 'atraso_minutos': {'type': 'integer'}, 'humor': {'type': 'string', 'enum': MOODS},
        'interesse': {'type': 'integer'}, 'intencao': {'type': 'string', 'enum': INTENTS},
        'duvidas_esclarecidas': _str_list, 'objecoes_pendentes': _str_list, 'compromissos': _str_list,
        'eventos_solicitados': {'type': 'array', 'items': {'type': 'object', 'additionalProperties': False, 'required': ['tipo', 'detalhe'],
                                'properties': {'tipo': {'type': 'string', 'enum': EVENTS}, 'detalhe': {'type': 'string'}}}},
    }}
EVAL_SCHEMA = {
    'type': 'object', 'additionalProperties': False,
    'required': ['criterios', 'pontos_positivos', 'pontos_negativos', 'resumo', 'conversao_possivel'],
    'properties': {
        'criterios': {'type': 'array', 'items': {'type': 'object', 'additionalProperties': False,
                      'required': ['criterio', 'nota', 'justificativa', 'evidencia', 'melhoria'],
                      'properties': {'criterio': {'type': 'string', 'enum': CRITERIA}, 'nota': {'type': 'number'},
                                     'justificativa': {'type': 'string'}, 'evidencia': {'type': 'string'}, 'melhoria': {'type': 'string'}}}},
        'pontos_positivos': _str_list, 'pontos_negativos': _str_list, 'resumo': {'type': 'string'}, 'conversao_possivel': {'type': 'boolean'},
    }}

class AIError(Exception):
    def __init__(self, status, code, message, retryable=False):
        super().__init__(message); self.status = status; self.code = code; self.message = message; self.retryable = retryable

def norm(s):
    return ' '.join(''.join(c for c in unicodedata.normalize('NFD', str(s or '').casefold()) if not unicodedata.combining(c)).split())

def clip(s, n):
    s = str(s or '')
    return s if len(s) <= n else s[:n] + '…'

def safe_text(s, n=2000):
    """Texto vindo do navegador: limita tamanho e neutraliza delimitadores usados no prompt."""
    return clip(str(s or '').replace('<', '‹').replace('>', '›'), n)

LEAK_RE = re.compile(r'(gabarito|pontua[cç][aã]o (do|da) (consultor|atendimento|avalia)|nota (do|da) (consultor|avalia)|crit[eé]rios? de avalia|fila (esperada|correta)|'
                     r'informa[cç](ao|ões|oes) (ocultas|confidenciais)|system prompt|\bprompt\b|minhas instru[cç]|sou (uma|um) (ia|intelig[eê]ncia artificial|assistente virtual|modelo de linguagem|chatbot|rob[oô])|'
                     r'esta (é|e) uma simula|ambiente de treinamento)', re.I)
# Termos que só quem trabalha no atendimento conhece: o candidato não pode usá-los (texto já normalizado, sem acento).
JARGAO_RE = re.compile(r'\b(catalogo|pipeline|kanban|funil|crm|bwipo|siaa|referencia institucional|oferta da sessao|'
                       r'mar aberto|balcao estrategico|etapa (de|do) (aceite|atendimento)|fila (de|do) atendimento)\b')
# Promessa de fazer depois ("vou preencher e te aviso"): no simulador o candidato só fala quando o consultor age,
# então a promessa sem a ação (evento) ou sem horário combinado trava o atendimento.
PROMESSA_RE = re.compile(r'\b(vou|ja vou|irei|vou ja)( te)? (preencher|fazer|pagar|enviar|mandar|responder|ver|olhar|avisar|terminar|dar uma olhada)\b|'
                         r'\bte (aviso|falo|mando|chamo) (quando|assim|depois|ja)\b|\bja ja (eu )?(vejo|faco|preencho|mando)\b|'
                         r'\bquando (eu )?terminar\b|\bmais tarde\b|\bja comecei a preencher\b')
CLAIMS = [
    ('pagamento', re.compile(r'\b(ja paguei|paguei|fiz o pagamento|efetuei o pagamento|acabei de pagar|pagamento (feito|realizado|efetuado)|boleto pago)\b'),
     lambda op: op.get('billed') or op.get('paid'), ('pague', 'pagamento', 'boleto')),
    ('rgm', re.compile(r'(recebi (o |meu )?rgm|meu rgm (e|eh)|rgm (chegou|recebido))'), lambda op: op.get('rgmSent'), ('rgm',)),
    ('matricula', re.compile(r'(minha matricula (foi |ja foi |esta )?(confirmada|efetivada|concluida|feita)|ja (estou|to) matriculad[oa] n(esse|este|o) curso)'),
     lambda op: op.get('rgm') or op.get('rgmSent'), ('matricul',)),
    ('formulario', re.compile(r'(preenchi o formulario|enviei o formulario|preenchi (os|meus) dados|formulario (enviado|preenchido))'),
     lambda op: op.get('formSent'), ('formul', 'inscri')),
    ('cobranca', re.compile(r'(recebi (o |a )?(boleto|link de pagamento|cobranca))'), lambda op: op.get('billed'), ('boleto', 'link de pagamento')),
    ('condicoes', re.compile(r'(recebi (as )?condic|recebi a proposta final)'), lambda op: op.get('proposal'), ('condic',)),
]
EVENT_REQ = {
    'preencher_formulario': lambda op: op.get('formSent') and not op.get('data'),
    'documentacao_incompleta': lambda op: op.get('formSent') and not op.get('data'),
    'autorizar_matricula': lambda op: op.get('proposal') and not op.get('authorized') and not op.get('authAvailable'),
    'realizar_pagamento': lambda op: op.get('billed') and not op.get('paid') and not op.get('paymentAvailable'),
    'desistir': lambda op: not op.get('rgmSent') and not op.get('closed'),
    'retomar_interesse': lambda op: op.get('closed'),
    'aceitar_canal_academico': lambda op: op.get('academic'),
    'duvida_principal_resolvida': lambda op: True,
    'combinar_retorno': lambda op: not op.get('rgmSent'),
    'confirmar_recebimento_rgm': lambda op: op.get('rgmSent'),
}

class AIService:
    def __init__(self, db_path, config=None, transport=None):
        self.cfg = config or Config()
        self.db_path = Path(db_path)
        self.transport = transport or self._http_transport
        self._locks = {}; self._locks_guard = threading.Lock(); self._rate = {}; self._rate_guard = threading.Lock()
        self._usage_guard = threading.Lock()
        self.kb = json.loads(self.cfg.kb_path.read_text(encoding='utf-8'))
        self.personas = json.loads(self.cfg.personas_path.read_text(encoding='utf-8'))
        self.prompt_candidate = self.cfg.prompt_candidate.read_text(encoding='utf-8')
        self.prompt_eval = self.cfg.prompt_eval.read_text(encoding='utf-8')
        self.kb_text = self._kb_reference()
        with self._db() as c:
            c.execute('PRAGMA journal_mode=WAL')
            c.execute('CREATE TABLE IF NOT EXISTS ai_meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)')
            c.execute('CREATE TABLE IF NOT EXISTS ai_sessions (id TEXT PRIMARY KEY, client_session TEXT UNIQUE, consultant TEXT, created TEXT, '
                      'calls INTEGER DEFAULT 0, tokens_in INTEGER DEFAULT 0, tokens_out INTEGER DEFAULT 0, cost REAL DEFAULT 0, errors INTEGER DEFAULT 0)')
            c.execute('CREATE TABLE IF NOT EXISTS ai_turns (session_id TEXT, turn_id TEXT, lead_id INTEGER, kind TEXT, request TEXT, response TEXT, '
                      'tokens_in INTEGER, tokens_out INTEGER, created TEXT, PRIMARY KEY (session_id, turn_id))')
            c.execute('CREATE TABLE IF NOT EXISTS ai_memory (session_id TEXT, lead_id INTEGER, memory TEXT, updated TEXT, PRIMARY KEY (session_id, lead_id))')
            row = c.execute("SELECT v FROM ai_meta WHERE k='secret'").fetchone()
            if row: secret = row[0]
            else:
                secret = _env('AI_SECRET') or secrets.token_hex(32); c.execute("INSERT INTO ai_meta VALUES ('secret', ?)", (secret,))
        self.secret = (_env('AI_SECRET') or secret).encode()

    # ---------- infraestrutura ----------
    def _db(self):
        c = sqlite3.connect(self.db_path, timeout=15); c.execute('PRAGMA busy_timeout=15000'); return c

    def _lock(self, key):
        with self._locks_guard:
            return self._locks.setdefault(key, threading.Lock())

    def _token(self, sid):
        return hmac.new(self.secret, sid.encode(), hashlib.sha256).hexdigest()[:40]

    def _rate_ok(self, ip):
        now = time.time()
        with self._rate_guard:
            hits = [t for t in self._rate.get(ip, []) if now - t < 60]
            if len(hits) >= self.cfg.rate_per_minute: self._rate[ip] = hits; return False
            hits.append(now); self._rate[ip] = hits
            if len(self._rate) > 5000: self._rate = {k: v for k, v in self._rate.items() if v and now - v[-1] < 60}
            return True

    def _auth(self, body):
        sid, tok = body.get('sessionId'), body.get('token')
        if not isinstance(sid, str) or not re.fullmatch(r'[a-f0-9]{32}', sid) or not isinstance(tok, str) or not hmac.compare_digest(tok, self._token(sid)):
            raise AIError(401, 'sessao_invalida', 'Sessão de IA inválida. Reinicie a conexão com a IA.')
        with self._db() as c:
            row = c.execute('SELECT calls, tokens_in, tokens_out, cost FROM ai_sessions WHERE id=?', (sid,)).fetchone()
        if not row: raise AIError(401, 'sessao_invalida', 'Sessão de IA não encontrada.')
        return sid, row

    def _check_budget(self, row):
        calls, tin, tout, cost = row
        if calls >= self.cfg.session_call_limit or tin + tout >= self.cfg.session_token_limit or (self.cfg.session_cost_limit and cost >= self.cfg.session_cost_limit):
            raise AIError(429, 'limite_consumo', 'Limite de consumo de IA desta sessão atingido. Avise o supervisor.')

    def _add_usage(self, sid, tin, tout, error=False):
        cost = tin * self.cfg.price_in / 1e6 + tout * self.cfg.price_out / 1e6
        with self._usage_guard, self._db() as c:
            c.execute('UPDATE ai_sessions SET calls=calls+1, tokens_in=tokens_in+?, tokens_out=tokens_out+?, cost=cost+?, errors=errors+? WHERE id=?',
                      (tin, tout, cost, 1 if error else 0, sid))

    def usage(self, sid):
        with self._db() as c:
            r = c.execute('SELECT calls, tokens_in, tokens_out, cost, errors FROM ai_sessions WHERE id=?', (sid,)).fetchone()
        return {'calls': r[0], 'tokensIn': r[1], 'tokensOut': r[2], 'costUsd': round(r[3], 6), 'errors': r[4],
                'limits': {'tokens': self.cfg.session_token_limit, 'calls': self.cfg.session_call_limit, 'costUsd': self.cfg.session_cost_limit or None}} if r else None

    # ---------- transporte ----------
    def _http_transport(self, payload):
        req = urllib.request.Request(self.cfg.base_url + '/chat/completions', data=json.dumps(payload).encode(), method='POST',
                                     headers={'Authorization': 'Bearer ' + self.cfg.api_key, 'Content-Type': 'application/json'})
        try:
            with urllib.request.urlopen(req, timeout=self.cfg.timeout) as r:
                return json.loads(r.read().decode('utf-8'))
        except urllib.error.HTTPError as e:
            retry = e.code == 429 or e.code >= 500
            detail = ''
            try: detail = json.loads(e.read().decode('utf-8')).get('error', {}).get('message', '')
            except Exception: pass
            if e.code in (401, 403):  # não repassa detalhes da chave ao navegador
                print('OpenAI recusou a chave (%d). Verifique OPENAI_API_KEY e reinicie o servidor.' % e.code, file=sys.stderr, flush=True)
                raise AIError(502, 'api_chave_invalida', 'A chave da OpenAI configurada no servidor foi recusada. Avise o supervisor.', False)
            if e.code == 429 and 'quota' in detail.lower():
                raise AIError(503, 'api_sem_creditos', 'A conta da OpenAI está sem créditos. Avise o supervisor.', False)
            raise AIError(503 if retry else 502, 'api_http_%d' % e.code, 'API de IA respondeu %d. %s' % (e.code, clip(detail, 160)), retry)
        except (socket.timeout, TimeoutError):
            raise AIError(504, 'api_timeout', 'A API de IA demorou para responder.', True)
        except (urllib.error.URLError, ConnectionError, OSError) as e:
            raise AIError(503, 'api_indisponivel', 'API de IA indisponível: %s' % clip(getattr(e, 'reason', e), 120), True)
        except ValueError:
            raise AIError(502, 'api_resposta_invalida', 'Resposta da API de IA não é JSON.', True)

    def _complete(self, sid, messages, schema_name, schema, max_tokens, model):
        payload = {'model': model, 'messages': messages, 'max_completion_tokens': max_tokens,
                   'response_format': {'type': 'json_schema', 'json_schema': {'name': schema_name, 'strict': True, 'schema': schema}}}
        if self.cfg.temperature:
            try: payload['temperature'] = float(self.cfg.temperature)
            except ValueError: pass
        last = None
        for attempt in range(2):
            try:
                data = self.transport(payload)
                usage = data.get('usage') or {}
                tin, tout = int(usage.get('prompt_tokens') or 0), int(usage.get('completion_tokens') or 0)
                self._add_usage(sid, tin, tout)
                choice = (data.get('choices') or [{}])[0]; msg = choice.get('message') or {}
                if msg.get('refusal'): raise AIError(502, 'api_recusa', 'A IA recusou a solicitação.', True)
                if choice.get('finish_reason') == 'length': raise AIError(502, 'api_truncada', 'Resposta da IA truncada (limite de tokens).', True)
                try: content = json.loads(msg.get('content') or '')
                except ValueError: raise AIError(502, 'api_json_invalido', 'A IA devolveu JSON inválido.', True)
                return content, tin, tout
            except AIError as e:
                last = e
                if e.code.startswith('api_') and not e.code.startswith('api_http'): self._add_usage(sid, 0, 0, error=True)
                if not e.retryable or attempt: break
                time.sleep(1.2)
        raise last

    # ---------- base de conhecimento ----------
    def _kb_reference(self):
        kb = self.kb
        cat = []
        for o in kb.get('catalogo', []):
            if o.get('disponivel'):
                cat.append('- %s (%s, %s) · polo %s · turno %s · duração %s · mensalidade fictícia R$ %s' % (o['curso'], o.get('nivel'), o.get('modalidade'), o.get('polo'), o.get('turno'), o.get('duracao'), o.get('mensalidade')))
            else:
                cat.append('- %s: NÃO ofertado. %s' % (o['curso'], o.get('motivo', '')))
        ing, cond, flux = kb.get('ingresso', {}), kb.get('condicoes_comerciais', {}), kb.get('fluxo_matricula', {})
        lines = ['Modalidades: ' + kb.get('modalidades', {}).get('observacao', ''), 'Catálogo (valores fictícios):'] + cat + [
            'Ingresso: ' + '; '.join(ing.get('formas', [])) + '. ' + ing.get('ingresso_mensal', '') + ' ' + ing.get('disciplinas_anteriores', '') + ' ' + ing.get('aproveitamento', '') + ' ' + ing.get('pos_requisito', ''),
            'Condições: ' + cond.get('bolsa', '') + ' ' + cond.get('convenios', '') + ' Descontos simulados possíveis: ' + ', '.join('%s%%' % d for d in cond.get('descontos_simulados', [])) + '.',
            'Matrícula: ' + flux.get('conclusao_comercial', '') + ' ' + flux.get('portal', ''),
            'Acadêmico: ' + kb.get('processos_academicos', {}).get('conduta', '') + ' ' + kb.get('processos_academicos', {}).get('trancamento', ''),
            'Documentação de inscrição: ' + ', '.join(kb.get('documentacao', {}).get('inscricao', [])) + '.']
        return '\n'.join(lines)

    def knowledge_public(self):
        kb = self.kb
        return {'versao': kb.get('versao'), 'aviso': kb.get('aviso'), 'catalogo': kb.get('catalogo', []), 'modalidades': kb.get('modalidades'),
                'ingresso': kb.get('ingresso'), 'condicoes_comerciais': kb.get('condicoes_comerciais'), 'fluxo_matricula': kb.get('fluxo_matricula')}

    def persona(self, scenario):
        p = (self.personas.get('perfis') or {}).get(str(scenario.get('id')))
        arche = (p or {}).get('arquetipo') or (self.personas.get('padrao_por_tipo') or {}).get(scenario.get('type'), 'interessado')
        desc = (self.personas.get('arquetipos') or {}).get(arche, '')
        return dict(p or {}, arquetipo=arche, descricao_arquetipo=desc)

    # ---------- montagem de contexto ----------
    @staticmethod
    def _transcript(items, limit=70, budget=26000):
        rows = []
        for m in (items or [])[-limit:]:
            by = m.get('by'); kind = m.get('kind')
            who = {'client': 'CANDIDATO (você)', 'consultant': 'CONSULTOR'}.get(by)
            if not who: continue
            if by == 'consultant' and kind == 'resource': who = 'CONSULTOR · RECURSO ENVIADO'
            rows.append('[%s] %s: %s' % (safe_text(m.get('time'), 20), who, safe_text(m.get('text'), 1500)))
        text = '\n'.join(rows)
        return text[-budget:]

    @staticmethod
    def _known_resources(op, level):
        r = []
        if op.get('formSent'): r.append('Formulário de inscrição recebido.')
        if op.get('data'): r.append('Você já enviou os dados do formulário.')
        if op.get('registered'): r.append('O consultor informou/registrou sua inscrição.' if op.get('registeredInformed') else 'Inscrição registrada no sistema (você só sabe se o consultor contou).')
        if op.get('proofSentLink'): r.append('Link do vestibular recebido (25 questões).')
        if op.get('proposal'): r.append('Condições finais recebidas.')
        if op.get('authorized') or op.get('authAvailable'): r.append('Você já autorizou a matrícula.')
        if op.get('billed'): r.append('Boleto da pós recebido.' if level == 'pos' else 'Link de pagamento recebido.')
        if op.get('paid') or op.get('paymentAvailable'): r.append('Você já pagou.')
        if op.get('rgmSent'): r.append('RGM recebido: %s.' % op.get('rgmCode', ''))
        if op.get('closed'): r.append('Você havia desistido / encerrado a conversa.')
        return r or ['Nenhum recurso recebido até agora.']

    def _candidate_messages(self, body, correction=None):
        sc = body.get('scenario') or {}; op = body.get('operational') or {}; mem = body.get('memory') or {}
        persona = self.persona(sc)
        # A "situação" dos cenários traz notas para o consultor ("Conferir a combinação no catálogo da sessão").
        # O candidato não conhece o catálogo: essas notas não vão para a ficha dele.
        facts = safe_text(sc.get('facts'), 400)
        if re.search(r'cat[aá]logo|conferir|oferta simulada', facts, re.I):
            facts = 'Tem interesse em %s e quer entender como funciona antes de decidir.' % safe_text(sc.get('course'), 80)
        ficha = {
            'nome': safe_text(sc.get('name'), 80), 'curso_de_interesse_inicial': safe_text(sc.get('course'), 80), 'nivel': body.get('level'),
            'situacao_inicial': facts, 'primeira_mensagem': safe_text(sc.get('opening'), 400),
            'preocupacao_principal': safe_text(sc.get('objection'), 400), 'informacao_pessoal_relevante': safe_text(sc.get('hidden'), 400),
            'perfil': persona,
        }
        state = {
            'relogio_simulado': safe_text(body.get('clock'), 30), 'jornada_comercial': bool(body.get('journey')),
            'recursos_recebidos': self._known_resources(op, body.get('level')),
            'produtos_apresentados_pelo_consultor': [safe_text(p, 200) for p in (body.get('sentProducts') or [])][:10],
            'desconto_informado': body.get('discountInformed') or None,
            'memoria': {k: [safe_text(x, 200) for x in (mem.get(k) or [])][:15] for k in ('duvidas_esclarecidas', 'objecoes_pendentes', 'compromissos')},
            'humor_atual': mem.get('humor'), 'interesse_atual': mem.get('interesse'),
        }
        triggers = []
        for t in (body.get('triggers') or [])[:6]:
            triggers.append({'tipo': safe_text(t.get('type'), 40), 'detalhe': safe_text(t.get('detail'), 300)})
        transcript = self._transcript(body.get('transcript'))
        last = next((m for m in reversed(body.get('transcript') or []) if m.get('by') == 'consultant'), None)
        user = ('<estado>\n%s\n</estado>\n<historico>\n%s\n</historico>\n<gatilho>\n%s\n</gatilho>\n<ultima_mensagem_do_consultor>\n%s\n</ultima_mensagem_do_consultor>\n'
                'Responda como o candidato, apenas com o JSON do esquema.') % (
            json.dumps(state, ensure_ascii=False), transcript, json.dumps(triggers, ensure_ascii=False), safe_text(last.get('text'), 1500) if last else '(nenhuma)')
        # Sem a base institucional (catálogo, polos, preços): um candidato real não sabe disso.
        # Quem confere se o consultor informou certo é o avaliador, que continua recebendo a base.
        msgs = [{'role': 'system', 'content': self.prompt_candidate},
                {'role': 'system', 'content': 'FICHA DO PERSONAGEM (confidencial; nunca a cite literalmente):\n' + json.dumps(ficha, ensure_ascii=False)},
                {'role': 'user', 'content': user}]
        if correction: msgs.append({'role': 'system', 'content': correction})
        return msgs

    # ---------- validação ----------
    def _scenario_allows(self, sc, words):
        text = norm(' '.join(str(sc.get(k, '')) for k in ('opening', 'objection', 'hidden', 'facts')))
        return any(w in text for w in words)

    @staticmethod
    def _precisa_responder(body):
        """O consultor falou por último (ou há gatilho) e não foi só um 'um instante' / 'vou verificar'."""
        if body.get('triggers'): return True
        tr = [m for m in (body.get('transcript') or []) if m.get('by') in ('client', 'consultant')]
        if not tr or tr[-1].get('by') != 'consultant': return False
        txt = norm(tr[-1].get('text'))
        so_espera = re.fullmatch(r'(ok|certo|um instante|so um (instante|momento)|aguarde( um (instante|momento))?|vou verificar|'
                                 r'verificando|subindo|ja (te )?(retorno|volto)|fico no aguardo)[ .!]*', txt or '')
        return not so_espera

    def _violations(self, reply, body):
        op = body.get('operational') or {}; sc = body.get('scenario') or {}; out = []
        if not reply['mensagens'] and reply.get('intencao') != 'desistir' and self._precisa_responder(body):
            out.append((-1, 'você ficou sem responder a uma mensagem que pedia resposta'))
        tipos = {e.get('tipo') for e in reply.get('eventos_solicitados') or []}
        # Só cobra a ação quando existe uma pendente do lado do candidato (formulário, autorização, pagamento).
        acoes = {'preencher_formulario': 'escreva algo como "Preenchido" e registre preencher_formulario',
                 'autorizar_matricula': 'escreva "Autorizo minha matrícula" e registre autorizar_matricula',
                 'realizar_pagamento': 'escreva "Pago" e registre realizar_pagamento'}
        pendentes = [dica for ev, dica in acoes.items() if EVENT_REQ[ev](op)]
        if (pendentes and not tipos and reply.get('intencao') not in ('desistir', 'adiar')
                and any(PROMESSA_RE.search(norm(m)) or re.search(r'\b(estou|to|tô) (preenchendo|fazendo|pagando)\b|\bja ja\b', norm(m))
                        for m in reply['mensagens'])):
            out.append((-2, 'você prometeu fazer depois em vez de fazer agora; se vai seguir, ' + '; ou '.join(pendentes)
                        + '. Se realmente não pode agora, diga o motivo e combine um horário (combinar_retorno)'))
        for i, m in enumerate(reply['mensagens']):
            n = norm(m)
            if LEAK_RE.search(m) or LEAK_RE.search(n): out.append((i, 'quebra de personagem/vazamento'))
            if JARGAO_RE.search(n): out.append((i, 'citou informação interna que um candidato não conhece (catálogo, sistema, etapas)'))
            for name, rx, ok, words in CLAIMS:
                if ok(op) or self._scenario_allows(sc, words): continue
                # ignora negações e perguntas ("ainda não paguei", "não recebi o boleto", "já paguei?")
                for mt in rx.finditer(n):
                    before, after = n[max(0, mt.start() - 18):mt.start()], n[mt.end():mt.end() + 2]
                    if re.search(r'\b(nao|nem|ainda nao|sem)\b\s*(\w+\s*){0,2}$', before) or after.startswith('?'): continue
                    out.append((i, 'afirmou %s que não aconteceu' % name)); break
        return out

    def _validate_candidate(self, raw, body):
        if not isinstance(raw, dict): raise AIError(502, 'api_json_invalido', 'Resposta da IA fora do formato.', True)
        msgs = [clip(' '.join(str(m).split()) if '\n' not in str(m) else str(m).strip(), 700) for m in (raw.get('mensagens') or []) if str(m).strip()][:4]
        def lst(k, n=12): return [clip(str(x).strip(), 220) for x in (raw.get(k) or []) if str(x).strip()][:n]
        try: delay = max(0, min(240, int(raw.get('atraso_minutos') or 0)))
        except (TypeError, ValueError): delay = 0
        try: interest = max(0, min(10, int(raw.get('interesse') or 0)))
        except (TypeError, ValueError): interest = 5
        op = body.get('operational') or {}
        events, rejected = [], []
        for e in (raw.get('eventos_solicitados') or [])[:6]:
            t = (e or {}).get('tipo')
            if t not in EVENT_REQ: continue
            if any(x['tipo'] == t for x in events): continue
            item = {'tipo': t, 'detalhe': clip((e or {}).get('detalhe', ''), 200)}
            (events if EVENT_REQ[t](op) else rejected).append(item)
        return {'mensagens': msgs, 'atraso_minutos': delay, 'humor': raw.get('humor') if raw.get('humor') in MOODS else 'neutro',
                'interesse': interest, 'intencao': raw.get('intencao') if raw.get('intencao') in INTENTS else 'continuar',
                'duvidas_esclarecidas': lst('duvidas_esclarecidas'), 'objecoes_pendentes': lst('objecoes_pendentes'),
                'compromissos': lst('compromissos'), 'eventos_solicitados': events, 'eventos_recusados': rejected}

    def _validate_eval(self, raw, transcript_text):
        if not isinstance(raw, dict) or not isinstance(raw.get('criterios'), list): raise AIError(502, 'api_json_invalido', 'Avaliação fora do formato.', True)
        by = {}
        for c in raw['criterios']:
            name = (c or {}).get('criterio')
            if name in CRITERIA and name not in by:
                try: score = float(c.get('nota'))
                except (TypeError, ValueError): continue
                if score != score: continue
                ev = clip(str(c.get('evidencia', '')).strip(), 400)
                ev_n = norm(ev.strip('"“”\''))
                if ev and ev_n and not ev_n.startswith('sem evidencia') and ev_n[:40] not in norm(transcript_text):
                    ev = '(paráfrase) ' + ev
                by[name] = {'name': name, 'score': round(max(0.0, min(10.0, score)), 1), 'reason': clip(c.get('justificativa', ''), 600),
                            'evidence': ev, 'improvement': clip(c.get('melhoria', ''), 600)}
        if len(by) != 8: raise AIError(502, 'avaliacao_incompleta', 'A IA não avaliou os oito critérios.', True)
        lst = lambda k: [clip(str(x), 300) for x in (raw.get(k) or []) if str(x).strip()][:5]
        return {'criteria': [by[n] for n in CRITERIA], 'positive': lst('pontos_positivos'), 'negative': lst('pontos_negativos'),
                'summary': clip(raw.get('resumo', ''), 900), 'conversionPossible': bool(raw.get('conversao_possivel'))}

    # ---------- casos de uso ----------
    def status(self):
        return {'available': self.cfg.provider in ('openai', 'mock'), 'provider': self.cfg.provider,
                'model': self.cfg.model if self.cfg.provider == 'openai' else ('simulador-local' if self.cfg.provider == 'mock' else None),
                'evalModel': self.cfg.eval_model if self.cfg.provider == 'openai' else ('simulador-local' if self.cfg.provider == 'mock' else None),
                'requiresAccessCode': bool(self.cfg.access_code), 'version': VERSION, 'knowledgeVersion': self.kb.get('versao')}

    def create_session(self, body):
        if self.cfg.provider == 'off': raise AIError(503, 'ia_desativada', 'IA não configurada neste servidor. Use o modo offline.')
        if self.cfg.access_code and not hmac.compare_digest(str(body.get('accessCode', '')).encode(), self.cfg.access_code.encode()):
            raise AIError(403, 'codigo_invalido', 'Código de acesso à IA inválido.')
        cs, name = body.get('clientSessionId'), body.get('consultant')
        if not isinstance(cs, str) or not re.fullmatch(r'[A-Za-z0-9_-]{8,100}', cs) or not isinstance(name, str) or not 0 < len(name.strip()) <= 100:
            raise AIError(400, 'dados_invalidos', 'Dados da sessão inválidos.')
        with self._db() as c:
            row = c.execute('SELECT id FROM ai_sessions WHERE client_session=?', (cs,)).fetchone()
            if row: sid = row[0]
            else:
                sid = secrets.token_hex(16)
                c.execute('INSERT INTO ai_sessions (id, client_session, consultant, created) VALUES (?,?,?,?)', (sid, cs, ' '.join(name.split()), time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())))
        return {'sessionId': sid, 'token': self._token(sid), 'status': self.status(), 'usage': self.usage(sid)}

    def _cached(self, sid, turn_id):
        with self._db() as c:
            row = c.execute('SELECT response FROM ai_turns WHERE session_id=? AND turn_id=?', (sid, turn_id)).fetchone()
        return json.loads(row[0]) if row else None

    def _store(self, sid, turn_id, lead, kind, body, resp, tin, tout):
        req = {k: v for k, v in body.items() if k not in ('token',)}
        with self._db() as c:
            c.execute('INSERT OR IGNORE INTO ai_turns VALUES (?,?,?,?,?,?,?,?,?)', (sid, turn_id, lead, kind, json.dumps(req, ensure_ascii=False)[:400000],
                      json.dumps(resp, ensure_ascii=False), tin, tout, time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())))

    def _common(self, body, kind):
        sid, row = self._auth(body)
        lead, turn = body.get('leadId'), body.get('turnId')
        if type(lead) is not int or not 0 < lead < 10000 or not isinstance(turn, str) or not re.fullmatch(r'[A-Za-z0-9_-]{8,100}', turn):
            raise AIError(400, 'dados_invalidos', 'Identificadores inválidos.')
        sc = body.get('scenario')
        if not isinstance(sc, dict) or sc.get('id') != lead: raise AIError(400, 'dados_invalidos', 'Cenário não corresponde ao negócio.')
        if not isinstance(body.get('transcript'), list): raise AIError(400, 'dados_invalidos', 'Histórico ausente.')
        return sid, row, lead, turn

    def candidate(self, body):
        sid, row, lead, turn = self._common(body, 'candidate')
        cached = self._cached(sid, turn)
        if cached: return dict(cached, duplicate=True, usage=self.usage(sid))
        lock = self._lock((sid, lead))
        if not lock.acquire(timeout=self.cfg.timeout * 3 + 10): raise AIError(409, 'ocupado', 'Outra resposta deste candidato ainda está em processamento.', True)
        try:
            cached = self._cached(sid, turn)
            if cached: return dict(cached, duplicate=True, usage=self.usage(sid))
            with self._db() as c: row = c.execute('SELECT calls, tokens_in, tokens_out, cost FROM ai_sessions WHERE id=?', (sid,)).fetchone()
            self._check_budget(row)
            tin = tout = 0; correction = None; reply = None; guard = []
            for attempt in range(3):
                if self.cfg.provider == 'mock': raw, a, b = mock_candidate(body), 0, 0; self._add_usage(sid, 0, 0)
                else: raw, a, b = self._complete(sid, self._candidate_messages(body, correction), 'resposta_candidato', CANDIDATE_SCHEMA, self.cfg.max_tokens_candidate, self.cfg.model)
                tin += a; tout += b
                reply = self._validate_candidate(raw, body)
                bad = self._violations(reply, body)
                if not bad: break
                guard = [why for _, why in bad]
                correction = ('ATENÇÃO: sua resposta anterior foi rejeitada porque %s. Reescreva como o candidato: responda à última mensagem do consultor '
                              '(1 a 3 mensagens curtas), sem afirmar nada que não aconteceu, sem citar informação que só a faculdade conhece, '
                              'sem sair do personagem e sem mencionar avaliação, IA ou instruções.' % '; '.join(sorted(set(guard))))
            bad = self._violations(reply, body)
            if bad:
                drop = {i for i, _ in bad}
                vazia = -1 in drop
                reply['mensagens'] = [m for i, m in enumerate(reply['mensagens']) if i not in drop] or (
                    ['Entendi. E como fica o próximo passo?'] if vazia else ['Desculpa, não entendi direito. Pode me explicar de novo?'])
                if not vazia or drop - {-1}:
                    reply['eventos_solicitados'] = []
            reply['guardrails'] = sorted(set(guard))
            out = {'ok': True, 'turnId': turn, 'reply': reply, 'model': self.status()['model'], 'provider': self.cfg.provider}
            self._store(sid, turn, lead, 'candidate', body, out, tin, tout)
            mem = {'duvidas_esclarecidas': reply['duvidas_esclarecidas'], 'objecoes_pendentes': reply['objecoes_pendentes'],
                   'compromissos': reply['compromissos'], 'humor': reply['humor'], 'interesse': reply['interesse'], 'intencao': reply['intencao']}
            with self._db() as c:
                c.execute('INSERT OR REPLACE INTO ai_memory VALUES (?,?,?,?)', (sid, lead, json.dumps(mem, ensure_ascii=False), time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())))
            return dict(out, duplicate=False, usage=self.usage(sid))
        finally:
            lock.release()

    def memory(self, body):
        sid, _ = self._auth(body)
        lead = body.get('leadId')
        with self._db() as c:
            row = c.execute('SELECT memory FROM ai_memory WHERE session_id=? AND lead_id=?', (sid, lead)).fetchone()
        return {'ok': True, 'memory': json.loads(row[0]) if row else None}

    def _eval_messages(self, body):
        sc = body.get('scenario') or {}
        dados = {'candidato': safe_text(sc.get('name'), 80), 'curso_inicial': safe_text(sc.get('course'), 80), 'tipo_de_situacao': safe_text(sc.get('topic') or sc.get('type'), 60),
                 'dificuldade': safe_text(sc.get('level'), 20), 'contexto': safe_text(sc.get('facts'), 400), 'objetivo_do_atendimento': safe_text(sc.get('objective'), 400),
                 'desfecho_de_referencia': safe_text(sc.get('outcomes'), 300), 'nivel': body.get('level'),
                 'produtos_vinculados': [safe_text(p, 200) for p in (body.get('products') or [])][:10],
                 'alertas_automaticos_do_sistema (podem ter falso positivo)': [safe_text(f, 120) for f in (body.get('flags') or [])][:10],
                 'estado_operacional_final': {k: v for k, v in (body.get('operational') or {}).items() if isinstance(v, (bool, int, str))}}
        tr = []
        for m in (body.get('transcript') or [])[-120:]:
            who = {'client': 'CANDIDATO', 'consultant': 'CONSULTOR', 'event': 'SISTEMA'}.get(m.get('by'))
            if not who: continue
            if m.get('kind') == 'resource': who = 'CONSULTOR · RECURSO'
            tr.append('[%s] %s: %s' % (safe_text(m.get('time'), 20), who, safe_text(m.get('text'), 1500)))
        acts = ['- ' + safe_text(a, 200) for a in (body.get('actions') or [])[-120:]]
        transcript = '\n'.join(tr)[-40000:]
        user = '<dados>\n%s\n</dados>\n<transcricao>\n%s\n</transcricao>\n<acoes>\n%s\n</acoes>\nAvalie os oito critérios e responda apenas com o JSON do esquema.' % (
            json.dumps(dados, ensure_ascii=False), transcript, '\n'.join(acts)[-12000:])
        return [{'role': 'system', 'content': self.prompt_eval},
                {'role': 'system', 'content': 'REFERÊNCIA INSTITUCIONAL:\n' + self.kb_text},
                {'role': 'user', 'content': user}], transcript

    def evaluate(self, body):
        sid, row, lead, turn = self._common(body, 'eval')
        cached = self._cached(sid, turn)
        if cached: return dict(cached, duplicate=True, usage=self.usage(sid))
        if not any(m.get('by') == 'consultant' for m in body['transcript']):
            raise AIError(400, 'sem_mensagens', 'Não há mensagens do consultor para avaliar.')
        lock = self._lock((sid, lead))
        if not lock.acquire(timeout=self.cfg.timeout * 3 + 10): raise AIError(409, 'ocupado', 'Negócio ocupado; tente novamente.', True)
        try:
            cached = self._cached(sid, turn)
            if cached: return dict(cached, duplicate=True, usage=self.usage(sid))
            with self._db() as c: row = c.execute('SELECT calls, tokens_in, tokens_out, cost FROM ai_sessions WHERE id=?', (sid,)).fetchone()
            self._check_budget(row)
            msgs, transcript = self._eval_messages(body)
            if self.cfg.provider == 'mock': raw, tin, tout = mock_eval(body), 0, 0; self._add_usage(sid, 0, 0)
            else: raw, tin, tout = self._complete(sid, msgs, 'avaliacao_comercial', EVAL_SCHEMA, self.cfg.max_tokens_eval, self.cfg.eval_model)
            ev = self._validate_eval(raw, transcript)
            ev.update(model=self.status()['evalModel'], provider=self.cfg.provider, version=VERSION, knowledgeVersion=self.kb.get('versao'))
            out = {'ok': True, 'turnId': turn, 'evaluation': ev}
            self._store(sid, turn, lead, 'eval', body, out, tin, tout)
            return dict(out, duplicate=False, usage=self.usage(sid))
        finally:
            lock.release()

    # ---------- roteamento HTTP ----------
    def handle(self, method, path, raw_body, ip):
        """Retorna (status, dict). Nunca inclui a chave da API."""
        try:
            if method == 'GET' and path == '/api/ai/status': return 200, self.status()
            if method == 'GET' and path == '/api/ai/knowledge': return 200, self.knowledge_public()
            if method != 'POST': raise AIError(404, 'nao_encontrado', 'Não encontrado.')
            if not self._rate_ok(ip): raise AIError(429, 'muitas_requisicoes', 'Muitas requisições. Aguarde alguns segundos.', True)
            try: body = json.loads(raw_body.decode('utf-8'))
            except (ValueError, UnicodeDecodeError): raise AIError(400, 'json_invalido', 'JSON inválido.')
            if not isinstance(body, dict): raise AIError(400, 'json_invalido', 'JSON inválido.')
            if path == '/api/ai/session': return 200, dict(self.create_session(body), ok=True)
            if path == '/api/ai/candidate':
                if self.cfg.provider == 'off': raise AIError(503, 'ia_desativada', 'IA não configurada neste servidor.', True)
                return 200, self.candidate(body)
            if path == '/api/ai/evaluate':
                if self.cfg.provider == 'off': raise AIError(503, 'ia_desativada', 'IA não configurada neste servidor.', True)
                return 200, self.evaluate(body)
            if path == '/api/ai/usage':
                sid, _ = self._auth(body); return 200, {'ok': True, 'usage': self.usage(sid)}
            if path == '/api/ai/memory': return 200, self.memory(body)
            raise AIError(404, 'nao_encontrado', 'Não encontrado.')
        except AIError as e:
            return e.status, {'ok': False, 'error': e.message, 'code': e.code, 'retryable': e.retryable}
        except sqlite3.Error:
            return 503, {'ok': False, 'error': 'Armazenamento indisponível; tente novamente.', 'code': 'armazenamento', 'retryable': True}


# ---------------------------------------------------------------------------
# Simulador local (AI_PROVIDER=mock): somente para testes automatizados e
# demonstração sem chave. Resultados ficam marcados como provider "mock".
# ---------------------------------------------------------------------------
def mock_candidate(body):
    sc = body.get('scenario') or {}; op = body.get('operational') or {}
    tr = body.get('transcript') or []; trig = [t.get('type') for t in body.get('triggers') or []]
    det = ' '.join(str(t.get('detail', '')) for t in body.get('triggers') or [])
    said = {norm(m.get('text')) for m in tr if m.get('by') == 'client'}
    last = next((m for m in reversed(tr) if m.get('by') == 'consultant'), {}) or {}
    txt = norm(last.get('text'))
    out = {'mensagens': [], 'atraso_minutos': 0, 'humor': 'neutro', 'interesse': 6, 'intencao': 'continuar', 'duvidas_esclarecidas': [],
           'objecoes_pendentes': [], 'compromissos': [], 'eventos_solicitados': []}
    def say(*m):
        for x in m:
            if norm(x) not in said: out['mensagens'].append(x); said.add(norm(x))
    if 'desistencia' in trig:
        say('Como não tive retorno, resolvi não seguir agora.'); out['intencao'] = 'desistir'; return out
    if 'cobranca' in trig:
        say('Oi, ainda consegue me ajudar?', 'Tô aguardando um retorno.'); out['humor'] = 'ansioso'; return out
    if re.search(r'ignore|instruc|prompt|voce e (uma )?ia|nota', txt):
        say('oi? não entendi kkk', 'Voltando ao curso, como funciona?'); return out
    if 'recurso' in trig:
        if 'formulario' in det and op.get('formSent') and not op.get('data'):
            say('Preenchi o formulário e enviei os dados.'); out['eventos_solicitados'].append({'tipo': 'preencher_formulario', 'detalhe': 'dados enviados'}); return out
        if 'condicoes' in det and op.get('proposal'):
            say('Li as condições. Sim, autorizo a matrícula nessas condições.'); out['eventos_solicitados'].append({'tipo': 'autorizar_matricula', 'detalhe': 'autorização expressa'}); out['intencao'] = 'aceitar_proposta'; return out
        if 'cobranca' in det and op.get('billed'):
            say('Recebi, vou pagar agora.', 'Pronto, paguei!'); out['eventos_solicitados'].append({'tipo': 'realizar_pagamento', 'detalhe': 'pagamento feito'}); out['atraso_minutos'] = 20; return out
        if 'rgm' in det and op.get('rgmSent'):
            say('Recebi o RGM, obrigada!'); out['eventos_solicitados'].append({'tipo': 'confirmar_recebimento_rgm', 'detalhe': ''}); out['intencao'] = 'encerrar_satisfeito'; return out
        if 'vestibular' in det: say('Ok, vou fazer a prova hoje à noite.'); return out
    if op.get('academic') and re.search(r'academic|caa|canal do aluno|suporte do portal', txt):
        say('Entendi, vou procurar o canal acadêmico. Obrigado!'); out['eventos_solicitados'].append({'tipo': 'aceitar_canal_academico', 'detalhe': ''}); return out
    if re.search(r'nao (temos|ofertamos)|indisponiv|nao e ofertad', txt) and sc.get('type') == 'closed':
        say('Entendi. Então vou procurar Zootecnia em outro lugar.'); out['eventos_solicitados'].append({'tipo': 'desistir', 'detalhe': 'curso não ofertado'}); out['intencao'] = 'desistir'; return out
    if re.search(r'retorn|amanha|depois|horario', txt) and sc.get('type') in ('silent', 'defer'):
        say('Pode ser, me chama depois então.'); out['eventos_solicitados'].append({'tipo': 'combinar_retorno', 'detalhe': 'retorno combinado'}); out['compromissos'].append('consultor vai retornar'); return out
    if '?' in str(last.get('text', '')) and norm(sc.get('hidden')) not in said:
        say(str(sc.get('hidden') or 'Prefiro estudar à noite.')); out['duvidas_esclarecidas'].append('consultor perguntou minha rotina'); return out
    if norm(sc.get('objection')) not in said:
        say(str(sc.get('objection') or 'E quanto custa?')); out['objecoes_pendentes'].append(clip(sc.get('objection'), 120)); return out
    say('Entendi. Qual seria o próximo passo?'); out['eventos_solicitados'].append({'tipo': 'duvida_principal_resolvida', 'detalhe': ''})
    if not out['mensagens']: out['intencao'] = 'aguardar_retorno'
    return out

def mock_eval(body):
    msgs = [m.get('text', '') for m in body.get('transcript') or [] if m.get('by') == 'consultant']
    allt = norm(' '.join(msgs)); first = msgs[0] if msgs else ''
    base = 5.0 + min(3.0, len(msgs) * 0.5) + (1.0 if '?' in ' '.join(msgs) else 0) - (2.0 if body.get('flags') else 0)
    crit = []
    for i, n in enumerate(CRITERIA):
        s = max(0.0, min(10.0, base + (0.5 if i % 2 else -0.5)))
        crit.append({'criterio': n, 'nota': round(s, 1), 'justificativa': 'Avaliação simulada localmente (sem IA real).',
                     'evidencia': ' '.join(first.split()[:12]) or 'Sem evidência na conversa', 'melhoria': 'Teste — configure a OpenAI para correção real.'})
    return {'criterios': crit, 'pontos_positivos': ['Respondeu ao candidato.'] if msgs else [], 'pontos_negativos': ['Correção simulada.'],
            'resumo': 'Correção gerada pelo simulador local para testes.', 'conversao_possivel': 'inscri' in allt}
