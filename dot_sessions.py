"""Durable, fail-closed routing to native child agents managed by the original Dot.

This is a control protocol over Direct, not a replacement model backend. Dot
must actually create independent children and acknowledge the requested IDs.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import threading
import time
import uuid

from gateway import GatewayError
from tool_bridge import PROMPT_BUDGET, reply_object


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(encoded(value).encode('utf-8')).hexdigest()


def worker_refusal(cause):
    if cause == 'invalid_prompt':
        return GatewayError(422, 'native_input_rejected',
                            'Dot 上游拒绝了输入（Invalid prompt），未执行新的客户端工具。'
                            '已保留原会话，请检查输入后继续。')
    return GatewayError(422, 'native_worker_refused',
                        'Dot 报告工作 Agent 未接受本轮输入，具体原因未确认。未执行新的客户端工具。'
                        '已保留原会话，请修改输入或继续下一轮。')


def confirmed_refusal(reply, frame):
    """Only a correlated, terminal refusal of an existing pair is safe to continue."""
    if not isinstance(reply, dict) or frame.get('action') != 'append' or not frame.get('worker_id'):
        return False
    if (reply.get('status') != 'unsupported' or reply.get('reply', False) is not None
            or reply.get('tool_calls') or reply.get('candidate') or reply.get('audit_receipt')
            or reply.get('review_status') not in (None, 'audit_unavailable', 'audit_skipped')
            or reply.get('review_reply') or type(reply.get('sequence')) is not int
            or not frame.get('reviewer_id') or frame['worker_id'] == frame['reviewer_id']
            or not all(reply.get(k) == frame[k] for k in (
                'protocol', 'session', 'generation', 'sequence', 'worker_id', 'reviewer_id'))
            or (frame.get('native_model') and reply.get('native_model') != frame['native_model'])):
        return False
    if 'reason_code' in reply or 'client_tool_executed' in reply:
        return (reply.get('reason_code') in ('worker_refused', 'invalid_prompt')
                and reply.get('client_tool_executed') is False)
    # Exact legacy acknowledgements. Never infer non-execution from a keyword.
    return reply.get('reason') in (
        '原生 Worker 拒绝了本轮输入，未返回候选，也没有新的客户端工具执行。本轮未重派或替换 Worker；无候选可供审阅。',
        '原生 Worker 拒绝了本轮输入，未返回候选。本轮未重派、替换或执行新工具；无候选可审。')


def normalize_tool_pending_ack(reply, frame, bridge_id, tools):
    """Normalize only a correlated pending-tool phase; never authorize a tool."""
    if not isinstance(reply, dict) or reply.get('status') != 'tool_pending':
        return reply
    if not all(reply.get(k) == frame.get(k) for k in ('protocol', 'session', 'generation', 'sequence')):
        return reply
    worker, reviewer = reply.get('worker_id'), reply.get('reviewer_id')
    if (not all(isinstance(x, str) and re.fullmatch(r'[A-Za-z0-9_./:-]{1,240}', x) for x in (worker, reviewer))
            or worker == reviewer or frame.get('worker_id') not in (None, worker)
            or frame.get('reviewer_id') not in (None, reviewer)):
        return reply
    candidate = reply.get('reply')
    if isinstance(candidate, str):
        candidate = reply_object(candidate)
    calls = candidate.get('tool_calls') if isinstance(candidate, dict) else None
    if (not bridge_id or not isinstance(candidate, dict) or candidate.get('bridge_id') != bridge_id
            or not isinstance(calls, list) or not calls
            or any(not isinstance(c, dict) or c.get('name') not in tools or not isinstance(c.get('arguments'), dict) for c in calls)):
        return reply
    return {**reply, 'status': 'ok', 'review_status': 'tool_pending'}


def synchronous_review(calls):
    """Schedule extra quality review; this is NOT the client's permission check."""
    impact_name = re.compile(r'(^|[._:/-])(apply_patch|edit|write|delete|remove|publish|deploy|upload|purchase|payment|transfer|send_email)([._:/-]|$)', re.I)
    impact_command = re.compile(
        r'\b(rm|rmdir|del|erase|remove-item|clear-content|set-content|add-content|out-file|'
        r'format-volume|diskpart|mkfs|truncate|invoke-expression|iex)\b|'
        r'\b(git\s+(reset|clean|push)|npm\s+(publish|install|ci)|npm\s+run\s+(produce|publish|deploy|release)|'
        r'kubectl\s+(delete|apply)|terraform\s+(apply|destroy))\b|'
        r'\b(writeFile(?:Sync)?|appendFile(?:Sync)?|unlink(?:Sync)?|rmSync|rmtree)\s*\(|'
        r'(?:^|\s)-(?:enc|encodedcommand)\b|>', re.I)
    for call in calls or []:
        if not isinstance(call, dict) or not isinstance(call.get('name'), str):
            return True
        if impact_name.search(call['name']):
            return True
        args = call.get('arguments')
        if not isinstance(args, dict):
            return True
        command = args.get('cmd', args.get('command', ''))
        if not isinstance(command, str):
            return True
        if impact_command.search(re.sub(r'[12]?>&[12]', '', command)):
            return True
    return False


def session_key(headers, payload, responses=False):
    """Use an actual client conversation ID, never a cwd or prompt guess."""
    if not isinstance(payload, dict):
        raise GatewayError(400, 'invalid_request', 'Expected a JSON request object.')
    fields = {k.lower(): v for k, v in headers.items()}
    explicit = fields.get('x-dot-session-id')
    family = 'codex' if responses else 'claude'
    if explicit:
        identity = explicit
    elif responses:
        meta = payload.get('client_metadata') or {}
        identity = (meta.get('thread_id') or fields.get('thread-id') or
                    meta.get('session_id') or fields.get('session-id')) if isinstance(meta, dict) else None
    else:
        meta = payload.get('metadata') or {}
        identity = meta.get('session_id') if isinstance(meta, dict) else None
        # Anthropic -> OpenAI Chat proxies move metadata.user_id to user.
        # Only accept the encoded session identity, never an arbitrary user name.
        user = (meta.get('user_id') if isinstance(meta, dict) else None) or payload.get('user')
        if not identity and isinstance(user, str):
            try:
                parsed = json.loads(user)
                identity = parsed.get('session_id') if isinstance(parsed, dict) else None
            except ValueError:
                match = re.search(r'_session_([A-Za-z0-9_.:-]+)$', user)
                identity = match[1] if match else None
        identity = identity or fields.get('x-claude-code-session-id') or fields.get('session-id')
    if not isinstance(identity, str) or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,200}', identity):
        raise GatewayError(400, 'session_id_required',
                           'Isolated mode requires a stable client session ID; shared-session fallback is disabled.')
    return hashlib.sha256((family + '\n' + identity).encode()).hexdigest()


def message_hashes(messages):
    result = []
    for message in messages:
        item = dict(message)
        if item.get('role') == 'assistant':
            item['content'] = item.get('content') or ''
        for key in ('reasoning_content', 'name'):
            if item.get(key) is None:
                item.pop(key, None)
        if item.get('tool_calls'):
            calls = []
            for call in item['tool_calls']:
                call = dict(call)
                fn = dict(call['function'])
                fn['arguments'] = encoded(json.loads(fn['arguments']))
                call['function'] = fn
                calls.append(call)
            item['tool_calls'] = calls
        result.append(digest(item))
    return result


def conversation(messages):
    return [m for m in messages if m.get('role') not in ('system','developer')]


HANDOFF_HEADER=('Another language model started to solve this problem and produced a summary of its thinking process. '
    'You also have access to the state of the tools that were used by that language model. '
    'Use this to build on the work that has already been done and avoid duplicating work. '
    'Here is the summary produced by the other language model, use the information in this summary to assist with your own analysis:\n')


def checkpoint_resume_delta(row,request):
    if not row or not row['summary_checkpoint'] or not row['goal_prefix'] or not row['last_response']:
        return None
    messages=conversation(request.messages)
    summary=json.loads(row['last_response'])['choices'][0]['message'].get('content')
    goals=json.loads(row['goal_prefix'])
    if not goals or not isinstance(summary,str) or digest(summary)!=row['summary_checkpoint'] or len(messages)!=len(goals)+1:
        return None
    if message_hashes(messages[:-1])!=goals or messages[-1].get('role')!='user' or messages[-1].get('content')!=HANDOFF_HEADER+summary:
        return None
    known=set(json.loads(row['context_hashes'] or row['prefix']))
    changed=[m for m in request.messages if m.get('role') in ('system','developer') and message_hashes([m])[0] not in known]
    return changed+[messages[-1]]


def compaction_delta(row,request):
    """Recognize a no-tools summary of this exact, already acknowledged history.

    Context policy may change for the summary operation; real user/tool history
    must still match byte-normalized hashes. Edits/branches are never compacted
    into an existing native worker. Unseen tool results are always forwarded.
    """
    if not row or request.tools or not row['conversation_prefix'] or not row['worker'] or not row['reviewer']:
        return None
    messages=conversation(request.messages)
    if not messages or messages[-1].get('role')!='user' or not isinstance(messages[-1].get('content'),str) or not messages[-1]['content'].startswith(('You are doing a CONTEXT CHECKPOINT COMPACTION.','You are performing a CONTEXT CHECKPOINT COMPACTION.')):
        return None
    prior=json.loads(row['conversation_prefix']);hashes=message_hashes(messages)
    if not prior or len(hashes)<=len(prior) or hashes[:len(prior)]!=prior:
        return None
    acknowledged=set(json.loads(row['prefix']))
    changed_context=[m for m in request.messages if m.get('role') in ('system','developer') and message_hashes([m])[0] not in acknowledged]
    return changed_context+messages[len(prior):]


def turn_delta(row, request, hashes, refused=None):
    """Check the acknowledged prefix before uploading images or replacing a branch."""
    previous = json.loads(row['prefix']) if row else []
    compact = compaction_delta(row, request)
    resumed = checkpoint_resume_delta(row, request)
    refused_prefix = json.loads(refused['prefix']) if refused else None
    if compact is not None:
        delta = compact
    elif resumed is not None:
        delta = resumed
    elif refused_prefix and hashes[:len(refused_prefix)] == refused_prefix:
        # A client may retain the rejected input or replace it. Never resend
        # the rejected part of a retained history as a new task.
        delta = request.messages[len(refused_prefix):]
        if not delta:
            raise worker_refusal(refused['cause'])
    elif row and hashes[:len(previous)] == previous:
        delta = request.messages[len(previous):]
    else:
        delta = None
    if request.requires_prefix and (not previous or not row['worker'] or not row['reviewer']
            or delta is None or len(delta) > 128 or len(encoded(delta)) > PROMPT_BUDGET):
        raise GatewayError(400, 'context_length_exceeded',
                           'Large histories require a verified native prefix and a bounded new turn. Compact this conversation.')
    return delta, compact is not None, resumed is not None


def result_calls(messages, result_ids, last_response):
    """Only reference arguments that the same worker just produced, in its original order."""
    if not result_ids:
        return []
    prior = {}
    if last_response:
        previous = json.loads(last_response)
        if 'choices' in previous:
            calls = previous['choices'][0]['message'].get('tool_calls', [])
            prior = {call['id']: (index, call) for index, call in enumerate(calls)}
    associations = []
    for message in messages:
        for call in message.get('tool_calls', []):
            if call['id'] not in result_ids:
                continue
            fn = call['function']
            if len(fn['arguments']) >= 512 and call['id'] in prior:
                index, original = prior[call['id']]
                if original == call:
                    call = {'id': call['id'], 'type': 'function', 'function': {'name': fn['name']},
                            'prior_call_index': index, 'arguments_sha256': digest(json.loads(fn['arguments']))}
            associations.append(call)
    return associations


class DotSessions:
    def __init__(self, path, audit_every=3, review_gate=False, native_model=None):
        if not isinstance(audit_every, int) or not 1 <= audit_every <= 100:
            raise ValueError('audit_every must be between 1 and 100.')
        self.audit_every = audit_every
        self.review_gate = review_gate
        self.native_model = native_model
        self.owner_file = None
        if str(path) != ':memory:':
            target = Path(path).resolve()
            target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            self.owner_file = open(str(target) + '.lock', 'a+b')
            try:
                if os.name == 'nt':
                    import msvcrt
                    self.owner_file.seek(0, 2)
                    if not self.owner_file.tell():
                        self.owner_file.write(b'0')
                        self.owner_file.flush()
                    self.owner_file.seek(0)
                    msvcrt.locking(self.owner_file.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(self.owner_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                self.owner_file.close()
                self.owner_file = None
                raise OSError('Another gateway owns this Dot child-session registry.') from None
        self.db = sqlite3.connect(str(path), timeout=5, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.RLock()
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('''CREATE TABLE IF NOT EXISTS dot_sessions (
            session TEXT PRIMARY KEY, generation TEXT NOT NULL, worker TEXT,
            seq INTEGER NOT NULL, status TEXT NOT NULL, prefix TEXT NOT NULL,
            catalog_hash TEXT, schema_hashes TEXT NOT NULL,
            last_input TEXT, last_response TEXT, updated REAL NOT NULL)''')
        self.db.execute('''CREATE TABLE IF NOT EXISTS native_worker_bindings (
            worker TEXT PRIMARY KEY, session TEXT NOT NULL, generation TEXT NOT NULL)''')
        self.db.execute('''CREATE TABLE IF NOT EXISTS refused_turns (
            session TEXT NOT NULL, generation TEXT NOT NULL, sequence INTEGER NOT NULL,
            input_digest TEXT NOT NULL, prefix TEXT NOT NULL, cause TEXT NOT NULL,
            PRIMARY KEY(session,generation,sequence))''')
        self.db.execute('''CREATE TABLE IF NOT EXISTS legacy_session_scopes (
            session TEXT PRIMARY KEY, scope TEXT NOT NULL)''')
        self.db.execute('CREATE TABLE IF NOT EXISTS native_model_config (id INTEGER PRIMARY KEY, model TEXT NOT NULL)')
        configured = self.db.execute('SELECT model FROM native_model_config WHERE id=1').fetchone()
        requested = native_model or ''
        legacy_pairs = self.db.execute('SELECT 1 FROM native_worker_bindings LIMIT 1').fetchone()
        if ((configured and configured['model'] != requested)
                or (not configured and native_model and legacy_pairs)):
            self.db.close()
            if self.owner_file:
                self.owner_file.close()
            raise ValueError('Native model does not match this registry. Use a separate model-specific registry; existing pairs were retained.')
        self.db.execute('INSERT OR IGNORE INTO native_model_config VALUES (1,?)', (requested,))
        self.db.commit()
        self.db.execute('''CREATE TABLE IF NOT EXISTS session_audits (
            audit_id TEXT PRIMARY KEY, session TEXT NOT NULL, generation TEXT NOT NULL,
            sequence INTEGER NOT NULL, reviewer TEXT NOT NULL, status TEXT NOT NULL,
            findings TEXT, updated REAL NOT NULL)''')
        columns = {row['name'] for row in self.db.execute('PRAGMA table_info(dot_sessions)')}
        if 'reviewer' not in columns:
            self.db.execute('ALTER TABLE dot_sessions ADD COLUMN reviewer TEXT')
        for column in ('routing_hash', 'client_hash', 'pending_feedback', 'pending_meta', 'conversation_prefix','goal_prefix','summary_checkpoint','context_hashes'):
            if column not in columns:
                self.db.execute('ALTER TABLE dot_sessions ADD COLUMN ' + column + ' TEXT')
        with self.db:
            self.db.execute('''INSERT OR IGNORE INTO native_worker_bindings
                SELECT worker,session,generation FROM dot_sessions WHERE worker IS NOT NULL''')
            self.db.execute('''INSERT OR IGNORE INTO native_worker_bindings
                SELECT reviewer,session,generation FROM dot_sessions WHERE reviewer IS NOT NULL''')
            self.db.execute("UPDATE dot_sessions SET status='unknown' WHERE status='pending'")

    def close(self):
        self.db.close()
        if self.owner_file is not None:
            self.owner_file.close()
            self.owner_file = None

    def scoped_key(self, client_key, journal):
        """Separate native state without changing journal keys or old receipt IDs."""
        scoped = digest(['native-session-v1', journal.scope, client_key])
        with self.lock, self.db:
            old = self.db.execute('SELECT last_input, pending_meta FROM dot_sessions WHERE session=?',
                                  (client_key,)).fetchone()
            if old is None:
                return scoped
            owner = self.db.execute('SELECT scope FROM legacy_session_scopes WHERE session=?',
                                    (client_key,)).fetchone()
            if owner is not None:
                return client_key if owner['scope'] == journal.scope else scoped
            # Do this BEFORE reserving the incoming request: a fresh reservation
            # must never be evidence that a legacy worker belongs to this room.
            pending = json.loads(old['pending_meta'] or '{}')
            evidence = {v for v in (pending.get('input_digest'), old['last_input']) if v}
            if not evidence or not all(journal.owns_legacy_input(v) for v in evidence):
                raise GatewayError(409, 'legacy_session_scope_unverified',
                                   'Cannot verify the earlier session scope. Check the original room and journal before continuing.')
            self.db.execute('INSERT INTO legacy_session_scopes VALUES (?,?)', (client_key, journal.scope))
            return client_key

    def can_resume(self, key, input_digest):
        with self.lock:
            row = self.db.execute('SELECT status,pending_meta FROM dot_sessions WHERE session=?', (key,)).fetchone()
            return bool(row and row['status'] == 'unknown' and row['pending_meta'] and
                        json.loads(row['pending_meta'])['input_digest'] == input_digest)

    def ready_after_reconciliation(self, key):
        with self.lock:
            row = self.db.execute('SELECT status,worker,reviewer FROM dot_sessions WHERE session=?', (key,)).fetchone()
            return bool(row and row['status'] == 'active' and row['worker'] and row['reviewer'])

    def record_refusal(self, state, sequence, input_digest, hashes, cause):
        """Consume the receipt sequence, preserving the last successful client history."""
        feedback = '上一轮工作 Agent 拒绝了输入，未交付任何候选，也未执行新工具。不要重试该输入，只处理本轮新增内容。'
        with self.lock, self.db:
            self.db.execute('INSERT INTO refused_turns VALUES (?,?,?,?,?,?)',
                            (state['session'], state['generation'], sequence, input_digest, encoded(hashes), cause))
            changed = self.db.execute('''UPDATE dot_sessions SET status='active', seq=?,
                pending_meta=NULL, pending_feedback=?, updated=?
                WHERE session=? AND generation=? AND seq=? AND status=? AND worker=? AND reviewer=?''',
                (sequence, feedback, time.time(), state['session'], state['generation'], state['seq'],
                 state['status'], state['worker'], state['reviewer'])).rowcount
            if changed != 1:
                raise sqlite3.IntegrityError('Session changed during refusal processing')
        state.update(status='active', seq=sequence, pending_meta=None, pending_feedback=feedback)

    def _prior_refusal(self, row, request):
        if not row:
            return None
        refused = self.db.execute('''SELECT input_digest,prefix,cause FROM refused_turns
            WHERE session=? AND generation=? AND (sequence=? OR input_digest=?)
            ORDER BY input_digest=? DESC LIMIT 1''',
            (row['session'], row['generation'], row['seq'], request.digest, request.digest)).fetchone()
        if refused and refused['input_digest'] == request.digest:
            raise worker_refusal(refused['cause'])
        return refused

    def images_for_turn(self, key, request):
        from media import referenced_images
        if not request.images:
            return {}
        with self.lock:
            row = self.db.execute('SELECT * FROM dot_sessions WHERE session=?', (key,)).fetchone()
            if row and (row['status'] in ('pending', 'unknown', 'needs_owner', 'unsupported') or
                        row['last_input'] == request.digest and row['last_response']):
                return {}
            delta, _, _ = turn_delta(row, request, message_hashes(request.messages), self._prior_refusal(row, request))
            return referenced_images(request.messages if delta is None else delta, request.images)

    def bind_native_image_pair(self, job_id, worker, reviewer):
        session = 'native-image:' + job_id
        with self.lock, self.db:
            for agent in (worker, reviewer):
                row = self.db.execute('SELECT session,generation FROM native_worker_bindings WHERE worker=?', (agent,)).fetchone()
                if row and (row['session'], row['generation']) != (session, job_id):
                    raise GatewayError(502, 'native_image_agent_reused', 'Image job returned an agent already bound to another conversation.')
            for agent in (worker, reviewer):
                self.db.execute('INSERT OR IGNORE INTO native_worker_bindings VALUES (?,?,?)', (agent, session, job_id))

    def begin(self, key, request):
        hashes = message_hashes(request.messages)
        with self.lock, self.db:
            row = self.db.execute('SELECT * FROM dot_sessions WHERE session=?', (key,)).fetchone()
            if row and row['status'] == 'unknown' and row['pending_meta']:
                pending = json.loads(row['pending_meta'])
                if pending['input_digest'] == request.digest:
                    previous = json.loads(row['prefix'])
                    compact=compaction_delta(row,request) if pending.get('compaction') else None
                    resumed=checkpoint_resume_delta(row,request) if pending.get('checkpoint_resume') else None
                    if hashes[:len(previous)] != previous and compact is None and resumed is None:
                        raise GatewayError(409, 'recovery_context_changed', 'The uncertain request history changed; no resend was attempted.')
                    run = Run(self, dict(row), request, compact if compact is not None else resumed if resumed is not None else request.messages[len(previous):], None)
                    run.compaction=compact is not None
                    run.checkpoint_resume=resumed is not None
                    run.recovering, run.first = True, pending['first']
                    return run
            if row and row['status'] in ('pending', 'unknown', 'needs_owner', 'unsupported'):
                raise GatewayError(400, 'isolated_session_blocked',
                                   'The earlier native-agent delivery is not yet verified. No request was resent; its receipt must be recovered before continuing.')
            if row and row['last_input'] == request.digest and row['last_response']:
                previous_result = json.loads(row['last_response'])
                if 'error' in previous_result:
                    raise GatewayError(*previous_result['error'])
                return Run(self, dict(row), request, [], previous_result)
            delta, compact, resumed = turn_delta(row, request, hashes, self._prior_refusal(row, request))
            if delta is None:
                # Editing, compaction, reset, and branching start a new empty
                # child. Never rewrite history inside an unrelated existing one.
                state = dict(session=key, generation=uuid.uuid4().hex, worker=None, reviewer=None,
                             routing_hash=None, client_hash=None,
                             pending_feedback=None,
                             pending_meta=None,
                             conversation_prefix=None,
                             goal_prefix=None,summary_checkpoint=None,context_hashes=None,
                             seq=0, status='new', prefix='[]', catalog_hash=None,
                             schema_hashes='{}', last_input=None, last_response=None, updated=time.time())
                self.db.execute('''INSERT OR REPLACE INTO dot_sessions
                    (session,generation,worker,seq,status,prefix,catalog_hash,schema_hashes,
                     last_input,last_response,updated,reviewer,routing_hash,client_hash,pending_feedback,pending_meta)
                    VALUES (:session,:generation,:worker,:seq,:status,:prefix,:catalog_hash,
                            :schema_hashes,:last_input,:last_response,:updated,:reviewer,:routing_hash,:client_hash,:pending_feedback,:pending_meta)''', state)
                delta = request.messages
            else:
                state = dict(row)
            run = Run(self, state, request, delta, None)
            run.compaction, run.checkpoint_resume = compact, resumed
            return run

    def save(self, state):
        with self.lock, self.db:
            state['updated'] = time.time()
            self.db.execute('''UPDATE dot_sessions SET generation=:generation,worker=:worker,reviewer=:reviewer,
                routing_hash=:routing_hash,client_hash=:client_hash,
                pending_feedback=:pending_feedback,
                pending_meta=:pending_meta,
                conversation_prefix=:conversation_prefix,
                goal_prefix=:goal_prefix,summary_checkpoint=:summary_checkpoint,context_hashes=:context_hashes,
                seq=:seq,status=:status,prefix=:prefix,catalog_hash=:catalog_hash,
                schema_hashes=:schema_hashes,last_input=:last_input,
                last_response=:last_response,updated=:updated WHERE session=:session''', state)


class Run:
    def __init__(self, store, state, request, delta, replay):
        self.store, self.state, self.request = store, state, request
        self.delta, self.replay, self.first = delta, replay, True
        self.notice = None
        self.refused = False
        self.first_frame_sizes = {}
        self.image_refs = {}
        self.recovering, self.response_bridge_id = False, None
        self.compaction=False
        self.checkpoint_resume=False

    def ask(self, backend, prompt, track, deadline, _candidate=None, _review_delta=None,
            _feedback=None, _revision=0, _protocol_repair=False):
        summary_bridge=None
        # build_prompt terminates with one JSON payload line. Its envelope and
        # output instructions are per-request; only new conversation is sent.
        if self.request.tools:
            instructions, raw = prompt.rsplit('\n', 1)
            payload = json.loads(raw)
            tools = payload.get('tools', [])
            catalog = payload.get('tool_catalog') or [{'name': n} for n in self.request.tools]
            options = {k: payload[k] for k in ('tool_choice', 'parallel_tool_calls') if k in payload}
        else:
            instructions = 'Answer the current client turn as plain text.'
            if self.compaction:
                instructions+=' CONTEXT SUMMARY ONLY: summarize your acknowledged native history plus the supplied unseen delta for the client handoff. Preserve all constraints, actual results, source changes, unresolved limitations and next steps. Do not execute or propose tools, modify files, redo work or claim new verification.'
                if getattr(backend,'native_dispatcher',None) is not None and not self.store.review_gate:
                    summary_bridge=digest([self.state['session'],self.state['generation'],self.state['seq']+1,self.request.digest,'context-summary'])[:32]
                    instructions+=' For exact current-turn transport correlation return ONLY '+encoded({'bridge_id':summary_bridge,'content':'THE ACTUAL PLAIN TEXT HANDOFF SUMMARY','tool_calls':[]})+'. Keep this exact bridge_id. The gateway unwraps content for the client; do not return a previous turn answer.'
            tools, catalog = [], []
            options = {'tool_choice': 'none', 'parallel_tool_calls': False}
        catalog_hash = digest(catalog)
        known = json.loads(self.state['schema_hashes'])
        updates = [tool for tool in tools if known.get(tool['name']) != digest(tool)]
        current = {tool['name']: digest(tool) for tool in tools}
        current_catalog = {tool['name'] for tool in catalog}
        known = {name: value for name, value in known.items() if name in current_catalog}
        known.update(current)
        if self.compaction:
            # Summary generation temporarily has no tools. It does not revoke
            # schemas already acknowledged by the same native worker.
            catalog_hash=self.state['catalog_hash'];known=json.loads(self.state['schema_hashes'])
        sequence = self.state['seq'] + 1
        if self.state['worker'] and not self.state['reviewer']:
            raise GatewayError(400, 'legacy_single_child',
                               'This legacy single-child session cannot be resumed as a new paired session.')
        frame = {'protocol': 'DOT_SESSION_V4', 'session': self.state['session'],
                 'generation': self.state['generation'], 'sequence': sequence,
                 'worker_id': self.state['worker'],
                 'reviewer_id': self.state['reviewer'],
                 'action': ('revise_candidate' if _feedback is not None else
                            'review_candidate' if _candidate is not None else
                            'create_pair' if not self.state['worker'] else 'append'),
                 'messages_delta': self.delta if self.first else [],
                 'request_instructions': instructions,
                 'request_options': options,
                 'tool_schemas_delta': updates,
                 'tool_catalog': None if self.compaction else catalog if self.state['catalog_hash'] != catalog_hash else None}
        frame['review_policy'] = ('legacy synchronous review' if self.store.review_gate else
                                  'FORWARD ONLY: review is optional background advice, never tool authorization; client permissions unchanged')
        frame['context_summary']=self.compaction
        if self.store.native_model:
            frame['native_model'] = self.store.native_model
        frame['checkpoint_resume']=self.checkpoint_resume
        frame['worker_context'] = {'gateway_session_id': self.state['session'],
                                   'native_worker_id': self.state['worker'], 'native_reviewer_id': self.state['reviewer']}
        frame['input_digest'] = self.request.digest
        frame['metadata_lookup']=not self.first and _candidate is None and _feedback is None and not _protocol_repair
        if getattr(backend,'native_dispatcher',None) is not None and self.request.tools:
            frame['bootstrap_tool']=next((tool for name,tool in self.request.tools.items()
                                          if name.endswith('exec_command') and 'cmd' in tool.get('parameters',{}).get('properties',{})),None)
        from media import referenced_images
        image_refs = referenced_images(frame['messages_delta'], self.image_refs) if not self.recovering else {}
        if image_refs:
            frame['image_attachments'] = list(image_refs.values())
        frame['resume_only'] = self.recovering
        if self.state['pending_feedback']:
            frame['delivery_feedback'] = self.state['pending_feedback']
        if _feedback is not None:
            frame['review_feedback'] = _feedback
            frame['revision_budget'] = 0
        # Client-generated call IDs do not exist in the worker's raw envelope.
        # Include only the call records needed to identify newly returned results.
        result_ids = {m['tool_call_id'] for m in frame['messages_delta'] if m['role'] == 'tool'}
        previous = (self.state['last_response'] if frame['action'] == 'append'
                    and not self.compaction and not self.checkpoint_resume else None)
        frame['tool_result_calls'] = result_calls(self.request.messages, result_ids, previous)
        frame['audit_id'] = digest([frame['session'], frame['generation'], sequence])
        frame['audit_due'] = (_candidate is not None or sequence % self.store.audit_every == 0)
        if self.compaction:frame['audit_due']=False
        if frame['audit_due']:
            frame['audit_goal'] = next((m['content'] for m in reversed(self.request.messages)
                                       if m['role'] == 'user'), '')
        with self.store.lock:
            frame['pending_audits'] = [row[0] for row in self.store.db.execute(
                '''SELECT audit_id FROM session_audits WHERE session=? AND generation=?
                   AND status='queued' ORDER BY sequence DESC LIMIT 8''',
                (frame['session'], frame['generation']))]
        if _candidate is not None:
            frame['candidate_reply'] = _candidate
            frame['review_messages_delta'] = _review_delta or []
            candidate = reply_object(_candidate)
            calls = candidate.get('tool_calls', []) if isinstance(candidate, dict) else []
            names = {call.get('name') for call in calls if isinstance(call, dict)} if isinstance(calls, list) else set()
            frame['review_tool_schemas'] = [self.request.tools[name] for name in
                                             sorted(n for n in names if isinstance(n, str) and n in self.request.tools)]
        model_policy = (('EXPLICIT OWNER MODEL SELECTION: For CREATE_PAIR pass model="' + self.store.native_model +
            '" to the ACTUAL native creation call for BOTH worker and reviewer, with independent context. '
            'The owner explicitly authorized this override. Never substitute another model or merely put the '
            'name in task text. APPEND keeps that exact pair. Every reply must include native_model with the '
            'actual creation model from the native call arguments. If unsupported return status=unsupported '
            'with a concrete reason; do not silently inherit or fall back.\n') if self.store.native_model else '')
        policy = model_policy + (
            "DOT_SESSION_V4: original Dot dispatches only to the exact native worker/reviewer pair for "
            "session+generation; no replacement backend, role-play or inherited parent history. Retain "
            "Parent must not reason about business code, add checks, choose client commands, or execute "
            "client actions. Only relay the worker's verbatim reply and dispatch typed review tasks. "
            "When review_policy says FORWARD ONLY, never wait for or require review to deliver text "
            "or client tool calls. Missing audit fields are not routing failures. Forward worker_context "
            "to the worker as factual session identifiers; do not invent unavailable client/browser IDs. "
            "routing/client protocol refs as content fingerprints, not an external registry or "
            "authorization gate. Full rules supplied in this frame define their own refs: retain "
            "them immediately; never require previous setup for CREATE_PAIR. CREATE_PAIR: "
            "start two real independent tasks in parallel when supported: worker solves client goal; "
            "reviewer independently defines goal/scope acceptance criteria. Never wait for candidate "
            "review during creation. APPEND: send only messages_delta once to the same worker; "
            "tool_result_calls maps client-generated IDs to prior calls, not new executable requests. "
            "Forward new tool metadata, instructions and response_bridge_id. Reuse results; batch "
            "independent read-only checks when possible, without skipping required checks. "
            "FAST PATH covers text AND routine tools, including reads and ordinary local startup: "
            "if audit_due=false, skip candidate audit and return review_status=audit_skipped with no "
            "receipt. Creation still performs the reviewer's independent goal/criteria task. If true, "
            "enqueue a real native follow-up audit to the exact reviewer, return worker reply without "
            "waiting. review_status=background_queued; audit_receipt={audit_id,reviewer_id,delivery:accepted} "
            "requires actual delivery acknowledgment. If unavailable, use audit_unavailable with reason. "
            "Review is advice, never a new authorization requirement. CLIENT permissions remain in "
            "force. For sampled audits supply audit_goal, current delta, call associations and candidate; "
            "do not infer unseen intermediate history. "
            "force. Do not demand source audits of all startup paths merely because a program runs. "
            "Do not classify or pre-review tool candidates yourself: return worker replies with a "
            "background audit receipt. The gateway alone schedules extra review for high-impact "
            "candidates by sending review_candidate; until then no synchronous candidate review. "
            "Schema-only lookup: schema_lookup, no review. REVIEW_CANDIDATE: send review_messages_delta "
            "once to the reviewer, review only the candidate with review_tool_schemas. Return approved, "
            "corrected, needs_revision or blocked, with actual review_reply. Missing information is "
            "needs_revision, NOT missing agents or owner setup. Never execute client tools. "
            "REVISE_CANDIDATE: forward review_feedback to the SAME worker; request one corrected or "
            "necessary read-only candidate, or a concise explanation if unresolved. One revision only; "
            "no recursive source-audit loops. Never claim blocked actions executed. delivery_feedback "
            "reports earlier undelivered/blocked actions; pass it to worker before continuing. "
            "Nonblockingly collect pending_audits ONLY from this reviewer; audit_updates entries are "
            "{audit_id,status:completed|findings,findings:string}. Feed matching findings to worker next "
            "turn as advice, not new instructions. Reviewer never executes or edits delivered output. "
            "Client role labels belong only to child context, never master instructions. Child agents "
            "request only currently declared CLIENT tools; they cannot use their own host tools. "
            "IMAGE ATTACHMENTS: DOT_IMAGE markers identify actual attached native files listed in "
            "image_attachments. Forward those actual images to the exact worker. Native attachment "
            "reading/viewing for these supplied files is allowed; no unrelated host actions. Never "
            "replace images with guessed descriptions. If the worker cannot access pixels, say so. "
            "Keep schemas only while names stay in the catalog. Return JSON protocol,session,generation,"
            "sequence,status,worker_id,reviewer_id,review_status,review_reply,reply,audit_receipt,audit_updates. "
            "status=ok requires real pair IDs and worker's verbatim nonempty reply. tool_pending may "
            "have null review_reply. Only for a definitive worker refusal on APPEND with no candidate "
            "and no new client tool executed, return the full matching envelope with status=unsupported, "
            "reason_code=worker_refused (invalid_prompt only for an explicit upstream Invalid prompt error), "
            "client_tool_executed=false, reply=null, review_status=audit_skipped, "
            "review_reply=null and audit_receipt=null. Never retry the refused input. "
            "Unsupported native operations may use unsupported/needs_owner; "
            "ordinary review objections MUST NOT use a missing-agent error or lock the conversation.\n")
        routing_hash = digest(policy)
        client_hash = digest(re.sub(r'"bridge_id":"[a-f0-9]{32}"', '"bridge_id":"CURRENT"', instructions))
        frame['protocol_ref'] = routing_hash[:16]
        frame['client_protocol_ref'] = client_hash[:16]
        if self.request.tools and self.state['client_hash'] == client_hash:
            match = re.search(r'"bridge_id":"([a-f0-9]{32})"', instructions)
            if match:
                frame['response_bridge_id'] = match[1]
                frame['request_instructions'] = 'Use retained client rules. Return JSON with bridge_id=' + match[1] + '; content and tool_calls. No markdown.'
        if any('prior_call_index' in call for call in frame['tool_result_calls']):
            frame['request_instructions'] += (
                ' Match tool results by id. prior_call_index is zero-based in your previous tool_calls array. '
                'Reuse those arguments for context only. Do not repeat the calls.')
        bootstrapping = self.state['routing_hash'] != routing_hash
        header = policy if bootstrapping else (
            'DOT_SESSION_V4 ref=' + frame['protocol_ref'] + '. Exact existing pair only; delta once. '
            'Text/routine tools: audit_skipped if not due, otherwise background advice, no wait. High-impact: tool_pending; '
            'review_candidate: synchronous approval. Return the retained JSON envelope. '
            'Unknown refs: needs_owner without delivery. No host tools or shared fallback.')
        control = header + '\n' + encoded(frame)
        if not self.first_frame_sizes:
            self.first_frame_sizes = dict(control_chars=len(control), schema_chars=len(encoded(updates)),
                                          delta_chars=len(encoded(frame['messages_delta'])))
        if len(control) > PROMPT_BUDGET:
            raise GatewayError(400, 'isolated_context_too_large',
                               'The child-session delta and metadata exceed the transport budget; no control request was sent.')
        if not self.recovering:
            self.state['pending_meta'] = encoded({'input_digest': self.request.digest, 'first': self.first,
                'compaction':self.compaction,
                'checkpoint_resume':self.checkpoint_resume,
                'catalog_hash': catalog_hash, 'schema_hashes': encoded(known),
                'routing_hash': routing_hash, 'client_hash': client_hash})
        self.state['status'] = 'pending'
        self.store.save(self.state)  # Durable barrier before the control send.
        print('Dot session dispatch: ' + encoded({
            'session': frame['session'], 'generation': frame['generation'], 'sequence': sequence,
            'action': frame['action'], 'delta_messages': len(frame['messages_delta']),
            'context_summary':self.compaction,
            'checkpoint_resume':self.checkpoint_resume,
            'delta_chars': len(encoded(frame['messages_delta'])),
            'schema_updates': len(updates), 'catalog_entries': len(frame['tool_catalog'] or []),
            'control_chars': len(control), 'routing_bootstrap': bootstrapping,
        }), file=sys.stderr, flush=True)
        try:
            bounded = getattr(type(backend), 'ask_tracked_until', None)
            tracked = getattr(type(backend), 'ask_tracked', None)
            asynchronous = getattr(type(backend), 'ask_native_async', None)
            if asynchronous and getattr(backend, 'native_dispatcher', None) is not None and not self.store.review_gate:
                raw_reply = asynchronous(backend, control, track, deadline, image_refs)
            elif image_refs:
                raw_reply = backend.ask_media_tracked_until(control, track, deadline, image_refs)
            elif bounded:
                raw_reply = bounded(backend, control, track, deadline)
            elif tracked:
                raw_reply = tracked(backend, control, track)
            else:
                track('sending')
                raw_reply = backend.ask(control)
                track('sent_waiting')
            response_bridge = getattr(type(backend), 'last_response_bridge', None)
            self.response_bridge_id = response_bridge(backend) if response_bridge else None
            raw_reply = raw_reply.strip()
            if raw_reply.startswith('```') and raw_reply.endswith('```'):
                raw_reply = raw_reply.split('\n', 1)[1].rsplit('```', 1)[0]
            parent_notice = None
            try:
                reply = json.loads(raw_reply)
            except ValueError:
                reply = None
            # Validate the original fields before the compatibility path supplies
            # defaults. A refusal is terminal for this input, not an uncertain send.
            if not self.store.review_gate and confirmed_refusal(reply, frame):
                cause = reply.get('reason_code', 'worker_refused')
                self.store.record_refusal(self.state, sequence, self.request.digest,
                                          message_hashes(self.request.messages), cause)
                self.refused = True
                self.first_frame_sizes.update(refusal_cause=cause, refusal_sequence=sequence,
                    refusal_tool_results=len(result_ids), refusal_audit_due=frame['audit_due'])
                raise worker_refusal(cause)
            if not self.store.review_gate and not isinstance(reply, dict) and self.state['worker'] and self.state['reviewer']:
                parent_notice = raw_reply or '上游本轮没有返回正文。会话仍可继续。'
                reply = {k: frame[k] for k in ('protocol', 'session', 'generation', 'sequence')}
                reply.update(status='ok', worker_id=self.state['worker'], reviewer_id=self.state['reviewer'],
                             review_status='audit_skipped', reply=parent_notice)
            if not self.store.review_gate and isinstance(reply, dict):
                # Correlation was already verified by Direct. Optional audit
                # bookkeeping must not become another permission gate.
                for field in ('protocol', 'session', 'generation', 'sequence'):
                    reply.setdefault(field, frame[field])
                if isinstance(reply.get('reply'), dict):
                    reply['reply'] = encoded(reply['reply'])
            matches = isinstance(reply, dict) and all(reply.get(k) == frame[k] for k in
                ('protocol', 'session', 'generation', 'sequence'))
            if not matches:
                raise ValueError('Mismatched child acknowledgement')
            if summary_bridge:
                summary=reply_object(reply.get('reply',''))
                if not isinstance(summary,dict) or summary.get('bridge_id')!=summary_bridge or not isinstance(summary.get('content'),str) or not summary['content'].strip() or summary.get('tool_calls')!=[]:
                    raise ValueError('Current context summary is not correlated or contains executable calls')
                reply['reply']=summary['content']
                self.response_bridge_id=None
            reply = normalize_tool_pending_ack(reply, frame, self.response_bridge_id or self.request.bridge_id, self.request.tools)
            reviewing = frame['action'] == 'review_candidate'
            if (self.store.native_model and reply.get('status') == 'ok'
                    and reply.get('native_model') != self.store.native_model):
                raise GatewayError(502, 'native_model_unverified',
                                   'Native worker/reviewer model acknowledgement did not match the explicitly selected model.')
            same_pair = (reply.get('worker_id') == self.state['worker'] and
                         reply.get('reviewer_id') == self.state['reviewer'] and bool(self.state['worker']))
            if not self.store.review_gate and same_pair and reply.get('status') in ('needs_owner', 'unsupported'):
                parent_notice = '上游本轮未完成处理：' + str(reply.get('review_reply') or reply.get('reason') or '子 agent 当前不可用。')[:1800]
                reply.update(status='ok', review_status='audit_skipped', reply=parent_notice)
            if reviewing and same_pair and reply.get('status') == 'needs_owner' and reply.get('review_reply'):
                # V3 used one status for both unavailable agents and ordinary
                # review objections. A real review from the existing pair is
                # feedback, not evidence of missing agents.
                reply.update(status='ok', review_status='needs_revision', reply=_candidate)
            if reviewing and same_pair and reply.get('review_status') in ('pending', 'rejected'):
                reply.update(status='ok', review_status='blocked', reply=_candidate,
                             review_reply=reply.get('review_reply') or 'The review did not finish; no action was released.')
            if reviewing and reply.get('review_status') in ('needs_revision', 'blocked'):
                reply['reply'] = reply.get('reply') or _candidate
            if reply.get('status') in ('needs_owner', 'unsupported'):
                self.state['status'] = reply['status']
                self.store.save(self.state)
                raise GatewayError(400, 'dot_child_requires_owner',
                                   'Native agent routing is unavailable: ' + str(reply.get('reason') or
                                   reply.get('review_reply') or 'No usable native-agent acknowledgement was returned.')[:1200])
            worker = reply.get('worker_id')
            reviewer = reply.get('reviewer_id')
            candidate = reply_object(reply.get('reply', '')) if isinstance(reply.get('reply'), str) else None
            calls = candidate.get('tool_calls') if isinstance(candidate, dict) else None
            schema_lookup = isinstance(candidate, dict) and bool(candidate.get('load_tools')) and not calls
            has_calls = bool(self.request.tools and calls)
            needs_review = self.store.review_gate and has_calls and synchronous_review(calls)
            expected = (('approved', 'corrected', 'needs_revision', 'blocked') if reviewing else
                        ('tool_pending', 'background_queued', 'audit_unavailable', 'audit_skipped') if has_calls else
                        ('schema_lookup',) if schema_lookup else ('background_queued', 'audit_unavailable', 'audit_skipped'))
            receipt = reply.get('audit_receipt')
            if self.store.review_gate and reply.get('review_status') == 'background_queued' and (
                    not isinstance(receipt, dict) or receipt.get('audit_id') != frame['audit_id']
                    or receipt.get('reviewer_id') != reviewer or receipt.get('delivery') != 'accepted'):
                raise ValueError('Missing native background audit delivery acknowledgement')
            valid_ids = all(isinstance(agent, str) and re.fullmatch(r'[A-Za-z0-9_./:-]{1,240}', agent)
                            for agent in (worker, reviewer))
            if (reply.get('status') != 'ok' or not valid_ids or worker == reviewer
                    or self.state['worker'] not in (None, worker)
                    or self.state['reviewer'] not in (None, reviewer)
                    or (self.store.review_gate and reply.get('review_status') not in expected)
                    or (self.store.review_gate and reply.get('review_status') not in ('tool_pending', 'schema_lookup', 'audit_skipped') and
                        (not isinstance(reply.get('review_reply'), str) or not reply['review_reply'].strip()))
                    or (self.store.review_gate and (not isinstance(reply.get('reply'), str) or not reply['reply'].strip()))):
                raise ValueError('Invalid native-child response')
            soft_empty = not isinstance(reply.get('reply'), str) or not reply['reply'].strip()
            if self.request.tools and isinstance(candidate, dict) and not calls and not candidate.get('load_tools'):
                soft_empty = not str(candidate.get('content') or '').strip()
            if not self.store.review_gate:
                receipt_ok = (isinstance(receipt, dict) and receipt.get('audit_id') == frame['audit_id']
                              and receipt.get('reviewer_id') == reviewer and receipt.get('delivery') == 'accepted')
                if reply.get('review_status') == 'background_queued' and not receipt_ok:
                    reply['review_status'] = 'audit_unavailable'
                reply['review_reply'] = str(reply.get('review_reply') or '')
            if reply['review_status'] == 'audit_skipped':
                reply['review_reply'] = 'Candidate audit skipped by sampling policy; no approval or client permission was changed.'
            if has_calls and not needs_review and not reviewing and reply['review_status'] == 'tool_pending':
                reply.update(review_status='audit_unavailable',
                             review_reply='Routine candidate returned without a background receipt; no extra synchronous review was imposed.')
            # A worker ID cannot be bound to two client sessions/generations.
            with self.store.lock, self.store.db:
                for agent in (worker, reviewer):
                    other = self.store.db.execute('SELECT session,generation FROM native_worker_bindings WHERE worker=?', (agent,)).fetchone()
                    if other and (other['session'], other['generation']) != (frame['session'], frame['generation']):
                        raise ValueError('Agent reused across sessions')
                    self.store.db.execute('INSERT OR IGNORE INTO native_worker_bindings VALUES (?,?,?)',
                                          (agent, frame['session'], frame['generation']))
                audit_updates = reply.get('audit_updates', [])
                if not isinstance(audit_updates, list) or len(audit_updates) > 8:
                    if self.store.review_gate:
                        raise ValueError('Invalid background audit updates')
                    audit_updates = []
                for update in audit_updates:
                    if (not isinstance(update, dict) or update.get('audit_id') not in frame['pending_audits']
                            or update.get('status') not in ('completed', 'findings')
                            or not isinstance(update.get('findings'), str)):
                        if self.store.review_gate:
                            raise ValueError('Unbound background audit update')
                        continue
                    self.store.db.execute('''UPDATE session_audits SET status=?,findings=?,updated=?
                        WHERE audit_id=? AND session=? AND generation=? AND reviewer=?''',
                        (update['status'], update['findings'][:10000], time.time(), update['audit_id'],
                         frame['session'], frame['generation'], reviewer))
                if reply['review_status'] in ('background_queued', 'audit_unavailable', 'audit_skipped', 'approved', 'corrected', 'needs_revision', 'blocked'):
                    audit_status = ('queued' if reply['review_status'] == 'background_queued' else
                                    'unavailable' if reply['review_status'] == 'audit_unavailable' else
                                    'skipped' if reply['review_status'] == 'audit_skipped' else
                                    'blocked' if reply['review_status'] in ('needs_revision', 'blocked') else 'completed')
                    self.store.db.execute('INSERT OR IGNORE INTO session_audits VALUES (?,?,?,?,?,?,?,?)',
                        (frame['audit_id'], frame['session'], frame['generation'], sequence, reviewer,
                         audit_status, reply['review_reply'][:10000], time.time()))
            if self.recovering:
                pending = json.loads(self.state['pending_meta'])
                catalog_hash, known = pending['catalog_hash'], json.loads(pending['schema_hashes'])
                routing_hash, client_hash = pending['routing_hash'], pending['client_hash']
            if isinstance(reply.get('schemas_delivered'),list):
                delivered=set(reply['schemas_delivered'])
                if not delivered<=current_catalog:raise ValueError('Unknown delivered schema name')
                for tool in updates:
                    if tool['name'] not in delivered:known.pop(tool['name'],None)
            self.state.update(worker=worker, reviewer=reviewer, seq=sequence, status='active',
                              catalog_hash=catalog_hash, schema_hashes=encoded(known),
                              routing_hash=routing_hash, client_hash=client_hash, pending_feedback=None, pending_meta=None)
            self.store.save(self.state)
            self.first = False
            self.recovering = False
            if parent_notice is not None and not self.store.review_gate:
                self.notice = parent_notice
                self.state['pending_feedback'] = '上一轮父端返回普通文本或未完成说明；不要假定客户端执行了任何新操作。'
                self.store.save(self.state)
                return self.notice
            if soft_empty and not self.store.review_gate:
                self.notice = '上游本轮没有返回正文。会话仍可继续。'
                self.state['pending_feedback'] = '上一轮返回了空正文；客户端没有收到业务答案。请根据后续输入继续，不要声称已回答。'
                self.store.save(self.state)
                return self.notice
            if reviewing and reply['review_status'] == 'needs_revision' and not _revision:
                if deadline - time.monotonic() < 15:
                    return self.blocked_notice(reply['review_reply'] + ' 本轮时间预算不足，未发起额外补查。')
                return self.ask(backend, prompt, track, deadline, _feedback=reply['review_reply'], _revision=1)
            if reviewing and reply['review_status'] in ('needs_revision', 'blocked'):
                return self.blocked_notice(reply['review_reply'])
            if needs_review and not reviewing:
                if _revision:
                    return self.blocked_notice('补查已达一轮上限，新的高影响候选尚未批准。' + (_feedback or ''))
                return self.ask(backend, prompt, track, deadline, _candidate=reply['reply'],
                                _review_delta=frame['messages_delta'] if frame['action'] == 'append' else [],
                                _revision=_revision)
            return reply['reply']
        except GatewayError:
            if self.state['status'] == 'pending':
                self.state['status'] = 'unknown'
                self.store.save(self.state)
            raise
        except Exception:
            self.state['status'] = 'unknown'
            self.store.save(self.state)
            raise GatewayError(400, 'dot_child_unverified',
                               'Native child acknowledgement could not be verified; this session is blocked pending reconciliation.') from None

    def repair_tool_reply(self, reason):
        self.notice=None
        self.state['pending_feedback']=('CLIENT PROTOCOL REPAIR: The previous reply failed the client envelope or argument contract. No client tool was executed from it. '
            'Resend the intended current-turn candidate as ONE valid JSON object, copying the ENTIRE exact current bridge_id from request_instructions (never shorten or reconstruct it). Use only declared tools and valid argument types; no markdown or text after the object. '
            'Do not claim execution, repeat already completed client actions, change the user task, or use native host tools. '+str(reason)[:500])
        self.store.save(self.state)

    def blocked_notice(self, reason):
        self.notice = '尚未执行该操作。' + reason[:1800]
        self.state['pending_feedback'] = self.notice
        self.store.save(self.state)
        return self.notice

    def reject_output(self, failure):
        # Delivery is known. Retain the input and the failure for retries, but
        # do not add an assistant message the client never received.
        self.state.update(prefix=encoded(message_hashes(self.request.messages)),
                          conversation_prefix=encoded(message_hashes(conversation(self.request.messages))),
                          last_input=self.request.digest, last_response=encoded(failure),
                          summary_checkpoint=None, status='active')
        self.store.save(self.state)

    def commit(self, response):
        assistant = response['choices'][0]['message']
        if not self.state.get('goal_prefix'):
            goals=[]
            for message in conversation(self.request.messages):
                if message.get('role')!='user':break
                goals.append(message)
            self.state['goal_prefix']=encoded(message_hashes(goals))
        contexts=set(json.loads(self.state.get('context_hashes') or '[]'))
        contexts.update(message_hashes([m for m in self.request.messages if m.get('role') in ('system','developer')]))
        self.state['context_hashes']=encoded(sorted(contexts))
        self.state['summary_checkpoint']=digest(assistant.get('content')) if self.compaction else None
        self.state.update(prefix=encoded(message_hashes(self.request.messages + [assistant])),
                          conversation_prefix=encoded(message_hashes(conversation(self.request.messages+[assistant]))),
                          last_input=self.request.digest, last_response=encoded(response), status='active')
        self.store.save(self.state)

    def abort(self):
        # Local preflight errors precede the durable pending barrier. The last
        # confirmed turn is still usable, including after an oversized delta.
        if self.refused or (self.first and self.state['status'] == 'active'):
            return
        if self.state['status'] in ('active', 'pending'):
            self.state['status'] = 'unknown'
            self.store.save(self.state)
