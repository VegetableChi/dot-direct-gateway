"""Durable native-child dispatch acknowledgements and batched result collection.

Only metadata and replies are stored. Client prompts remain in caller memory.
The original Dot is contacted serially for short control turns, while its real
native children work independently. A dispatch acknowledgement is never a result.
"""
from contextlib import contextmanager
import hashlib
import json
import math
import re
import sqlite3
import sys
import threading
import time
from pathlib import Path

from gateway import GatewayError
from outbound import envelope


def encoded(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def fingerprint(value):
    return hashlib.sha256(encoded(value).encode()).hexdigest()


def verified_model(frame, receipt):
    expected = frame.get('native_model')
    if expected and receipt.get('native_model') != expected:
        raise GatewayError(502, 'native_model_unverified',
                           'Native pair model receipt is missing or mismatched. No task was repeated.')
    return receipt.get('native_model') if expected else None


def object_reply(text):
    text=text.strip()
    if text.startswith('```') and text.endswith('```'):
        text=text.split('\n',1)[1].rsplit('```',1)[0]
    value=json.loads(text)
    if not isinstance(value,dict):
        raise ValueError('Expected a control object.')
    return value


def reviewer_scope(content):
    """Exact typed fields from the host specialist format; worker stays intact."""
    if not isinstance(content,str) or not content.startswith('Implement your assigned unit in this authorized existing game workspace.'):
        return content
    if any(content.count(marker)!=1 for marker in ('\nCURRENT ITERATION GOAL (verbatim): ','\nWorkspace: ','\nPARALLEL WORK UNIT: ','\nYou are one concurrent specialist, not the whole implementation.')):
        return content
    try:
        goal=content.split('\nCURRENT ITERATION GOAL (verbatim): ',1)[1].split('\nWorkspace: ',1)[0]
        unit_line=content.split('\nPARALLEL WORK UNIT: ',1)[1].split('\n',1)[0]
        unit=json.loads(unit_line)
        if not goal or not isinstance(unit,dict) or any(k not in unit for k in ('id','goal','owns','contracts')):return content
        boundaries=next(line for line in content.splitlines() if line.startswith('You are one concurrent specialist, not the whole implementation.'))
        return {'current_iteration_goal_verbatim':goal,'assigned_unit':unit,'ownership_and_checks_verbatim':boundaries,
                'preserve':'All original rules, existing tests, approved scope and art provenance remain binding. Review this assigned unit, not the whole integration.'}
    except (ValueError,IndexError,StopIteration,TypeError):
        return content


DISPATCH_POLICY = (
    'DOT_NATIVE_ASYNC_V1 DISPATCH ONLY. The user authorized native child tasks for a local coding client. '
    'Use actual native spawn/followup/send/status tools; no shell, files, browser, unrelated tools, '
    'business reasoning, local client execution or role-play. For create_pair, create TWO real native '
    'children: a worker and an independent goal/scope reviewer. Neither inherits unrelated parent history. '
    'worker_task is literal TEXT, not a native API field or pointer: put it in the native creation tool actual '
    'task/message argument. Forward all supplied messages, requirements and schemas faithfully as task '
    'content; JSON re-encoding is allowed. Native task delivery does not require a cryptographic or '
    'byte-for-byte transcription check. Do not invent an extra verification gate before spawning. '
    'The worker requests local CLIENT tools, never host tools. For follow-ups retain all prior task rules and metadata; forward only this new delta. Any optional '
    'local context reference is for the client only; never fetch it on your host. '
    'The reviewer independently defines acceptance criteria from review_task; it does not execute client '
    'actions. For append/revise, use EXACT existing worker/reviewer IDs; send the delta ONCE to the same '
    'worker using native followup_task ALWAYS. It wakes idle/completed agents and queues safely when running. '
    'send_message alone does NOT wake an idle agent and is NOT an accepted continuation delivery. Do not recreate IDs. '
    'The reviewer retains its prior goal and criteria. If review_task is present on append, update that '
    'same reviewer scope without waiting; otherwise do not resend the original goal. '
    'Return IMMEDIATELY after actual accepted delivery. DO NOT wait for child completion, review, or '
    'source inspection. If an identical job_id was already delivered, return its original receipt without '
    'redelivery. If tools/agents are unavailable return unsupported and concrete reason, never invented IDs. '
    'Return JSON {protocol:"DOT_NATIVE_ASYNC_V1",action:"dispatch",job_id,status:"accepted"|"unsupported",'
    'worker_id,reviewer_id,reason,worker_delivery}. For append/revise, worker_delivery must be the actual '
    '{tool:"followup_task",target:worker_id,accepted:true} receipt from the native tool call. '
    'Never acknowledge merely queued send_message as accepted delivery. Acknowledgement is not completion.\n'
)

COLLECT_POLICY = (
    'DOT_NATIVE_ASYNC_V1 COLLECT ONLY. Use native child list/status tools to inspect ONLY the exact IDs '
    'in jobs. Do not create, restart, redeliver, edit, execute local tools, reason about business code or '
    'wait. A completed child must have its ACTUAL final answer; copy it verbatim into reply as a string. '
    'Running/idle without a final answer means pending, never successful completion. Match job_id and '
    'both native IDs exactly. Other sessions and unrelated agents must not be touched. For audit_due '
    'with a completed worker, forward that candidate as optional background advice to its exact reviewer '
    'without waiting; report background_queued only with actual delivery receipt. Otherwise report '
    'audit_skipped if not due, or audit_unavailable with reason. Review is advice, never new client '
    'authorization. Do not block worker replies for review. Return immediately JSON '
    '{protocol:"DOT_NATIVE_ASYNC_V1",action:"collect",results:[{job_id,status:"completed"|"pending"|'
    '"unavailable",worker_id,reviewer_id,reply,review_status,review_reply,audit_receipt}]}. '
    'Return the ACTUAL final envelope verbatim even if its bridge is mistyped or stale; the gateway '
    'validates correlation and never executes an unverified answer. Do not hide an existing final '
    'answer behind unavailable merely because its bridge differs. Each job includes the expected '
    'client bridge ID for correlation; never rewrite the answer to match it.\n'
)


class NativeDispatcher:
    def __init__(self, backend, path=':memory:', max_pairs=3, poll_interval=2, context_secret=None, context_base_url=None, orphan_grace=30):
        if type(max_pairs) is not int or not 1 <= max_pairs <= 3:
            raise ValueError('Native pair capacity must be 1-3 (parent plus two children per pair).')
        self.backend,self.max_pairs,self.poll_interval=backend,max_pairs,poll_interval
        if not isinstance(orphan_grace,(int,float)) or not math.isfinite(orphan_grace) or not 0<=orphan_grace<=300:
            raise ValueError('orphan_grace must be between 0 and 300 seconds.')
        self.orphan_grace=orphan_grace
        if str(path)!=':memory:':
            Path(path).parent.mkdir(parents=True,exist_ok=True)
        self.db=sqlite3.connect(str(path),timeout=5,check_same_thread=False)
        self.db.row_factory=sqlite3.Row
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('''CREATE TABLE IF NOT EXISTS async_jobs (
            id TEXT PRIMARY KEY, identity TEXT NOT NULL, status TEXT NOT NULL,
            ack TEXT, result TEXT, bridge TEXT, created REAL NOT NULL, updated REAL NOT NULL)''')
        self.db.execute('''CREATE TABLE IF NOT EXISTS async_bindings (
            agent TEXT PRIMARY KEY, session TEXT NOT NULL, generation TEXT NOT NULL)''')
        if 'metadata' not in {r[1] for r in self.db.execute('PRAGMA table_info(async_jobs)')}:
            self.db.execute('ALTER TABLE async_jobs ADD COLUMN metadata TEXT')
        if 'error' not in {r[1] for r in self.db.execute('PRAGMA table_info(async_jobs)')}:
            self.db.execute('ALTER TABLE async_jobs ADD COLUMN error TEXT')
        if 'lease_until' not in {r[1] for r in self.db.execute('PRAGMA table_info(async_jobs)')}:
            self.db.execute('ALTER TABLE async_jobs ADD COLUMN lease_until REAL')
        self.db.execute('''CREATE TABLE IF NOT EXISTS async_schema_offers (
            session TEXT NOT NULL, generation TEXT NOT NULL, name TEXT NOT NULL, schema_hash TEXT NOT NULL,
            PRIMARY KEY(session,generation,name))''')
        self.db.commit()
        with self.db:
            self.db.execute("UPDATE async_jobs SET status='failed',error=? WHERE status='queued' AND COALESCE(lease_until,updated)+?<?",
                (encoded([410,'native_async_queue_expired','Queued client request expired before native dispatch; no child was created.']),self.orphan_grace,time.time()))
        self.context_store=None
        if context_secret and context_base_url:
            from native_context import ContextStore
            self.context_store=ContextStore(self.db,context_secret,context_base_url)
        self.condition=threading.Condition(threading.RLock())
        self.requests={}
        self.parent_calls=[]
        # Accepted/uncertain deliveries outlive an HTTP caller. Recover receipts
        # and read statuses using identifiers only; never resend stored prompts.
        for row in self.db.execute("SELECT * FROM async_jobs WHERE status IN ('accepted','dispatching','unknown','retiring','unverified') AND result IS NULL"):
            frame=json.loads(row['identity'])
            frame.update(json.loads(row['metadata'] or '{}'))
            lease=row['lease_until'] or row['updated']
            stored_error=GatewayError(*json.loads(row['error'])) if row['status']=='unverified' and row['error'] else None
            self.requests[row['id']]={'frame':frame,'refs':{},'deadline':time.monotonic()+lease-time.time(),
                'error':stored_error,'next_poll':0,'retry_at':0,'metadata_only':True,'blocked_permanent':row['status']=='unverified'}
        self.stopped=False
        self.thread=threading.Thread(target=self._loop,name='dot-native-dispatch',daemon=True)
        self.thread.start()

    def row(self, key):
        row=self.db.execute('SELECT * FROM async_jobs WHERE id=?',(key,)).fetchone()
        return dict(row) if row else None

    def parent_call(self, operation, deadline):
        item={'operation':operation,'deadline':deadline,'done':False,'result':None,'error':None,'cancelled':False}
        with self.condition:
            self.parent_calls.append(item)
            self.condition.notify_all()
            while not item['done']:
                left=deadline-time.monotonic()
                if left<=0 or self.stopped:
                    item['cancelled']=True
                    raise GatewayError(504,'dot_timeout','Parent visual operation did not complete; recover its original receipt.')
                self.condition.wait(min(left,1))
            if item['error']:raise item['error']
            return item['result']

    def update(self,key,**values):
        values['updated']=time.time()
        with self.db:
            self.db.execute('UPDATE async_jobs SET '+','.join(k+'=?' for k in values)+' WHERE id=?',(*values.values(),key))

    def submit(self, control, track, deadline, refs=None):
        if refs:
            raise GatewayError(400,'native_child_images_unsupported','Native children cannot receive image attachments. Use explicit parent-vision inspection before dispatching a text-only coding task.')
        frame=envelope(control)
        if not frame or frame.get('action') not in ('create_pair','append','revise_candidate'):
            raise GatewayError(400,'native_async_unsupported','Unsupported native async operation; no fallback was used.')
        identity={k:frame[k] for k in ('protocol','session','generation','sequence','input_digest')}
        key=fingerprint(identity)
        found=re.search(r'"bridge_id":"([a-f0-9]{32})"|bridge_id=([a-f0-9]{32})',frame.get('request_instructions',''))
        bridge=next((x for x in found.groups() if x),None) if found else None
        with self.condition:
            row=self.row(key)
            if row is None:
                if frame.get('resume_only'):
                    raise GatewayError(409, 'native_async_receipt_missing',
                                       'Original async job unavailable in this scope. No task was dispatched.')
                now=time.time()
                with self.db:
                    self.db.execute('INSERT INTO async_jobs (id,identity,status,ack,result,bridge,created,updated) VALUES (?,?,\'queued\',NULL,NULL,?,?,?)',
                                    (key,encoded(identity),bridge,now,now))
                    self.update(key,metadata=encoded({k:frame[k] for k in ('action','worker_id','reviewer_id','audit_due','audit_id','context_summary','checkpoint_resume','native_model') if k in frame}))
                row=self.row(key)
            if row['identity']!=encoded(identity):
                raise GatewayError(409,'native_async_conflict','Async identity belongs to different input.')
            if json.loads(row['metadata'] or '{}').get('native_model') != frame.get('native_model'):
                raise GatewayError(409, 'native_async_model_conflict', 'Stored native job model differs from this request.')
            if row['result'] is not None:
                return row['result'],row['bridge']
            if row['status'] in ('failed','retired','unverified'):
                if row.get('error'):
                    raise GatewayError(*json.loads(row['error']))
                raise GatewayError(400,'native_async_unsupported','Native dispatch was previously rejected; inspect its original receipt before changing the request.')
            if row['status']=='retiring':
                raise GatewayError(409,'native_async_retiring','The expired native job is being stopped and verified; no new delivery was made.')
            self.update(key,lease_until=time.time()+max(0,deadline-time.monotonic()))
            # Multiple local retries share one in-memory request, not a second delivery.
            if key not in self.requests:
                self.requests[key]={'frame':frame,'refs':refs or {},'deadline':deadline,'error':None,'next_poll':0,'retry_at':0}
            else:
                self.requests[key]['deadline']=max(deadline,self.requests[key]['deadline'])
                self.requests[key]['error']=None
                if self.requests[key].get('metadata_only'):
                    self.requests[key].update(frame=frame,refs=refs or {},metadata_only=False)
            self.condition.notify_all()
            while True:
                row=self.row(key)
                if row['result'] is not None:
                    track('sent_waiting')
                    return row['result'],row['bridge']
                request=self.requests.get(key)
                if request and request['error']:
                    raise request['error']
                if self.stopped:
                    raise GatewayError(503,'native_async_stopped','Dispatcher stopped; durable state retained.')
                left=deadline-time.monotonic()
                if left<=0:
                    raise GatewayError(504,'dot_timeout','Native task is not complete; retry the same session and input to collect it without redelivery.')
                self.condition.wait(min(left,1))

    def _control(self, text, deadline, refs=None, control_timeout=60):
        # This daemon thread uses the original parent lane. It never holds that
        # lane while waiting for a child to finish.
        deadline=min(deadline,time.monotonic()+control_timeout)
        if refs:
            return object_reply(self.backend.ask_media_tracked_until(text,lambda _:None,deadline,refs))
        return object_reply(self.backend.ask_tracked_until(text,lambda _:None,deadline))

    def _dispatch(self,key,request):
        started=time.monotonic()
        f=request['frame']
        if self.row(key)['status'] in ('unknown','dispatching') and time.time()-self.row(key)['created']>=180 and f.get('worker_id') and f.get('reviewer_id'):
            return self._recover_known_pair(key,request)
        payload={'job_id':key,'action':f['action'],'worker_id':f.get('worker_id'),'reviewer_id':f.get('reviewer_id')}
        # Reviewers retain their authorized goal; tool-only continuations do not
        # need another full copy of the user's original request.
        user_delta=[m.get('content') for m in f.get('messages_delta',[]) if m.get('role')=='user']
        if not f.get('context_summary') and not f.get('checkpoint_resume') and (f['action']=='create_pair' or user_delta):
            goal=user_delta[-1] if user_delta else f.get('audit_goal','Keep the same confirmed client goal and scope.')
            payload['review_task']='Independently define goal/scope acceptance criteria, without executing client tools. '+encoded(reviewer_scope(goal))
        from native_context import compact_tool
        schemas=f.get('tool_schemas_delta',[])
        choice=f.get('request_options',{}).get('tool_choice','auto')
        used={call.get('function',{}).get('name') for call in f.get('tool_result_calls',[])}
        hot=('exec_command','write_stdin','apply_patch','Read','Glob','Grep')
        with self.condition:
            offered={r['name']:r['schema_hash'] for r in self.db.execute(
                'SELECT name,schema_hash FROM async_schema_offers WHERE session=? AND generation=?',
                (f['session'],f['generation']))}
        selected=[s for s in schemas if f.get('metadata_lookup') or s['name'].endswith(hot) or s['name'] in used or s['name']==choice
                  or s['name'] in offered and offered[s['name']]!=fingerprint(s)]
        deferred_tools=[s for s in schemas if s not in selected]
        # Expanded schemas and advertised-but-not-expanded schemas are distinct.
        # Retain metadata already acknowledged by this exact native pair.
        fresh_deferred=[s for s in deferred_tools if offered.get(s['name'])!=fingerprint(s)]
        deferred=[s['name'] for s in fresh_deferred]
        body={k:f[k] for k in ('messages_delta','request_options','tool_catalog','tool_result_calls','worker_context','delivery_feedback','review_feedback') if k in f and f[k] is not None}
        body['tool_schemas_delta']=[compact_tool(s) for s in selected]
        if deferred:body['deferred_schema_names']=deferred
        payload['worker_task']=f.get('request_instructions','')+'\n'+encoded(body)
        if deferred and self.context_store is not None:
            context={k:f[k] for k in ('request_instructions','messages_delta','request_options','tool_schemas_delta',
                                      'tool_catalog','tool_result_calls','worker_context','delivery_feedback','review_feedback') if k in f}
            with self.condition:
                row=self.row(key)
                context['response_bridge_id']=row['bridge']
                # The logical request digest already binds all real input. Only
                # the generated response bridge may differ on an RPC retry.
                if row['bridge']:
                    context['request_instructions']=re.sub(r'(?<="bridge_id":")[a-f0-9]{32}|(?<=bridge_id=)[a-f0-9]{32}',row['bridge'],context.get('request_instructions',''))
                manifest=self.context_store.save(key,encoded(context).encode('utf-8'))
            payload['worker_task']+='\nAdditional tool definitions were deferred, not removed. Use only expanded/retained schemas; for a deferred name first return a load_tools metadata request for its exact definition. The exact complete input is also available to the LOCAL client via this scoped hash-checked reference if needed (never fetch it on your native host): '+encoded(manifest)
        elif deferred:
            payload['worker_task']+='\nAdditional tool definitions are deferred. Before using a deferred name, return a load_tools metadata request to obtain its exact schema. Never guess parameters.'
        with self.condition:
            metadata=json.loads(self.row(key)['metadata'] or '{}')
            metadata['schemas_delivered']=[s['name'] for s in selected]
            self.update(key,metadata=encoded(metadata))
        # Stable outbound identity makes an uncertain dispatch recover its old
        # nonce/acknowledgement instead of creating another native pair.
        payload.update(protocol='DOT_SESSION_ASYNC_DISPATCH_V1',session='async-dispatch:'+key,
                       generation=f['generation'],sequence=1,input_digest=key,
                       response_bridge_id=self.row(key)['bridge'])
        with self.condition:
            payload['resume_only']=self.row(key)['status']!='queued'
            self.update(key,status='dispatching')
        policy = DISPATCH_POLICY
        if f.get('native_model'):
            payload['native_model'] = f['native_model']
            policy += ('For create_pair set the model argument of BOTH actual creation calls to native_model. '
                       'For append retain the same pair. Include native_model in the receipt only if both '
                       'models were confirmed. If unavailable return unsupported. Never infer from the request.\n')
        text=policy+encoded(payload)
        if len(text)>100000:
            raise GatewayError(400,'isolated_context_too_large','Async native dispatch exceeds the transport budget; no control request was sent.')
        control_deadline=max(request['deadline'],time.monotonic()+120) if payload['resume_only'] else request['deadline']
        # A long forwarding call can legitimately outlive 60 seconds. Poll its
        # original durable nonce first; a fresh parent query could steer that
        # still-running delivery away from its pending followup operation.
        control_timeout=120 if f['action']=='create_pair' else max(60,min(180,math.ceil(len(text)/100)))
        result=self._control(text,control_deadline,request['refs'],control_timeout=control_timeout)
        if result.get('protocol')!='DOT_NATIVE_ASYNC_V1' or result.get('action')!='dispatch' or result.get('job_id')!=key:
            raise GatewayError(502,'native_async_bad_ack','Native dispatch acknowledgement did not match the job.')
        if result.get('status')!='accepted':
            raise GatewayError(400,'native_async_unsupported','Dot could not dispatch a native pair: '+str(result.get('reason') or 'unavailable')[:500])
        verified_model(f, result)
        worker,reviewer=result.get('worker_id'),result.get('reviewer_id')
        if not all(isinstance(x,str) and re.fullmatch(r'[A-Za-z0-9_./:-]{1,240}',x) for x in (worker,reviewer)) or worker==reviewer:
            raise GatewayError(502,'native_async_bad_ack','Dispatch did not return distinct real native IDs.')
        if f.get('worker_id') not in (None,worker) or f.get('reviewer_id') not in (None,reviewer):
            raise GatewayError(502,'native_async_crossed_pair','Dispatch changed an existing native pair.')
        if f['action']!='create_pair':
            receipt=result.get('worker_delivery')
            if not isinstance(receipt,dict) or receipt.get('tool')!='followup_task' or receipt.get('target')!=worker or receipt.get('accepted') is not True:
                raise GatewayError(502,'native_continuation_unverified','NATIVE_CONTINUATION_UNVERIFIED: no verified followup_task receipt; no client action was released.')
        with self.condition,self.db:
            for agent in (worker,reviewer):
                prior=self.db.execute('SELECT session,generation FROM async_bindings WHERE agent=?',(agent,)).fetchone()
                if prior and tuple(prior)!=(f['session'],f['generation']):
                    raise GatewayError(502,'native_async_reused_pair','Native pair belongs to another conversation.')
                self.db.execute('INSERT OR IGNORE INTO async_bindings VALUES (?,?,?)',(agent,f['session'],f['generation']))
            # Commit advertised hashes only after real accepted delivery. They
            # are never added to schemas_delivered; load_tools still expands.
            if isinstance(f.get('tool_catalog'),list):
                names={t['name'] for t in f['tool_catalog']}
                for name in offered:
                    if name not in names:
                        self.db.execute('DELETE FROM async_schema_offers WHERE session=? AND generation=? AND name=?',
                                        (f['session'],f['generation'],name))
            for schema in selected+fresh_deferred:
                self.db.execute('INSERT OR REPLACE INTO async_schema_offers VALUES (?,?,?,?)',
                                (f['session'],f['generation'],schema['name'],fingerprint(schema)))
            self.update(key,status='accepted',ack=encoded(result))
            request['next_poll']=time.monotonic()+self.poll_interval
            print('Native dispatch timing: '+encoded({'event':'dispatch_ack','job':key,'elapsed_ms':round((time.monotonic()-started)*1000),
                'control_chars':len(text),'worker_chars':len(payload['worker_task']),
                'expanded_schemas':len(selected),'deferred_updates':len(deferred),'delta_messages':len(f.get('messages_delta',[]))}),file=sys.stderr,flush=True)
            self.condition.notify_all()

    def _collect(self,jobs):
        started=time.monotonic();completed=0
        controls=[]
        for key,request,row in jobs:
            ack=json.loads(row['ack']);f=request['frame']
            controls.append({'job_id':key,'worker_id':ack['worker_id'],'reviewer_id':ack['reviewer_id'],
                             'bridge_id':row['bridge'],'audit_due':f.get('audit_due',False),'audit_id':f.get('audit_id')})
        round_id=fingerprint([controls,time.monotonic_ns()])
        frame={'protocol':'DOT_SESSION_ASYNC_COLLECT_V1','session':'async-collect:'+round_id,
               'generation':round_id,'sequence':1,'input_digest':round_id,'jobs':controls}
        result=self._control(COLLECT_POLICY+encoded(frame),max(time.monotonic()+60,max(r['deadline'] for _,r,_ in jobs)))
        if result.get('protocol')!='DOT_NATIVE_ASYNC_V1' or result.get('action')!='collect' or not isinstance(result.get('results'),list):
            raise GatewayError(502,'native_async_bad_collection','Native result collection returned an invalid envelope.')
        expected={key:(req,row) for key,req,row in jobs}
        seen=set()
        for value in result['results']:
            key=value.get('job_id') if isinstance(value,dict) else None
            if key not in expected or key in seen:
                raise GatewayError(502,'native_async_crossed_result','Collection returned an unknown or duplicate job.')
            seen.add(key)
            req,row=expected[key];ack=json.loads(row['ack']);f=req['frame']
            try:
                if any(value.get(k)!=ack[k] for k in ('worker_id','reviewer_id')):
                    raise GatewayError(502,'native_async_crossed_result','Result belongs to a different native pair.')
                model = verified_model(f, ack)
                if 'native_model' in value:
                    verified_model(f, value)
                status=value.get('status')
                if status=='pending':
                    continue
                if status!='completed' or not isinstance(value.get('reply'),str) or not value['reply'].strip():
                    self._bound_collection_failure(key,req,row)
                    raise GatewayError(502,'native_async_missing_result','Native task has no verified final reply.')
                if row['bridge']:
                    try:
                        child=object_reply(value['reply'])
                    except (ValueError,TypeError):
                        # Correlate a completed but malformed client answer without
                        # rewriting it. The tool decoder must never execute calls
                        # inferred from this malformed RAW answer; a trailing token must not strand a finished pair.
                        try:
                            child,_=json.JSONDecoder().raw_decode(value['reply'].lstrip())
                            if not isinstance(child,dict):raise ValueError('No client object')
                        except (ValueError,TypeError):
                            raise GatewayError(502,'native_async_stale_result','Tool-client result is not its current bridge response.') from None
                    if child.get('bridge_id')!=row['bridge']:
                        # A follow-up acknowledgement can precede the native status
                        # transition. Its old final answer is still visible briefly.
                        # Keep collecting; never deliver it as the new turn's result.
                        observed=child.get('bridge_id')
                        if isinstance(observed,str) and re.sub(r'[_\s-]','',observed)==row['bridge']:
                            value['reply']=self._repair_bridge(key,req,row,ack,value['reply'],child)
                        else:
                            self._bound_collection_failure(key,req,row)
                            continue
                outer={k:f[k] for k in ('protocol','session','generation','sequence')}
                if model:
                    outer['native_model'] = model
                outer.update(status='ok',worker_id=ack['worker_id'],reviewer_id=ack['reviewer_id'],reply=value['reply'],
                             review_status=value.get('review_status') or 'audit_unavailable',
                             review_reply=value.get('review_reply') or 'No background audit receipt was available.',
                             audit_receipt=value.get('audit_receipt'),audit_updates=[])
                outer['schemas_delivered']=json.loads(self.row(key)['metadata'] or '{}').get('schemas_delivered',[])
                with self.condition:
                    self.update(key,status='completed',result=encoded(outer),error=None)
                    self.requests.pop(key,None)
                    completed+=1
                    self.condition.notify_all()
            except GatewayError as error:
                with self.condition:
                    if error.code == 'native_model_unverified':
                        self._block_model_mismatch(key, req, error)
                        continue
                    if error.code not in ('native_continuation_unverified',) and req.get('failures',0)>=2 and time.time()-row['created']>=120:
                        req['deadline']=time.monotonic()-self.orphan_grace-1
                        self.update(key,lease_until=time.time()-self.orphan_grace-1)
                        error=GatewayError(409,'native_continuation_unverified','NATIVE_CONTINUATION_UNVERIFIED: repeated native collection errors; original work retained, no replacement delivery was made.')
                    req['error']=error
                    req['failures']=req.get('failures',0)+1
                    req['retry_at']=time.monotonic()+min(30,max(.1,self.poll_interval)*2**min(req['failures'],4))
                    self.update(key,error=encoded([error.status,error.code,str(error)]))
                    self.condition.notify_all()
        with self.condition:
            for key,req,_ in jobs:
                req['next_poll']=time.monotonic()+self.poll_interval
            print('Native dispatch timing: '+encoded({'event':'collect','jobs':len(jobs),'completed':completed,'elapsed_ms':round((time.monotonic()-started)*1000)}),file=sys.stderr,flush=True)

    def _bound_collection_failure(self,key,request,row):
        request['invalid_polls']=request.get('invalid_polls',0)+1
        if request['invalid_polls']>=3 and time.time()-row['created']>=120:
            # Fail closed while exact-pair retirement is verified separately.
            request['deadline']=time.monotonic()-self.orphan_grace-1
            self.update(key,lease_until=time.time()-self.orphan_grace-1)
            raise GatewayError(409,'native_continuation_unverified','NATIVE_CONTINUATION_UNVERIFIED: current native turn remained unavailable or stale after bounded collection; original work retained, no replacement delivery was made.')

    def _repair_bridge(self,key,request,row,ack,raw,child):
        with self.condition:
            metadata=json.loads(self.row(key)['metadata'] or '{}')
            if metadata.get('bridge_repair_started'):
                self._bound_collection_failure(key,request,row)
                raise GatewayError(502,'native_bridge_repair_unverified','NATIVE_CONTINUATION_UNVERIFIED: bridge retransmission has no verified receipt; no tool was released.')
            # Persist the once-only protocol correction before contacting Dot.
            metadata['bridge_repair_started']=True
            self.update(key,metadata=encoded(metadata))
        rid=fingerprint([key,'bridge-repair'])
        frame={'protocol':'DOT_SESSION_ASYNC_BRIDGE_REPAIR_V1','session':'bridge-repair:'+key,'generation':rid,
            'sequence':1,'input_digest':rid,'job_id':key,'worker_id':ack['worker_id'],'reviewer_id':ack['reviewer_id'],
            'expected_bridge_id':row['bridge'],'observed_reply':raw}
        policy=('PROTOCOL RETRANSMISSION ONLY. The actual worker final envelope has a typographical bridge error. '
            'Use native followup_task ONCE on the exact worker to retransmit that SAME final envelope with only '
            'bridge_id corrected to expected_bridge_id. All other fields, content and tool_calls must remain identical. '
            'Do not repeat business tasks, run client/host tools, create agents, or generate new tool calls. '
            'If already delivered, collect the original repair. Return actual final reply only; never rewrite it yourself. '
            'If native status already contains the exact current correct final, do NOT send a followup: return '
            'source=actual_final_event,status=completed,worker_delivery=null and copy that actual final. '
            'Return JSON protocol=DOT_NATIVE_ASYNC_V1,action=bridge_repair,job_id,worker_id,reviewer_id,'
            'worker_delivery={tool:followup_task,target:worker_id,accepted:true},reply=actual final string.\n')
        value=self._control(policy+encoded(frame),time.monotonic()+120,control_timeout=120)
        receipt=value.get('worker_delivery') or {}
        delivered=receipt.get('tool')=='followup_task' and receipt.get('target')==ack['worker_id'] and receipt.get('accepted') is True
        recovered=value.get('source')=='actual_final_event' and value.get('status')=='completed' and value.get('worker_delivery') is None
        if value.get('protocol')!='DOT_NATIVE_ASYNC_V1' or value.get('action')!='bridge_repair' or any(value.get(k)!=frame[k] for k in ('job_id','worker_id','reviewer_id')) or not (delivered or recovered):
            raise GatewayError(502,'native_bridge_repair_unverified','NATIVE_CONTINUATION_UNVERIFIED: bridge retransmission receipt mismatch; no tool was released.')
        corrected=object_reply(value.get('reply',''))
        if corrected.get('bridge_id')!=row['bridge'] or {k:v for k,v in corrected.items() if k!='bridge_id'}!={k:v for k,v in child.items() if k!='bridge_id'}:
            raise GatewayError(502,'native_bridge_repair_changed','NATIVE_CONTINUATION_UNVERIFIED: retransmission changed payload or still has a wrong bridge; no tool was released.')
        with self.condition:
            metadata=json.loads(self.row(key)['metadata'] or '{}');metadata['bridge_repair_receipt']=value
            self.update(key,metadata=encoded(metadata))
        return value['reply']

    def _recover_known_pair(self,key,request):
        f=request['frame'];row=self.row(key)
        for agent in (f['worker_id'],f['reviewer_id']):
            binding=self.db.execute('SELECT session,generation FROM async_bindings WHERE agent=?',(agent,)).fetchone()
            if not binding or tuple(binding)!=(f['session'],f['generation']):
                raise GatewayError(502,'native_recovery_unbound','Cannot recover an unbound native pair.')
        round_id=fingerprint([key,time.monotonic_ns()])
        frame={'protocol':'DOT_SESSION_ASYNC_RECOVER_V1','session':'async-recover:'+round_id,'generation':round_id,
               'sequence':1,'input_digest':round_id,'job_id':key,'worker_id':f['worker_id'],'reviewer_id':f['reviewer_id'],
               'expected_bridge_id':row['bridge']}
        policy=('READ-ONLY NATIVE RECOVERY. A parent acknowledgement was lost; do NOT repeat the business delivery. '
            'Use native status/list and actual final-answer events ONLY for the exact worker/reviewer IDs. '
            'An exact worker final-answer event carrying expected_bridge_id is valid evidence even if the live agent '
            'was cleaned up and is now not_found. Never infer the reply from this request or another turn. '
            'Do not create, followup, send tasks, interrupt, execute host/client tools or rewrite the answer. '
            'Return JSON protocol=DOT_NATIVE_ASYNC_V1,action=recover,job_id,worker_id,reviewer_id,'
            'status=completed|pending|unavailable,reply (actual full verbatim worker final string or null),reason. '
            'completed requires an actual final answer for the current bridge, not merely agent existence.\n')
        if f.get('native_model'):
            policy += 'Report native_model only from verified model evidence for both original agents.\n'
        value=self._control(policy+encoded(frame),time.monotonic()+60)
        if value.get('protocol')!='DOT_NATIVE_ASYNC_V1' or value.get('action')!='recover' or any(value.get(k)!=frame[k] for k in ('job_id','worker_id','reviewer_id')):
            raise GatewayError(502,'native_recovery_mismatch','Recovered result does not match the exact native job/pair.')
        if value.get('status')!='completed' or not isinstance(value.get('reply'),str):
            if time.time()-row['created']>300:
                request['deadline']=time.monotonic()-self.orphan_grace-1
                self.update(key,lease_until=time.time()-self.orphan_grace-1)
            raise GatewayError(504,'native_recovery_pending','Native current-turn final result is not verified: '+str(value.get('reason') or 'pending')[:200])
        child=object_reply(value['reply'])
        if row['bridge'] and child.get('bridge_id')!=row['bridge']:
            raise GatewayError(502,'native_recovery_stale','Native event belongs to another client turn; no tool was released.')
        ack={'worker_id':f['worker_id'],'reviewer_id':f['reviewer_id'],'job_id':key,'status':'accepted','recovered_from_final_event':True}
        outer={k:f[k] for k in ('protocol','session','generation','sequence')}
        model = verified_model(f, value)
        if model:
            ack['native_model'] = outer['native_model'] = model
        outer.update(status='ok',worker_id=f['worker_id'],reviewer_id=f['reviewer_id'],reply=value['reply'],
            review_status='audit_unavailable',review_reply='Recovered original worker final event; no client action was repeated.',
            audit_receipt=None,audit_updates=[],schemas_delivered=json.loads(row['metadata'] or '{}').get('schemas_delivered',[]))
        with self.condition:
            metadata=json.loads(row['metadata'] or '{}');metadata['recovery_receipt']=value
            self.update(key,status='completed',ack=encoded(ack),result=encoded(outer),metadata=encoded(metadata),error=None)
            self.requests.pop(key,None);self.condition.notify_all()
        print('Native dispatch timing: '+encoded({'event':'recovered_final','job':key,'verified':True}),file=sys.stderr,flush=True)

    def _retire(self,job):
        key,request,row=job
        # First recover a valid completed reply; interruption is only for work
        # whose HTTP lease has expired and has no executable local client left.
        try:self._collect([job])
        except (GatewayError,ValueError,TypeError):pass
        with self.condition:
            if self.row(key)['result'] is not None:return
            if request['deadline']+self.orphan_grace>time.monotonic():return
            ack=json.loads(row['ack']) if row['ack'] else {k:request['frame'][k] for k in ('worker_id','reviewer_id')}
            for agent in (ack['worker_id'],ack['reviewer_id']):
                binding=self.db.execute('SELECT session,generation FROM async_bindings WHERE agent=?',(agent,)).fetchone()
                if not binding or tuple(binding)!=(request['frame']['session'],request['frame']['generation']):
                    raise GatewayError(502,'native_retirement_unbound','Expired native pair is not bound to this client.')
                newer=self.db.execute("SELECT ack,metadata FROM async_jobs WHERE id<>? AND created>? AND status IN ('accepted','dispatching','unknown','retiring')",(key,row['created'])).fetchall()
                if any(agent in (json.loads(r[0] or r[1] or '{}').get('worker_id'),json.loads(r[0] or r[1] or '{}').get('reviewer_id')) for r in newer):
                    raise GatewayError(409,'native_async_newer_turn','A newer acknowledged turn owns this pair; cancellation was not attempted.')
            self.update(key,status='retiring')
        round_id=fingerprint([key,time.monotonic_ns()])
        frame={'protocol':'DOT_SESSION_ASYNC_RETIRE_V1','session':'async-retire:'+round_id,'generation':round_id,
               'sequence':1,'input_digest':round_id,'job_id':key,'worker_id':ack['worker_id'],'reviewer_id':ack['reviewer_id']}
        policy=('DOT_NATIVE_ASYNC_V1 RETIRE EXPIRED CLIENT JOB. The local client request has expired or been stopped. '
            'Use actual native status/list/interrupt tools ONLY for the exact worker_id and reviewer_id in this frame. '
            'Do not create, restart, send business tasks, execute client/host commands, or touch any other agent. '
            'Read status first. For a running or waiting exact agent use native interrupt, then verify its terminal state. '
            'Completed, interrupted, errored, closed or not_found are terminal. If tools cannot establish terminal state '
            'return pending or unsupported, never guess. Return JSON protocol=DOT_NATIVE_ASYNC_V1,action=retire,job_id,'
            'worker_id,reviewer_id,status=retired|pending|unsupported,worker_state,reviewer_state,reason. '
            'Only report retired after both IDs are verified terminal. Preserve completed history.\n')
        result=self._control(policy+encoded(frame),time.monotonic()+90,control_timeout=90)
        if any(result.get(k)!=frame[k] for k in ('job_id','worker_id','reviewer_id')) or result.get('protocol')!='DOT_NATIVE_ASYNC_V1' or result.get('action')!='retire':
            raise GatewayError(502,'native_async_bad_retirement','Retirement receipt does not match the expired native pair.')
        terminal={'completed','interrupted','errored','closed','not_found'}
        if result.get('status')!='retired' or result.get('worker_state') not in terminal or result.get('reviewer_state') not in terminal:
            raise GatewayError(503,'native_async_retirement_pending','Expired pair is not yet verified stopped: '+str(result.get('reason') or 'pending')[:200])
        error=GatewayError(410,'native_async_expired','The client request expired; its exact native pair was verified stopped. No new task was dispatched.')
        with self.condition:
            metadata=json.loads(self.row(key)['metadata'] or '{}');metadata['retirement_receipt']=result
            self.update(key,status='retired',metadata=encoded(metadata),error=encoded([error.status,error.code,str(error)]))
            request['error']=error
            self.requests.pop(key,None)
            self.condition.notify_all()
        print('Native dispatch timing: '+encoded({'event':'retired','job':key,'verified':True}),file=sys.stderr,flush=True)

    def _block_model_mismatch(self, key, request, error):
        request.update(error=error, blocked_permanent=True)
        self.update(key, status='unverified', error=encoded([error.status, error.code, str(error)]))
        self.condition.notify_all()

    def _loop(self):
        while True:
            with self.condition:
                if self.stopped:
                    return
                parent=self.parent_calls.pop(0) if self.parent_calls else None
            if parent is not None:
                try:
                    if parent['cancelled'] or parent['deadline']<=time.monotonic():
                        raise GatewayError(504,'dot_timeout','Parent operation expired before dispatch.')
                    parent['result']=parent['operation']()
                except Exception as error:
                    parent['error']=error
                finally:
                    with self.condition:
                        parent['done']=True
                        self.condition.notify_all()
                continue
            with self.condition:
                now=time.monotonic()
                active=[(k,r,self.row(k)) for k,r in self.requests.items() if not r.get('blocked_permanent') and (not r['error'] or r.get('retry_at',0)<=now)]
                for _,r,_ in active:r['error']=None
                active=[j for j in active if j[2]['result'] is None]
                accepted=[j for j in active if j[2]['ack'] is not None]
                waiting=[j for j in active if j[2]['ack'] is None and j[1]['deadline']>now]
                uncertain=[j for j in active if j[2]['ack'] is None and j[2]['status'] in ('dispatching','unknown')]
                reserved=self.db.execute("SELECT count(*) FROM async_jobs WHERE status IN ('accepted','dispatching','unknown','retiring','unverified') AND result IS NULL").fetchone()[0]
                expired=[j for j in active if j[1]['deadline']+self.orphan_grace<=now and (j[2]['ack'] is not None or j[1]['frame'].get('worker_id') and j[1]['frame'].get('reviewer_id'))]
                retiring=expired[0] if expired else None
                dispatch=uncertain[0] if uncertain else waiting[0] if waiting and reserved<self.max_pairs else None
                # One parent status turn covers all accepted jobs, including a
                # just-acknowledged sibling; avoid polling small partial batches.
                collect=accepted if any(j[1]['next_poll']<=now for j in accepted) else []
                if not dispatch and not collect and not retiring:
                    self.condition.wait(.25)
                    continue
            affected=[retiring] if retiring else [dispatch] if dispatch else collect
            try:
                if retiring:self._retire(retiring)
                elif dispatch:self._dispatch(dispatch[0],dispatch[1])
                else:self._collect(collect)
            except (GatewayError,ValueError,TypeError,KeyError,sqlite3.Error) as error:
                safe=error if isinstance(error,GatewayError) else GatewayError(502,'native_async_invalid','Native async response could not be verified; no fallback was used.')
                with self.condition:
                    for key,request,row in affected:
                        if self.row(key)['result'] is not None:continue
                        if safe.code == 'native_model_unverified':
                            self._block_model_mismatch(key, request, safe)
                            continue
                        request['error']=safe
                        request['failures']=request.get('failures',0)+1
                        request['retry_at']=time.monotonic()+min(30,max(.1,self.poll_interval)*2**min(request['failures'],4))
                        self.update(key,error=encoded([safe.status,safe.code,str(safe)]))
                        # A dispatched/pending job is never blindly recreated.
                        if row['ack'] is None:
                            bound=request['frame'].get('worker_id') and request['frame'].get('reviewer_id')
                            exhausted=bound and time.time()-self.row(key)['created']>300
                            if exhausted:
                                request['deadline']=time.monotonic()-self.orphan_grace-1
                                self.update(key,status='retiring',lease_until=time.time()-self.orphan_grace-1)
                            elif not bound and time.time()-self.row(key)['created']>300 and safe.code!='native_async_unsupported':
                                stopped=GatewayError(409,'native_dispatch_unverified','Original native creation has no verified receipt after its recovery window. Automatic replay stopped; reservation retained for explicit reconciliation.')
                                request['error']=stopped;request['blocked_permanent']=True
                                self.update(key,status='unverified',error=encoded([stopped.status,stopped.code,str(stopped)]))
                            else:
                                self.update(key,status='failed' if safe.code=='native_async_unsupported' else 'unknown',error=encoded([safe.status,safe.code,str(safe)]))
                    self.condition.notify_all()

    def snapshot(self):
        with self.condition:
            counts={r[0]:r[1] for r in self.db.execute('SELECT status,count(*) FROM async_jobs GROUP BY status')}
            return {'mode':'native-async','max_active_pairs':self.max_pairs,'counts':counts,
                    'pending_pairs':counts.get('accepted',0),'dispatching':counts.get('dispatching',0),
                    'queued':counts.get('queued',0),'unknown':counts.get('unknown',0),
                    'blocked':[{'job':k,'status':self.row(k)['status'],'age_seconds':round(time.time()-self.row(k)['created']),
                                'code':getattr(r.get('error'),'code',None)} for k,r in self.requests.items() if r.get('error')],
                    'retiring':counts.get('retiring',0),'unverified':counts.get('unverified',0)}

    def read_context(self,key,token):
        with self.condition:
            if self.context_store is None:raise GatewayError(404,'native_context_missing','Exact-context delivery is disabled.')
            return self.context_store.read(key,token)

    def close(self):
        with self.condition:
            self.stopped=True
            self.condition.notify_all()
        self.thread.join(timeout=65)
        if not self.thread.is_alive():
            self.db.close()
