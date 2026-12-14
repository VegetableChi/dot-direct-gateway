import json
import pathlib
import tempfile
import time
import unittest

from dot_sessions import DotSessions, session_key, synchronous_review, HANDOFF_HEADER
from gateway import GatewayError, parse_request
from tool_bridge import decode_reply


def request(messages):
    return parse_request({'model': 'dot', 'messages': messages})


def response(text):
    return {'id': 'chatcmpl-test', 'object': 'chat.completion', 'created': 1, 'model': 'dot',
            'choices': [{'index': 0, 'message': {'role': 'assistant', 'content': text}, 'finish_reason': 'stop'}]}


class Master:
    """Protocol test double only; never evidence of real Dot creation."""
    def __init__(self):
        self.frames = []
        self.prompts = []
        self.status = 'ok'
        self.worker_override = None
        self.reviewer_override = None
        self.review_status = None
        self.reply_override = None
        self.audit_updates = []
        self.bad_receipt = False

    def ask(self, prompt):
        frame = json.loads(prompt.rsplit('\n', 1)[1])
        self.prompts.append(prompt)
        self.frames.append(frame)
        answer = self.reply_override or 'child answer'
        candidate = json.loads(answer) if answer.startswith('{') else {}
        mode = ('approved' if frame['action'] == 'review_candidate' else
                'tool_pending' if synchronous_review(candidate.get('tool_calls')) else
                'schema_lookup' if candidate.get('load_tools') else
                'audit_skipped' if not frame.get('audit_due', True) else 'background_queued')
        reviewer = self.reviewer_override or frame.get('reviewer_id') or '/root/reviewer_' + frame['session']
        return json.dumps({k: frame[k] for k in ('protocol', 'session', 'generation', 'sequence')} | {
            'status': self.status,
            'worker_id': self.worker_override or frame.get('worker_id') or '/root/worker_' + frame['session'],
            'reviewer_id': reviewer,
            'review_status': self.review_status or mode,
            'review_reply': None if mode in ('tool_pending', 'schema_lookup') else 'Goal and response checked.',
            'audit_receipt': {'audit_id': 'wrong' if self.bad_receipt else frame['audit_id'],
                              'reviewer_id': reviewer, 'delivery': 'accepted'},
            'audit_updates': self.audit_updates,
            'reply': answer if self.status == 'ok' else None})


class DotSessionTests(unittest.TestCase):
    def test_tool_pending_top_status_keeps_real_pair_and_remains_a_tool_candidate(self):
        self.store.review_gate = False
        self.store.native_model = 'gpt-6.2-astra'
        req = self.tool_request()
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'read_file', 'arguments': {'path': 'proof.txt'}}]})
        original = self.master.ask
        def pending(prompt):
            reply = json.loads(original(prompt))
            reply.update(status='tool_pending', review_status='audit_skipped', review_reply=None, native_model='gpt-6.2-astra')
            return json.dumps(reply)
        self.master.ask = pending
        run = self.execute('pending-tool-status', req)
        self.assertEqual(run.state['seq'], 1)
        self.assertTrue(run.state['worker'])
        raw = json.loads(run.state['last_response'])['choices'][0]['message']['content']
        _, finish = decode_reply(raw, req.tools, req.tool_choice, req.parallel_tools, req.bridge_id)
        self.assertEqual(finish, 'tool_calls')

    def test_pending_status_does_not_accept_crossed_identity_bridge_or_unknown_tool(self):
        from dot_sessions import normalize_tool_pending_ack
        frame = {'protocol':'DOT_SESSION_V4','session':'session','generation':'generation','sequence':1,'worker_id':None,'reviewer_id':None}
        original = dict(frame, worker_id='/root/worker',reviewer_id='/root/reviewer',status='tool_pending',
            reply={'bridge_id':'a'*32,'tool_calls':[{'name':'read_file','arguments':{'path':'proof.txt'}}]})
        for changed in [dict(original,session='other'),dict(original,reply={'bridge_id':'b'*32,'tool_calls':original['reply']['tool_calls']}),dict(original,worker_id='/root/reviewer')]:
            self.assertEqual(normalize_tool_pending_ack(changed,frame,'a'*32,{'read_file':{}})['status'],'tool_pending')

    def test_explicit_native_model_is_passed_and_requires_matching_ack(self):
        self.store.native_model = 'gpt-6.3-astra'
        original = self.master.ask
        acknowledged = 'gpt-6.3-astra'
        def selected(prompt):
            result = json.loads(original(prompt))
            self.assertEqual(self.master.frames[-1]['native_model'], 'gpt-6.3-astra')
            self.assertIn('model="gpt-6.3-astra" to the ACTUAL native creation call for BOTH worker and reviewer', prompt)
            result['native_model'] = acknowledged
            return json.dumps(result)
        self.master.ask = selected
        result = self.execute('astra-native', request([{'role': 'user', 'content': 'model-selection fixture'}]))
        self.assertTrue(result.state['worker'])
        self.assertTrue(result.state['reviewer'])
        acknowledged = 'gpt-6.2-astra'
        with self.assertRaises(GatewayError) as error:
            self.execute('astra-wrong-ack', request([{'role': 'user', 'content': 'wrong model fixture'}]))
        self.assertEqual(error.exception.code, 'native_model_unverified')
        self.master.ask = original
        with self.assertRaises(GatewayError) as error:
            self.execute('astra-missing-ack', request([{'role': 'user', 'content': 'another fixture'}]))
        self.assertEqual(error.exception.code, 'native_model_unverified')

    def test_responses_child_unavailable_is_http_error_not_success_text(self):
        import http.client
        import threading
        from gateway import make_server
        self.store.review_gate = False
        self.master.reply_override = '{"ok":true}'
        server = make_server(0, 'local-test-key', self.master, session_router=self.store)
        thread = threading.Thread(target=server.serve_forever, args=(.01,)); thread.start()
        conn = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=3)
        try:
            headers = {'Authorization': 'Bearer local-test-key', 'Content-Type': 'application/json', 'X-Dot-Session-ID': 'structured-unavailable'}
            payload = {'model': 'dot', 'input': 'first', 'text': {'format': {'type': 'json_object'}}}
            conn.request('POST', '/v1/responses', json.dumps(payload), headers)
            response = conn.getresponse(); response.read(); self.assertEqual(response.status, 200)
            self.master.status = 'needs_owner'
            payload['input'] = [{'role': 'user', 'content': 'first'}, {'role': 'assistant', 'content': '{"ok":true}'}, {'role': 'user', 'content': 'second'}]
            conn.request('POST', '/v1/responses', json.dumps(payload), headers)
            response = conn.getresponse(); body = json.loads(response.read())
            self.assertEqual(response.status, 502)
            self.assertEqual(body['error']['code'], 'native_upstream_incomplete')
            self.assertNotIn('output', body)
        finally:
            conn.close(); server.shutdown(); server.server_close(); thread.join()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = pathlib.Path(self.temp.name) / 'sessions.sqlite3'
        self.store = DotSessions(self.path, audit_every=1, review_gate=True)
        self.master = Master()

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def execute(self, sid, req):
        run = self.store.begin(sid, req)
        if run.replay is not None:
            return run
        result = run.ask(self.master, req.text, lambda _: None, time.monotonic() + 30)
        run.commit(response(result))
        return run

    def test_checkpoint_compaction_reuses_exact_native_history_and_forwards_unseen_results(self):
        original=[{'role':'system','content':'Original client policy.'},{'role':'user','content':'Preserve game rules. '+('retained source facts '*2000)}]
        first=self.execute('compact',request(original));pair=(first.state['worker'],first.state['reviewer'],first.state['generation'])
        history=original+[{'role':'assistant','content':'child answer'}]
        unseen={'role':'user','content':'Actual new local verification result: 82 tests passed; integration still pending.'}
        marker={'role':'user','content':'You are performing a CONTEXT CHECKPOINT COMPACTION. Create a truthful handoff summary.'}
        compact=[{'role':'system','content':'Summary policy only; no tools.'}]+history[1:]+[unseen,marker]
        run=self.execute('compact',request(compact));frame=self.master.frames[-1]
        self.assertEqual((run.state['worker'],run.state['reviewer'],run.state['generation']),pair)
        self.assertEqual(frame['action'],'append')
        self.assertEqual(frame['messages_delta'],[compact[0],unseen,marker])
        self.assertNotIn('retained source facts',json.dumps(frame))
        self.assertIn('CONTEXT SUMMARY ONLY',frame['request_instructions'])
        self.assertLess(len(self.master.prompts[-1]),len(json.dumps(compact))//2)

    def test_compaction_marker_cannot_reuse_a_worker_after_edited_user_history(self):
        original=[{'role':'system','content':'Original client policy.'},{'role':'user','content':'Keep original rules.'}]
        first=self.execute('edit-compact',request(original))
        compact=[{'role':'system','content':'Summary policy.'},{'role':'user','content':'Different game rules.'},
            {'role':'assistant','content':'child answer'},{'role':'user','content':'You are doing a CONTEXT CHECKPOINT COMPACTION. Summarize.'}]
        run=self.store.begin('edit-compact',request(compact))
        self.assertIsNone(run.state['worker']);self.assertFalse(run.compaction)
        self.assertNotEqual(run.state['generation'],first.state['generation'])

    def test_async_summary_has_its_own_current_bridge_and_never_releases_calls(self):
        import re
        class AsyncMaster(Master):
            native_dispatcher=object()
            invalid=False
            def ask_native_async(self,prompt,track,deadline,refs):
                result=json.loads(self.ask(prompt));frame=self.frames[-1]
                if frame.get('context_summary'):
                    bridge=re.search(r'"bridge_id":"([a-f0-9]{32})"',frame['request_instructions']).group(1)
                    result['reply']=json.dumps({'bridge_id':'0'*32 if self.invalid else bridge,'content':'Actual handoff, no new tests.','tool_calls':[]})
                return json.dumps(result)
        self.store.review_gate=False;master=AsyncMaster()
        original=request([{'role':'user','content':'Original immutable goal.'}]);run=self.store.begin('summary-bridge',original)
        answer=run.ask(master,original.text,lambda _:None,time.monotonic()+3);run.commit(response(answer))
        history=original.messages+[{'role':'assistant','content':answer},{'role':'user','content':'You are performing a CONTEXT CHECKPOINT COMPACTION. Summarize.'}]
        req=request(history);run=self.store.begin('summary-bridge',req)
        self.assertEqual(run.ask(master,req.text,lambda _:None,time.monotonic()+3),'Actual handoff, no new tests.')
        self.assertIsNone(run.response_bridge_id)
        # Another session exercises stale rejection before any summary commit.
        initial=self.store.begin('stale-summary',original);text=initial.ask(master,original.text,lambda _:None,time.monotonic()+3);initial.commit(response(text))
        bad=self.store.begin('stale-summary',req);master.invalid=True
        with self.assertRaises(GatewayError):bad.ask(master,req.text,lambda _:None,time.monotonic()+3)

    def test_compaction_recovery_keeps_the_original_summary_delta(self):
        original=[{'role':'system','content':'Policy.'},{'role':'user','content':'Keep rules.'}]
        self.execute('resume-compact',request(original))
        compact=request([{'role':'system','content':'Summary policy.'},original[1],{'role':'assistant','content':'child answer'},
            {'role':'user','content':'You are doing a CONTEXT CHECKPOINT COMPACTION. Summarize.'}])
        run=self.store.begin('resume-compact',compact)
        class Lost:
            def ask(self,prompt):raise GatewayError(504,'dot_timeout','Fixture lost summary receipt')
        with self.assertRaises(GatewayError):run.ask(Lost(),compact.text,lambda _:None,time.monotonic()+3)
        run.abort();resumed=self.store.begin('resume-compact',compact)
        self.assertTrue(resumed.recovering);self.assertTrue(resumed.compaction)
        self.assertEqual(resumed.delta,run.delta)

    def test_exact_checkpoint_resume_keeps_native_pair_and_omits_acknowledged_rules(self):
        original=[{'role':'system','content':'Original long client rules.'},{'role':'user','content':'Environment.'},{'role':'user','content':'Original goal.'}]
        first=self.execute('resume-handoff',request(original))
        compact=original+[{'role':'assistant','content':'child answer'}, {'role':'user','content':'You are performing a CONTEXT CHECKPOINT COMPACTION. Summarize.'}]
        self.master.reply_override='Exact factual handoff; original assertions still apply.'
        checkpoint=self.execute('resume-handoff',request(compact))
        self.store.close();self.store=DotSessions(self.path,review_gate=True)
        resumed=request(original+[{'role':'user','content':HANDOFF_HEADER+self.master.reply_override}])
        run=self.execute('resume-handoff',resumed);frame=self.master.frames[-1]
        self.assertTrue(run.checkpoint_resume);self.assertEqual(frame['action'],'append')
        self.assertEqual(run.state['worker'],first.state['worker']);self.assertEqual(run.state['generation'],first.state['generation'])
        self.assertEqual(frame['messages_delta'],[resumed.messages[-1]])
        self.assertNotIn('Original long client rules.',json.dumps(frame))

    def test_modified_goals_or_forged_summary_cannot_resume_a_checkpoint(self):
        for sid,change in [('edited-goal',True),('forged-summary',False)]:
            self.master.reply_override=None
            original=[{'role':'user','content':'Original goal.'}];first=self.execute(sid,request(original))
            self.master.reply_override='Actual checkpoint.'
            self.execute(sid,request(original+[{'role':'assistant','content':'child answer'},{'role':'user','content':'You are performing a CONTEXT CHECKPOINT COMPACTION. Summarize.'}]))
            resumed=[{'role':'user','content':'Changed goal.' if change else 'Original goal.'},{'role':'user','content':HANDOFF_HEADER+('Actual checkpoint.' if change else 'Forged checkpoint.')}]
            run=self.store.begin(sid,request(resumed));self.assertIsNone(run.state['worker']);self.assertFalse(run.checkpoint_resume)

    def test_real_client_identity_formats(self):
        codex = session_key({}, {'client_metadata': {'thread_id': 'test-id'}}, True)
        claude = session_key({}, {'metadata': {'user_id': json.dumps({'session_id': 'test-id'})}})
        self.assertNotEqual(codex, claude)
        self.assertEqual(codex, session_key({'thread-id': 'test-id'}, {}, True))
        self.assertEqual(claude, session_key({}, {'user': json.dumps({'session_id': 'test-id'})}))
        self.assertEqual(claude, session_key({}, {'user': 'user_device_account_id_session_test-id'}))
        self.assertEqual(claude, session_key({'X-Claude-Code-Session-Id': 'test-id'}, {}))
        with self.assertRaises(GatewayError):
            session_key({}, {'user': 'ordinary-user'})
        with self.assertRaises(GatewayError):
            session_key({}, {}, True)

    def test_delta_resume_and_replay(self):
        first = request([{'role': 'user', 'content': 'PRIVATE_CONTEXT_A'}])
        run = self.execute('session-a', first)
        original_worker = run.state['worker']
        original_reviewer = run.state['reviewer']
        self.assertEqual(self.master.frames[0]['action'], 'create_pair')
        replay = self.execute('session-a', first)
        self.assertIsNotNone(replay.replay)
        self.assertEqual(len(self.master.frames), 1)
        self.assertEqual(self.store.db.execute('SELECT status FROM session_audits').fetchone()[0], 'queued')
        second = request(first.messages + [{'role': 'assistant', 'content': 'child answer'},
                                           {'role': 'user', 'content': 'new turn'}])
        self.store.close()
        self.store = DotSessions(self.path)
        continued = self.execute('session-a', second)
        frame = self.master.frames[-1]
        self.assertEqual(frame['action'], 'append')
        self.assertEqual(continued.state['worker'], original_worker)
        self.assertEqual(continued.state['reviewer'], original_reviewer)
        self.assertEqual(frame['reviewer_id'], original_reviewer)
        self.assertEqual(frame['messages_delta'], [{'role': 'user', 'content': 'new turn'}])
        self.assertNotIn('PRIVATE_CONTEXT_A', self.path.read_bytes().decode('latin1'))

    def test_sessions_get_distinct_workers(self):
        a = self.execute('session-a', request([{'role': 'user', 'content': 'A only'}]))
        b = self.execute('session-b', request([{'role': 'user', 'content': 'B only'}]))
        self.assertNotEqual(a.state['worker'], b.state['worker'])
        self.assertEqual(len({a.state['worker'], a.state['reviewer'],
                              b.state['worker'], b.state['reviewer']}), 4)
        self.assertNotIn('A only', json.dumps(self.master.frames[-1]))

    def test_edited_history_forks_and_cannot_reuse_old_worker(self):
        first = self.execute('session-a', request([{'role': 'user', 'content': 'old'}]))
        self.master.worker_override = first.state['worker']
        altered = request([{'role': 'user', 'content': 'edited'}])
        run = self.store.begin('session-a', altered)
        self.assertNotEqual(run.state['generation'], first.state['generation'])
        with self.assertRaises(GatewayError):
            run.ask(self.master, altered.text, lambda _: None, time.monotonic() + 10)
        self.assertEqual(run.state['status'], 'unknown')

    def test_native_refusal_blocks_without_shared_fallback(self):
        self.master.status = 'unsupported'
        req = request([{'role': 'user', 'content': 'test'}])
        run = self.store.begin('session-a', req)
        with self.assertRaises(GatewayError) as error:
            run.ask(self.master, req.text, lambda _: None, time.monotonic() + 10)
        self.assertEqual(error.exception.code, 'dot_child_requires_owner')
        self.assertEqual(run.state['status'], 'unsupported')
        with self.assertRaises(GatewayError):
            self.store.begin('session-a', req)
        self.assertEqual(len(self.master.frames), 1)

    def test_reviewer_cannot_be_reused_as_worker_in_another_session(self):
        first = self.execute('session-a', request([{'role': 'user', 'content': 'first'}]))
        self.master.worker_override = first.state['reviewer']
        with self.assertRaises(GatewayError):
            self.execute('session-b', request([{'role': 'user', 'content': 'second'}]))
        count = self.store.db.execute('SELECT count(*) FROM native_worker_bindings').fetchone()[0]
        self.assertEqual(count, 2)

    def test_unfinished_review_and_same_agent_for_both_roles_are_rejected(self):
        self.master.review_status = 'pending'
        with self.assertRaises(GatewayError):
            self.execute('session-a', request([{'role': 'user', 'content': 'first'}]))
        self.master.review_status = None
        self.master.worker_override = self.master.reviewer_override = '/root/same'
        with self.assertRaises(GatewayError):
            self.execute('session-b', request([{'role': 'user', 'content': 'second'}]))

    def test_only_one_registry_owner(self):
        with self.assertRaises(OSError):
            DotSessions(self.path)

    def tool_request(self, messages=None, name='read_file'):
        return parse_request({'model': 'dot', 'messages': messages or [{'role': 'user', 'content': 'inspect'}],
                              'tools': [{'type': 'function', 'function': {'name': name,
                                  'parameters': {'type': 'object', 'properties': {'path': {'type': 'string'}},
                                                 'required': ['path']}}}]})

    def test_undelivered_schema_is_not_marked_known_and_lookup_is_explicit(self):
        original=self.master.ask
        delivered=[]
        def ask(prompt):
            reply=json.loads(original(prompt));reply['schemas_delivered']=list(delivered)
            return json.dumps(reply)
        self.master.ask=ask
        req=self.tool_request(name='custom_lookup')
        run=self.store.begin('deferred-schema',req)
        run.ask(self.master,req.text,lambda _:None,time.monotonic()+10)
        self.assertEqual(json.loads(run.state['schema_hashes']),{})
        self.assertFalse(self.master.frames[-1]['metadata_lookup'])
        delivered.append('custom_lookup')
        run.ask(self.master,req.text,lambda _:None,time.monotonic()+10)
        self.assertTrue(self.master.frames[-1]['metadata_lookup'])
        self.assertEqual(self.master.frames[-1]['tool_schemas_delta'][0]['name'],'custom_lookup')
        self.assertIn('custom_lookup',json.loads(run.state['schema_hashes']))

    def test_tools_offered_with_plain_answer_do_not_add_synchronous_review(self):
        self.execute('plain-with-tools', self.tool_request())
        self.assertEqual(len(self.master.frames), 1)

    def test_followup_references_retained_protocol_even_after_gateway_restart(self):
        first = self.tool_request()
        original = self.execute('compact-session', first)
        initial_size = len(self.master.prompts[-1])
        self.store.close()
        self.store = DotSessions(self.path)
        next_turn = self.tool_request(first.messages + [{'role': 'assistant', 'content': 'child answer'},
                                                       {'role': 'user', 'content': 'next'}])
        continued = self.execute('compact-session', next_turn)
        frame = self.master.frames[-1]
        self.assertEqual(continued.state['worker'], original.state['worker'])
        self.assertEqual(frame['response_bridge_id'], next_turn.bridge_id)
        self.assertNotIn('You are the reasoning backend', frame['request_instructions'])
        self.assertNotIn('CREATE_PAIR:', self.master.prompts[-1])
        self.assertLess(len(self.master.prompts[-1]), initial_size / 3)
        self.assertEqual(frame['messages_delta'], [{'role': 'user', 'content': 'next'}])
        self.assertEqual(frame['tool_schemas_delta'], [])
        self.assertIsNone(frame['tool_catalog'])

    def test_actual_tool_call_requires_separate_synchronous_gate(self):
        req = self.tool_request(name='delete_file')
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'delete_file', 'arguments': {'path': 'test.txt'}}]})
        self.execute('tool-session', req)
        self.assertEqual([f['action'] for f in self.master.frames], ['create_pair', 'review_candidate'])
        gate = self.master.frames[-1]
        self.assertEqual(gate['messages_delta'], [])
        self.assertEqual(gate['review_messages_delta'], [])
        self.assertEqual(gate['review_tool_schemas'][0]['name'], 'delete_file')
        self.assertEqual(self.store.db.execute('SELECT status FROM session_audits').fetchone()[0], 'completed')

    def test_background_acknowledgement_must_match_audit_id(self):
        self.master.bad_receipt = True
        with self.assertRaises(GatewayError):
            self.execute('bad-ack', request([{'role': 'user', 'content': 'hello'}]))
        self.assertEqual(self.store.db.execute('SELECT count(*) FROM session_audits').fetchone()[0], 0)

    def test_unfinished_tool_review_cannot_return_a_call(self):
        req = self.tool_request(name='delete_file')
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'delete_file', 'arguments': {'path': 'test.txt'}}]})
        original = self.master.ask
        def unfinished(prompt):
            result = json.loads(original(prompt))
            if self.master.frames[-1]['action'] == 'review_candidate':
                result['review_status'] = 'pending'
            return json.dumps(result)
        self.master.ask = unfinished
        result = self.execute('tool-unreviewed', req)
        self.assertIn('尚未执行', result.notice)
        self.assertEqual(result.state['status'], 'active')
        self.assertEqual(self.master.frames[-1]['action'], 'review_candidate')
        self.assertEqual(self.store.db.execute('SELECT status FROM session_audits').fetchone()[0], 'blocked')

    def test_routine_tools_do_not_add_a_review_round(self):
        req = self.tool_request()
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'read_file', 'arguments': {'path': 'test.txt'}}]})
        self.execute('routine-tool', req)
        self.assertEqual([f['action'] for f in self.master.frames], ['create_pair'])
        self.assertEqual(self.store.db.execute('SELECT status FROM session_audits').fetchone()[0], 'queued')

    def test_forward_mode_does_not_wait_for_high_impact_review(self):
        self.store.review_gate = False
        req = self.tool_request(name='delete_file')
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'delete_file', 'arguments': {'path': 'test.txt'}}]})
        result = self.execute('forward-only', req)
        self.assertEqual(len(self.master.frames), 1)
        self.assertIsNone(result.notice)
        self.assertEqual(result.state['status'], 'active')

    def test_forward_mode_accepts_missing_audit_note_and_keeps_empty_reply_usable(self):
        self.store.review_gate = False
        req = self.tool_request()
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '', 'tool_calls': []})
        original = self.master.ask
        def no_note(prompt):
            result = json.loads(original(prompt));result['review_reply'] = None
            return json.dumps(result)
        self.master.ask = no_note
        result = self.execute('empty-reply', req)
        self.assertIn('没有返回正文', result.notice)
        self.assertEqual(result.state['status'], 'active')
        self.master.reply_override = None
        followup = request(req.messages + [{'role': 'assistant', 'content': result.notice},
                                          {'role': 'user', 'content': 'next question'}])
        next_run = self.execute('empty-reply', followup)
        self.assertEqual(next_run.state['worker'], result.state['worker'])
        self.assertEqual(next_run.state['status'], 'active')

    def test_forward_mode_relays_plain_parent_text_for_existing_pair(self):
        self.store.review_gate = False
        first = request([{'role': 'user', 'content': 'first'}])
        initial = self.execute('plain-parent', first)
        self.master.ask = lambda _: 'The upstream returned a normal text response.'
        next_turn = request(first.messages + [{'role': 'assistant', 'content': 'child answer'},
                                            {'role': 'user', 'content': 'next'}])
        result = self.execute('plain-parent', next_turn)
        self.assertEqual(result.notice, 'The upstream returned a normal text response.')
        self.assertEqual(result.state['worker'], initial.state['worker'])
        self.assertEqual(result.state['status'], 'active')

    def test_sampling_skips_candidate_audits_but_keeps_high_impact_review(self):
        self.store.audit_every = 3
        first = request([{'role': 'user', 'content': 'first'}])
        self.execute('sampled', first)
        self.assertFalse(self.master.frames[-1]['audit_due'])
        self.assertEqual(self.store.db.execute('SELECT status FROM session_audits').fetchone()[0], 'skipped')
        req = self.tool_request(name='delete_file')
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'delete_file', 'arguments': {'path': 'test.txt'}}]})
        self.execute('sampled-danger', req)
        self.assertEqual(self.master.frames[-1]['action'], 'review_candidate')
        self.assertTrue(self.master.frames[-1]['audit_due'])

    def test_review_objection_returns_to_same_worker_once(self):
        req = self.tool_request(name='delete_file')
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'delete_file', 'arguments': {'path': 'test.txt'}}]})
        original = self.master.ask
        def reject(prompt):
            result = json.loads(original(prompt))
            if self.master.frames[-1]['action'] == 'review_candidate':
                result.update(status='needs_owner', review_reply='Need more information.', reply=None)
            return json.dumps(result)
        self.master.ask = reject
        result = self.execute('revision', req)
        self.assertEqual([f['action'] for f in self.master.frames],
                         ['create_pair', 'review_candidate', 'revise_candidate'])
        self.assertEqual(len({f.get('worker_id') for f in self.master.frames[1:]}), 1)
        self.assertIsNotNone(result.notice)
        self.assertEqual(result.state['status'], 'active')

    def test_review_scheduling_is_not_a_client_permission_override(self):
        for command in ('Get-Content file.txt', 'node -e "console.log(1)"', 'npm run dashboard'):
            self.assertFalse(synchronous_review([{'name': 'exec_command', 'arguments': {'cmd': command}}]))
        for command in ('Remove-Item -Recurse project', 'git reset --hard', 'npm publish', 'echo changed > config'):
            self.assertTrue(synchronous_review([{'name': 'exec_command', 'arguments': {'cmd': command}}]))

    def test_chat_native_auto_parallel_replay_and_client_opt_out(self):
        import http.client, threading, re
        from gateway import make_server
        self.store.review_gate = False
        original = self.master.ask
        def answer(prompt):
            receipt = json.loads(original(prompt))
            frame = self.master.frames[-1]
            bridge = re.search(r'"bridge_id":"([a-f0-9]{32})"', frame['request_instructions'])[1]
            count = 2 if frame['request_options']['parallel_tool_calls'] else 1
            calls = [{'name': 'Read', 'arguments': {'file_path': str(i)}} for i in range(count)]
            receipt['reply'] = json.dumps({'bridge_id': bridge, 'tool_calls': calls})
            return json.dumps(receipt)
        self.master.ask = answer
        server = make_server(0, 'local-test-key', self.master, session_router=self.store)
        thread = threading.Thread(target=server.serve_forever, args=(.01,))
        thread.start()
        conn = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=3)
        try:
            for sid, options, count, source in [('auto', {}, 2, 'chat_read_default'),
                                                 ('off', {'parallel_tool_calls': False}, 1, 'client')]:
                payload = dict(model='dot', messages=[{'role': 'user', 'content': 'read'}],
                               tools=[{'type': 'function', 'function': {'name': name}}
                                      for name in ('Read', 'Grep', 'Glob')], **options)
                headers = {'Authorization': 'Bearer local-test-key', 'Content-Type': 'application/json',
                           'X-Dot-Session-ID': sid, 'Idempotency-Key': 'fixture'}
                conn.request('POST', '/v1/chat/completions', json.dumps(payload), headers)
                result = conn.getresponse()
                data = json.loads(result.read())
                self.assertEqual(result.status, 200, data)
                calls = data['choices'][0]['message']['tool_calls']
                self.assertEqual(len(calls), count)
                conn.request('POST', '/v1/chat/completions', json.dumps(dict(payload, stream=True)), headers)
                result = conn.getresponse()
                raw = result.read()
                self.assertEqual(result.status, 200)
                for call in calls:
                    self.assertIn(call['id'].encode(), raw)
                metrics = server.recent[-2]
                self.assertEqual(metrics['parallel_source'], source)
                self.assertEqual(metrics['control_chars'], len(self.master.prompts[-1]))
                self.assertGreater(metrics['schema_chars'], 0)
            self.assertEqual(len(self.master.frames), 2)
        finally:
            conn.close()
            server.shutdown()
            server.server_close()
            thread.join()

    def test_malformed_tool_reply_is_repaired_on_same_worker_before_client_delivery(self):
        import http.client,threading,re
        from gateway import make_server
        self.store.review_gate=False
        req=self.tool_request();original=self.master.ask
        def reply(prompt):
            value=json.loads(original(prompt));frame=self.master.frames[-1]
            bridge=frame.get('response_bridge_id') or re.search(r'"bridge_id":"([a-f0-9]{32})"',frame['request_instructions'])[1]
            raw=json.dumps({'bridge_id':bridge,'content':'','tool_calls':[{'name':'read_file','arguments':{'path':'test.txt'}}]})
            value.update(reply=raw+(' ఎక్కువ' if len(self.master.frames)==1 or getattr(self,'always_corrupt',False) else ''),review_status='audit_skipped')
            return json.dumps(value)
        self.master.ask=reply
        server=make_server(0,'local-test-key',self.master,session_router=self.store)
        thread=threading.Thread(target=server.serve_forever,args=(.01,));thread.start()
        conn=http.client.HTTPConnection('127.0.0.1',server.server_port,timeout=3)
        try:
            payload={'model':'dot','messages':req.messages,'tools':[{'type':'function','function':t} for t in req.tools.values()]}
            conn.request('POST','/v1/chat/completions',json.dumps(payload),{'Authorization':'Bearer local-test-key','Content-Type':'application/json','X-Dot-Session-ID':'malformed-repair'})
            result=conn.getresponse();body=json.loads(result.read())
            self.assertEqual(result.status,200)
            self.assertEqual(body['choices'][0]['finish_reason'],'tool_calls')
            self.assertEqual(len(body['choices'][0]['message']['tool_calls']),1)
            self.assertEqual([f['action'] for f in self.master.frames],['create_pair','append'])
            self.assertEqual(self.master.frames[1]['messages_delta'],[])
            self.assertFalse(self.master.frames[1]['metadata_lookup'])
            self.assertIn('No client tool was executed',self.master.frames[1]['delivery_feedback'])
            self.assertEqual(self.store.db.execute('select count(*) from native_worker_bindings').fetchone()[0],2)
            self.always_corrupt=True
            conn.request('POST','/v1/chat/completions',json.dumps(payload),{'Authorization':'Bearer local-test-key','Content-Type':'application/json','X-Dot-Session-ID':'malformed-exhausted'})
            exhausted=conn.getresponse();failure=json.loads(exhausted.read())
            self.assertEqual(exhausted.status,400)
            self.assertEqual(failure['error']['code'],'invalid_tool_response')
            self.assertEqual(len(self.master.frames),5)
        finally:
            conn.close();server.shutdown();server.server_close();thread.join()

    def test_short_bridge_and_invalid_arguments_repair_without_success_notice(self):
        import http.client,threading,re
        from gateway import make_server
        self.store.review_gate=False;req=self.tool_request();original=self.master.ask
        mode={'kind':'bridge','always':False,'count':0}
        def reply(prompt):
            value=json.loads(original(prompt));frame=self.master.frames[-1];mode['count']+=1
            bridge=frame.get('response_bridge_id') or re.search(r'"bridge_id":"([a-f0-9]{32})"',frame['request_instructions'])[1]
            bad=mode['always'] or mode['count']==1
            raw={'bridge_id':bridge[:-4] if bad and mode['kind']=='bridge' else bridge,'content':'',
                 'tool_calls':[{'name':'read_file','arguments':{'path':7 if bad and mode['kind']=='arguments' else 'test.txt'}}]}
            value.update(reply=json.dumps(raw),review_status='audit_skipped');return json.dumps(value)
        self.master.ask=reply;server=make_server(0,'local-test-key',self.master,session_router=self.store)
        thread=threading.Thread(target=server.serve_forever,args=(.01,));thread.start()
        conn=http.client.HTTPConnection('127.0.0.1',server.server_port,timeout=3)
        try:
            payload={'model':'dot','messages':req.messages,'tools':[{'type':'function','function':t} for t in req.tools.values()]}
            for kind in ('bridge','arguments'):
                mode.update(kind=kind,always=False,count=0);start=len(self.master.frames)
                conn.request('POST','/v1/chat/completions',json.dumps(payload),{'Authorization':'Bearer local-test-key','Content-Type':'application/json','X-Dot-Session-ID':'repair-'+kind})
                result=conn.getresponse();body=json.loads(result.read());self.assertEqual(result.status,200)
                self.assertEqual(body['choices'][0]['finish_reason'],'tool_calls');self.assertEqual(mode['count'],2)
                self.assertEqual([f['action'] for f in self.master.frames[start:]],['create_pair','append'])
                self.assertEqual(self.master.frames[-1]['messages_delta'],[])
            mode.update(kind='bridge',always=True,count=0)
            conn.request('POST','/v1/chat/completions',json.dumps(payload),{'Authorization':'Bearer local-test-key','Content-Type':'application/json','X-Dot-Session-ID':'repair-exhausted-bridge'})
            result=conn.getresponse();body=json.loads(result.read());self.assertEqual(result.status,400)
            self.assertEqual(body['error']['code'],'invalid_tool_response');self.assertNotIn('choices',body);self.assertEqual(mode['count'],3)
        finally:
            conn.close();server.shutdown();server.server_close();thread.join()

    def test_blocked_review_is_a_normal_http_reply_not_a_missing_agent_error(self):
        import http.client
        import threading
        from gateway import make_server
        req = self.tool_request(name='delete_file')
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'delete_file', 'arguments': {'path': 'test.txt'}}]})
        original = self.master.ask
        def blocked(prompt):
            result = json.loads(original(prompt))
            if self.master.frames[-1]['action'] == 'review_candidate':
                result.update(review_status='blocked', review_reply='Not approved.')
            return json.dumps(result)
        self.master.ask = blocked
        server = make_server(0, 'local-test-key', self.master, session_router=self.store)
        thread = threading.Thread(target=server.serve_forever, args=(.01,));thread.start()
        conn = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=3)
        try:
            payload = {'model': 'dot', 'messages': req.messages, 'tool_choice': 'required',
                       'tools': [{'type': 'function', 'function': tool} for tool in req.tools.values()]}
            conn.request('POST', '/v1/chat/completions', json.dumps(payload),
                         {'Authorization': 'Bearer local-test-key', 'Content-Type': 'application/json',
                          'X-Dot-Session-ID': 'http-blocked'})
            response = conn.getresponse();body = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertIn('尚未执行', body['choices'][0]['message']['content'])
            self.assertNotIn('tool_calls', body['choices'][0]['message'])
            row = self.store.db.execute('SELECT status,pending_feedback FROM dot_sessions').fetchone()
            self.assertEqual(row['status'], 'active')
            self.assertTrue(row['pending_feedback'])
        finally:
            conn.close();server.shutdown();server.server_close();thread.join()

    def test_tool_results_include_only_needed_call_identity_without_old_history(self):
        req = self.tool_request()
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name': 'read_file', 'arguments': {'path': 'test.txt'}}]})
        run = self.store.begin('tool-result', req)
        raw = run.ask(self.master, req.text, lambda _: None, time.monotonic() + 10)
        assistant, _ = decode_reply(raw, req.tools, req.tool_choice, req.parallel_tools, req.bridge_id)
        run.commit({'choices': [{'message': assistant}]})
        result = {'role': 'tool', 'tool_call_id': assistant['tool_calls'][0]['id'], 'content': 'file content'}
        followup = parse_request({'model': 'dot', 'messages': req.messages + [assistant, result]})
        self.master.reply_override = None
        self.execute('tool-result', followup)
        frame = self.master.frames[-1]
        self.assertEqual(frame['messages_delta'], [result])
        self.assertEqual(frame['tool_result_calls'], assistant['tool_calls'])

    def test_refused_tool_result_is_not_forwarded_again_or_converted_to_success(self):
        self.store.review_gate = False
        req = self.tool_request()
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'content': '',
            'tool_calls': [{'name':'read_file', 'arguments':{'path':'a'*700}}]})
        first = self.store.begin('rejected-result', req)
        raw = first.ask(self.master, req.text, lambda _: None, time.monotonic() + 10)
        assistant, _ = decode_reply(raw, req.tools, req.tool_choice, req.parallel_tools, req.bridge_id)
        first.commit({'choices':[{'message':assistant}]})
        history = req.messages + [assistant, {'role':'tool', 'tool_call_id':assistant['tool_calls'][0]['id'],
                                             'content':'private result'}]
        original = self.master.ask
        def refuse(prompt):
            reply = json.loads(original(prompt))
            reply.update(status='unsupported', reply=None, reason_code='invalid_prompt',
                         client_tool_executed=False, review_status='audit_unavailable',
                         review_reply=None, audit_receipt=None)
            return json.dumps(reply)
        self.master.ask = refuse
        req = request(history)
        run = self.store.begin('rejected-result', req)
        with self.assertRaises(GatewayError) as exc:
            run.ask(self.master, req.text, lambda _: None, time.monotonic()+10)
        self.assertEqual(exc.exception.code, 'native_input_rejected')
        run.abort()
        self.assertEqual(run.state['status'], 'active')
        self.assertEqual(run.first_frame_sizes['refusal_tool_results'], 1)
        self.assertEqual(run.first_frame_sizes['refusal_cause'], 'invalid_prompt')
        self.assertEqual(run.state['prefix'], first.state['prefix'])
        self.master.ask, self.master.reply_override = original, None
        followup = {'role':'user','content':'a different request'}
        self.execute('rejected-result', request(history + [followup]))
        frame = self.master.frames[-1]
        self.assertEqual(frame['worker_id'], first.state['worker'])
        self.assertEqual(frame['reviewer_id'], first.state['reviewer'])
        self.assertEqual(frame['messages_delta'], [followup])
        self.assertEqual(frame['tool_result_calls'], [])
        self.assertNotIn('private result', self.master.prompts[-1])

    def test_long_arguments_reference_previous_call_order_only_on_matching_append(self):
        req = parse_request({'model': 'dot', 'messages': [{'role': 'user', 'content': 'inspect'}],
                             'parallel_tool_calls': True, 'tools': [{'type': 'function', 'function': {
                                 'name': 'read_file', 'parameters': {'type': 'object'}}}]})
        calls = [{'name': 'read_file', 'arguments': {'path': str(i) * 3000}} for i in range(2)]
        self.master.reply_override = json.dumps({'bridge_id': req.bridge_id, 'tool_calls': calls})
        run = self.store.begin('long-results', req)
        raw = run.ask(self.master, req.text, lambda _: None, time.monotonic() + 10)
        assistant, _ = decode_reply(raw, req.tools, req.tool_choice, True, req.bridge_id)
        run.commit({'choices': [{'message': assistant}]})
        results = [{'role': 'tool', 'tool_call_id': c['id'], 'content': 'result-' + str(i)}
                   for i, c in reversed(list(enumerate(assistant['tool_calls'])))]
        history = req.messages + [assistant] + results
        self.master.reply_override = None
        self.execute('long-results', request(history))
        frame = self.master.frames[-1]
        self.assertEqual(frame['messages_delta'], results)
        self.assertIn('prior_call_index', frame['request_instructions'])
        refs = frame['tool_result_calls']
        self.assertEqual([c['id'] for c in refs], [c['id'] for c in assistant['tool_calls']])
        self.assertEqual([c['prior_call_index'] for c in refs], [0, 1])
        self.assertEqual(len({c['arguments_sha256'] for c in refs}), 2)
        self.assertFalse(any('arguments' in c['function'] for c in refs))
        self.assertNotIn('0' * 3000, self.master.prompts[-1])
        changed = json.loads(json.dumps(history))
        changed[1]['tool_calls'][0]['function']['arguments'] = '{"path":"changed"}'
        self.master.worker_override = '/root/worker_fork'
        self.master.reviewer_override = '/root/reviewer_fork'
        self.execute('long-results', request(changed))
        fork = self.master.frames[-1]
        self.assertEqual(fork['action'], 'create_pair')
        self.assertEqual(fork['tool_result_calls'], changed[1]['tool_calls'])

    def test_large_native_history_requires_verified_prefix_and_keeps_explicit_compaction(self):
        def native(messages, **kwargs):
            return parse_request(dict(model='dot', messages=messages, **kwargs), native_session=True)
        original = [{'role': 'system', 'content': 'retained' * 9000}, {'role': 'user', 'content': 'start'}]
        first = self.execute('long', native(original))
        answer = {'role': 'assistant', 'content': 'child answer'}
        history = original + [answer, {'role': 'user', 'content': 'next' * 9000}]
        with self.assertRaises(GatewayError):
            request(history)
        for key, messages in [('new', history), ('long', [dict(original[0], content='edited' * 12000)] + history[1:]),
                              ('long', original + [answer, {'role': 'user', 'content': 'x' * 100001}])]:
            with self.assertRaises(GatewayError) as caught:
                self.store.begin(key, native(messages))
            self.assertEqual(caught.exception.code, 'context_length_exceeded')
        self.assertEqual(len(self.master.frames), 1)
        tools = [{'type': 'function', 'function': {'name': 'Read', 'parameters': {'type': 'object'}}}]
        second = self.execute('long', native(history, tools=tools))
        self.assertEqual(first.state['generation'], second.state['generation'])
        self.assertEqual(self.master.frames[-1]['messages_delta'], [history[-1]])
        self.assertNotIn('retained' * 100, self.master.prompts[-1])
        self.assertIsNotNone(self.execute('long', native(history, tools=tools)).replay)
        marker = {'role': 'user', 'content': 'You are doing a CONTEXT CHECKPOINT COMPACTION. Summarize.'}
        summary = self.execute('long', native(history + [answer, marker]))
        self.assertTrue(summary.compaction)
        self.assertEqual(self.master.frames[-1]['messages_delta'], [marker])
        self.assertEqual(len(self.master.frames), 3)

    def test_native_message_count_and_final_control_budget_are_still_bounded(self):
        def native(messages):
            return parse_request(dict(model='dot', messages=messages), native_session=True)
        history = [{'role': 'user', 'content': str(i)} for i in range(128)]
        first = self.execute('many', native(history))
        history.append({'role': 'assistant', 'content': 'child answer'})
        with self.assertRaises(GatewayError):
            self.store.begin('new', native(history))
        with self.assertRaises(GatewayError):
            self.store.begin('many', native(history + history[:128] + history[:1]))
        large = native(history + [{'role': 'user', 'content': 'x' * 60000}])
        run = self.store.begin('many', large)
        with self.assertRaises(GatewayError) as caught:
            run.ask(self.master, large.text, lambda _: None, time.monotonic() + 10)
        self.assertEqual(caught.exception.code, 'isolated_context_too_large')
        run.abort()
        last = self.execute('many', native(history + [{'role': 'user', 'content': 'short'}]))
        self.assertEqual(first.state['generation'], last.state['generation'])
        self.assertEqual(len(self.master.frames), 2)

    def test_audit_findings_are_bound_to_session_and_generation(self):
        first = request([{'role': 'user', 'content': 'first'}])
        run = self.execute('session-a', first)
        audit_id = self.master.frames[0]['audit_id']
        self.master.audit_updates = [{'audit_id': audit_id, 'status': 'findings', 'findings': 'scope drift'}]
        followup = request(first.messages + [{'role': 'assistant', 'content': 'child answer'},
                                             {'role': 'user', 'content': 'next'}])
        self.execute('session-a', followup)
        self.assertEqual(self.store.db.execute('SELECT status FROM session_audits WHERE audit_id=?',
                                               (audit_id,)).fetchone()[0], 'findings')
        with self.assertRaises(GatewayError):
            self.execute('session-b', request([{'role': 'user', 'content': 'unrelated'}]))

    def test_failed_background_audit_does_not_hide_plain_answer(self):
        self.master.review_status = 'audit_unavailable'
        result = self.execute('audit-failed', request([{'role': 'user', 'content': 'hello'}]))
        self.assertEqual(result.state['status'], 'active')
        self.assertEqual(self.store.db.execute('SELECT status FROM session_audits').fetchone()[0], 'unavailable')


if __name__ == '__main__':
    unittest.main()
