import http.client
import json
from pathlib import Path
import re
import tempfile
import threading
import unittest

from direct import Direct
from dot_sessions import DotSessions, confirmed_refusal, session_key
from gateway import GatewayError, make_server
from journal import Journal
from test_dot_sessions import Master, request, response
from test_direct import Fixture, token


class RecoveryHTTPTest(unittest.TestCase):
    def test_refusal_requires_exact_evidence_of_no_execution_and_pair(self):
        frame = dict(action='append', session='session', generation='generation', sequence=2,
                     protocol='DOT_SESSION_V4', worker_id='/root/w', reviewer_id='/root/r',
                     native_model='gpt-6.3-astra')
        reply = dict(frame, status='unsupported', reason_code='worker_refused', reply=None,
                     review_status='audit_skipped', client_tool_executed=False)
        self.assertTrue(confirmed_refusal(reply, frame))
        self.assertFalse(confirmed_refusal(reply, dict(frame, action='create_pair')))
        for change in [dict(status='needs_owner'), dict(status='ok'), dict(sequence=3),
                       dict(worker_id='/root/other'), dict(reviewer_id='/root/other'),
                       dict(generation='other'), dict(native_model='other'), dict(session='other'),
                       dict(reply='candidate'), dict(tool_calls=[{}]), dict(client_tool_executed=True),
                       dict(client_tool_executed=None), dict(reason_code='not_available'),
                       dict(audit_receipt={'delivery':'accepted'}), dict(review_status='tool_pending')]:
            with self.subTest(change=change):
                self.assertFalse(confirmed_refusal(dict(reply, **change), frame))
        for key in ('session','generation','sequence','reply','reason_code','client_tool_executed'):
            self.assertFalse(confirmed_refusal({k:v for k,v in reply.items() if k != key}, frame))

    def test_verified_refusal_survives_restart_without_reposting_or_switching_pair(self):
        class RefusingMaster(Master):
            def ask(self, prompt):
                result = json.loads(super().ask(prompt))
                if self.frames[-1]['sequence'] == 2:
                    result.update(status='unsupported', review_status='audit_unavailable',
                                  audit_receipt=None, review_reply=None, reply=None)
                    if cause == 'legacy':
                        result['reason'] = ('原生 Worker 拒绝了本轮输入，未返回候选，也没有新的客户端工具执行。'
                                            '本轮未重派或替换 Worker；无候选可供审阅。')
                    else:
                        result.update(reason_code=cause, client_tool_executed=False)
                return json.dumps(result)

        for cause, retain in (('worker_refused', True), ('legacy', False), ('invalid_prompt', True)):
            with self.subTest(cause=cause), tempfile.TemporaryDirectory() as temp:
                root, master = Path(temp), RefusingMaster()
                master.reply_override = json.dumps({'content':'{"ok":true}', 'tool_calls':[]})
                first = {'role': 'user', 'content': 'first'}
                body = {'model':'dot', 'input':[first], 'text':{'format':{'type':'json_object'}}}
                status, data = self.native_request(root, master, 'A', body, 'one')
                self.assertEqual(status, 200, data)
                history = [first, data['output'][0]]
                refused = dict(body, input=history+[{'role':'user','content':'declined private input'}])
                failed = self.native_request(root, master, 'A', refused, 'two')
                self.assertEqual(failed[0], 422, failed)
                expected = 'native_input_rejected' if cause == 'invalid_prompt' else 'native_worker_refused'
                self.assertEqual(failed[1]['error']['code'], expected)
                self.assertNotIn('output', failed[1])
                self.assertNotIn('declined private input', json.dumps(failed))
                self.assertEqual(self.native_request(root, master, 'A', refused, 'two'), failed)
                self.assertEqual(self.native_request(root, master, 'A', refused, 'new-key'), failed)
                self.assertEqual(len(master.frames), 2)
                with self.subTest(stage='journal'):
                    journal = Journal(root/'requests.sqlite3', scope='A')
                    try:
                        self.assertEqual(journal.db.execute(
                            "SELECT count(*) FROM requests WHERE state='refused'").fetchone()[0], 2)
                    finally:
                        journal.close()
                next_input = {'role':'user','content':'next question'}
                followup = dict(body, input=(refused['input'] if retain else history)+[next_input])
                status, data = self.native_request(root, master, 'A', followup, 'three')
                self.assertEqual(status, 200, data)
                self.assertEqual(len(master.frames), 3)
                prior, current = master.frames[-2:]
                self.assertEqual(current['action'], 'append')
                self.assertEqual(current['sequence'], 3)
                for key in ('worker_id','reviewer_id','generation'):
                    self.assertEqual(current[key], prior[key])
                self.assertEqual(current['messages_delta'], [next_input])
                self.assertEqual(self.native_request(root, master, 'A', refused, 'two'), failed)
                self.assertEqual(self.native_request(root, master, 'A', refused, 'later'), failed)
                self.assertEqual(len(master.frames), 3)

    def native_request(self, root, master, scope, body, key='fixed'):
        store = DotSessions(root / 'sessions.sqlite3')
        with make_server(0, 'fixture-key', master, root / 'requests.sqlite3',
                         scope=scope, session_router=store) as server:
            thread = threading.Thread(target=server.serve_forever, args=(.01,))
            thread.start()
            conn = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=3)
            try:
                conn.request('POST', '/v1/responses', json.dumps(body), {
                    'Authorization': 'Bearer fixture-key', 'Content-Type': 'application/json',
                    'Idempotency-Key': key, 'X-Dot-Session-ID': 'same-session'})
                result = conn.getresponse()
                return result.status, json.loads(result.read())
            finally:
                conn.close()
                server.shutdown()
                thread.join()

    def test_same_session_and_database_in_different_rooms_do_not_share_pairs(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            master = Master()
            body = {'model': 'dot', 'input': 'same question'}
            first = self.native_request(root, master, 'A', body)
            self.assertEqual(first[0], 200, first)
            master.reply_override = 'other room'
            second = self.native_request(root, master, 'B', body)
            self.assertEqual(second[1]['output'][0]['content'][0]['text'], 'other room')
            self.assertEqual(first, self.native_request(root, master, 'A', body, 'new-key'))
            self.assertEqual([f['action'] for f in master.frames], ['create_pair', 'create_pair'])
            self.assertNotEqual(master.frames[0]['session'], master.frames[1]['session'])

    def test_long_history_survives_restart_but_cannot_cross_rooms(self):
        with tempfile.TemporaryDirectory() as temp:
            root, master = Path(temp), Master()
            user = {'role': 'user', 'content': 'inspect'}
            first = {'model': 'dot', 'instructions': 'policy ' * 10000, 'input': [user]}
            status, result = self.native_request(root, master, 'A', first)
            self.assertEqual(status, 200)
            last = {'role': 'user', 'content': 'delta ' * 6000}
            second = dict(first, input=[user, result['output'][0], last])
            status, result = self.native_request(root, master, 'B', second, 'next')
            self.assertEqual(status, 400)
            self.assertEqual(result['error']['code'], 'context_length_exceeded')
            accepted = self.native_request(root, master, 'A', second, 'next')
            self.assertEqual(accepted[0], 200, accepted)
            self.assertEqual(self.native_request(root, master, 'A', second, 'next'), accepted)
            self.assertEqual([f['action'] for f in master.frames], ['create_pair', 'append'])
            self.assertEqual(master.frames[-1]['messages_delta'], [last])

    def test_legacy_session_requires_journal_evidence_before_binding(self):
        store = DotSessions(':memory:')
        self.addCleanup(store.close)
        client = session_key({'X-Dot-Session-ID':'legacy'}, {})
        req = request([{'role':'user','content':'prior message'}])
        store.begin(client, req).commit(response('original'))
        owner, other = Journal(scope='A'), Journal(scope='B')
        self.addCleanup(owner.close)
        self.addCleanup(other.close)
        with self.assertRaisesRegex(GatewayError, 'earlier session scope'):
            store.scoped_key(client, other)
        row, _ = owner.reserve('key', req.digest)
        with self.assertRaises(GatewayError):
            store.scoped_key(client, owner)
        owner.update(row['id'], 'completed', response('original'))
        self.assertEqual(store.scoped_key(client, owner), client)
        self.assertNotEqual(store.scoped_key(client, other), client)

    def test_structured_prefix_uses_client_visible_json_and_errors_do_not_resend(self):
        with tempfile.TemporaryDirectory() as temp:
            root, master = Path(temp), Master()
            master.reply_override = json.dumps({'content': '{"ok":true}', 'tool_calls': []})
            body = {'model': 'dot', 'input': 'one', 'text': {'format': {'type': 'json_object'}}}
            first = self.native_request(root, master, 'A', body)
            self.assertEqual(first[0], 200, first)
            msg = first[1]['output'][0]
            self.assertEqual(msg['content'][0]['text'], '{"ok":true}')
            next_body = dict(body, input=[{'role':'user','content':'one'}, msg, {'role':'user','content':'two'}])
            master.reply_override = 'not json'
            bad = self.native_request(root, master, 'A', next_body, 'next')
            self.assertEqual(bad[0], 502, bad)
            self.assertEqual(self.native_request(root, master, 'A', next_body, 'another-key'), bad)
            self.assertEqual([f['action'] for f in master.frames], ['create_pair', 'append'])

    def test_default_forward_mode_empty_reply_returns_notice_without_locking(self):
        class Peer:
            def ask(self, prompt):
                f = json.loads(prompt.rsplit('\n', 1)[1])
                r = {k: f[k] for k in ('protocol', 'session', 'generation', 'sequence')}
                r.update(status='ok', worker_id='/root/worker-empty', reviewer_id='/root/reviewer-empty',
                         review_status='background_queued', review_reply=None, audit_updates=None,
                         reply=json.dumps({'content': '', 'tool_calls': []}))
                return json.dumps(r)
        with tempfile.TemporaryDirectory() as temp:
            sessions = DotSessions(Path(temp) / 'sessions.sqlite3')
            server = make_server(0, 'local-test-key', Peer(), session_router=sessions)
            thread = threading.Thread(target=server.serve_forever, args=(.01,));thread.start()
            conn = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=3)
            try:
                payload = {'model': 'dot', 'messages': [{'role': 'user', 'content': 'hello'}],
                           'tools': [{'type': 'function', 'function': {'name': 'Read', 'parameters': {'type': 'object'}}}]}
                conn.request('POST', '/v1/chat/completions', json.dumps(payload),
                             {'Authorization': 'Bearer local-test-key', 'Content-Type': 'application/json',
                              'X-Dot-Session-ID': 'empty-http'})
                response = conn.getresponse();body = json.loads(response.read())
                self.assertEqual(response.status, 200)
                self.assertIn('没有返回正文', body['choices'][0]['message']['content'])
                self.assertEqual(sessions.db.execute('SELECT status FROM dot_sessions').fetchone()[0], 'active')
            finally:
                conn.close();server.shutdown();server.server_close();thread.join()

    def test_same_http_key_recovers_old_bridge_and_reply_without_resending(self):
        class Peer(Fixture):
            def route(self, method, path, raw):
                if method == 'POST':
                    wire = json.loads(raw)['content']['text']
                    self.frame = json.loads(wire.rsplit('\n', 1)[-1])
                status, result = super().route(method, path, raw)
                if method == 'GET' and path.endswith('/messages?limit=32'):
                    for item in result['items']:
                        if item['id'] == 'answer':
                            f = self.frame
                            bridge = re.search(r'"bridge_id":"([a-f0-9]{32})"', f['request_instructions'])[1]
                            reply = {k: f[k] for k in ('protocol', 'session', 'generation', 'sequence')}
                            reply.update(status='ok', worker_id='/root/recovered-worker',
                                reviewer_id='/root/recovered-reviewer', review_status='audit_skipped',
                                review_reply=None, audit_updates=[],
                                reply=json.dumps({'bridge_id': bridge, 'content': '42', 'tool_calls': []}))
                            item['content']['text'] = self.nonce + '\n' + json.dumps(reply)
                return status, result

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp);peer = Peer();peer.no_answer = True
            backend = Direct(lambda _: token(), peer, 'room-test', timeout=.08, poll=.005)
            backend.outbound_path = root / 'outbound.sqlite3'
            backend.room_lane_path = root / 'room.lock'
            sessions = DotSessions(root / 'sessions.sqlite3')
            server = make_server(0, 'local-test-key', backend, root / 'requests.sqlite3', session_router=sessions)
            thread = threading.Thread(target=server.serve_forever, args=(.01,));thread.start()
            payload = {'model': 'dot', 'messages': [{'role': 'user', 'content': '17+25'}],
                       'tools': [{'type': 'function', 'function': {'name': 'Read', 'parameters': {'type': 'object'}}}]}
            def request(body, key='same-key'):
                conn = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=3)
                try:
                    conn.request('POST', '/v1/chat/completions', json.dumps(body),
                        {'Authorization': 'Bearer local-test-key', 'Content-Type': 'application/json',
                         'X-Dot-Session-ID': 'recover-http', 'Idempotency-Key': key})
                    response = conn.getresponse()
                    return response.status, json.loads(response.read())
                finally:
                    conn.close()
            try:
                self.assertEqual(request(payload)[0], 504)
                self.assertEqual(peer.posts, 1)
                state = dict(sessions.db.execute('SELECT * FROM dot_sessions').fetchone())
                pending = state['pending_meta']
                state['pending_meta'] = None
                sessions.save(state)
                self.assertEqual(request(payload, 'blocked-key')[0], 400)
                state['pending_meta'] = pending
                sessions.save(state)
                changed = dict(payload, messages=[{'role': 'user', 'content': 'different input'}])
                self.assertEqual(request(changed)[0], 409)
                peer.no_answer = False
                status, answer = request(payload)
                self.assertEqual(status, 200, answer)
                self.assertEqual(answer['choices'][0]['message']['content'], '42')
                self.assertEqual(peer.posts, 1)
                self.assertEqual(request(payload)[1], answer)
                self.assertEqual(request(payload, 'blocked-key')[1], answer)
                self.assertEqual(peer.posts, 1)
                row = sessions.db.execute('SELECT seq,status,pending_meta FROM dot_sessions').fetchone()
                self.assertEqual(tuple(row), (1, 'active', None))
            finally:
                server.shutdown();server.server_close();thread.join()


if __name__ == '__main__':
    unittest.main()
