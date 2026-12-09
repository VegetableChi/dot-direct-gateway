import http.client
import json
from pathlib import Path
import re
import tempfile
import threading
import unittest

from direct import Direct
from dot_sessions import DotSessions
from gateway import make_server
from test_direct import Fixture, token


class RecoveryHTTPTest(unittest.TestCase):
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
