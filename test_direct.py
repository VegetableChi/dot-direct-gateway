import base64
import concurrent.futures
import http.client
import json
import os
import re
import ssl
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from direct import (AUTH_CLAIMS, Direct, LocalAuth, OfficialTransport, RoomLane, MAX_JSON,
                    MAX_HISTORY_JSON, history_pages, response_limit, rejection_diagnostics)
from gateway import GatewayError, make_server


def token():
    # This is a synthetic, invalid-for-production JWT. It is only a test fixture.
    body = {"exp": 4000000000, AUTH_CLAIMS: {"chatgpt_account_id": "account-test",
                                            "chatgpt_user_id": "owner-test"}}
    return "header." + base64.urlsafe_b64encode(json.dumps(body).encode()).decode().rstrip("=") + ".fixture"


class Fixture:
    def __init__(self):
        self.trace = []
        self.posts = 0
        self.redirect = False
        self.bad_receipt = False
        self.bad_owner = False
        self.needs_owner = False
        self.no_answer = False

    def route(self, method, path, raw):
        self.trace.append((method, path))
        if self.redirect:
            return 302, {}
        room = "/messaging/rooms/room-test"
        if path == "/tbo/primary":
            return 200, {"selection": {"available": True, "aeon_id": "aeon-test", "thread_id":"thread-test",
                                       "messaging_room_id": "room-test"},
                         "profile": {"status": "active", "id": "aeon-test", "messaging_room_id": "room-test"}}
        if path == room:
            return 200, {"id": "room-test", "type": "DM", "app_source": "chatgpt:messaging", "aeon_id":"aeon-test",
                         "members":[{"account_user_id":"other-user" if self.bad_owner else "owner-test"},
                                    {"account_user_id":"dot-test","aeon_id":"aeon-test"}]}
        if path == room + "/messages" and method == "POST":
            self.posts += 1
            data = json.loads(raw)
            assert data["request_id"] == data["idempotency_token"]
            assert re.fullmatch(r"[0-9a-f]{32}", data["request_id"])
            assert "17+25" in data["content"]["text"]
            self.nonce = "DOTGW-" + data["request_id"]
            self.sent_text = data['content']['text']
            return 200, {"id":"msg-new", "account_user_id":"owner-test",
                         "request_id": "wrong" if self.bad_receipt else data["request_id"]}
        if path == room + "/messages?limit=32" and method == "GET":
            row = lambda i, sender, body, p=None: {"id":i,"role":"assistant","account_user_id":sender,
                  "content":{"text":body},"reply_to":{"message_id":p} if p else None}
            items = [row("stale","dot-test","DOTGW-old\nunrelated"),
                     row("notice","dot-test","Unsolicited"),
                     row("spoof","owner-test",self.nonce+"\nwrong-sender"),
                     row("wrong-parent","dot-test",self.nonce+"\nwrong-parent","msg-else")]
            if self.posts:
                receipt = row('msg-new', 'owner-test', self.sent_text)
                receipt['request_id'] = self.nonce.removeprefix('DOTGW-')
                items.append(receipt)
            if self.needs_owner:
                approval = row("approve","dot-test",self.nonce+"\nyes?","msg-new")
                approval["content"]["elicitation"] = {"pending":True}
                items.append(approval)
            elif not self.no_answer:
                items.append(row("answer","dot-test",self.nonce+"\n42","msg-new"))
            return 200, {"items":items}
        return 404, {}

    def __call__(self, method, path, headers, body, timeout):
        assert headers["Authorization"] == "Bearer " + token()
        assert headers["ChatGPT-Account-Id"] == "account-test"
        status, payload = self.route(method, path, body)
        return status, json.dumps(payload).encode()


def backend(f, room="room-test", timeout=.2):
    return Direct(lambda _: token(), f, room, timeout=timeout, poll=.01)


class DirectTest(unittest.TestCase):
    def test_https_reuse_is_limited_to_one_turn_and_fresh_post(self):
        transport = OfficialTransport()
        with patch('http.client.HTTPSConnection') as factory:
            from unittest.mock import MagicMock
            connections = [MagicMock() for _ in range(3)]
            factory.side_effect = connections
            for conn in connections:
                response = conn.getresponse.return_value
                response.status, response.will_close = 200, False
                response.read.return_value = b'{}'
                response.isclosed.return_value = True
            with transport.turn():
                transport('GET', '/first', {}, None, 8)
                transport('GET', '/second', {}, None, 4)
                connections[0].sock.settimeout.assert_called_with(4)
                transport('POST', '/send', {}, b'{}', 7)
                transport('GET', '/poll', {}, None, 3)
                self.assertEqual(factory.call_count, 2)
            with transport.turn():
                transport('GET', '/another', {}, None, 5)
            self.assertEqual([c.request.call_count for c in connections], [2, 2, 1])
            for conn in connections:
                conn.close.assert_called_once()

    def test_broken_connection_is_discarded_without_automatic_post_retry(self):
        transport = OfficialTransport()
        with patch('http.client.HTTPSConnection') as factory, transport.turn():
            conn = factory.return_value
            conn.request.side_effect = ConnectionResetError
            with self.assertRaises(ConnectionResetError):
                transport('POST', '/send', {}, b'{}', 4)
            conn.request.assert_called_once()
            conn.close.assert_called_once()
            self.assertEqual(transport.local.pool, [])

    def test_lost_post_ack_is_recovered_by_reading_without_resending(self):
        f = Fixture()
        def transport(method, path, headers, body, timeout):
            result = f(method, path, headers, body, timeout)
            if method == 'POST':
                raise ConnectionResetError('ack lost after upstream accepted request')
            return result
        self.assertEqual(backend(transport).ask('17+25'), '42')
        self.assertEqual(f.posts, 1)

    def test_history_backfill_across_busy_room_and_lost_receipt(self):
        for lost in (True, False):
            with self.subTest(lost=lost):
                peer, reads = Fixture(), []
                def transport(method, path, headers, body, timeout):
                    base = path.split('&')[0]
                    status, data = peer.route(method, base, body)
                    if method == 'POST' and lost:
                        raise ConnectionResetError()
                    if base.endswith('messages?limit=32'):
                        reads.append(path)
                        items = data['items']
                        if path == base:
                            # The correct answer is either on the older page or
                            # ahead of the missing receipt, behind a wrong parent.
                            data['items'] = [{'id': 'new-'+str(i)} for i in range(30)] + [
                                items[3], items[-1] if lost else {'id': 'recent'}]
                        else:
                            self.assertEqual(path, base + '&before=new-0')
                            data['items'] = items[:-1] if lost else items
                    return status, json.dumps(data).encode()
                self.assertEqual(backend(transport).ask('17+25'), '42')
                self.assertEqual((peer.posts, len(reads)), (1, 2))

    def test_history_paging_is_bounded_and_validates_cursors(self):
        path = '/messaging/rooms/test/messages'
        base = path + '?limit=32&before='
        self.assertEqual(response_limit('GET', base+'m_1'), MAX_HISTORY_JSON)
        self.assertEqual(response_limit('GET', base+'m&other=1'), MAX_JSON)
        self.assertEqual(response_limit('POST', base+'m_1'), MAX_JSON)
        for cursor, previous, pages in [('bad&id', None, 1), ('repeat', None, 2),
                                        ('recent', 'recent', 1), (None, None, 4)]:
            reads = []
            def call(url):
                reads.append(url)
                return {'items': [{'id': cursor or str(len(reads))}]*32}
            self.assertEqual(len(list(history_pages(call, path, previous))), pages)
            self.assertEqual(len(reads), pages)

    def test_missing_post_receipt_does_not_accept_unbound_reply_or_resend(self):
        f = Fixture();attempts = []
        def transport(method, path, headers, body, timeout):
            if method == 'POST':
                attempts.append(path)
                f.nonce = 'DOTGW-' + json.loads(body)['request_id']
                raise ConnectionResetError('not accepted')
            return f(method, path, headers, body, timeout)
        with self.assertRaises(GatewayError):
            backend(transport, timeout=.04).ask('17+25')
        self.assertEqual(len(attempts), 1)
        self.assertEqual(f.posts, 0)

    def test_restart_resumes_original_nonce_and_bridge_without_a_second_post(self):
        f = Fixture();f.no_answer = True
        frame = {'protocol': 'DOT_SESSION_V4', 'session': 'test-session', 'generation': 'test-gen',
                 'sequence': 1, 'input_digest': 'same-input',
                 'request_instructions': 'Return {"bridge_id":"' + 'a'*32 + '"}',
                 'messages_delta': [{'role': 'user', 'content': '17+25'}]}
        with tempfile.TemporaryDirectory() as temp:
            db = Path(temp) / 'outbound.sqlite3'
            first = backend(f, timeout=.04);first.outbound_path = db
            with self.assertRaises(GatewayError):
                first.ask('protocol\n' + json.dumps(frame))
            f.no_answer = False
            frame.update(resume_only=True, request_instructions='Return {"bridge_id":"' + 'b'*32 + '"}')
            second = backend(f);second.outbound_path = db
            self.assertEqual(second.ask('protocol\n' + json.dumps(frame)), '42')
            self.assertEqual(second.last_response_bridge(), 'a'*32)
            self.assertEqual(f.posts, 1)
            self.assertEqual(second.ask('protocol\n' + json.dumps(frame)), '42')
            self.assertEqual(f.posts, 1)
            frame['input_digest'] = 'different-input'
            with self.assertRaises(GatewayError) as error:
                second.ask('protocol\n' + json.dumps(frame))
            self.assertEqual(error.exception.code, 'outbound_conflict')
            self.assertNotIn(b'17+25', db.read_bytes())
    def test_parent_lane_is_reentrant_but_blocks_other_process_before_send(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'room.lock'
            with RoomLane(path):
                with RoomLane(path):
                    pass
                code = "from direct import RoomLane; import sys; from gateway import GatewayError\ntry:\n with RoomLane(sys.argv[1]): pass\nexcept GatewayError as e:\n print(e.code);sys.exit(9)"
                result = __import__('subprocess').run([sys.executable, '-c', code, str(path)],
                            capture_output=True, text=True, cwd=Path(__file__).parent)
                self.assertEqual(result.returncode, 9)
                self.assertIn('dot_room_busy', result.stdout)
            with RoomLane(path):
                pass

    def test_parent_lane_blocks_other_thread_without_posting(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / 'room.lock'
            f = Fixture();b = backend(f);b.room_lane_path = path
            with RoomLane(path), concurrent.futures.ThreadPoolExecutor() as pool:
                future = pool.submit(b.ask, '17+25')
                with self.assertRaises(GatewayError) as error:
                    future.result(timeout=2)
                self.assertEqual(error.exception.code, 'dot_room_busy')
                self.assertEqual(f.posts, 0)
    def test_send_state_boundaries(self):
        f = Fixture()
        states = []
        def track(state):
            states.append(state)
            self.assertEqual(f.posts, 0 if state == 'sending' else 1)
        self.assertEqual(backend(f).ask_tracked('17+25', track), '42')
        self.assertEqual(states, ['sending', 'sent_waiting'])

    def test_transient_reply_read_failure_does_not_resend_the_task(self):
        f = Fixture()
        failures = []
        def transport(method, path, headers, body, timeout):
            if method == 'GET' and path.endswith('/messages?limit=32') and not failures:
                failures.append(path)
                raise ConnectionResetError('simulated read reset')
            return f(method, path, headers, body, timeout)
        self.assertEqual(backend(transport).ask('17+25'), '42')
        self.assertEqual(f.posts, 1)
        self.assertEqual(len(failures), 1)

    def test_cannot_persist_sending_state_prevents_send(self):
        f = Fixture()
        def track(_):
            raise OSError('state storage failed')
        with self.assertRaises(OSError):
            backend(f).ask_tracked('17+25', track)
        self.assertEqual(f.posts, 0)

    def test_verification_failure_never_enters_sending_state(self):
        f = Fixture()
        states = []
        with self.assertRaises(GatewayError):
            backend(f, 'wrong-room').ask_tracked('17+25', states.append)
        self.assertEqual(states, [])

    def test_correlated_reply(self):
        f = Fixture()
        self.assertEqual(backend(f).ask("17+25"), "42")
        self.assertEqual(f.posts, 1)

    def test_inspection_does_not_send_messages(self):
        f = Fixture()
        self.assertEqual(backend(f, None).inspect_room(), "room-test")
        self.assertEqual(f.trace, [("GET", "/tbo/primary"), ("GET", "/messaging/rooms/room-test")])

    def test_reject_other_room_and_owner(self):
        f = Fixture()
        with self.assertRaisesRegex(GatewayError, "pinned room"):
            backend(f, "room-other").ask("17+25")
        f.bad_owner = True
        with self.assertRaisesRegex(GatewayError, "participants"):
            backend(f).ask("17+25")
        self.assertEqual(f.posts, 0)

    def test_redirect_is_not_followed(self):
        f = Fixture()
        f.redirect = True
        with self.assertRaisesRegex(GatewayError, "Redirect blocked"):
            backend(f).ask("17+25")
        self.assertEqual(f.trace, [("GET", "/tbo/primary")])

    def test_unknown_send_receipt_not_retried(self):
        f = Fixture()
        f.bad_receipt = True
        with self.assertRaisesRegex(GatewayError, "Send receipt"):
            backend(f).ask("17+25")
        self.assertEqual(f.posts, 1)

    def test_confirmation_is_never_submitted(self):
        f = Fixture()
        f.needs_owner = True
        with self.assertRaisesRegex(GatewayError, "open the official"):
            backend(f).ask("17+25")
        self.assertEqual(f.posts, 1)
        self.assertFalse(any("elicitation" in p for _, p in f.trace))

    def test_timeout_does_not_reissue_send(self):
        f = Fixture()
        f.no_answer = True
        with self.assertRaises(GatewayError) as err:
            backend(f, timeout=.05).ask("17+25")
        self.assertEqual(err.exception.status, 504)
        self.assertEqual(f.posts, 1)

    def test_real_https_constructor_is_pinned_ignores_proxy_and_key_log(self):
        with tempfile.TemporaryDirectory() as d:
            keylog = Path(d) / "keylog"
            with patch.dict(os.environ, {"HTTPS_PROXY":"http://127.0.0.1:9", "SSLKEYLOGFILE":str(keylog)}):
                hi = OfficialTransport()
                with patch("http.client.HTTPSConnection") as connection:
                    response = connection.return_value.getresponse.return_value
                    response.status = 307
                    response.read.return_value = b""
                    self.assertEqual(hi("GET", "/tbo/primary", {}, None, 5)[0], 307)
                    connection.assert_called_once_with("chatgpt.com", 443, timeout=5, context=hi.tls)
                    connection.return_value.request.assert_called_once()
                self.assertTrue(hi.tls.check_hostname)
                self.assertEqual(hi.tls.verify_mode, ssl.CERT_REQUIRED)
                self.assertIsNone(hi.tls.keylog_filename)
                self.assertFalse(keylog.exists())

    def test_large_history_is_accepted_without_relaxing_other_endpoints(self):
        large = json.dumps({'items': [{'content': {'text': 'x' * MAX_JSON}}]}).encode()
        backend = Direct(lambda _: token(), lambda *args: (200, large), 'room-test')
        path = '/messaging/rooms/room-test/messages?limit=32'
        result = backend.request(token(), 'account-test', time.monotonic() + 5, path)
        self.assertEqual(len(result['items'][0]['content']['text']), MAX_JSON)
        with self.assertRaises(GatewayError):
            backend.request(token(), 'account-test', time.monotonic() + 5, '/tbo/primary')
        transport = OfficialTransport()
        with patch('http.client.HTTPSConnection') as connection:
            response = connection.return_value.getresponse.return_value
            response.status, response.read.return_value = 200, b'{}'
            transport('GET', path, {}, None, 5)
            response.read.assert_called_once_with(MAX_HISTORY_JSON + 1)

    def test_rejection_metadata_omits_input_and_preserves_400(self):
        raw = json.dumps({'detail': [{'type': 'string_too_long', 'input': 'PRIVATE_PROMPT',
                                     'ctx': {'max_length': 100000, 'secret': 'PRIVATE_KEY'}}]}).encode()
        diagnostic = rejection_diagnostics(raw, {'content': {'text': 'PRIVATE_PROMPT'}})
        self.assertNotIn('PRIVATE', json.dumps(diagnostic))
        self.assertIn('100000', json.dumps(diagnostic))
        backend = Direct(lambda _: token(), lambda *args: (400, raw), 'room-test')
        with self.assertRaises(GatewayError) as error:
            backend.request(token(), 'account-test', time.monotonic() + 5, '/messages', {'content': {'text': 'test'}})
        self.assertEqual(error.exception.status, 400)

    def test_app_server_jsonrpc_and_auth_environment(self):
        program = """
import json, sys, os
assert 'DOT_GATEWAY_KEY' not in os.environ and 'HTTPS_PROXY' not in os.environ
for line in sys.stdin:
    m=json.loads(line)
    if m['method']=='initialize':
        print(json.dumps({'id':m['id'],'result':{}}), flush=True)
    if m['method']=='getAuthStatus':
        assert m['params']=={'includeToken':True,'refreshToken':False}
        print(json.dumps({'id':m['id'],'result':{'authMethod':'chatgpt','authToken':sys.argv[1]}}), flush=True)
"""
        with tempfile.TemporaryDirectory() as d:
            script = Path(d) / "fake_app.py"
            script.write_text(program, encoding="utf-8")
            with patch.dict(os.environ, {"DOT_GATEWAY_KEY":"secret-local-fixture", "HTTPS_PROXY":"ignore"}):
                self.assertEqual(LocalAuth((sys.executable, str(script), token()), d)(time.monotonic()+4), token())

    def test_gateway_to_fixture_over_real_loopback_http(self):
        f = Fixture()

        class FakeOpenAI(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def run_request(self):
                if self.headers.get("Authorization") != "Bearer " + token():
                    self.send_error(401)
                    return
                status, value = f.route(self.command, self.path, self.rfile.read(int(self.headers.get("Content-Length","0"))))
                raw = json.dumps(value).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            do_GET = do_POST = run_request

        def serve(server):
            threading.Thread(target=server.serve_forever, args=(.02,), daemon=True).start()

        with ThreadingHTTPServer(("127.0.0.1", 0), FakeOpenAI) as upstream:
            serve(upstream)

            def loopback(method, path, headers, body, timeout):
                conn = http.client.HTTPConnection("127.0.0.1", upstream.server_port, timeout=timeout)
                try:
                    conn.request(method, path, body, headers)
                    res=conn.getresponse()
                    return res.status, res.read()
                finally:
                    conn.close()

            key="fixture-local-key-123"
            with make_server(0, key, Direct(lambda _:token(), loopback, "room-test", timeout=3)) as gateway:
                serve(gateway)
                try:
                    conn = http.client.HTTPConnection("127.0.0.1", gateway.server_port, timeout=4)
                    try:
                        params = {"model":"dot", "messages":[{"role":"user","content":"17+25"}]}
                        def request(headers):
                            # Authentication rejects before parsing. Avoid an
                            # unread-body TCP reset in the Windows test client.
                            authorized = headers.get('Authorization') == 'Bearer ' + key
                            local_host = headers.get('Host') != 'external.example'
                            conn.request("POST", "/v1/chat/completions", json.dumps(params) if authorized and local_host else b'', headers)
                            result=conn.getresponse()
                            return result.status, json.loads(result.read())
                        self.assertEqual(request({"Host":"external.example","Authorization":"Bearer "+key,
                                                  "Content-Type":"application/json"})[0], 400)
                        self.assertEqual(request({"Content-Type":"application/json"})[0], 401)
                        self.assertEqual(f.trace, [])
                        status, answer=request({"Authorization":"Bearer "+key,"Content-Type":"application/json"})
                        self.assertEqual(status, 200)
                        self.assertEqual(answer["choices"][0]["message"]["content"],"42")
                        self.assertEqual(f.posts, 1)
                    finally:
                        conn.close()
                finally:
                    gateway.shutdown()
            upstream.shutdown()


if __name__ == "__main__":
    unittest.main()
