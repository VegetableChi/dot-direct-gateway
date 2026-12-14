import concurrent.futures
import http.client
import json
import sqlite3
import socket
import subprocess
import sys
import tempfile
from pathlib import Path
import threading
import time
import unittest
from unittest.mock import Mock, patch

from gateway import GatewayError, make_server, parse_request, MAX_BODY, MAX_PROMPT
from journal import Journal, RESULT_TTL


class GatewayTest(unittest.TestCase):
    def setUp(self):
        self.backend = Mock()
        self.backend.ask.return_value = 'answer'
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.db_path = Path(self.temp.name) / 'state.sqlite3'
        self.start()
        self.addCleanup(self.close)

    def start(self):
        self.server = make_server(0, 'test-local-key-123', self.backend, self.db_path)
        self.thread = threading.Thread(target=self.server.serve_forever, args=(.01,))
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def request(self, text='hello', key=None, payload=None, headers=None, raw_response=False):
        data = payload if payload is not None else {'model': 'dot', 'messages': [{'role': 'user', 'content': text}]}
        raw = data if isinstance(data, bytes) else json.dumps(data).encode()
        fields = {'Authorization': 'Bearer test-local-key-123', 'Content-Type': 'application/json'}
        if key is not None:
            fields['Idempotency-Key'] = key
        fields.update(headers or {})
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        try:
            conn.request('POST', '/v1/chat/completions', raw, fields)
            response = conn.getresponse()
            self.last_headers = dict(response.getheaders())
            body = response.read()
            return response.status, body if raw_response else json.loads(body)
        finally:
            conn.close()

    def test_success_is_replayed_and_conflicting_text_rejected(self):
        first = self.request(key='same')
        self.assertEqual(first[0], 200)
        self.assertEqual(self.request(key='same'), first)
        self.assertEqual(self.request(text='different', key='same')[0], 409)
        self.backend.ask.assert_called_once_with('hello')

    def test_expected_and_unexpected_errors_are_cached(self):
        for error, code in [(GatewayError(504, 'dot_timeout', 'Timed out'), 'dot_timeout'),
                            (RuntimeError('credential-must-not-leak'), 'backend_failed')]:
            with self.subTest(code=code):
                self.backend.ask.side_effect = error
                first = self.request(key=code)
                self.assertEqual(first[1]['error']['code'], code)
                self.assertEqual(self.request(key=code), first)
                self.assertNotIn('credential-must-not-leak', json.dumps(first))
        self.assertEqual(self.backend.ask.call_count, 2)
        self.backend.ask.side_effect = None
        self.assertEqual(self.request()[0], 200)

    def test_cache_expiry_and_capacity(self):
        self.request(key='old')
        journal = self.server.journal
        with journal.db:
            journal.db.execute('UPDATE requests SET updated=?', (time.time() - RESULT_TTL - 1,))
        self.assertEqual(self.request(key='old')[0], 409)
        self.backend.ask.assert_called_once()
        with patch('journal.RESULT_LIMIT', 3):
            for key in ('a', 'b', 'c'):
                self.request(key=key)
            self.request(key='d')
            self.assertEqual(journal.db.execute('SELECT COUNT(*) FROM requests WHERE result IS NOT NULL').fetchone()[0], 3)
            self.assertEqual(self.request(key='a')[0], 409)
            self.assertEqual(self.request(key='d')[0], 200)
        self.assertEqual(self.backend.ask.call_count, 5)

    def test_replay_survives_restart(self):
        first = self.request(key='restart')
        self.close()
        self.start()
        self.assertEqual(self.request(key='restart'), first)
        self.backend.ask.assert_called_once()

    def test_diagnostics_are_authenticated_and_exclude_content_and_keys(self):
        self.request(text='PRIVATE-QUESTION', key='private-replay-key')
        self.request(text='PRIVATE-QUESTION', key='private-replay-key')
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        self.addCleanup(conn.close)
        conn.request('GET', '/v1/diagnostics')
        r = conn.getresponse()
        r.read()
        self.assertEqual(r.status, 401)
        conn.request('GET', '/v1/diagnostics', headers={'Authorization': 'Bearer test-local-key-123'})
        response = conn.getresponse()
        body = response.read()
        self.assertEqual(response.status, 200)
        recent = json.loads(body)['recent']
        self.assertEqual([(r['rounds'], r['replay']) for r in recent], [(0, True), (1, False)])
        self.assertEqual(recent[0]['request_id'], recent[1]['request_id'])
        for sensitive in (b'PRIVATE-QUESTION', b'answer', b'private-replay-key', b'test-local-key-123'):
            self.assertNotIn(sensitive, body)
        self.backend.ask.assert_called_once()

    def test_pruning_leaves_old_tombstones_untouched_and_other_scopes_intact(self):
        journal = self.server.journal
        with journal.db:
            journal.db.executemany('INSERT INTO requests VALUES (?,?,?,?,?,?,?)',
                [('default', 't', 't', 'old', 'completed', 0, None),
                 ('other', 'x', 'x', 'old', 'completed', 0, '{}')])
        before = journal.db.total_changes
        journal.reserve('new', 'digest')
        self.assertEqual(journal.db.total_changes - before, 1)
        self.assertEqual(journal.db.execute("SELECT result FROM requests WHERE scope='other'").fetchone()[0], '{}')

    def test_crash_between_reservation_and_result_does_not_resend(self):
        payload = {'model': 'dot', 'messages': [{'role': 'user', 'content': 'hello'}]}
        parsed = parse_request(payload)
        row, _ = self.server.journal.reserve('crashed', parsed.digest)
        self.server.journal.update(row['id'], 'sending')
        self.close()
        self.start()
        status, body = self.request(key='crashed')
        self.assertEqual(status, 409)
        self.assertEqual(body['error']['code'], 'request_not_replayed')
        self.assertEqual(self.server.journal.get(row['id'])['state'], 'unknown')
        self.backend.ask.assert_not_called()

    def test_journal_scope_is_exclusively_owned_and_released(self):
        with self.assertRaises(OSError):
            Journal(self.db_path)
        self.close()
        self.start()  # Closing releases the lock; no stale lock-file deletion needed.
        self.assertEqual(self.request()[0], 200)

    def test_different_scopes_do_not_replay_other_rooms(self):
        self.request(key='room-key')
        other = Journal(self.db_path, 'another-room')
        try:
            parsed = parse_request({'model': 'dot', 'messages': [{'role': 'user', 'content': 'hello'}]})
            _, fresh = other.reserve('room-key', parsed.digest)
            self.assertTrue(fresh)
        finally:
            other.close()

    def test_unknown_error_survives_restart(self):
        self.backend.ask.side_effect = RuntimeError('private data')
        first = self.request(key='unknown')
        request_id = self.last_headers['X-Gateway-Request-Id']
        self.assertEqual(self.server.journal.get(request_id)['state'], 'unknown')
        self.close()
        self.start()
        self.backend.ask.side_effect = None
        self.assertEqual(self.request(key='unknown'), first)
        self.backend.ask.assert_called_once()

    def test_journal_does_not_store_prompts_or_raw_keys(self):
        self.request(text='private-prompt-fixture', key='private-key-fixture')
        raw = self.db_path.read_bytes()
        self.assertNotIn(b'private-prompt-fixture', raw)
        self.assertNotIn(b'private-key-fixture', raw)

    def test_abrupt_process_exit_releases_lock_and_keeps_uncertain_record(self):
        path = Path(self.temp.name) / 'crashed.sqlite3'
        program = """
import os, sys
from journal import Journal
j = Journal(sys.argv[1])
row, fresh = j.reserve('crash-key', 'digest')
j.update(row['id'], 'sending')
print(row['id'], flush=True)
os._exit(0)  # Deliberately bypass finally blocks and SQLite close.
"""
        result = subprocess.run([sys.executable, '-c', program, str(path)],
                                cwd=Path(__file__).parent, capture_output=True, text=True, timeout=5, check=True)
        journal = Journal(path)
        try:
            self.assertEqual(journal.get(result.stdout.strip())['state'], 'unknown')
            row, fresh = journal.reserve('crash-key', 'digest')
            self.assertFalse(fresh)
            self.assertIsNone(row['result'])
        finally:
            journal.close()

    def test_disconnect_does_not_discard_completed_result(self):
        entered, release = threading.Event(), threading.Event()
        def ask(_):
            entered.set()
            if not release.wait(2):
                raise TimeoutError
            return 'saved answer'
        self.backend.ask.side_effect = ask
        payload = json.dumps({'model': 'dot', 'stream': True,
                              'messages': [{'role': 'user', 'content': 'hello'}]}).encode()
        sock = socket.create_connection(('127.0.0.1', self.server.server_port), timeout=3)
        try:
            headers = (f'POST /v1/chat/completions HTTP/1.1\r\nHost: 127.0.0.1:{self.server.server_port}\r\n'
                       f'Authorization: Bearer test-local-key-123\r\nContent-Type: application/json\r\n'
                       f'Idempotency-Key: disconnected\r\nContent-Length: {len(payload)}\r\n\r\n')
            sock.sendall(headers.encode() + payload)
            self.assertTrue(entered.wait(1))
        finally:
            sock.close()
            release.set()
        deadline = time.monotonic() + 2
        while True:
            status, body = self.request(key='disconnected')
            if status != 409 or time.monotonic() >= deadline:
                break
            time.sleep(.01)
        self.assertEqual(status, 200)
        self.assertEqual(body['choices'][0]['message']['content'], 'saved answer')
        self.backend.ask.assert_called_once()

    def test_storage_failures_do_not_trigger_send_or_resend(self):
        with patch.object(self.server.journal, 'reserve', side_effect=sqlite3.OperationalError('private database path')):
            status, body = self.request(key='reserve-failed')
            self.assertEqual(status, 503)
            self.assertNotIn('private database path', json.dumps(body))
        self.backend.ask.assert_not_called()
        with patch.object(self.server.journal, 'update', side_effect=sqlite3.OperationalError('disk full')):
            self.assertEqual(self.request(key='transition-failed')[0], 503)
        self.assertEqual(self.request(key='transition-failed')[0], 409)
        self.backend.ask.assert_not_called()

    def test_post_send_storage_failure_is_not_retried(self):
        update = self.server.journal.update
        def fail_completed(request_id, state, result=None):
            if state == 'completed':
                raise sqlite3.OperationalError('disk full')
            return update(request_id, state, result)
        with patch.object(self.server.journal, 'update', side_effect=fail_completed):
            self.assertEqual(self.request(key='sent')[0], 503)
        self.close()
        self.start()
        self.assertEqual(self.request(key='sent')[0], 409)
        self.backend.ask.assert_called_once()

    def test_multiturn_text_and_common_hints(self):
        payload = {'model': 'dot', 'temperature': 0.5, 'max_tokens': 100, 'top_p': 1,
                   'messages': [{'role': 'system', 'content': 'Be brief'},
                                {'role': 'user', 'content': 'remember x'},
                                {'role': 'assistant', 'content': 'OK'},
                                {'role': 'user', 'content': [{'type': 'text', 'text': 'what is x?'}]}]}
        self.assertEqual(self.request(payload=payload)[0], 200)
        text = self.backend.ask.call_args.args[0]
        self.assertIn('Be brief', text)
        self.assertIn('what is x?', text)
        self.assertIn('"role":"assistant"', text)

    def test_sse_replays_same_completion_without_another_send(self):
        first = self.request(key='sse')[1]
        payload = {'model': 'dot', 'stream': True, 'stream_options': {'include_usage': True},
                   'messages': [{'role': 'user', 'content': 'hello'}]}
        status, raw = self.request(key='sse', payload=payload, raw_response=True)
        self.assertEqual(status, 200)
        self.assertIn('text/event-stream', self.last_headers['Content-Type'])
        events = [x[6:] for x in raw.decode().split('\n\n') if x.startswith('data: ')]
        self.assertEqual(events[-1], '[DONE]')
        chunks = [json.loads(x) for x in events[:-1]]
        self.assertTrue(all(x['id'] == first['id'] and x['object'] == 'chat.completion.chunk' for x in chunks))
        self.assertEqual(chunks[0]['choices'][0]['delta']['role'], 'assistant')
        answer = ''.join(x['choices'][0]['delta'].get('content', '') for x in chunks if x['choices'])
        self.assertEqual(answer, 'answer')
        self.assertEqual(chunks[-2]['choices'][0]['finish_reason'], 'stop')
        self.assertEqual(chunks[-1]['choices'], [])
        self.assertIsNone(chunks[-1]['usage'])
        self.backend.ask.assert_called_once()

    def test_sse_preserves_unicode_and_newlines(self):
        answer = '中文\n\n🙂data: [DONE]' * 100
        self.backend.ask.return_value = answer
        payload = {'model': 'dot', 'stream': True, 'messages': [{'role': 'user', 'content': 'hello'}]}
        status, raw = self.request(payload=payload, raw_response=True)
        chunks = [json.loads(x[6:]) for x in raw.decode().split('\n\n') if x.startswith('data: {')]
        self.assertEqual(status, 200)
        self.assertEqual(''.join(x['choices'][0]['delta'].get('content', '') for x in chunks), answer)
        self.assertTrue(all('usage' not in x for x in chunks))

    def test_stream_errors_keep_http_error_status(self):
        self.backend.ask.side_effect = GatewayError(504, 'dot_timeout', 'No reply')
        payload = {'model': 'dot', 'stream': True, 'messages': [{'role': 'user', 'content': 'hello'}]}
        status, body = self.request(payload=payload)
        self.assertEqual(status, 504)
        self.assertIn('application/json', self.last_headers['Content-Type'])
        self.assertEqual(body['error']['code'], 'dot_timeout')

    def test_status_endpoint_is_authenticated_and_has_no_content(self):
        self.request(key='status')
        request_id = self.last_headers['X-Gateway-Request-Id']
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        try:
            conn.request('GET', '/v1/requests/' + request_id, headers={'Authorization': 'Bearer test-local-key-123'})
            response = conn.getresponse()
            body = json.loads(response.read())
            self.assertEqual(response.status, 200)
            self.assertEqual(body['state'], 'completed')
            self.assertNotIn('answer', json.dumps(body))
            conn.request('GET', '/v1/requests/' + request_id)
            response = conn.getresponse()
            self.assertEqual(response.status, 401)
            response.read()
        finally:
            conn.close()

    def test_parameter_changes_conflict_with_same_key(self):
        payload = {'model': 'dot', 'temperature': 0, 'messages': [{'role': 'user', 'content': 'hello'}]}
        self.assertEqual(self.request(key='params', payload=payload)[0], 200)
        payload['temperature'] = 1
        self.assertEqual(self.request(key='params', payload=payload)[0], 409)
        self.backend.ask.assert_called_once()

    def test_tool_and_image_requests_are_explicitly_rejected(self):
        base = {'model': 'dot', 'messages': [{'role': 'user', 'content': 'hello'}]}
        for extra in ({'tools': [{'type': 'function', 'function': {'name': 'invalid name'}}]},
                      {'response_format': {'type': 'json_object'}}, {'stop': ['END']}):
            self.assertEqual(self.request(payload=dict(base, **extra))[0], 400)
        base['messages'][0]['content'] = [{'type': 'image_url', 'image_url': {'url': 'test'}}]
        self.assertEqual(self.request(payload=base)[0], 400)
        self.backend.ask.assert_not_called()

    def test_busy_then_recovers(self):
        entered, release = threading.Event(), threading.Event()
        def ask(_):
            entered.set()
            if not release.wait(2):
                raise TimeoutError
            return 'done'
        self.backend.ask.side_effect = ask
        with concurrent.futures.ThreadPoolExecutor() as pool:
            active = pool.submit(self.request)
            try:
                self.assertTrue(entered.wait(1))
                status, body = self.request()
                self.assertEqual(status, 409)
                self.assertEqual(body['error']['code'], 'dot_busy')
            finally:
                release.set()
            self.assertEqual(active.result()[0], 200)
        self.assertEqual(self.request()[0], 200)

    def test_configured_queue_waits_for_unsent_request(self):
        entered, waiter, release = threading.Event(), threading.Event(), threading.Event()
        lock = self.server.job_lock
        class ObservedLock:
            def acquire(self, **kwargs):
                if lock.locked():
                    waiter.set()
                return lock.acquire(**kwargs)
            def release(self):
                lock.release()
        self.server.job_lock = ObservedLock()
        self.server.queue_wait = 1.5
        def ask(_):
            if not entered.is_set():
                entered.set()
                if not release.wait(2):
                    raise TimeoutError
            return 'queued answer'
        self.backend.ask.side_effect = ask
        with concurrent.futures.ThreadPoolExecutor() as pool:
            first = pool.submit(self.request, 'first')
            try:
                self.assertTrue(entered.wait(1))
                second = pool.submit(self.request, 'second')
                self.assertTrue(waiter.wait(1))
            finally:
                release.set()
            self.assertEqual(first.result()[0], 200)
            self.assertEqual(second.result()[0], 200)
        self.assertEqual(self.backend.ask.call_count, 2)

    def test_invalid_input_never_calls_backend(self):
        invalid = [b'{', b'\xff', b'\xff\xfe{\x00}\x00',
                   {'model': 'other', 'messages': []},
                   {'model': 'dot', 'messages': []},
                   {'model': 'dot', 'messages': [{'role': 'user', 'content': ' '}]},
                   {'model': 'dot', 'messages': [{'role': 'user', 'content': 'x' * (MAX_PROMPT + 1)}]},
                   {'model': 'dot', 'messages': [{'role': 'user', 'content': '\ud800'}]},
                   {'model': 'dot', 'stream': True, 'messages': []},
                   {'model': 'dot', 'n': True, 'messages': []}]
        for payload in invalid:
            with self.subTest(payload=str(payload)[:80]):
                self.assertGreaterEqual(self.request(payload=payload)[0], 400)
        self.assertEqual(self.request(key='bad key')[0], 400)
        # These headers fail before parsing. As in the duplicate-header tests,
        # avoid a Windows TCP reset from closing a socket with an unread body.
        self.assertEqual(self.request(payload=b'', headers={'Content-Type': 'text/plain'})[0], 415)
        self.assertEqual(self.request(payload=b'', headers={'Content-Length': str(MAX_BODY + 1)})[0], 413)
        self.backend.ask.assert_not_called()

    def test_duplicate_headers_are_rejected(self):
        for field, value in [('Host', f'127.0.0.1:{self.server.server_port}'),
                             ('Idempotency-Key', 'same'),
                             ('Authorization', 'Bearer test-local-key-123')]:
            with self.subTest(field=field):
                conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
                try:
                    raw = json.dumps({'model': 'dot', 'messages': [{'role': 'user', 'content': 'hello'}]}).encode()
                    if field in ('Host', 'Authorization'):
                        raw = b''  # These fail before body parsing; avoid an unread-body TCP reset.
                    conn.putrequest('POST', '/v1/chat/completions', skip_host=True)
                    conn.putheader('Host', f'127.0.0.1:{self.server.server_port}')
                    conn.putheader('Authorization', 'Bearer test-local-key-123')
                    conn.putheader('Content-Type', 'application/json')
                    conn.putheader('Content-Length', str(len(raw)))
                    if field == 'Idempotency-Key':
                        conn.putheader(field, value)
                    conn.putheader(field, value)
                    conn.endheaders(raw)
                    response = conn.getresponse()
                    self.assertIn(response.status, (400, 401))
                    response.read()
                finally:
                    conn.close()
        self.backend.ask.assert_not_called()


if __name__ == '__main__':
    unittest.main()
