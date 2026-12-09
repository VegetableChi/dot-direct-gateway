import concurrent.futures
from contextlib import nullcontext
import http.client
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest

from direct import RoomLane
from gateway import GatewayError
from dot_sessions import DotSessions
from gateway import make_server
from test_dot_sessions import Master
from test_direct import Fixture, backend


class ParallelMaster(Master):
    def __init__(self, parties=2):
        super().__init__()
        self.barrier = threading.Barrier(parties)
        self.calls = 0
        self.guard = threading.Lock()

    def session_request_lane(self, session):
        return nullcontext()

    def ask(self, prompt):
        with self.guard:
            self.calls += 1
        self.barrier.wait(timeout=3)
        # Each child returns its own exact input, exposing any cross routing.
        frame = json.loads(prompt.rsplit('\n', 1)[1])
        reply = json.loads(super().ask(prompt))
        reply['reply'] = frame['messages_delta'][-1]['content']
        return json.dumps(reply)


class SessionConcurrencyTests(unittest.TestCase):
    def serve(self, master, concurrency=2):
        store = DotSessions(':memory:')
        server = make_server(0, 'fixture-local-key', master, session_router=store,
                             session_concurrency=concurrency, queue_wait=2)
        thread = threading.Thread(target=server.serve_forever, args=(.01,))
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server

    def request(self, server, sid, text, key, extra_headers=None):
        conn = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=5)
        try:
            conn.request('POST', '/v1/chat/completions', json.dumps({
                'model': 'dot', 'messages': [{'role': 'user', 'content': text}]}), {
                'Authorization': 'Bearer fixture-local-key', 'Content-Type': 'application/json',
                'x-dot-session-id': sid, 'Idempotency-Key': key, **(extra_headers or {})})
            response = conn.getresponse()
            return response.status, json.loads(response.read())
        finally:
            conn.close()

    def test_five_native_pairs_overlap_without_crossed_responses_and_replay_is_exact(self):
        master = ParallelMaster(5)
        server = self.serve(master, 5)
        with concurrent.futures.ThreadPoolExecutor(5) as pool:
            futures = [pool.submit(self.request, server, 'session-'+str(i), 'private-'+str(i), 'turn-1') for i in range(5)]
            results = [f.result() for f in futures]
        for i, (status, data) in enumerate(results):
            self.assertEqual(status, 200, data)
            self.assertEqual(data['choices'][0]['message']['content'], 'private-'+str(i))
            self.assertEqual(self.request(server, 'session-'+str(i), 'private-'+str(i), 'turn-1'), (status, data))
        self.assertEqual(master.calls, 5)
        rows = server.session_router.db.execute('SELECT worker,reviewer,status FROM dot_sessions').fetchall()
        self.assertEqual(len({r['worker'] for r in rows}), 5)
        self.assertEqual(len({r['reviewer'] for r in rows}), 5)
        self.assertTrue(all(r['status'] == 'active' for r in rows))
        self.assertEqual(server.session_locks, {})

    def test_duplicate_session_turn_waits_then_replays_without_second_dispatch(self):
        master = ParallelMaster(1)
        entered, release = threading.Event(), threading.Event()
        original = master.ask
        def ask(prompt):
            entered.set()
            self.assertTrue(release.wait(3))
            return original(prompt)
        master.ask = ask
        server = self.serve(master)
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            first = pool.submit(self.request, server, 'same', 'one turn', 'same-key')
            self.assertTrue(entered.wait(2))
            second = pool.submit(self.request, server, 'same', 'one turn', 'same-key')
            release.set()
            self.assertEqual(first.result(), second.result())
        self.assertEqual(master.calls, 1)
        self.assertEqual(server.session_locks, {})

    def test_direct_session_lanes_overlap_and_nested_calls_keep_the_session_lane(self):
        b = backend(Fixture())
        barrier = threading.Barrier(2)
        with tempfile.TemporaryDirectory() as temp:
            b.room_lane_path = Path(temp)/'parent.lock'
            def turn(session):
                with b.session_request_lane(session), b.request_lane():
                    barrier.wait(3)
                    with self.assertRaises(GatewayError):
                        # The other thread may not enter this session's lane.
                        with concurrent.futures.ThreadPoolExecutor(1) as pool:
                            pool.submit(lambda: RoomLane(b.room_lane_path.with_name('parent-session-'+session+'.lock')).__enter__()).result()
                self.assertIsNone(getattr(b.reply_meta, 'session', None))
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                list(pool.map(turn, ['a'*64, 'b'*64]))

    def test_concurrency_requires_isolated_native_backend(self):
        with self.assertRaises(ValueError):
            make_server(0, 'fixture', ParallelMaster(), session_concurrency=2)

    def test_task_budget_reaches_native_backend_and_invalid_budgets_send_nothing(self):
        class BudgetMaster(ParallelMaster):
            def ask_tracked_until(self, text, track, deadline):
                self.remaining = deadline-time.monotonic()
                return self.ask(text)
        master=BudgetMaster(1)
        server=self.serve(master)
        status, data=self.request(server,'budget','test budget','1',{'X-Dot-Timeout':'180'})
        self.assertEqual(status,200,data)
        self.assertTrue(178 < master.remaining <= 180)
        for value in ['0','301','wrong']:
            self.assertEqual(self.request(server,'invalid','do not send',value,{'X-Dot-Timeout':value})[0],400)
        self.assertEqual(master.calls,1)

    def test_direct_correlates_overlapping_native_replies_in_reverse_order(self):
        fixture = Fixture()
        posts, guard, barrier = [], threading.Lock(), threading.Barrier(2)
        def transport(method, path, headers, body, timeout):
            if method == 'POST':
                value = json.loads(body)
                nonce = value['request_id']
                answer = 'alpha' if 'task-alpha' in value['content']['text'] else 'beta'
                with guard:
                    posts.append((nonce, answer))
                barrier.wait(3)
                return 200, json.dumps({'id':'sent-'+nonce, 'account_user_id':'owner-test', 'request_id':nonce}).encode()
            if '/messages?limit=' in path:
                with guard:
                    items = [{'id':'reply-'+n,'role':'assistant','account_user_id':'dot-test',
                              'reply_to':{'message_id':'sent-'+n},'content':{'text':'DOTGW-'+n+'\n'+a}}
                             for n,a in reversed(posts)]
                return 200, json.dumps({'items':items}).encode()
            return fixture(method,path,headers,body,timeout)
        b = backend(transport, timeout=5)
        with tempfile.TemporaryDirectory() as temp:
            b.room_lane_path=Path(temp)/'room.lock'
            def ask(item):
                session, prompt=item
                with b.session_request_lane(session):
                    return b.ask(prompt)
            with concurrent.futures.ThreadPoolExecutor(2) as pool:
                self.assertEqual(list(pool.map(ask,[('a'*64,'task-alpha'),('b'*64,'task-beta')])),['alpha','beta'])
        self.assertEqual(len(posts),2)


if __name__ == '__main__':
    unittest.main()
