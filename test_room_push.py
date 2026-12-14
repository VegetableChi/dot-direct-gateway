"""Room notification tests with synthetic credentials and local transports only."""
from contextlib import nullcontext
import json
import queue
import ssl
import threading
import time
import unittest
from unittest.mock import patch

from gateway import GatewayError
from room_push import HOST, TOPIC, PollWake, RoomPush, socket_connector
from test_direct import Fixture, backend

try:
    from websockets.sync.client import connect
    from websockets.sync.server import serve
except ImportError:
    connect = None


IDENTITY = ('room-test', 'account-test', 'owner-test', 'dot-test')
ACK = {'id': 2, 'reply': {'type': 'subscribe', 'topic_id': TOPIC}}


def signal(kind='message-add', room='room-test', **fields):
    return {'topic_id': TOPIC, 'type': 'message', 'payload': {
        'type': 'calpico-' + kind, 'payload': dict(room_id=room, **fields)}}


def addition(sender='dot-test', room='room-test'):
    return signal(room=room, message={'id': 'answer', 'account_user_id': sender,
                                     'content': {'text': 'never deliver this push body'}})


class FakeSocket:
    def __init__(self):
        self.frames = queue.Queue()
        self.commands = []

    def send(self, raw):
        self.commands.append(json.loads(raw))

    def recv(self, timeout):
        try:
            value = self.frames.get(timeout=min(timeout, .05))
        except queue.Empty:
            raise TimeoutError from None
        if isinstance(value, Exception):
            raise value
        return json.dumps(value)


class RoomFixture(Fixture):
    def __init__(self):
        super().__init__()
        self.first_read = threading.Event()
        self.reads = 0
        self.discovery = 0

    def route(self, method, path, raw):
        if path == '/celsius/ws/user':
            assert method == 'GET' and raw is None
            self.discovery += 1
            return 200, {'websocket_url': 'wss://ws.chatgpt.com/?secret=fixture'}
        if path.endswith('/messages?limit=32'):
            self.reads += 1
            self.no_answer = self.reads == 1
            self.first_read.set()
        return super().route(method, path, raw)


class RoomPushTests(unittest.TestCase):
    def setUp(self):
        self.ws = FakeSocket()
        self.push = RoomPush(lambda _: nullcontext(self.ws))
        self.addCleanup(self.push.close)

    def test_only_correlated_room_messages_wake_each_waiter_and_no_body_leaks(self):
        with (self.push.watch(IDENTITY, lambda: 'fixture', marker='DOTGW-a', sent='sent-a') as first,
              self.push.watch(IDENTITY, lambda: 'fixture', marker='DOTGW-b', sent='sent-b') as second,
              self.push.watch(('another', *IDENTITY[1:]), lambda: 'other') as other):
            self.assertIsNone(other)
            typing = signal('is-responding-heartbeat', source={'account_user_id': 'dot-test'})
            self.ws.frames.put([addition(), ACK, addition('owner-test'), addition(room='other'),
                                dict(addition(), topic_id='elsewhere'), signal('room-read'), typing])
            limit = time.monotonic() + 1
            while not self.push.snapshot()['responding'] and time.monotonic() < limit:
                time.sleep(.005)
            self.assertTrue(self.push.snapshot()['responding'])
            self.assertFalse(first.event.is_set())
            event = signal(message={'id': 'answer', 'content': {'text': 'DOTGW-a\r\npush body'}})
            conflict = signal(message={'id': 'wrong', 'content': {'text': 'DOTGW-a\nwrong'},
                                       'reply_to': {'message_id': 'sent-b'}})
            self.ws.frames.put([signal(message={'id': 'unknown'}), conflict, event, event])
            first.wait(1)
            self.assertEqual(first.wakeups, 1)
            self.assertFalse(second.event.is_set())
            self.assertFalse(self.push.snapshot()['responding'])
            self.ws.frames.put([signal('message-update', message_id='answer')])
            self.assertTrue(first.event.wait(1))
            self.assertFalse(second.event.is_set())
            first.event.clear()
            self.ws.frames.put([signal(message={'id': 'other', 'reply_to': {'message_id': 'sent-b'}})])
            second.wait(1)
            self.assertEqual(second.wakeups, 1)
            self.assertFalse(first.event.is_set())
            self.assertEqual(len(self.ws.commands), 1)
            self.assertEqual(self.ws.commands[0][1]['command']['topic_id'], TOPIC)
        stats = self.push.snapshot()
        self.assertEqual((stats['waiting'], stats['wakeups'], stats['notifications']), (0, 2, 5))
        self.assertEqual((stats['targeted'], stats['unrouted']), (3, 2))
        self.assertNotIn('dot-test', json.dumps(stats))
        self.assertNotIn('push body', json.dumps(stats))

    def test_early_wake_preserves_fallback_deadline_with_one_fast_recheck(self):
        w = PollWake()
        w.event.set()
        with patch('room_push.time') as clock:
            clock.monotonic.side_effect = [10., 11.95, 12., 12.1]
            w.wait(2)
            w.wait(2)
            self.assertAlmostEqual(clock.sleep.call_args.args[0], .05)
            w.event.set()
            w.wait(2)
            w.wait(2)
            clock.sleep.assert_called_with(.2)
            self.assertEqual(w.wakeups, 2)

    def test_sample_only_correlated_lengths_even_for_updates_without_offsets(self):
        with self.push.watch(IDENTITY, lambda: 'fixture') as wake:
            seen = {}
            for i, text in enumerate(('abc', 'abcdef', 'xy', 'xyz')):
                self.push._signal(signal('message-update', message_id='private-id',
                                         content={'text': text, 'done': i == 3}), seen)
            self.push._signal(signal('message-update', message_id='other', delta='sensitive'), seen)
            self.assertEqual(self.push.snapshot()['observations']['matched'], 0)
            self.push.matched(wake, 'private-id', 3)
            snapshot = self.push.snapshot()
            self.assertEqual(snapshot['notifications'], 2)
            obs = snapshot['observations']
            self.assertEqual((obs['matched'], obs['with_update'], obs['grew'], obs['shrank']), (1, 1, 1, 1))
            self.assertEqual((obs['delta_field'], obs['completion_flag']), (0, 1))
            self.assertEqual(obs['latest']['growths'], 2)
            self.assertEqual(obs['latest']['first_chars'], 3)
            self.assertEqual(obs['latest']['last_chars'], 3)
            for private in ('private-id', 'abcdef', 'sensitive'):
                self.assertNotIn(private, json.dumps(snapshot))
        self.assertEqual(self.push.pending_samples, {})

    def test_sample_does_not_infer_delta_or_completion_from_a_message_update(self):
        with self.push.watch(IDENTITY, lambda: 'fixture') as wake:
            self.push._signal(signal('message-update', message_id='item'), {})
            self.push.matched(wake, 'item', 100)
            self.push.matched(wake, 'missing', 200)
            obs = self.push.snapshot()['observations']
            self.assertEqual((obs['matched'], obs['with_push'], obs['with_text']), (2, 1, 0))
            self.assertEqual((obs['delta_field'], obs['completion_flag'], obs['grew']), (0, 0, 0))
            self.assertIsNone(obs['latest'])

    def test_hypothetical_separate_delta_is_observed_without_waking(self):
        with self.push.watch(IDENTITY, lambda: 'fixture') as wake:
            self.push._signal(signal('message-experimental', message_id='item', text_delta='private'), {})
            self.assertFalse(wake.event.is_set())
            self.push.matched(wake, 'item', 100)
            self.assertEqual(self.push.snapshot()['observations']['delta_field'], 1)
            self.assertNotIn('private', json.dumps(self.push.snapshot()))

    def test_discovery_denial_is_local_and_does_not_log_credentials_or_resend(self):
        fixture = RoomFixture()
        original = fixture.route
        def route(method, path, raw):
            if path == '/celsius/ws/user':
                fixture.discovery += 1
                return 403, {'detail': 'secret'}
            return original(method, path, raw)
        fixture.route = route
        client = backend(fixture, timeout=1)
        client.room_push = self.push
        client.poll = .08
        self.assertEqual(client.ask('17+25'), '42')
        self.assertEqual((fixture.posts, fixture.discovery, fixture.reads), (1, 1, 2))
        stats = self.push.snapshot()
        self.assertEqual(stats['last_error'], 'discovery')
        self.assertNotIn('secret', json.dumps(stats))

    def test_no_subscription_for_inspection_or_failed_verification(self):
        fixture = RoomFixture()
        client = backend(fixture)
        client.room_push = self.push
        self.assertEqual(client.inspect_room(), IDENTITY[0])
        fixture.bad_owner = True
        with self.assertRaises(GatewayError):
            client.ask('17+25')
        self.assertEqual((fixture.discovery, fixture.posts), (0, 0))

    def test_failed_socket_does_not_block_history_or_trigger_another_send(self):
        self.ws.frames.put([ACK])
        self.ws.frames.put(ConnectionError('wss://private.secret'))
        fixture = RoomFixture()
        client = backend(fixture, timeout=1)
        client.room_push = self.push
        client.poll = .08
        self.assertEqual(client.ask('17+25'), '42')
        self.assertEqual((fixture.posts, fixture.reads), (1, 2))
        stats = self.push.snapshot()
        self.assertEqual(stats['last_error'], 'disconnected')
        self.assertNotIn('private', json.dumps(stats))

    def test_mismatched_subscription_never_wakes(self):
        with self.push.watch(IDENTITY, lambda: 'fixture') as wake:
            self.ws.frames.put([{'id': 2, 'reply': {'topic_id': 'other'}}, addition()])
            self.assertFalse(wake.event.wait(.1))
            self.assertEqual(self.push.snapshot()['last_error'], 'subscription')

    def test_reconnect_rechecks_history_without_resending(self):
        self.ws.frames.put([ACK])
        self.ws.frames.put(ConnectionError('disconnect'))
        self.ws.frames.put([ACK])
        fixture = RoomFixture()
        client = backend(fixture, timeout=1)
        client.room_push = self.push
        client.poll = 2
        with patch('room_push.RETRY_SECONDS', .05):
            self.assertEqual(client.ask('17+25'), '42')
        self.assertEqual((fixture.posts, fixture.reads, fixture.discovery), (1, 2, 2))
        stats = self.push.snapshot()
        self.assertEqual((stats['subscriptions'], stats['failures'], stats['wakeups']), (2, 1, 1))
        self.assertIsNone(stats['last_error'])

    def test_stalled_discovery_does_not_block_send_or_reply(self):
        release = threading.Event()
        fixture = Fixture()
        original = fixture.route
        def route(method, path, raw):
            if path == '/celsius/ws/user':
                release.wait(2)
                return 200, {'websocket_url': 'fixture'}
            return original(method, path, raw)
        fixture.route = route
        client = backend(fixture, timeout=.5)
        client.room_push = self.push
        try:
            self.assertEqual(client.ask('17+25'), '42')
        finally:
            release.set()
        self.assertEqual(fixture.posts, 1)
        self.assertEqual(self.push.snapshot()['waiting'], 0)

    def test_missing_optional_dependency_is_polling_only(self):
        missing = RoomPush(None)
        fixture = RoomFixture()
        client = backend(fixture, timeout=1)
        client.room_push = missing
        self.assertEqual(client.ask('17+25'), '42')
        self.assertEqual((fixture.posts, fixture.discovery), (1, 0))
        self.assertEqual(missing.snapshot()['mode'], 'unavailable')

    @unittest.skipUnless(connect, 'optional websockets dependency')
    def test_signed_origin_tls_and_no_proxy_or_extra_credentials(self):
        with patch('room_push.socket.create_connection') as dial, patch('websockets.sync.client.connect') as client:
            connector = socket_connector()
            for url in ('ws://ws.chatgpt.com/', 'wss://ws.chatgpt.com.evil/', 'wss://user@ws.chatgpt.com/',
                        'wss://127.0.0.1/', 'wss://ws.chatgpt.com:444/', 'wss://ws.chatgpt.com/x\nheader'):
                with self.assertRaises(ValueError), connector(url):
                    self.fail()
            dial.assert_not_called()
            with connector('wss://ws.chatgpt.com/path?private=1'):
                pass
            self.assertEqual(dial.call_args.args[0], (HOST, 443))
            options = client.call_args.kwargs
            self.assertIsNone(options['proxy'])
            self.assertTrue(options['ssl'].check_hostname)
            self.assertEqual(options['ssl'].verify_mode, ssl.CERT_REQUIRED)
            self.assertEqual(options['server_hostname'], HOST)
            self.assertNotIn('additional_headers', options)
            self.assertIs(options['sock'], dial.return_value.__enter__.return_value)

    @unittest.skipUnless(connect, 'optional websockets dependency')
    def test_loopback_websocket_wakes_real_direct_poll_without_trusting_body(self):
        fixture = RoomFixture()
        commands = []
        def handle(ws):
            commands.extend(json.loads(ws.recv(timeout=2)))
            ws.send(json.dumps([ACK]))
            if fixture.first_read.wait(2):
                ws.send(json.dumps([addition()]))
            ws.wait_closed(timeout=3)
        with serve(handle, '127.0.0.1', 0) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            address = 'ws://127.0.0.1:' + str(server.socket.getsockname()[1])
            self.push.connector = lambda _: connect(address, proxy=None, legacy=False, close_timeout=.5)
            client = backend(fixture, timeout=2)
            client.room_push = self.push
            client.poll = 5  # A missed notification would reach the deadline.
            try:
                self.assertEqual(client.ask('17+25'), '42')
                self.assertEqual((fixture.posts, fixture.reads, fixture.discovery), (1, 2, 1))
                self.assertEqual(self.push.snapshot()['wakeups'], 1)
                self.assertEqual(self.push.snapshot()['observations']['with_text'], 1)
                self.assertEqual([c['command']['type'] for c in commands], ['connect', 'subscribe'])
            finally:
                self.push.close()
                server.shutdown()
                thread.join(2)
        self.assertIsNone(self.push.thread)
