"""Optional Dot room notifications. Only authenticated history can supply a reply."""
from contextlib import contextmanager
import json
import logging
import socket
import ssl
import threading
import time
from urllib.parse import urlsplit


TOPIC = 'calpico-chatgpt-messaging'
HOST = 'ws.chatgpt.com'
RETRY_SECONDS = 5


def socket_connector():
    """Load only in live mode. The signed URL must never reach logs or a proxy."""
    from websockets.sync.client import connect
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_default_certs()
    quiet = logging.Logger('dot.room', level=logging.CRITICAL + 1)

    @contextmanager
    def open_socket(url):
        parsed = urlsplit(url)
        if (parsed.scheme != 'wss' or parsed.netloc not in (HOST, HOST + ':443')
                or parsed.fragment or not url.isascii() or any(ord(c) <= 32 for c in url)):
            raise ValueError('Unexpected room socket origin')
        # A preconnected socket pins the destination and prevents websockets
        # from following handshake redirects. No HTTP authorization headers.
        with socket.create_connection((HOST, 443), timeout=5) as raw:
            with connect(url, sock=raw, ssl=tls, server_hostname=HOST, proxy=None,
                         open_timeout=5, close_timeout=1, ping_interval=20, ping_timeout=10,
                         compression=None, max_size=4 << 20, max_queue=4, logger=quiet,
                         legacy=False) as ws:
                yield ws

    return open_socket


class PollWake:
    """One latch per request. A read in one lane cannot consume another lane's hint."""
    def __init__(self, marker=None, sent=None):
        self.marker = marker
        self.sent = sent
        self.reply_ids = {}
        self.event = threading.Event()
        self.original_due = None
        self.wakeups = 0

    def wait(self, seconds):
        now = time.monotonic()
        if self.original_due is not None:
            # The notification can beat history visibility. One quick recheck
            # after a miss, without postponing the original fallback read.
            seconds = max(0, min(seconds, .2, self.original_due - now))
            self.original_due = None
            self.event.clear()
            time.sleep(seconds)
        elif self.event.wait(seconds):
            self.event.clear()
            self.original_due = now + seconds
            self.wakeups += 1


class RoomPush:
    """A single background socket shared only by active requests for one identity."""
    def __init__(self, connector):
        self.connector = connector
        self.lock = threading.Condition()
        self.waiters = {}
        self.identity = None
        self.thread = None
        self.closed = False
        self.subscribed = False
        self.typing_until = 0
        self.stats = dict(subscriptions=0, notifications=0, targeted=0, unrouted=0,
                          wakeups=0, failures=0, last_error=None)
        self.pending_samples = {}
        self.observations = dict(matched=0, with_push=0, with_update=0, with_text=0,
                                 grew=0, shrank=0, delta_field=0, completion_flag=0, latest=None)

    def snapshot(self):
        with self.lock:
            return dict(self.stats, mode='websocket' if self.connector else 'unavailable',
                        subscribed=self.subscribed, waiting=len(self.waiters),
                        observations=dict(self.observations),
                        responding=self.subscribed and self.typing_until > time.monotonic(),
                        wakeups=self.stats['wakeups'] + sum(w.wakeups for w in self.waiters))

    def _observe(self, marker, kind, data):
        """Collect lengths only. A larger snapshot may be an edit, never proof of streaming."""
        message = data.get('message')
        if not isinstance(message, dict):
            message = {}
        if message.get('account_user_id') not in (None, self.identity[3]):
            return
        parts = [message, data]
        parts.extend(c for c in (message.get('content'), data.get('content')) if isinstance(c, dict))
        text = next((p['text'] for p in parts if isinstance(p.get('text'), str)), None)
        delta = any(isinstance(p.get(k), str) and p[k] for p in parts for k in ('text_delta', 'delta'))
        done = any(p.get('status') == 'completed' or any(p.get(k) is True for k in
                   ('is_final', 'completed', 'done', 'finished')) for p in parts)
        with self.lock:
            if not self.waiters:
                return
            sample = self.pending_samples.setdefault(marker, dict(
                updates=0, first_chars=None, last_chars=None, growths=0, shrinks=0,
                delta_field=False, completion_flag=False))
            if len(self.pending_samples) > 64:
                self.pending_samples.pop(next(iter(self.pending_samples)))
            sample['updates'] += int(kind == 'calpico-message-update')
            sample['delta_field'] |= delta
            sample['completion_flag'] |= done
            if text is not None:
                previous = sample['last_chars']
                if previous is None:
                    sample['first_chars'] = len(text)
                elif previous < len(text):
                    sample['growths'] += 1
                elif previous > len(text):
                    sample['shrinks'] += 1
                sample['last_chars'] = len(text)

    def matched(self, wake, message_id, chars):
        """Publish only after Direct checked the reply's sender, parent and nonce."""
        with self.lock:
            if wake not in self.waiters:
                return
            stats = self.observations
            stats['matched'] += 1
            sample = self.pending_samples.pop(message_id, None)
            stats['latest'] = None if sample is None else dict(sample, history_chars=chars)
            if sample is not None:
                stats['with_push'] += 1
                stats['with_update'] += int(sample['updates'] > 0)
                stats['with_text'] += int(sample['first_chars'] is not None)
                stats['grew'] += int(sample['growths'] > 0)
                stats['shrank'] += int(sample['shrinks'] > 0)
                stats['delta_field'] += int(sample['delta_field'])
                stats['completion_flag'] += int(sample['completion_flag'])

    @contextmanager
    def watch(self, identity, discover, *, marker=None, sent=None):
        wake = None
        with self.lock:
            if self.connector and not self.closed and self.identity in (None, identity):
                self.identity = identity
                wake = PollWake(marker, sent)
                self.waiters[wake] = discover
                if self.thread is None:
                    self.thread = threading.Thread(target=self._run, name='dot-room-push', daemon=True)
                    try:
                        self.thread.start()
                    except RuntimeError:
                        self.waiters.pop(wake)
                        self.identity = self.thread = wake = None
                        self.stats['last_error'] = 'thread_unavailable'
        try:
            yield wake
        finally:
            if wake:
                with self.lock:
                    self.waiters.pop(wake)
                    self.stats['wakeups'] += wake.wakeups
                    if not self.waiters:
                        self.pending_samples.clear()
                    self.lock.notify_all()

    def close(self):
        with self.lock:
            self.closed = True
            self.lock.notify_all()
            thread = self.thread
        if thread:
            thread.join(timeout=2)

    def _active(self):
        with self.lock:
            return bool(self.waiters) and not self.closed

    def _notify(self):
        with self.lock:
            for wake in self.waiters:
                wake.event.set()

    def _route(self, message_id, data):
        """Route hints only. A missing or ambiguous hint leaves polling intact."""
        message = data.get('message')
        if not isinstance(message, dict):
            message = data
        if message.get('account_user_id') not in (None, self.identity[3]):
            return None
        content = message.get('content')
        text = content.get('text') if isinstance(content, dict) else None
        tag = text.partition('\n')[0].rstrip('\r') if isinstance(text, str) and text.startswith('DOTGW-') else None
        reply = message.get('reply_to')
        parent = reply.get('message_id') if isinstance(reply, dict) else None
        known = [w for w in self.waiters if message_id in w.reply_ids]
        candidates = known or list(self.waiters)
        if tag is not None:
            candidates = [w for w in candidates if w.marker == tag]
        if parent is not None:
            candidates = [w for w in candidates if w.sent == parent or (tag and w.sent is None)]
        if len(candidates) != 1:
            return None
        wake = candidates[0]
        if tag or parent:
            wake.reply_ids[message_id] = None
            if len(wake.reply_ids) > 64:
                wake.reply_ids.pop(next(iter(wake.reply_ids)))
        return wake

    def _run(self):
        backoff = RETRY_SECONDS
        reconnecting = False
        while True:
            with self.lock:
                if not self._active():
                    self.thread = self.identity = None
                    return
                discover = next(reversed(self.waiters.values()))
            stage = 'discovery'
            retry = True
            try:
                url = discover()
                if not self._active():
                    continue
                stage = 'connection'
                with self.connector(url) as ws:
                    stage = 'subscription'
                    self._listen(ws, reconnecting)
            except Exception as exc:
                # Never forward remote exception text, which may contain the signed URL.
                with self.lock:
                    self.stats['failures'] += 1
                    self.stats['last_error'] = 'disconnected' if self.subscribed else stage
                    if stage == 'discovery' and getattr(exc, 'code', None) in (
                            'dot_access_denied', 'dot_rate_limited', 'redirect_blocked', 'dot_request_rejected'):
                        retry = False
            finally:
                with self.lock:
                    if self.subscribed:
                        backoff = RETRY_SECONDS
                        reconnecting = True
                    self.subscribed = False
                    self.typing_until = 0
            with self.lock:
                if self._active():
                    self.lock.wait_for(lambda: not self._active(), timeout=backoff if retry else None)
                    backoff = min(30, backoff * 2)

    def _listen(self, ws, reconnecting):
        ws.send(json.dumps([
            {'id': 1, 'command': {'type': 'connect', 'presence': {'type': 'presence', 'state': 'background'}}},
            {'id': 2, 'command': {'type': 'subscribe', 'topic_id': TOPIC}},
        ]))
        deadline = time.monotonic() + 8
        seen = {}
        while self._active():
            if not self.subscribed and time.monotonic() >= deadline:
                raise TimeoutError
            try:
                raw = ws.recv(timeout=.5)
            except TimeoutError:
                continue
            if not isinstance(raw, str):
                continue
            frames = json.loads(raw)
            if not isinstance(frames, list):
                continue
            for frame in frames:
                if not isinstance(frame, dict):
                    continue
                if frame.get('id') == 2:
                    reply = frame.get('reply')
                    if not isinstance(reply, dict) or reply.get('topic_id') != TOPIC or reply.get('type', 'subscribe') != 'subscribe':
                        raise ValueError('Subscription unavailable')
                    with self.lock:
                        if not self.subscribed:
                            self.stats['subscriptions'] += 1
                            self.stats['last_error'] = None
                            self.subscribed = True
                            if reconnecting:
                                self._notify()  # Fill any disconnect gap via authenticated history.
                elif self.subscribed and frame.get('topic_id') == TOPIC and frame.get('type', 'message') == 'message':
                    self._signal(frame, seen)

    def _signal(self, frame, seen):
        room, _, _, dot = self.identity
        signal = frame.get('payload')
        data = signal.get('payload') if isinstance(signal, dict) else None
        if not isinstance(data, dict) or data.get('room_id') != room:
            return
        kind = signal.get('type')
        if kind == 'calpico-is-responding-heartbeat':
            source = data.get('source')
            if isinstance(source, dict) and source.get('account_user_id') == dot:
                with self.lock:
                    self.typing_until = 0 if data.get('typing') is False else time.monotonic() + 10
            return
        if kind == 'calpico-message-add':
            message = data.get('message')
            if not isinstance(message, dict) or message.get('account_user_id') not in (None, dot):
                return
            marker = message.get('id')
        elif kind in ('calpico-message-update', 'calpico-message-task-associated'):
            marker = data.get('message_id')
        elif isinstance(kind, str) and kind.startswith('calpico-message-'):
            # A separate event could carry a delta. Observe the same narrow
            # fields, but never allow an unknown event to trigger a read.
            marker = data.get('message_id')
            if isinstance(marker, str) and 1 <= len(marker) <= 240:
                self._observe(marker, kind, data)
            return
        else:
            return
        if not isinstance(marker, str) or not 1 <= len(marker) <= 240:
            return
        offset = frame.get('offset')
        key = (kind, marker, offset if isinstance(offset, str) and len(offset) <= 256 else None)
        # Updates without offsets can carry different snapshots despite sharing
        # one wake-up key. Sampling never changes how many reads we schedule.
        if kind != 'calpico-message-task-associated' and (key not in seen or key[-1] is None):
            self._observe(marker, kind, data)
        if key in seen:
            return
        seen[key] = True
        if len(seen) > 256:
            seen.pop(next(iter(seen)))
        with self.lock:
            if kind == 'calpico-message-add':
                self.typing_until = 0
            self.stats['notifications'] += 1
            wake = self._route(marker, data)
            if wake is None:
                self.stats['unrouted'] += 1
            else:
                self.stats['targeted'] += 1
                wake.event.set()
