"""Narrow text adapter for an owner-approved, existing primary Dot."""
import argparse
import base64
from contextlib import ExitStack, nullcontext, contextmanager
import http.client
import hashlib
import json
import math
import os
from pathlib import Path
from queue import Empty, Full, Queue
import re
import secrets
import sqlite3
import ssl
import subprocess
import sys
import threading
import time
from datetime import datetime

from gateway import GatewayError, Mock, make_server
from outbound import Outbound, envelope
from media import ImageCache

HOST = "chatgpt.com"
PREFIX = "/backend-api"
MAX_JSON = 1024 * 1024
MAX_HISTORY_JSON = 32 * 1024 * 1024
MAX_HISTORY_PAGES = 4
MAX_IMAGE_JSON = 24 * 1024 * 1024
AUTH_CLAIMS = "https://api.openai.com/auth"
ID = re.compile(r"[A-Za-z0-9_~-]{1,240}", re.ASCII)


def response_limit(method, path):
    if method == 'GET' and path.startswith('/estuary/public_content/enc/'):
        return MAX_IMAGE_JSON
    # History includes client system prompts and tool definitions. A few full
    # coding-client turns can exceed the small auth/profile JSON limit. Keep
    # that smaller limit for every other endpoint, with a bounded history cap.
    if method == 'GET' and re.fullmatch(r'/messaging/rooms/[A-Za-z0-9_~-]{1,240}/messages\?limit=32'
                                        r'(?:&before=[A-Za-z0-9_~-]{1,240})?', path):
        return MAX_HISTORY_JSON
    return MAX_JSON


def rejection_diagnostics(raw, payload):
    """Only structural validation metadata, never rejected input or credentials."""
    info = {'text_chars': len(obj(obj(payload).get('content')).get('text', ''))}
    try:
        decoded = json.loads(raw)
    except (ValueError, UnicodeError):
        return info
    info['response_shape'] = type(decoded).__name__
    rows = []
    def walk(value):
        if isinstance(value, dict):
            row = {}
            for key in ('type', 'code'):
                label = value.get(key)
                if isinstance(label, str) and re.fullmatch(r'[A-Za-z0-9_.-]{1,64}', label):
                    row[key] = label
            ctx = value.get('ctx')
            if isinstance(ctx, dict):
                limits = {k: v for k, v in ctx.items() if k in ('max_length', 'min_length', 'limit_value') and type(v) is int}
                if limits:
                    row['limits'] = limits
            if row:
                rows.append(row)
            for key in ('detail', 'error', 'errors'):
                if key in value:
                    walk(value[key])
        elif isinstance(value, list):
            for item in value[:16]:
                walk(item)
        elif isinstance(value, str):
            # Classify fixed validation wording without logging its content.
            if re.search(r'(length|characters|too long)', value, re.I):
                rows.append({'length_error': True, 'numbers': [int(n) for n in re.findall(r'\b\d{2,8}\b', value)[:4]]})
    walk(decoded)
    info['validation'] = rows[:16]
    return info


def fail(code, message, status=502):
    raise GatewayError(status, code, message) from None


def valid_id(value):
    return isinstance(value, str) and ID.fullmatch(value) is not None


def obj(value):
    return value if isinstance(value, dict) else {}


def history_pages(call, path, previous):
    """Read older windows up to a recent overlap. Each window is oldest first."""
    base = path + '?limit=32'
    url, cursors = base, set()
    for _ in range(MAX_HISTORY_PAGES):
        rows = call(url).get('items')
        if not isinstance(rows, list):
            fail('dot_protocol_mismatch', 'Upstream did not return a message list.')
        yield rows
        if len(rows) < 32 or (previous and any(obj(row).get('id') == previous for row in rows)):
            return
        cursor = obj(rows[0]).get('id')
        if not valid_id(cursor) or cursor in cursors:
            return
        cursors.add(cursor)
        url = base + '&before=' + cursor


def token_identity(value):
    # These are routing hints, not locally authenticated claims. The upstream
    # endpoint verifies the credential and the room is checked separately.
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9._-]{5,20000}", value):
        fail("invalid_login", "ChatGPT login was not available.")
    try:
        parts = value.split(".")
        if len(parts) != 3 or not all(parts):
            raise ValueError
        data = base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4))
        body = json.loads(data)
        claims = body[AUTH_CLAIMS]
        exp = body["exp"]
        if type(exp) not in (int, float) or not math.isfinite(exp) or exp <= time.time() + 5:
            raise ValueError
        account = claims["chatgpt_account_id"]
        users = frozenset(x for x in (claims.get("chatgpt_user_id"), claims.get("chatgpt_account_user_id")) if valid_id(x))
        if not valid_id(account) or not users:
            raise ValueError
        return account, users
    except (TypeError, KeyError, ValueError, OverflowError, AttributeError, RecursionError):
        fail("invalid_login", "ChatGPT login is expired or does not match the expected format.")


class LocalAuth:
    """Read a short-lived login through the user's separately approved local app-server."""

    def __init__(self, command, home):
        self.command = tuple(command)
        self.home = home

    def __call__(self, deadline):
        # Reuse only an explicit profile and do not inherit proxies, keys, or dev flags.
        keep = {"PATH", "HOME", "USER", "LOGNAME", "LANG", "LC_ALL", "TMPDIR", "TMP", "TEMP",
                "SYSTEMROOT", "WINDIR", "USERPROFILE", "APPDATA", "LOCALAPPDATA"}
        env = {k: v for k, v in os.environ.items() if k.upper() in keep}
        env["CODEX_HOME"] = str(self.home)
        try:
            p = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.DEVNULL, env=env, cwd=self.home)
        except OSError:
            fail("local_auth_unavailable", "Could not start the local Codex app-server.")
        inbox = Queue(maxsize=1)
        stopped = threading.Event()

        def pump():
            while not stopped.is_set():
                line = p.stdout.readline(MAX_JSON + 1)
                while not stopped.is_set():
                    try:
                        inbox.put(line, timeout=0.1)
                        break
                    except Full:
                        continue
                if not line or len(line) > MAX_JSON:
                    return

        reader = threading.Thread(target=pump, daemon=True)
        reader.start()

        def emit(method, params=None, seq=None):
            message = {"method": method}
            if params is not None:
                message["params"] = params
            if seq is not None:
                message["id"] = seq
            p.stdin.write(json.dumps(message).encode("utf-8") + b"\n")
            p.stdin.flush()

        def result(seq):
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    fail("local_auth_timeout", "Local authorization did not respond in time.", 504)
                try:
                    line = inbox.get(timeout=remaining)
                except Empty:
                    fail("local_auth_timeout", "Local authorization did not respond in time.", 504)
                if not line or len(line) > MAX_JSON:
                    fail("local_auth_unavailable", "Local authorization did not return a valid response.")
                try:
                    msg = obj(json.loads(line))
                except (ValueError, RecursionError):
                    continue
                if type(msg.get("id")) is not int or msg["id"] != seq:
                    continue
                if "error" in msg or not isinstance(msg.get("result"), dict):
                    fail("local_auth_unavailable", "The local app-server did not support this authorization request.")
                return msg["result"]

        try:
            emit("initialize", {"clientInfo": {"name": "dot_direct_local", "version": "0.2.0"}}, 1)
            result(1)
            emit("initialized")
            emit("getAuthStatus", {"includeToken": True, "refreshToken": False}, 2)
            data = result(2)
            if data.get("authMethod") != "chatgpt":
                fail("chatgpt_login_required", "The isolated Codex profile must use ChatGPT sign-in, not an API key.")
            token = data.get("authToken")
            token_identity(token)
            return token
        except OSError:
            fail("local_auth_unavailable", "The local app-server stopped during authorization.")
        finally:
            stopped.set()
            if p.poll() is None:
                p.kill()
            p.wait()
            reader.join(timeout=1)
            p.stdin.close()
            p.stdout.close()


class OfficialTransport:
    """Production destination is a constant, not a user-supplied URL."""

    def __init__(self):
        self.tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.tls.load_default_certs()
        self.local = threading.local()

    @contextmanager
    def turn(self):
        """Only pool connections within one authenticated upstream operation."""
        previous = getattr(self.local, 'pool', None)
        self.local.pool = pool = []
        try:
            yield
        finally:
            self.local.pool = previous
            if pool:
                pool.pop().close()

    def __call__(self, method, path, headers, body, timeout):
        # http.client uses no HTTP(S)_PROXY, never follows redirects, and
        # verifies the configured hostname with the OS trust roots.
        pool = getattr(self.local, 'pool', None)
        # Never put a business POST on an idle connection or retry it on a
        # socket failure. Its verified receipt is the only recovery mechanism.
        if pool and method != 'GET':
            pool.pop().close()
        conn = pool.pop() if pool else http.client.HTTPSConnection(HOST, 443, timeout=timeout, context=self.tls)
        try:
            conn.timeout = timeout
            if conn.sock is not None:
                conn.sock.settimeout(timeout)
            conn.request(method, PREFIX + path, body=body, headers=headers)
            response = conn.getresponse()
            limit = response_limit(method, path)
            raw = response.read(limit + 1)
            if (pool is not None and len(raw) <= limit and 200 <= response.status < 300
                    and not response.will_close and response.isclosed() and conn.sock is not None):
                pool.append(conn)
                conn = None
            return response.status, raw
        finally:
            if conn is not None:
                conn.close()


class RoomLane:
    """One live parent-Dot request across services, probes and processes."""
    held = threading.local()
    def __init__(self, path):
        self.path, self.file = Path(path), None

    def __enter__(self):
        self.key = os.path.normcase(str(self.path.resolve()))
        held = getattr(self.held, 'paths', None)
        if held is None:
            held = self.held.paths = {}
        if self.key in held:
            held[self.key] += 1
            return self
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.file = self.path.open('a+b')
        try:
            if os.name == 'nt':
                import msvcrt
                self.file.seek(0, 2)
                if not self.file.tell():
                    self.file.write(b'0'); self.file.flush()
                self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.file.close(); self.file = None
            fail('dot_room_busy', 'Another request is using the primary Dot. This request was not sent.', 409)
        held[self.key] = 1
        return self

    def __exit__(self, *args):
        held = self.held.paths
        held[self.key] -= 1
        if not held[self.key]:
            del held[self.key]
        if self.file is not None:
            self.file.close(); self.file = None


class Direct:
    def __init__(self, auth, transport, expected_room, timeout=75, poll=2, *, room_push=None):
        self.auth, self.transport = auth, transport
        self.room_push = room_push
        self.expected_room, self.timeout, self.poll = expected_room, timeout, poll
        self.room_lane_path = (Path(auth.home).parent / ('primary-request-' +
                               hashlib.sha256((expected_room or 'primary').encode()).hexdigest()[:20] + '.lock')
                               if isinstance(auth, LocalAuth) else None)
        self.outbound_path = Path(auth.home).parent / 'outbound-receipts.sqlite3' if isinstance(auth, LocalAuth) else None
        self.reply_meta = threading.local()
        self.native_dispatcher = None

    def ask_native_async(self, text, track, deadline, refs=None):
        if self.native_dispatcher is None:
            raise GatewayError(501, 'native_async_disabled', 'Native asynchronous dispatch is not enabled.')
        reply, bridge = self.native_dispatcher.submit(text, track, deadline, refs)
        self.reply_meta.bridge = bridge
        return reply

    def close_native_dispatcher(self):
        if self.native_dispatcher is not None:
            self.native_dispatcher.close()
            self.native_dispatcher = None

    def close_room_push(self):
        if self.room_push is not None:
            self.room_push.close()

    def room_push_status(self):
        return self.room_push.snapshot() if self.room_push is not None else {'mode': 'polling'}

    def native_dispatch_status(self):
        return self.native_dispatcher.snapshot() if self.native_dispatcher is not None else {'mode':'synchronous'}

    def read_native_context(self,key,token):
        if self.native_dispatcher is None:raise GatewayError(404,'native_context_missing','Exact-context delivery is disabled.')
        return self.native_dispatcher.read_context(key,token)

    def ask_parent_vision(self, text, track, deadline, refs):
        def inspect():
            previous=getattr(self.reply_meta,'session',None)
            self.reply_meta.session=None
            try:
                return self.ask_media_tracked_until(text,track,deadline,refs)
            finally:
                self.reply_meta.session=previous
        return self.native_dispatcher.parent_call(inspect,deadline) if self.native_dispatcher is not None else inspect()

    def request(self, token, account, deadline, path, payload=None):
        timeout = min(12, deadline - time.monotonic())
        if timeout <= 0:
            fail("dot_timeout", "Timed out. Do not resend automatically.", 504)
        headers = {"Authorization": "Bearer " + token, "ChatGPT-Account-Id": account,
                   "X-OpenAI-Expected-Account-Id": account, "Accept": "application/json"}
        body = None
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        try:
            status, raw = self.transport("POST" if body is not None else "GET", path, headers, body, timeout)
        except (OSError, http.client.HTTPException):
            fail("dot_connection_failed", "Connection failed. If a request was sent, check the Dot chat before retrying.")
        if 300 <= status < 400:
            fail("redirect_blocked", "Redirect blocked; no credentials were forwarded.")
        if status in (401, 403):
            fail("dot_access_denied", "Upstream rejected authorization. No alternate route or retry was attempted.")
        if status == 429:
            fail("dot_rate_limited", "Upstream rate limit; no retry was attempted.")
        if status == 400:
            diagnostic = rejection_diagnostics(raw, payload)
            diagnostic['phase'] = 'send' if payload is not None else 'read'
            print('Upstream rejection: ' + json.dumps(diagnostic), file=sys.stderr, flush=True)
            # Preserve a deterministic rejection as 400. Returning 502 caused
            # Claude's own SDK to retry a request that the upstream rejected.
            fail('dot_request_rejected', 'Dot rejected this request (HTTP 400). Check gateway validation diagnostics; do not retry unchanged.', 400)
        if not 200 <= status < 300:
            fail("dot_http_error", f"Upstream HTTP {status}. Check the Dot chat before retrying.")
        try:
            if len(raw) > response_limit('POST' if body is not None else 'GET', path):
                raise ValueError
            out = json.loads(raw)
            if not isinstance(out, dict):
                raise ValueError
            return out
        except (ValueError, RecursionError):
            fail("dot_protocol_mismatch", "Upstream returned an unexpected message format.")

    def verify(self, call, users):
        data = call("/tbo/primary")
        selection = obj(data.get("selection"))
        room_id, agent, thread = (selection.get(k) for k in ("messaging_room_id", "aeon_id", "thread_id"))
        if selection.get("available") is not True or not all(map(valid_id, (room_id, agent, thread))):
            fail("dot_unavailable", "A usable primary Dot could not be verified.")
        if self.expected_room is not None and self.expected_room != room_id:
            fail("dot_room_mismatch", "The selected Dot room does not match the pinned room.")
        profile = data.get("profile")
        if profile is None:
            profile = call("/tbo/by-thread/" + thread)
        profile = obj(profile)
        if (profile.get("status") != "active" or profile.get("id") != agent
                or profile.get("messaging_room_id") != room_id
                or profile.get("active_root_thread_id") not in (None, "", thread)
                or profile.get("is_paused") or profile.get("is_admin_paused")):
            fail("dot_profile_mismatch", "The Dot profile is paused or does not match the selected room.")
        path = "/messaging/rooms/" + room_id
        room = call(path)
        members = room.get("members")
        if (room.get("type") != "DM" or room.get("app_source") != "chatgpt:messaging"
                or room.get("aeon_id") != agent or room.get("id") != room_id
                or not isinstance(members, list) or len(members) != 2):
            fail("dot_room_mismatch", "A two-member Dot DM could not be verified.")
        dots = [obj(m).get("account_user_id") for m in members if obj(m).get("aeon_id") == agent]
        owners = [obj(m).get("account_user_id") for m in members if obj(m).get("aeon_id") in (None, "")]
        if (len(dots) != 1 or len(owners) != 1 or not valid_id(dots[0])
                or not valid_id(owners[0]) or owners[0] not in users or owners[0] == dots[0]):
            fail("dot_owner_mismatch", "Room participants did not match the signed-in owner and verified Dot.")
        return path + "/messages", owners[0], dots[0]

    def inspect_room(self):
        deadline = time.monotonic() + self.timeout
        token = self.auth(min(deadline, time.monotonic() + 15))
        account, users = token_identity(token)
        path, _, _ = self.verify(lambda resource: self.request(token, account, deadline, resource), users)
        return path.split("/")[-2]

    def ask(self, text):
        return self.ask_tracked(text, lambda _: None)

    def ask_tracked(self, text, on_state):
        return self.ask_tracked_until(text, on_state, time.monotonic() + self.timeout)

    def ask_tracked_until(self, text, on_state, deadline):
        deadline = min(deadline, time.monotonic() + self.timeout)
        with self.request_lane():
            return self._ask_in_lane(text, on_state, deadline)

    def prepare_images(self, images, deadline):
        token = self.auth(min(deadline, time.monotonic() + 15))
        account, users = token_identity(token)
        path, _, _ = self.verify(lambda resource: self.request(token, account, deadline, resource), users)
        room = path.split('/')[-2]
        cache = ImageCache(Path(self.auth.home).parent / 'native-images.sqlite3' if isinstance(self.auth, LocalAuth) else ':memory:')
        refs = {}
        try:
            for sha, image in images.items():
                ref = cache.get(account, room, sha)
                if ref is None:
                    boundary = 'dotgw' + secrets.token_hex(16)
                    body = (('--' + boundary + '\r\nContent-Disposition: form-data; name="file"; filename="' + image.name +
                             '"\r\nContent-Type: ' + image.mime + '\r\n\r\n').encode() + image.data +
                            ('\r\n--' + boundary + '--\r\n').encode())
                    headers = {'Authorization': 'Bearer ' + token, 'ChatGPT-Account-Id': account,
                               'X-OpenAI-Expected-Account-Id': account, 'Accept': 'application/json',
                               'Content-Type': 'multipart/form-data; boundary=' + boundary}
                    remaining = min(30, deadline - time.monotonic())
                    if remaining <= 0:
                        fail('image_upload_timeout', 'Image upload deadline expired; no client turn was sent.', 504)
                    try:
                        status, raw = self.transport('POST', path.rsplit('/', 1)[0] + '/files', headers, body, remaining)
                    except (OSError, http.client.HTTPException):
                        fail('image_upload_failed', 'Image upload failed; no client turn was sent.')
                    if not 200 <= status < 300:
                        fail('image_upload_failed', f'Image upload rejected (HTTP {status}); no client turn was sent.', 400 if status == 400 else 502)
                    try:
                        result = json.loads(raw) if len(raw) <= MAX_JSON else {}
                        file_id = result.get('id')
                        if not valid_id(file_id):
                            raise ValueError
                    except (ValueError, AttributeError):
                        fail('image_upload_invalid', 'Image upload returned no valid native file ID.')
                    ref = dict(sha256=sha, file_id=file_id, room_id=room, mime_type=image.mime, name=image.name)
                    cache.put(account, room, sha, ref)
                refs[sha] = ref
            return refs
        finally:
            cache.close()

    def ask_media_tracked_until(self, text, on_state, deadline, refs):
        with self.request_lane():
            return self._ask_in_lane(text, on_state, min(deadline, time.monotonic() + self.timeout), refs)

    @contextmanager
    def session_request_lane(self, session):
        if not isinstance(session, str) or not re.fullmatch(r'[a-f0-9]{64}', session):
            raise ValueError('An isolated session identity is required.')
        previous = getattr(self.reply_meta, 'session', None)
        self.reply_meta.session = session
        try:
            with self.request_lane():
                yield
        finally:
            self.reply_meta.session = previous

    def request_lane(self):
        lane = self.room_lane_path
        session = getattr(self.reply_meta, 'session', None)
        if lane is not None and session is not None:
            lane = lane.with_name(lane.stem + '-session-' + session + lane.suffix)
        return RoomLane(lane) if lane is not None else nullcontext()

    def _ask_in_lane(self, text, on_state, deadline, attachments=None, capture_attachments=False):
        store = Outbound(self.outbound_path) if self.outbound_path else None
        self.reply_meta.bridge = None
        try:
            with ExitStack() as stack:
                if isinstance(self.transport, OfficialTransport):
                    stack.enter_context(self.transport.turn())
                return self._ask_with_receipt(text, on_state, deadline, store, stack, attachments, capture_attachments)
        finally:
            if store:
                store.close()

    def last_response_bridge(self):
        return getattr(self.reply_meta, 'bridge', None)

    def _ask_with_receipt(self, text, on_state, deadline, store, stack, attachments=None, capture_attachments=False):
        started, nonce = time.monotonic(), secrets.token_hex(16)
        def timing(event, **fields):
            print('Dot timing: ' + json.dumps({'nonce': nonce, 'event': event, 'wall_time': time.time(),
                  'elapsed_ms': round((time.monotonic() - started) * 1000), **fields}), file=sys.stderr, flush=True)
        timing('prepare')
        token = self.auth(min(deadline, time.monotonic() + 15))
        timing('auth_ready')
        account, users = token_identity(token)

        def call(path, payload=None):
            return self.request(token, account, deadline, path, payload)

        path, owner, dot = self.verify(call, users)
        timing('verified')
        frame = envelope(text)
        key = hashlib.sha256(json.dumps([self.expected_room, frame['session'], frame['generation'], frame['sequence']]).encode()).hexdigest() if frame else None
        record = store.get(key) if store and key else None
        bridge = frame.get('response_bridge_id') if frame else None
        if frame and not bridge:
            found = re.search(r'"bridge_id":"([a-f0-9]{32})"|bridge_id=([a-f0-9]{32})', frame.get('request_instructions', ''))
            bridge = next((v for v in found.groups() if v), None) if found else None
        if record:
            if (record['input_digest'], record['owner'], record['dot']) != (frame['input_digest'], owner, dot):
                fail('outbound_conflict', 'The saved outbound receipt belongs to different input or identity; no request was sent.', 409)
            nonce, bridge = record['nonce'], record['bridge']
            self.reply_meta.bridge = bridge
            if record['reply'] is not None:
                timing('cached_reply')
                return record['reply']
        elif frame and frame.get('resume_only'):
            fail('recovery_receipt_missing', 'No durable receipt exists for this uncertain request; no resend was attempted.', 409)
        self.reply_meta.bridge = bridge
        sent = record['message_id'] if record else None
        marker = "DOTGW-" + nonce
        wake = None
        if self.room_push is not None:
            # Use the verified login already acquired for this turn. Discovery
            # runs on the listener thread, never in the business send path.
            def discover():
                data = self.request(token, account, min(deadline, time.monotonic() + 5), '/celsius/ws/user')
                return data.get('websocket_url')
            identity = (self.expected_room, account, owner, dot)
            wake = stack.enter_context(self.room_push.watch(identity, discover, marker=marker, sent=sent))

        def wait_for_history():
            seconds = min(self.poll, max(0, deadline - time.monotonic()))
            if wake is None:
                time.sleep(seconds)
            else:
                wake.wait(seconds)

        content = ("只返回最终结果，不发进度。首行原样写标记，第二行起写答案。"
                   "不要修改长期设置或权限。\n" + marker + "\n\n" + text)
        native_content = {'text': content}
        if attachments:
            native_content['attachments'] = [{'type': 'file', 'file_id': ref['file_id']} for ref in attachments.values()]
        offset = datetime.now().astimezone().utcoffset()
        # Commit the uncertain-send boundary before touching the network.
        if not record:
            if store and key:
                store.reserve(key, frame['input_digest'], nonce, owner, dot, bridge)
            on_state("sending")
            timing('post_start', text_chars=len(content))
            try:
                result = call(path, {"content": native_content, "request_id": nonce, "idempotency_token": nonce,
                                     "timezone_offset_min": -int(offset.total_seconds() / 60) if offset else 0})
            except GatewayError as error:
                if error.code != 'dot_connection_failed':
                    raise
                result = None
                timing('post_ack_uncertain')
            if result is not None:
                sent = result.get("id")
                if result.get("request_id") != nonce or result.get("account_user_id") != owner or not valid_id(sent):
                    fail("send_unconfirmed", "Send receipt did not verify. Check the Dot chat; do not automatically resend.")
                timing('post_ack', upstream_created_at=result.get('created_at'))
                if wake is not None:
                    with self.room_push.lock:
                        wake.sent = sent
                if store and key:
                    store.update(key, message_id=sent)
        on_state("sent_waiting")
        polls = backfills = 0
        previous, refresh = None, 0

        def candidates():
            nonlocal sent, previous, refresh, backfills
            # Revisit older pages periodically in case an existing row was edited.
            now = time.monotonic()
            overlap = previous if sent and now < refresh else None
            buffered, latest = [], None
            for page, rows in enumerate(history_pages(call, path, overlap)):
                if page:
                    backfills += 1
                elif rows:
                    latest = obj(rows[-1]).get('id')
                # A lost POST acknowledgement can be older than its answer.
                # Keep only potential replies until we can verify the receipt.
                for row in map(obj, rows):
                    body = obj(row.get('content'))
                    if (not sent and row.get('account_user_id') == owner and row.get('request_id') == nonce
                            and not row.get('deleted_at') and valid_id(row.get('id'))
                            and isinstance(body.get('text'), str)
                            and re.search(r'(?m)^' + re.escape(marker) + r'\r?$', body['text'])):
                        sent = row['id']
                        if wake is not None:
                            with self.room_push.lock:
                                wake.sent = sent
                        if store and key:
                            store.update(key, message_id=sent)
                        timing('post_ack_recovered')
                        yield from buffered
                        buffered.clear()
                    if row.get('account_user_id') != dot:
                        continue
                    if sent:
                        yield row
                    elif body.get('elicitation') or (isinstance(body.get('text'), str)
                                                      and body['text'].startswith(marker)):
                        buffered.append(row)
                if sent and any(obj(row).get('id') == sent for row in rows):
                    break
            previous = latest if valid_id(latest) else None
            if now >= refresh:
                refresh = now + 10

        def read_reply():
            for row in candidates():
                if (row.get("role") not in ("assistant", "user")
                        or row.get("deleted_at") or not valid_id(row.get("id")) or row["id"] == sent):
                    continue
                body = obj(row.get("content"))
                parent = obj(row.get("reply_to")).get("message_id")
                if parent is not None and parent != sent:
                    continue
                if body.get("elicitation") and parent == sent:
                    fail("dot_needs_confirmation", "Dot needs owner input; open the official ChatGPT conversation.", 409)
                answer = body.get("text")
                if not isinstance(answer, str) or body.get("elicitation") or (body.get("attachments") and not capture_attachments) or row.get("task_id"):
                    continue
                first, newline, rest = answer.partition("\n")
                if newline and first.rstrip("\r") == marker and rest.strip():
                    if capture_attachments:
                        safe_attachments = []
                        for item in body.get('attachments') or []:
                            file = obj(obj(item).get('file'))
                            file_id = obj(item).get('file_id') or file.get('id')
                            if obj(item).get('type') == 'file' and valid_id(file_id):
                                safe_attachments.append({'type': 'file', 'file_id': file_id,
                                                         'mime_type': file.get('mime_type'), 'name': file.get('name')})
                        rest = json.dumps({'reply': rest.strip(), 'attachments': safe_attachments,
                                           'message_id': row['id'], 'room_id': path.split('/')[-2]}, ensure_ascii=False)
                    if store and key:
                        store.update(key, message_id=sent, reply=rest.strip())
                    if wake is not None:
                        self.room_push.matched(wake, row['id'], len(answer))
                    timing('reply_matched', polls=polls, backfills=backfills, push_wakeups=wake.wakeups if wake else 0)
                    return rest.strip()

        while time.monotonic() < deadline:
            try:
                polls += 1
                reply = read_reply()
                if reply is not None:
                    return reply
            except GatewayError as error:
                if error.code != 'dot_connection_failed':
                    raise
                # Retry only history reads. Never repeat an uncertain POST.
            wait_for_history()
        timing('reply_timeout', polls=polls, backfills=backfills, push_wakeups=wake.wakeups if wake else 0)
        fail("dot_timeout", "No correlated reply arrived. Check the Dot chat before retrying.", 504)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8788)
    parser.add_argument("--live", action="store_true", help="Explicitly allow real requests with a separately signed-in profile")
    parser.add_argument("--codex")
    parser.add_argument("--profile")
    parser.add_argument("--expect-room")
    parser.add_argument("--inspect-room", action="store_true", help="Opt-in read-only check of the primary room; no send")
    parser.add_argument("--no-room-push", action="store_true", help="Use only the existing history poller in live mode")
    parser.add_argument("--timeout", type=int, default=75)
    parser.add_argument("--state-db", help="SQLite request journal; defaults to the user gateway state directory")
    parser.add_argument("--session-agents", action='store_true', help='Create a native Dot worker and goal reviewer per client conversation; no shared fallback')
    parser.add_argument("--native-model", choices=['gpt-6.3-astra', 'gpt-6.2-astra'], default='gpt-6.3-astra',
                        help='Model for native workers and reviewers (default: %(default)s)')
    parser.add_argument("--session-concurrency", type=int, default=1, help='Concurrent isolated native sessions (1-5); each session stays ordered')
    parser.add_argument("--queue-wait", type=int, default=30, help='Seconds to wait for capacity before sending (0-90)')
    parser.add_argument("--async-dispatch", action='store_true', help='Dispatch native pairs quickly and collect results asynchronously')
    parser.add_argument("--async-pairs", type=int, default=3, help='Maximum simultaneous native worker/reviewer pairs (1-3)')
    parser.add_argument("--sessions-db", help='Registry for native Dot child-session mappings')
    args = parser.parse_args()
    if args.async_dispatch and (not args.live or not args.session_agents or not 1 <= args.async_pairs <= 3):
        parser.error('--async-dispatch requires live native sessions and --async-pairs 1-3.')
    if not 0 <= args.queue_wait <= 90:
        parser.error('--queue-wait must be 0-90 seconds.')
    if not 1 <= args.session_concurrency <= 5 or (args.session_concurrency > 1 and not args.session_agents):
        parser.error('--session-concurrency must be 1-5 and requires --session-agents above 1.')
    key = os.environ.get("DOT_GATEWAY_KEY", "")
    if not args.inspect_room and not re.fullmatch(r"[A-Za-z0-9._~-]{16,256}", key):
        parser.error("Set DOT_GATEWAY_KEY to a random local secret, not a provider key.")
    if not 5 <= args.timeout <= 300:
        parser.error("Timeout must be 5–300 seconds.")
    if not 1 <= args.port <= 65535:
        parser.error("Port must be 1–65535.")
    backend = Mock()
    if args.inspect_room and not args.live:
        parser.error("--inspect-room requires explicit --live opt-in.")
    if args.live:
        if not (args.codex and args.profile and (args.inspect_room or valid_id(args.expect_room))):
            parser.error("Live mode requires an explicit native Codex executable, an isolated profile, and a pinned room.")
        exe, profile = Path(args.codex), Path(args.profile)
        if not exe.is_absolute() or not exe.is_file() or (os.name == "nt" and exe.suffix.lower() != ".exe"):
            parser.error("Use an absolute native Codex executable path, not a PowerShell or batch shim.")
        if not profile.is_absolute() or not profile.is_dir() or profile.resolve() == (Path.home() / ".codex").resolve():
            parser.error("The profile must exist and must not be your regular ~/.codex profile.")
        backend = Direct(LocalAuth((str(exe), "app-server"), profile), OfficialTransport(), args.expect_room, args.timeout)
        if args.inspect_room:
            try:
                print(backend.inspect_room())
            except GatewayError as error:
                parser.exit(1, f"{error.code}: {error}\n")
            return
        if not args.no_room_push:
            from room_push import RoomPush, socket_connector
            try:
                connector = socket_connector()
            except (ImportError, OSError):
                connector = None
                print('Room push unavailable. Using history polling.', file=sys.stderr, flush=True)
            backend.room_push = RoomPush(connector)
    state_db = args.state_db or str(Path.home() / "dot-direct-gateway-v02" / "requests.sqlite3")
    scope = "mock"
    if args.live:
        scope = "live:" + hashlib.sha256((os.path.normcase(str(profile.resolve())) + "\n" + args.expect_room).encode()).hexdigest()
    try:
        router = None
        if args.session_agents:
            if not args.live:
                parser.error('--session-agents requires the real original Dot backend.')
            from dot_sessions import DotSessions
            registry = args.sessions_db or str(Path(state_db).with_name(f'native-paired-sessions-{args.native_model}.sqlite3'))
            router = DotSessions(registry, native_model=args.native_model)
            scope += ':native-pairs-v2:' + args.native_model
        server = make_server(args.port, key, backend, state_db=state_db, scope=scope, queue_wait=args.queue_wait,
                             session_router=router, session_concurrency=args.session_concurrency,
                             turn_timeout=args.timeout)
        if args.async_dispatch:
            # A dispatcher immediately resumes pending jobs. Only start it after
            # acquiring the journal lock and never load a different room's queue.
            from native_dispatch import NativeDispatcher
            scope_id = hashlib.sha256(scope.encode()).hexdigest()[:24]
            jobs = Path(state_db).with_name(f'native-async-jobs-{scope_id}.sqlite3')
            backend.native_dispatcher = NativeDispatcher(backend, jobs, args.async_pairs,
                                                         context_secret=key, context_base_url='http://127.0.0.1:'+str(args.port))
    except (OSError, sqlite3.Error):
        parser.exit(1, "Gateway startup failed. Check the port, state database permissions, and whether another gateway owns this journal.\n")
    with server as srv:
        print(f"http://127.0.0.1:{srv.server_port}/v1 ({'live, owner opt-in' if args.live else 'mock'})", flush=True)
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
