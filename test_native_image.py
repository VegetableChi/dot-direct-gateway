import base64
import hashlib
import http.client
import json
import threading
import time
import unittest

from gateway import GatewayError, make_server
from native_image import generate, parse
from test_direct import token

PNG = b'\x89PNG\r\n\x1a\nfixture-pixels'


class ImageBackend:
    def __init__(self):
        self.calls = 0
        self.url = 'https://chatgpt.com/backend-api/estuary/public_content/enc/verified'
        self.data = PNG
        self.wrong_job = False

    def prepare_images(self, images, deadline):
        return {}

    def _ask_in_lane(self, text, track, deadline, refs, capture_attachments=False):
        self.calls += 1
        self.frame = json.loads(text.rsplit('\n', 1)[1])
        assert capture_attachments
        track('sending'); track('sent_waiting')
        return json.dumps({'reply': json.dumps({'status': 'created', 'job_id': 'wrong' if self.wrong_job else self.frame['job_id'],
                          'worker_id': '/root/image_worker', 'reviewer_id': '/root/image_reviewer'}),
                           'attachments': [{'file_id': 'CalpicoFile_image', 'mime_type': 'image/png'}],
                           'room_id': 'room-test', 'message_id': 'msg-generated'})

    def auth(self, _):
        return token()

    def verify(self, call, users):
        return '/messaging/rooms/room-test/messages', 'owner-test', 'dot-test'

    def request(self, token, account, deadline, path):
        assert path == '/messaging/rooms/room-test/files/CalpicoFile_image'
        return {'id': 'CalpicoFile_image', 'mime_type': 'image/png', 'download_url': self.url}

    def transport(self, method, path, headers, body, timeout):
        assert path == '/estuary/public_content/enc/verified'
        return 200, self.data


class NativeImageTests(unittest.TestCase):
    def test_actual_png_required_and_receipt_keeps_only_metadata(self):
        b = ImageBackend()
        result = generate(b, parse({'model': 'dot', 'prompt': 'draw a moon'}), 'job-1', 's', lambda _: None, time.monotonic()+30)
        self.assertEqual(base64.b64decode(result['data'][0]['b64_json']), PNG)
        self.assertEqual(result['native_receipt']['sha256'], hashlib.sha256(PNG).hexdigest())
        self.assertNotIn('download_url', json.dumps(result))
        b.data = b'<html>not a PNG</html>'
        with self.assertRaises(GatewayError):
            generate(b, parse({'model': 'dot', 'prompt': 'draw'}), 'job-2', 's', lambda _: None, time.monotonic()+30)

    def test_wrong_job_and_untrusted_download_origin_rejected(self):
        b = ImageBackend(); b.wrong_job = True
        with self.assertRaises(GatewayError):
            generate(b, parse({'model': 'dot', 'prompt': 'draw'}), 'job', 's', lambda _: None, time.monotonic()+30)
        b.wrong_job = False; b.url = 'https://unrelated.example/image.png'
        with self.assertRaises(GatewayError) as caught:
            generate(b, parse({'model': 'dot', 'prompt': 'draw'}), 'job', 's', lambda _: None, time.monotonic()+30)
        self.assertEqual(caught.exception.code, 'native_image_download_unavailable')

    def test_image_endpoint_replays_without_generating_twice(self):
        b = ImageBackend(); server = make_server(0, 'test-key-12345678', b)
        worker = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .01}); worker.start()
        def call(prompt):
            c = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=3)
            try:
                c.request('POST', '/v1/images/generations', json.dumps({'model': 'dot', 'prompt': prompt}),
                          {'Content-Type': 'application/json', 'Authorization': 'Bearer test-key-12345678', 'Idempotency-Key': 'same-image'})
                r=c.getresponse();return r.status,json.loads(r.read())
            finally:
                c.close()
        try:
            first=call('draw');self.assertEqual(first[0],200)
            self.assertEqual(call('draw'),first);self.assertEqual(b.calls,1)
            self.assertEqual(call('different')[0],409);self.assertEqual(b.calls,1)
        finally:
            server.shutdown();server.server_close();worker.join()

    def test_responses_native_image_and_sse_replay(self):
        b = ImageBackend(); server = make_server(0, 'test-key-12345678', b)
        worker = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': .01}); worker.start()
        def call(stream):
            c = http.client.HTTPConnection('127.0.0.1', server.server_port, timeout=3)
            try:
                c.request('POST', '/v1/responses', json.dumps({'model': 'dot', 'input': 'draw a moon', 'stream': stream,
                    'tools': [{'type': 'image_generation', 'output_format': 'png'}], 'tool_choice': {'type': 'image_generation'}}),
                    {'Content-Type': 'application/json', 'Authorization': 'Bearer test-key-12345678', 'Idempotency-Key': 'native-response'})
                r=c.getresponse();return r.status,r.read()
            finally:
                c.close()
        try:
            status, raw=call(False);self.assertEqual(status,200)
            result=json.loads(raw);self.assertEqual(result['output'][0]['type'],'image_generation_call')
            self.assertEqual(base64.b64decode(result['output'][0]['result']),PNG)
            status, raw=call(True);self.assertEqual(status,200)
            self.assertIn(b'event: response.completed',raw);self.assertEqual(b.calls,1)
        finally:
            server.shutdown();server.server_close();worker.join()
