import base64
import json
from pathlib import Path
import tempfile
import time
import unittest

from direct import Direct
from dot_sessions import DotSessions
from gateway import GatewayError, parse_request
from media import ImageCache
from responses_adapter import to_chat
from test_direct import Fixture, token
from test_dot_sessions import Master, response


PNG = base64.b64decode('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+aB1sAAAAASUVORK5CYII=')
URL = 'data:image/png;base64,' + base64.b64encode(PNG).decode()


def req(parts):
    return parse_request({'model': 'dot', 'messages': [{'role': 'user', 'content': parts}]})


class MediaTests(unittest.TestCase):
    def test_chat_and_anthropic_bytes_preserved_without_base64_prompt(self):
        a = req([{'type': 'image_url', 'image_url': {'url': URL}}])
        b = req([{'type': 'image', 'source': {'type': 'base64', 'media_type': 'image/png',
                                             'data': base64.b64encode(PNG).decode()}}])
        self.assertEqual(a.digest, b.digest)
        self.assertEqual(next(iter(a.images.values())).data, PNG)
        self.assertNotIn('base64', a.text)
        self.assertIn('DOT_IMAGE:', a.text)

    def test_responses_message_and_tool_output_image_preserved(self):
        chat, _ = to_chat({'model': 'dot', 'input': [{'role': 'user', 'content': [
            {'type': 'input_text', 'text': 'Read this'}, {'type': 'input_image', 'image_url': URL}]}]})
        self.assertEqual(len(parse_request(chat).images), 1)
        chat, _ = to_chat({'model': 'dot', 'input': [
            {'type': 'function_call', 'call_id': 'a', 'name': 'view', 'arguments': '{}'},
            {'type': 'function_call_output', 'call_id': 'a', 'output': [{'type': 'input_image', 'image_url': URL}]}]})
        self.assertEqual(len(parse_request(chat).images), 1)

    def test_invalid_images_are_controlled_client_errors(self):
        for part in [{'type': 'image_url', 'image_url': {'url': 'https://example.com/x.png'}},
                     {'type': 'image_url', 'image_url': {'url': 'data:image/png;base64,YWJj'}},
                     {'type': 'image', 'source': 'bad'}]:
            with self.subTest(part=part), self.assertRaises(GatewayError) as caught:
                req([part])
            self.assertEqual(caught.exception.status, 400)
        self.assertFalse(req('next text works').images)

    def test_upload_native_attachment_and_room_identity(self):
        f = Fixture()
        calls = []
        def transport(method, path, headers, body, timeout):
            if path.endswith('/files'):
                self.assertEqual(headers['Authorization'], 'Bearer ' + token())
                self.assertEqual(path, '/messaging/rooms/room-test/files')
                self.assertIn(PNG, body)
                self.assertIn(b'Content-Type: image/png', body)
                calls.append(path)
                return 200, b'{"id":"CalpicoFile_test","status":"UPLOADED"}'
            if method == 'POST':
                self.assertEqual(json.loads(body)['content']['attachments'],
                                 [{'type': 'file', 'file_id': 'CalpicoFile_test'}])
            return f(method, path, headers, body, timeout)
        backend = Direct(lambda _: token(), transport, 'room-test', timeout=2, poll=.001)
        refs = backend.prepare_images(req([{'type': 'image_url', 'image_url': URL}]).images, time.monotonic()+5)
        self.assertEqual(backend.ask_media_tracked_until('17+25', lambda _: None, time.monotonic()+5, refs), '42')
        self.assertEqual(len(calls), 1)
        f.bad_owner = True
        with self.assertRaises(GatewayError):
            backend.prepare_images(req([{'type': 'image_url', 'image_url': URL}]).images, time.monotonic()+5)
        self.assertEqual(len(calls), 1)

    def test_delta_does_not_repeat_old_images(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = DotSessions(Path(tmp)/'sessions.db', review_gate=False)
            try:
                first = req([{'type': 'image_url', 'image_url': URL}])
                self.assertEqual(len(store.images_for_turn('s', first)), 1)
                run = store.begin('s', first)
                result = run.ask(Master(), first.text, lambda _: None, time.monotonic()+5)
                run.commit(response(result))
                self.assertFalse(store.images_for_turn('s', first))
                follow = parse_request({'model': 'dot', 'messages': [
                    {'role': 'user', 'content': [{'type': 'image_url', 'image_url': URL}]},
                    {'role': 'assistant', 'content': result}, {'role': 'user', 'content': 'next'}]})
                self.assertFalse(store.images_for_turn('s', follow))
            finally:
                store.close()

    def test_cache_scoped_by_account_and_room(self):
        cache = ImageCache(':memory:')
        try:
            cache.put('a', 'r', 'sha', {'file_id': 'f'})
            self.assertEqual(cache.get('a', 'r', 'sha')['file_id'], 'f')
            self.assertIsNone(cache.get('other', 'r', 'sha'))
            self.assertIsNone(cache.get('a', 'other', 'sha'))
        finally:
            cache.close()
