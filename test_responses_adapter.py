import http.client
import json
import unittest

import test_gateway as fixtures
from test_tool_bridge import envelope
from responses_adapter import to_chat, from_chat, events
from tool_bridge import BridgeError
from test_tool_bridge import many_tools


class ResponsesHTTPTest(unittest.TestCase):
    def test_structured_parent_wrapper_is_unwrapped_and_notice_is_rejected(self):
        from responses_adapter import structured_content
        self.assertEqual(json.loads(structured_content('{"content":"{\\"cause\\":\\"agent\\"}","tool_calls":[]}')), {'cause': 'agent'})
        with self.assertRaises(BridgeError):
            structured_content('上游本轮未完成处理：子 agent 当前不可用。')
        with self.assertRaises(BridgeError):
            structured_content('{"content":"{}","tool_calls":[{"name":"write_file"}]}')

    setUp = fixtures.GatewayTest.setUp
    start = fixtures.GatewayTest.start
    close = fixtures.GatewayTest.close

    def test_json_schema_is_prompt_adapted_and_preserves_client_tools(self):
        schema = {'type': 'object', 'properties': {'ok': {'type': 'boolean'}},
                  'required': ['ok'], 'additionalProperties': False}
        payload = {'model': 'dot', 'input': 'Check the file',
                   'text': {'format': {'type': 'json_schema', 'name': 'result', 'strict': True, 'schema': schema}},
                   'tools': [{'type': 'function', 'name': 'read_file', 'parameters': {'type': 'object'}}]}
        self.backend.ask.side_effect = lambda p: envelope(p, calls=[{'name': 'read_file', 'arguments': {}}])
        status, raw = self.request(payload)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)['output'][0]['type'], 'function_call')
        prompt = self.backend.ask.call_args.args[0]
        self.assertIn('final answer content, not the outer tool envelope', prompt)
        self.assertIn('additionalProperties', prompt)

    def test_json_schema_requires_schema(self):
        status, _ = self.request({'model': 'dot', 'input': 'x', 'text': {'format': {'type': 'json_schema'}}})
        self.assertEqual(status, 400)

    def test_assistant_text_and_call_roundtrip_remain_one_history_message(self):
        completion = {'id': 'chatcmpl-test', 'created': 1, 'model': 'dot', 'choices': [{'finish_reason': 'tool_calls',
            'message': {'role': 'assistant', 'content': 'Read the file first.', 'tool_calls': [
                {'id': 'call_a', 'type': 'function', 'function': {'name': 'read_file', 'arguments': '{}'}}]}}], 'usage': None}
        output = from_chat(completion, {'read_file': {'type': 'function', 'name': 'read_file', 'namespace': None}})['output']
        chat, _ = to_chat({'model': 'dot', 'input': [{'role': 'user', 'content': 'fix it'}, *output,
            {'type': 'function_call_output', 'call_id': 'call_a', 'output': 'file content'}]})
        self.assertEqual(len(chat['messages']), 3)
        self.assertEqual(chat['messages'][1], completion['choices'][0]['message'])

    def test_namespace_with_433_functions_uses_catalog(self):
        tools = [dict(t['function'], type='function') for t in many_tools()]
        self.backend.ask.side_effect = lambda p: envelope(p, content='Large catalog accepted.')
        status, raw = self.request({'model': 'dot', 'input': 'hello', 'tools': [
            {'type': 'namespace', 'name': 'large_mcp', 'tools': tools}]})
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)['output'][0]['content'][0]['text'], 'Large catalog accepted.')
        prompt = self.backend.ask.call_args.args[0]
        self.assertEqual(len(json.loads(prompt.rsplit('\n', 1)[1])['tool_catalog']), 433)

    def request(self, payload, key=None):
        conn = http.client.HTTPConnection('127.0.0.1', self.server.server_port, timeout=3)
        try:
            headers = {'Authorization': 'Bearer test-local-key-123', 'Content-Type': 'application/json'}
            if key:
                headers['Idempotency-Key'] = key
            conn.request('POST', '/v1/responses', json.dumps(payload).encode(), headers)
            r = conn.getresponse()
            return r.status, r.read()
        finally:
            conn.close()

    def test_text_and_sse_replay(self):
        payload = {'model': 'dot', 'input': 'hello'}
        status, raw = self.request(payload, 'native-text')
        self.assertEqual(status, 200)
        response = json.loads(raw)
        self.assertEqual(response['output'][0]['content'][0]['text'], 'answer')
        payload['stream'] = True
        status, raw = self.request(payload, 'native-text')
        self.assertEqual(status, 200)
        self.assertIn(b'event: response.completed', raw)
        self.assertIn(response['id'].encode(), raw)
        self.backend.ask.assert_called_once()

    def test_function_call_and_result(self):
        payload = {'model': 'dot', 'input': 'Read fixture.txt', 'tools': [
            {'type': 'function', 'name': 'read_file', 'parameters': {'type': 'object', 'properties': {'path': {'type': 'string'}}}}]}
        self.backend.ask.side_effect = lambda p: envelope(p, calls=[{'name': 'read_file', 'arguments': {'path': 'fixture.txt'}}])
        status, raw = self.request(payload)
        self.assertEqual(status, 200)
        call = json.loads(raw)['output'][0]
        self.assertEqual(call['type'], 'function_call')
        payload['input'] = [{'role': 'user', 'content': 'Read fixture.txt'}, call,
                            {'type': 'function_call_output', 'call_id': call['call_id'], 'output': 'result'}]
        self.backend.ask.side_effect = lambda p: envelope(p, content='result')
        status, raw = self.request(payload)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)['output'][0]['content'][0]['text'], 'result')

    def test_custom_tool_stream_and_result(self):
        payload = {'model': 'dot', 'stream': True, 'input': 'Patch fixture',
                   'tools': [{'type': 'custom', 'name': 'apply_patch', 'description': 'Return patch text.'}]}
        self.backend.ask.side_effect = lambda p: envelope(p, calls=[{'name': 'apply_patch', 'arguments': {'input': 'patch fixture'}}])
        status, raw = self.request(payload)
        self.assertEqual(status, 200)
        self.assertIn(b'response.custom_tool_call_input.delta', raw)
        chunks = [json.loads(line[6:]) for line in raw.decode().splitlines() if line.startswith('data: ')]
        call = chunks[-1]['response']['output'][0]
        self.assertEqual(call['input'], 'patch fixture')
        payload['input'] = [{'role': 'user', 'content': 'Patch fixture'}, call,
                            {'type': 'custom_tool_call_output', 'call_id': call['call_id'], 'output': 'applied'}]
        self.backend.ask.side_effect = lambda p: envelope(p, content='Applied.')
        self.assertEqual(self.request(payload)[0], 200)

    def test_unsupported_native_features_do_not_send(self):
        for extra in ({'previous_response_id': 'resp_old'}, {'background': True},
                      {'tools': [{'type': 'web_search'}], 'tool_choice': {'type': 'web_search'}},
                      {'input': [{'role': 'user', 'content': [{'type': 'input_image', 'image_url': 'x'}]}]}):
            status, _ = self.request(dict({'model': 'dot', 'input': 'hello'}, **extra))
            self.assertEqual(status, 400)
        self.backend.ask.assert_not_called()

    def test_offered_hosted_search_is_not_exposed_or_executed(self):
        status, raw = self.request({'model': 'dot', 'input': 'hello', 'tools': [{'type': 'web_search'}]})
        self.assertEqual(status, 200)
        self.backend.ask.assert_called_once_with('hello')

    def test_namespace_preserved_through_client_roundtrip(self):
        payload = {'model': 'dot', 'input': 'Read fixture', 'tools': [
            {'type': 'namespace', 'name': 'functions', 'tools': [
                {'type': 'function', 'name': 'read', 'parameters': {'type': 'object', 'properties': {}}}]}]}
        self.backend.ask.side_effect = lambda p: envelope(p, calls=[{'name': 'functions__read', 'arguments': {}}])
        status, raw = self.request(payload)
        self.assertEqual(status, 200)
        call = json.loads(raw)['output'][0]
        self.assertEqual((call['namespace'], call['name']), ('functions', 'read'))
        payload['input'] = [{'role': 'user', 'content': 'Read fixture'}, call,
                            {'type': 'function_call_output', 'call_id': call['call_id'], 'output': 'fixture'}]
        self.backend.ask.side_effect = lambda p: envelope(p, content='fixture')
        self.assertEqual(self.request(payload)[0], 200)

    def test_optional_tool_discovery_does_not_hide_supplied_functions(self):
        payload = {'model': 'dot', 'input': 'Read fixture', 'tools': [
            {'type': 'tool_search', 'execution': 'client'},
            {'type': 'namespace', 'name': 'functions', 'tools': [
                {'type': 'function', 'name': 'read', 'defer_loading': True,
                 'parameters': {'type': 'object', 'properties': {}}}]}]}
        self.backend.ask.side_effect = lambda p: envelope(p, calls=[{'name': 'functions__read', 'arguments': {}}])
        status, raw = self.request(payload)
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(raw)['output'][0]['name'], 'read')


if __name__ == '__main__':
    unittest.main()
