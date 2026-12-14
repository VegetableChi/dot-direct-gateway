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

    def test_completed_content_checks_object_and_basic_schema_constraints(self):
        schema = {'type':'object', 'required':['ok'], 'additionalProperties':False,
                  'properties':{'ok':{'type':'boolean'}}}
        payload = {'model':'dot','input':'demo','text':{'format':{
            'type':'json_schema','name':'test','strict':True,'schema':schema}}}
        for value in ('{}', '{"ok":42}', '{"ok":true,"other":1}', '[]'):
            self.backend.ask.return_value = value
            self.assertEqual(self.request(payload)[0], 502)
        self.assertEqual(self.request(dict(payload, text={'format':{'type':'json_object'}}))[0], 502)
        self.backend.ask.return_value = '{"ok":true}'
        self.assertEqual(self.request(payload)[0], 200)

    def test_invalid_structured_content_is_never_committed_as_success(self):
        for index, bad in enumerate(('not json', '{"n":NaN}', json.dumps({'content': 'Infinity', 'tool_calls': []}))):
            with self.subTest(bad=bad):
                self.backend.ask.return_value = bad
                payload = {'model': 'dot', 'input': 'demo', 'text': {'format': {'type': 'json_object'}}}
                first = self.request(payload, str(index))
                self.assertEqual(first[0], 502)
                self.assertEqual(json.loads(first[1])['error']['code'], 'invalid_structured_response')
                self.assertEqual(first, self.request(dict(payload, stream=True), str(index)))
        self.assertEqual(self.backend.ask.call_count, 3)
        rows = self.server.journal.db.execute('SELECT state,result FROM requests').fetchall()
        self.assertEqual(len(rows), 3)
        for row in rows:
            self.assertEqual(row['state'], 'output_invalid')
            self.assertNotIn('choices', json.loads(row['result']))

    def test_additional_tools_are_merged_and_never_become_chat_messages(self):
        fn = {'type': 'function', 'name': 'read', 'parameters': {'type': 'object'}}
        group = {'type': 'namespace', 'name': 'fs', 'tools': [fn]}
        message = {'role': 'user', 'content': 'Read fixture'}
        payload = {'model': 'dot', 'tools': [group], 'input': [
            {'type': 'additional_tools', 'tools': [group, {'type': 'custom', 'name': 'patch'}]}, message]}
        chat, custom = to_chat(payload)
        self.assertEqual(chat['messages'], [message])
        self.assertEqual(set(custom), {'fs__read', 'patch'})
        self.assertEqual(len(chat['tools']), 2)
        self.assertEqual(payload['tools'], [group])
        self.backend.ask.side_effect = lambda p: envelope(p, calls=[{'name': 'fs__read', 'arguments': {}}])
        status, raw = self.request(payload, 'extra')
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)['output'][0]['namespace'], 'fs')
        equivalent = dict(payload, tools=[group, {'type': 'custom', 'name': 'patch'}], input=[message])
        self.assertEqual(self.request(equivalent, 'extra'), (status, raw))
        self.backend.ask.assert_called_once()

    def test_conflicting_or_malformed_additional_tools_are_rejected_before_send(self):
        fn = {'type': 'function', 'name': 'read', 'parameters': {'type': 'object'}}
        for extra in ('wrong', None, [dict(fn, description='different')], [{'type':'custom','name':'read'}]):
            payload = {'model':'dot', 'tools':[fn], 'input':[
                {'type':'additional_tools','tools':extra}, {'role':'user','content':'demo'}]}
            self.assertEqual(self.request(payload)[0], 400)
        self.backend.ask.assert_not_called()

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
        self.assertFalse(response['parallel_tool_calls'])
        self.assertEqual(response['output'][0]['content'][0]['text'], 'answer')
        payload['stream'] = True
        status, raw = self.request(payload, 'native-text')
        self.assertEqual(status, 200)
        self.assertIn(b'event: response.completed', raw)
        self.assertIn(response['id'].encode(), raw)
        self.backend.ask.assert_called_once()

    def test_parallel_reads_json_and_sse_replay_match_request(self):
        calls = [{'name': 'read_file', 'arguments': {'path': str(i)}} for i in range(4)]
        payload = {'model': 'dot', 'input': 'Read files', 'parallel_tool_calls': True,
                   'tools': [{'type': 'function', 'name': 'read_file', 'parameters': {'type': 'object'}}]}
        self.backend.ask.side_effect = lambda p: envelope(p, calls=calls)
        status, raw = self.request(payload, 'parallel')
        self.assertEqual(status, 200)
        response = json.loads(raw)
        self.assertTrue(response['parallel_tool_calls'])
        self.assertEqual(len({item['call_id'] for item in response['output']}), 4)
        status, raw = self.request(dict(payload, stream=True), 'parallel')
        self.assertEqual(status, 200)
        chunks = [json.loads(line[6:]) for line in raw.splitlines() if line.startswith(b'data: ')]
        self.assertTrue(all(c['response']['parallel_tool_calls'] for c in chunks if 'response' in c))
        self.assertEqual(chunks[-1]['response'], response)
        self.backend.ask.assert_called_once()
        self.assertEqual(self.request(dict(payload, parallel_tool_calls=False))[0], 400)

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
