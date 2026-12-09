import json
import re
import unittest

from gateway import parse_request, GatewayError
import test_gateway as fixtures
from tool_bridge import decode_reply, BridgeError


TOOLS = [{'type': 'function', 'function': {
    'name': 'Read', 'description': 'Read a local file through the client.',
    'parameters': {'type': 'object', 'properties': {'file_path': {'type': 'string'}},
                   'required': ['file_path'], 'additionalProperties': False}}}]


def envelope(prompt, content='', calls=None):
    bridge_id = re.search(r'"bridge_id":"([a-f0-9]{32})"', prompt)[1]
    return json.dumps({'bridge_id': bridge_id, 'content': content, 'tool_calls': calls or []})


def many_tools(count=433):
    return [{'type': 'function', 'function': {
        'name': 'catalog_tool_' + str(i), 'description': 'Tool documentation. ' * 40,
        'parameters': {'type': 'object', 'properties': {
            'value': {'type': 'string', 'description': 'Detailed parameter help. ' * 40},
            'options': {'type': 'object', 'properties': {str(j): {'type': 'string'} for j in range(20)}}},
            'required': ['value'], 'additionalProperties': False}}} for i in range(count)]


class ToolHTTPTest(unittest.TestCase):
    setUp = fixtures.GatewayTest.setUp
    start = fixtures.GatewayTest.start
    close = fixtures.GatewayTest.close
    request = fixtures.GatewayTest.request

    def test_large_catalog_schema_lookup_then_call_and_replay(self):
        tools = many_tools()
        def ask(prompt):
            payload = json.loads(prompt.rsplit('\n', 1)[1])
            if not payload['tools']:
                self.assertEqual(len(payload['tool_catalog']), 433)
                value = json.loads(envelope(prompt))
                value['load_tools'] = ['catalog_tool_432']
                return json.dumps(value)
            self.assertEqual([x['name'] for x in payload['tools']], ['catalog_tool_432'])
            self.assertEqual(payload['tools'][0]['parameters']['required'], ['value'])
            return envelope(prompt, calls=[{'name': 'catalog_tool_432', 'arguments': {'value': 'lookup-ok'}}])
        self.backend.ask.side_effect = ask
        payload = {'model': 'dot', 'tools': tools, 'messages': [{'role': 'user', 'content': 'Use the last tool.'}]}
        first = self.request(payload=payload, key='large-catalog')
        self.assertEqual(first[0], 200)
        self.assertEqual(first[1]['choices'][0]['message']['tool_calls'][0]['function']['name'], 'catalog_tool_432')
        self.assertEqual(self.backend.ask.call_count, 2)
        self.assertEqual(self.request(payload=payload, key='large-catalog'), first)
        self.assertEqual(self.backend.ask.call_count, 2)

    def test_repeated_schema_lookups_stop_without_client_execution(self):
        def ask(prompt):
            value = json.loads(envelope(prompt))
            value['load_tools'] = ['catalog_tool_0']
            return json.dumps(value)
        self.backend.ask.side_effect = ask
        status, body = self.request(payload={'model': 'dot', 'tools': many_tools(),
                                            'messages': [{'role': 'user', 'content': 'Load a tool.'}]})
        self.assertEqual(status, 400)
        self.assertEqual(body['error']['code'], 'invalid_tool_response')
        self.assertEqual(self.backend.ask.call_count, 2)

    def test_tool_roundtrip_and_replay(self):
        self.backend.ask.side_effect = lambda p: envelope(p, calls=[{'name': 'Read', 'arguments': {'file_path': 'fixture.txt'}}])
        payload = {'model': 'dot', 'tools': TOOLS,
                   'messages': [{'role': 'user', 'content': 'Read fixture.txt'}]}
        status, result = self.request(payload=payload, key='tool-turn')
        self.assertEqual(status, 200)
        choice = result['choices'][0]
        self.assertEqual(choice['finish_reason'], 'tool_calls')
        call = choice['message']['tool_calls'][0]
        self.assertEqual(call['function']['name'], 'Read')
        self.assertEqual(json.loads(call['function']['arguments']), {'file_path': 'fixture.txt'})
        # Presentation choice must not cause a second upstream send or new call ID.
        payload['stream'] = True
        status, raw = self.request(payload=payload, key='tool-turn', raw_response=True)
        self.assertEqual(status, 200)
        self.assertIn(call['id'].encode(), raw)
        self.assertIn(b'"finish_reason": "tool_calls"', raw)
        self.backend.ask.assert_called_once()
        payload.pop('stream')
        payload['messages'] += [choice['message'], {'role': 'tool', 'tool_call_id': call['id'], 'content': 'fixture-contents'}]
        self.backend.ask.side_effect = lambda p: envelope(p, content='Read result: fixture-contents')
        status, result = self.request(payload=payload)
        self.assertEqual(status, 200)
        self.assertEqual(result['choices'][0]['finish_reason'], 'stop')
        self.assertIn('fixture-contents', self.backend.ask.call_args.args[0])

    def test_undeclared_or_malformed_tools_fail_closed_and_replay_error(self):
        for name, arguments in [('Shell', {}), ('Read', {}), ('Read', {'file_path': 'x', 'extra': 'bad'}), ('Read', {'file_path': 7})]:
            self.backend.ask.side_effect = lambda p: envelope(p, calls=[{'name': name, 'arguments': arguments}])
            payload = {'model': 'dot', 'tools': TOOLS, 'messages': [{'role': 'user', 'content': 'hello'}]}
            status, body = self.request(payload=payload, key='bad-'+name+str(len(arguments)))
            self.assertEqual(status, 400)
            self.assertEqual(body['error']['code'], 'invalid_tool_response')
            before = self.backend.ask.call_count
            self.assertEqual(self.request(payload=payload, key='bad-'+name+str(len(arguments)))[0], 400)
            self.assertEqual(self.backend.ask.call_count, before)

    def test_client_hints_and_large_context(self):
        payload = {'model': 'dot', 'reasoning_effort': 'high', 'store': False,
                   'service_tier': 'auto', 'prompt_cache_key': 'test',
                   'messages': [{'role': 'system', 'content': 'a' * 16000}, {'role': 'user', 'content': 'hello'}]}
        self.assertEqual(self.request(payload=payload)[0], 200)

    def test_trailing_role_messages_preserved(self):
        for role in ('system', 'developer', 'assistant'):
            with self.subTest(role=role):
                payload = {'model': 'dot', 'messages': [
                    {'role': 'system', 'content': 'Initial instruction.'},
                    {'role': 'user', 'content': 'What is 17+25?'},
                    {'role': role, 'content': 'Trailing reminder or continuation.'}]}
                self.assertEqual(self.request(payload=payload)[0], 200)
                prompt = self.backend.ask.call_args.args[0]
                self.assertLess(prompt.index('What is 17+25?'), prompt.index('Trailing reminder'))
                self.assertIn('"role":"' + role + '"', prompt)

    def test_system_reminder_after_tool_result(self):
        payload = {'model': 'dot', 'tools': TOOLS, 'messages': [
            {'role': 'user', 'content': 'Read fixture.txt'},
            {'role': 'assistant', 'content': None, 'tool_calls': [
                {'id': 'call_fixture', 'type': 'function',
                 'function': {'name': 'Read', 'arguments': '{"file_path":"fixture.txt"}'}}]},
            {'role': 'tool', 'tool_call_id': 'call_fixture', 'content': 'file content'},
            {'role': 'system', 'content': 'Summarize the completed result.'}]}
        self.backend.ask.side_effect = lambda p: envelope(p, content='file content')
        self.assertEqual(self.request(payload=payload)[0], 200)

    def test_codex_reasoning_content_on_tool_call_history(self):
        payload = {'model': 'dot', 'tools': TOOLS, 'messages': [
            {'role': 'user', 'content': 'Read fixture.txt'},
            {'role': 'assistant', 'content': None, 'reasoning_content': 'Need the local file.', 'tool_calls': [
                {'id': 'call_fixture', 'type': 'function',
                 'function': {'name': 'Read', 'arguments': '{"file_path":"fixture.txt"}'}}]},
            {'role': 'tool', 'tool_call_id': 'call_fixture', 'content': 'file content'}]}
        self.backend.ask.side_effect = lambda p: envelope(p, content='file content')
        self.assertEqual(self.request(payload=payload)[0], 200)
        self.assertIn('Need the local file.', self.backend.ask.call_args.args[0])
        payload['messages'][1]['reasoning_content'] = None
        self.assertEqual(self.request(payload=payload)[0], 200)


class BridgeValidationTest(unittest.TestCase):
    def test_large_catalog_preloads_common_schema_without_dropping_other_tools(self):
        tools = many_tools() + [{'type': 'function', 'function': {'name': 'exec_command',
            'description': 'Execute a local command.', 'parameters': {'type': 'object',
                'properties': {'cmd': {'type': 'string'}}, 'required': ['cmd']}}}]
        request = parse_request({'model': 'dot', 'tools': tools,
                                 'messages': [{'role': 'user', 'content': 'Read the project entry point.'}]})
        payload = json.loads(request.text.rsplit('\n', 1)[1])
        self.assertEqual(len(payload['tool_catalog']), 434)
        self.assertEqual([t['name'] for t in payload['tools']], ['exec_command'])
        self.assertEqual(payload['tools'][0]['parameters']['required'], ['cmd'])
        self.assertLess(len(request.text), 100000)

    def test_433_tools_remain_discoverable_within_context_budget(self):
        request = parse_request({'model': 'dot', 'tools': many_tools(), 'messages': [
            {'role': 'system', 'content': 'ALL_SYSTEM_CONTEXT'}, {'role': 'user', 'content': 'ACTUAL_USER_TURN'}]})
        payload = json.loads(request.text.rsplit('\n', 1)[1])
        self.assertEqual(len(request.tools), 433)
        self.assertEqual(len(payload['tool_catalog']), 433)
        self.assertEqual(payload['tools'], [])
        self.assertLess(len(request.text), 100000)
        self.assertIn('ACTUAL_USER_TURN', request.text)
        self.assertIn('ALL_SYSTEM_CONTEXT', request.text)

    def test_large_tool_descriptions_compact_without_touching_schema_values(self):
        tools = json.loads(json.dumps(TOOLS))
        tools[0]['function']['description'] = 'verbose guidance ' * 15000
        schema = tools[0]['function']['parameters']
        schema['properties']['file_path']['description'] = 'field documentation ' * 1000
        schema['properties']['description'] = {'type': 'object', 'enum': [{'description': 'EXACT_ENUM_VALUE'}]}
        request = parse_request({'model': 'dot', 'tools': tools, 'messages': [
            {'role': 'system', 'content': 'PRESERVE_SYSTEM'}, {'role': 'user', 'content': 'PRESERVE_USER'}]})
        self.assertLess(len(request.text), 100000)
        self.assertIn('PRESERVE_SYSTEM', request.text)
        self.assertIn('PRESERVE_USER', request.text)
        self.assertIn('EXACT_ENUM_VALUE', request.text)
        self.assertIn('"required":["file_path"]', request.text)
        self.assertEqual(request.tools['Read']['parameters'], schema)

    def test_invalid_tool_choice_and_nonfinite_json(self):
        with self.assertRaises(GatewayError):
            parse_request({'model': 'dot', 'tools': TOOLS,
                           'tool_choice': {'type': 'function', 'function': {'name': []}},
                           'messages': [{'role': 'user', 'content': 'hello'}]})

    def test_orphan_and_incomplete_results_rejected(self):
        for messages in [
            [{'role': 'tool', 'tool_call_id': 'missing', 'content': 'x'}],
            [{'role': 'assistant', 'content': None, 'tool_calls': [
                {'id': 'call_x', 'type': 'function', 'function': {'name': 'Read', 'arguments': '{}'}}]},
             {'role': 'user', 'content': 'skip result'}],
        ]:
            with self.assertRaises(GatewayError):
                parse_request({'model': 'dot', 'tools': TOOLS, 'messages': messages})

    def test_instructions_only_and_unresolved_final_call_rejected(self):
        for messages in [
            [{'role': 'system', 'content': 'No actual user turn.'}],
            [{'role': 'assistant', 'content': 'No actual user turn.'}],
            [{'role': 'user', 'content': 'Read fixture.'},
             {'role': 'assistant', 'content': None, 'tool_calls': [
                 {'id': 'call_x', 'type': 'function', 'function': {'name': 'Read', 'arguments': '{}'}}]}],
        ]:
            with self.assertRaises(GatewayError):
                parse_request({'model': 'dot', 'messages': messages})

    def test_wrong_envelope_and_forbidden_calls(self):
        request = parse_request({'model': 'dot', 'tools': TOOLS, 'messages': [{'role': 'user', 'content': 'hello'}]})
        tools = request.tools
        with self.assertRaises(BridgeError):
            decode_reply('{"content":"fake"}', tools, 'auto', False, request.bridge_id)
        response = envelope(request.text, calls=[{'name': 'Read', 'arguments': {'file_path': 'x'}}])
        with self.assertRaises(BridgeError):
            decode_reply(response, tools, 'none', False, request.bridge_id)
        with self.assertRaises(BridgeError):
            decode_reply(envelope(request.text, content='no call'), tools, 'required', False, request.bridge_id)

    def test_protocol_json_with_trailing_noise_is_not_a_text_final(self):
        from tool_bridge import MalformedEnvelope
        request=parse_request({'model':'dot','tools':TOOLS,'messages':[{'role':'user','content':'read'}]})
        raw=json.dumps({'bridge_id':request.bridge_id,'content':'','tool_calls':[{'name':'Read','arguments':{'file_path':'test.txt'}}]})
        for damaged in (raw+' ఎక్కువ',raw+' Gold','```json\n'+raw+'\n``` extra',raw[:-2]):
            with self.assertRaises(MalformedEnvelope):decode_reply(damaged,request.tools,'auto',False,request.bridge_id)

    def test_plain_text_answer_is_not_interpreted_as_a_tool(self):
        request = parse_request({'model': 'dot', 'tools': TOOLS, 'messages': [{'role': 'user', 'content': 'hello'}]})
        message, finish = decode_reply('Ordinary text answer.', request.tools, 'auto', False, request.bridge_id)
        self.assertEqual(message, {'role': 'assistant', 'content': 'Ordinary text answer.'})
        self.assertEqual(finish, 'stop')
        with self.assertRaises(BridgeError):
            decode_reply('Ordinary text answer.', request.tools, 'required', False, request.bridge_id)


if __name__ == '__main__':
    unittest.main()
