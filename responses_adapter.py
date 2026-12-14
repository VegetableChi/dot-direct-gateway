"""Stateless Responses API text/function compatibility for local Codex clients."""
import json

from tool_bridge import BridgeError, validate_arguments


def _reject_nonfinite(_):
    raise ValueError('Non-finite JSON constant')


def structured_content(content, output_format=None):
    """Unwrap a non-executable parent envelope, never treat notices as JSON."""
    try:
        value = json.loads(content, parse_constant=_reject_nonfinite)
    except (ValueError, TypeError, RecursionError):
        raise BridgeError('Structured response was not valid JSON.') from None
    if (isinstance(value, dict) and {'content', 'tool_calls'} <= value.keys()
            and set(value) <= {'bridge_id', 'content', 'tool_calls'}):
        if value['tool_calls'] != [] or not isinstance(value['content'], str):
            raise BridgeError('Structured output contains executable or invalid tool calls.')
        try:
            content = value['content']
            value = json.loads(content, parse_constant=_reject_nonfinite)
        except (ValueError, TypeError, RecursionError):
            raise BridgeError('Structured envelope content was not valid JSON.') from None
        if (isinstance(value, dict) and {'content', 'tool_calls'} <= value.keys()
                and set(value) <= {'bridge_id', 'content', 'tool_calls'}):
            raise BridgeError('Ambiguous nested output envelope.')
    if output_format:
        if output_format['type'] == 'json_object' and not isinstance(value, dict):
            raise BridgeError('Expected a JSON object.')
        if output_format['type'] == 'json_schema':
            # Use the same local structural checks as function arguments.
            # Clients still need a full validator for unsupported keywords.
            validate_arguments(value, output_format['schema'])
    return content


def content_parts(parts):
    result = []
    for part in parts:
        if not isinstance(part, dict):
            raise BridgeError('Invalid content part.')
        if part.get('type') in ('input_text', 'output_text', 'text') and isinstance(part.get('text'), str):
            result.append({'type': 'text', 'text': part['text']})
        elif part.get('type') == 'input_image' and isinstance(part.get('image_url'), str):
            result.append({'type': 'image_url', 'image_url': {'url': part['image_url']}})
        else:
            raise BridgeError('Expected text or inline image content.')
    return result


def to_chat(payload):
    if not isinstance(payload, dict):
        raise BridgeError('Expected a JSON object.')
    if payload.get('previous_response_id'):
        raise BridgeError('Send full input history; previous_response_id is not supported.')
    if payload.get('background') or payload.get('conversation'):
        raise BridgeError('Background and server-managed conversations are not supported.')
    allowed = {'model', 'input', 'instructions', 'tools', 'tool_choice', 'parallel_tool_calls',
               'stream', 'store', 'reasoning', 'text', 'metadata', 'max_output_tokens',
               'temperature', 'top_p', 'service_tier', 'include', 'previous_response_id',
               'background', 'conversation', 'prompt_cache_key', 'prompt_cache_retention',
               'truncation', 'stream_options', 'safety_identifier', 'client_metadata'}
    if set(payload) - allowed:
        raise BridgeError('Unsupported Responses fields: ' + ', '.join(sorted(set(payload) - allowed)))
    text_options = payload.get('text') or {}
    if not isinstance(text_options, dict):
        raise BridgeError('Invalid text options.')
    output_format = text_options.get('format', {'type': 'text'})
    if not isinstance(output_format, dict) or output_format.get('type') not in ('text', 'json_schema', 'json_object'):
        raise BridgeError('Supported output formats are text, json_schema and json_object.')
    if output_format['type'] == 'json_schema' and not isinstance(output_format.get('schema'), (dict, bool)):
        raise BridgeError('json_schema output requires a JSON Schema object or boolean.')
    messages = []
    instructions = payload.get('instructions')
    if instructions:
        messages.append({'role': 'system', 'content': instructions})
    if output_format['type'] in ('json_schema', 'json_object'):
        rule = ('Final answer content must be only valid JSON, without markdown or explanation. '
                'When tools are required, keep using the declared client tool protocol; this format '
                'constrains the final answer content, not the outer tool envelope. ')
        if output_format['type'] == 'json_schema':
            rule += 'Match this JSON Schema exactly: ' + json.dumps(output_format['schema'], ensure_ascii=False, separators=(',', ':'))
        # Prompt adaptation, not constrained decoding. The local client must
        # validate the returned JSON against its original schema.
        messages.append({'role': 'system', 'content': rule})
    items = payload.get('input')
    if isinstance(items, str):
        items = [{'role': 'user', 'content': items}]
    if not isinstance(items, list):
        raise BridgeError('input must be text or a message/item list.')
    raw_tools = payload.get('tools')
    if raw_tools is None:
        raw_tools = []
    if not isinstance(raw_tools, list):
        raise BridgeError('tools must be a list.')
    raw_tools = list(raw_tools)
    for item in items:
        if not isinstance(item, dict):
            raise BridgeError('Invalid input item.')
        kind = item.get('type', 'message')
        if kind == 'message':
            content = item.get('content')
            if isinstance(content, list):
                parts = content_parts(content)
                content = parts if any(p['type'] == 'image_url' for p in parts) else ''.join(p['text'] for p in parts)
            messages.append({'role': item.get('role'), 'content': content})
        elif kind == 'additional_tools':
            if not isinstance(item.get('tools'), list):
                raise BridgeError('additional_tools requires a list of tools.')
            raw_tools.extend(item['tools'])
        elif kind in ('function_call', 'custom_tool_call'):
            arguments = item.get('arguments') if kind == 'function_call' else json.dumps({'input': item.get('input')})
            call_name = item.get('name')
            if item.get('namespace'):
                call_name = str(item['namespace']) + '__' + str(call_name)
            call = {'id': item.get('call_id'), 'type': 'function',
                    'function': {'name': call_name, 'arguments': arguments}}
            if messages and messages[-1]['role'] == 'assistant':
                messages[-1].setdefault('tool_calls', []).append(call)
            else:
                messages.append({'role': 'assistant', 'content': None, 'tool_calls': [call]})
        elif kind in ('function_call_output', 'custom_tool_call_output'):
            output = item.get('output')
            if isinstance(output, list):
                parts = content_parts(output)
                output = parts if any(p['type'] == 'image_url' for p in parts) else ''.join(p['text'] for p in parts)
            messages.append({'role': 'tool', 'tool_call_id': item.get('call_id'), 'content': output})
        elif kind == 'reasoning':
            # A previous response may contain opaque reasoning items. Dot has
            # no hidden-state channel; retain visible summaries as plain text.
            summary = item.get('summary', [])
            if not isinstance(summary, list):
                raise BridgeError('Invalid reasoning summary.')
            visible = '\n'.join(p.get('text', '') for p in summary if isinstance(p, dict) and isinstance(p.get('text'), str))
            if visible:
                messages.append({'role': 'assistant', 'content': visible})
        else:
            raise BridgeError('Unsupported input item type: ' + str(kind))
    tools, custom = [], {}
    declarations = {}
    flattened = []
    for tool in raw_tools:
        if isinstance(tool, dict) and '_namespace' in tool:
            raise BridgeError('Use a namespace tool group for nested definitions.')
        if isinstance(tool, dict) and tool.get('type') in ('tool_search', 'web_search', 'web_search_preview'):
            # Optional discovery is not an executable function. The bridge
            # exposes every function schema actually supplied in this request;
            # it cannot discover tools whose definitions were not supplied.
            # Hosted web search is likewise not exposed as a local function:
            # offering it must not break an unrelated local read/text request.
            # Explicit discovery/hosted choices/calls remain unsupported, and
            # the bridge never fabricates search results.
            continue
        if isinstance(tool, dict) and tool.get('type') == 'namespace':
            namespace, nested = tool.get('name'), tool.get('tools')
            if not isinstance(namespace, str) or not namespace or not isinstance(nested, list):
                raise BridgeError('Invalid namespace tool group.')
            for inner in nested:
                if not isinstance(inner, dict) or inner.get('type') not in ('function', 'custom'):
                    raise BridgeError('Namespaces may contain function/custom tools only.')
                flattened.append(dict(inner, _namespace=namespace))
        else:
            flattened.append(tool)
    for tool in flattened:
        if not isinstance(tool, dict):
            raise BridgeError('Invalid tool definition.')
        kind = tool.get('type')
        if kind == 'function':
            fn = {k: tool[k] for k in ('name', 'description', 'parameters', 'strict') if k in tool}
        elif kind == 'custom':
            name = tool.get('name')
            if not isinstance(name, str) or not isinstance(tool.get('description', ''), str):
                raise BridgeError('Invalid custom tool name.')
            fn = {'name': name, 'description': tool.get('description', '') + '\nCustom tool input format: ' + json.dumps(tool.get('format', {})),
                  'parameters': {'type': 'object', 'properties': {'input': {'type': 'string'}},
                                 'required': ['input'], 'additionalProperties': False}}
        else:
            raise BridgeError('Unsupported tool type: ' + str(kind) + '; only client function/custom tools are supported.')
        native_name = fn.get('name')
        if not isinstance(native_name, str) or not native_name:
            raise BridgeError('Invalid client tool name.')
        namespace = tool.get('_namespace')
        if namespace:
            fn['name'] = namespace + '__' + str(native_name)
        alias = fn.get('name')
        if alias in declarations:
            if json.dumps(declarations[alias], sort_keys=True) == json.dumps(tool, sort_keys=True):
                continue
            raise BridgeError('Conflicting tool declarations after namespace translation.')
        declarations[alias] = tool
        custom[alias] = {'name': native_name, 'namespace': namespace, 'type': kind}
        tools.append({'type': 'function', 'function': fn})
    choice = payload.get('tool_choice')
    if isinstance(choice, dict):
        if choice.get('type') not in ('function', 'custom'):
            raise BridgeError('Unsupported tool_choice.')
        choice_name = choice.get('name')
        if choice.get('namespace'):
            choice_name = str(choice['namespace']) + '__' + str(choice_name)
        choice = {'type': 'function', 'function': {'name': choice_name}}
    chat = {k: payload[k] for k in ('model', 'stream', 'store', 'parallel_tool_calls', 'temperature', 'top_p',
                                   'service_tier', 'metadata', 'prompt_cache_key', 'prompt_cache_retention') if k in payload}
    chat.update(messages=messages, tools=tools)
    if choice is not None:
        chat['tool_choice'] = choice
    if 'max_output_tokens' in payload:
        chat['max_tokens'] = payload['max_output_tokens']
    reasoning = payload.get('reasoning') or {}
    if not isinstance(reasoning, dict):
        raise BridgeError('Invalid reasoning options.')
    if reasoning.get('effort') is not None:
        chat['reasoning_effort'] = reasoning['effort']
    return chat, custom


def from_chat(completion, custom, *, parallel_tool_calls=False):
    choice = completion['choices'][0]
    message, output = choice['message'], []
    rid = 'resp_' + completion['id'].removeprefix('chatcmpl-')
    if message.get('content'):
        output.append({'id': 'msg_' + rid[5:], 'type': 'message', 'role': 'assistant', 'status': 'completed',
                       'content': [{'type': 'output_text', 'text': message['content'], 'annotations': []}]})
    for call in message.get('tool_calls', []):
        fn = call['function']
        definition = custom[fn['name']]
        item = {'id': 'fc_' + call['id'], 'call_id': call['id'], 'name': definition['name'], 'status': 'completed'}
        if definition['namespace']:
            item['namespace'] = definition['namespace']
        if definition['type'] == 'custom':
            item.update(type='custom_tool_call', input=json.loads(fn['arguments'])['input'])
        else:
            item.update(type='function_call', arguments=fn['arguments'])
        output.append(item)
    return {'id': rid, 'object': 'response', 'created_at': completion['created'], 'status': 'completed',
            'error': None, 'incomplete_details': None, 'model': completion['model'], 'output': output,
            'usage': None, 'parallel_tool_calls': parallel_tool_calls}


def events(response):
    sequence = 0
    def event(kind, **fields):
        nonlocal sequence
        value = dict(type=kind, sequence_number=sequence, **fields)
        sequence += 1
        return kind, value
    initial = dict(response, status='in_progress', output=[])
    yield event('response.created', response=initial)
    yield event('response.in_progress', response=initial)
    for index, item in enumerate(response['output']):
        pending = dict(item, status='in_progress')
        if item['type'] == 'message':
            pending['content'] = []
        elif item['type'] == 'image_generation_call':
            pending.pop('result', None)
        else:
            pending['input' if item['type'] == 'custom_tool_call' else 'arguments'] = ''
        yield event('response.output_item.added', output_index=index, item=pending)
        base = {'output_index': index, 'item_id': item['id']}
        if item['type'] == 'message':
            part = item['content'][0]
            yield event('response.content_part.added', **base, content_index=0, part=dict(part, text=''))
            for pos in range(0, len(part['text']), 256):
                yield event('response.output_text.delta', **base, content_index=0, delta=part['text'][pos:pos + 256])
            yield event('response.output_text.done', **base, content_index=0, text=part['text'])
            yield event('response.content_part.done', **base, content_index=0, part=part)
        elif item['type'] == 'function_call':
            yield event('response.function_call_arguments.delta', **base, delta=item['arguments'])
            yield event('response.function_call_arguments.done', **base, arguments=item['arguments'])
        elif item['type'] == 'custom_tool_call':
            yield event('response.custom_tool_call_input.delta', **base, delta=item['input'])
            yield event('response.custom_tool_call_input.done', **base, input=item['input'])
        yield event('response.output_item.done', output_index=index, item=item)
    yield event('response.completed', response=response)
